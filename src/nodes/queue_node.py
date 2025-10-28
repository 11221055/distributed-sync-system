import argparse, asyncio, hashlib, json, time, random
from aiohttp import web
import redis.asyncio as aioredis
from src.utils.config import settings
from src.utils.metrics import REQ_COUNTER, REQ_LAT, QUEUE_ACK, QUEUE_REDELIVERY
from src.nodes.swagger import openapi
from src.nodes.swagger import openapi
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST

async def metrics(request):
    data = generate_latest()
    return web.Response(body=data, content_type=CONTENT_TYPE_LATEST)

def hash_key(k: str) -> int:
    return int(hashlib.sha1(k.encode()).hexdigest(), 16)

class ConsistentRing:
    def __init__(self, nodes: list[str], vnodes: int = 50):
        self.nodes = nodes
        self.vnodes = vnodes
        self.ring = []
        for n in nodes:
            for v in range(vnodes):
                self.ring.append((hash_key(f"{n}#{v}"), n))
        self.ring.sort(key=lambda x: x[0])

    def pick(self, key: str) -> str:
        h = hash_key(key)
        for p, n in self.ring:
            if h <= p:
                return n
        return self.ring[0][1]

class QueueNode:
    def __init__(self, node_id: str, port: int, ring_ids: list[str]):
        self.node_id = node_id
        self.port = port
        self.ring = ConsistentRing(ring_ids)
        self.redis = aioredis.Redis(host=settings.redis_host, port=settings.redis_port, db=settings.redis_db, decode_responses=True)
        self.stream = f"Q:{self.node_id}"

    async def init_http(self):
        app = web.Application(middlewares=[self.metrics_mw])
        app.add_routes([
            web.post("/produce", self.produce),
            web.get("/consume", self.consume),
            web.post("/ack", self.ack),  
            web.get("/metrics", metrics),   
        ])
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "0.0.0.0", self.port)
        await site.start()

    @web.middleware
    async def metrics_mw(self, request, handler):
        start = time.perf_counter()
        try:
            resp = await handler(request)
            return resp
        finally:
            REQ_COUNTER.labels(self.node_id, "queue", request.path, request.method).inc()
            REQ_LAT.labels(self.node_id, "queue", request.path).observe(time.perf_counter() - start)

    async def produce(self, request):
        body = await request.json()
        key = body.get("key", str(random.random()))
        payload = body["payload"]
        shard = self.ring.pick(key)
        stream = f"Q:{shard}"
        msg_id = await self.redis.xadd(stream, {"k": key, "p": json.dumps(payload)})
        return web.json_response({"status": "enqueued", "shard": shard, "id": msg_id})

    async def consume(self, request):
        group = request.query.get("group", "g1")
        consumer = request.query.get("consumer", self.node_id)
        await self._ensure_group(self.stream, group)
        msgs = await self.redis.xreadgroup(group, consumer, streams={self.stream: ">"}, count=1, latest_ids=None)
        if not msgs:
            # try pending for redelivery
            pend = await self.redis.xpending_range(self.stream, group, min="-", max="+", count=1)
            if pend:
                QUEUE_REDELIVERY.labels(self.stream).inc()
                # claim
                mid = pend[0]["message_id"]
                msg = await self.redis.xclaim(self.stream, group, consumer, min_idle_time=0, message_ids=[mid])
                if msg:
                    s, items = msg[0]['stream'], msg[0]['messages']
                    return web.json_response({"stream": s, "messages": items})
            return web.json_response({"messages": []})
        return web.json_response(msgs)

    async def ack(self, request):
        body = await request.json()
        group = body.get("group", "g1")
        msg_id = body["id"]
        await self.redis.xack(self.stream, group, msg_id)
        QUEUE_ACK.labels(self.stream).inc()
        return web.json_response({"status": "acked"})

    async def _ensure_group(self, stream, group):
        try:
            await self.redis.xgroup_create(stream, group, id="$", mkstream=True)
        except Exception:
            pass

    async def run(self):
        await self.init_http()
        while True:
            await asyncio.sleep(1)

async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--ring", nargs="+", required=True)
    args = parser.parse_args()
    node = QueueNode(args.id, args.port, args.ring)
    await node.run()

if __name__ == "__main__":
    asyncio.run(main())

