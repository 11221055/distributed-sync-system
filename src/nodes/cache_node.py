import argparse, asyncio, json, time
from aiohttp import web
from collections import OrderedDict
import redis.asyncio as aioredis
from src.utils.config import settings
from src.utils.metrics import REQ_COUNTER, REQ_LAT, CACHE_HIT, CACHE_MISS, CACHE_SIZE
from src.nodes.swagger import openapi 
from src.nodes.swagger import openapi
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST

async def metrics(request):
    data = generate_latest()
    return web.Response(body=data, content_type=CONTENT_TYPE_LATEST)


class LRUCache:
    def __init__(self, capacity=1000):
        self.capacity = capacity
        self.store = OrderedDict()
        self.state = {}  # key -> state

    def get(self, key):
        if key in self.store:
            self.store.move_to_end(key)
            return self.store[key]
        return None

    def put(self, key, value):
        self.store[key] = value
        self.store.move_to_end(key)
        if len(self.store) > self.capacity:
            self.store.popitem(last=False)

class CacheNode:
    def __init__(self, node_id: str, port: int, peers: list[str]):
        self.node_id = node_id
        self.port = port
        self.peers = peers
        self.cache = LRUCache(capacity=256)
        self.redis = aioredis.Redis(host=settings.redis_host, port=settings.redis_port, db=settings.redis_db, decode_responses=True)

    async def init_http(self):
        app = web.Application(middlewares=[self.metrics_mw])
        app.add_routes([
            web.get("/cache/get/{key}", self.http_get),
            web.post("/cache/set", self.http_set),
            web.post("/cache/invalidate", self.http_invalidate),
            web.get("/cache/state", self.http_state),
            web.get("/metrics", metrics), 
        ])
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "0.0.0.0", self.port)
        await site.start()

    async def bcast_loop(self):
        pubsub = self.redis.pubsub()
        await pubsub.subscribe("CACHE_BCAST")
        async for msg in pubsub.listen():
            if msg["type"] != "message":
                continue
            data = json.loads(msg["data"])
            if data["src"] == self.node_id:
                continue
            if data["type"] == "invalidate":
                k = data["key"]
                self.cache.state[k] = "I"
                if k in self.cache.store:
                    del self.cache.store[k]
            elif data["type"] == "update":
                k, v = data["key"], data["value"]
                self.cache.put(k, v)
                self.cache.state[k] = "S"

    @web.middleware
    async def metrics_mw(self, request, handler):
        start = time.perf_counter()
        try:
            resp = await handler(request)
            return resp
        finally:
            REQ_COUNTER.labels(self.node_id, "cache", request.path, request.method).inc()
            REQ_LAT.labels(self.node_id, "cache", request.path).observe(time.perf_counter() - start)
            CACHE_SIZE.labels(self.node_id).set(len(self.cache.store))

    async def http_get(self, request):
        k = request.match_info["key"]
        v = self.cache.get(k)
        if v is None:
            CACHE_MISS.labels(self.node_id).inc()
            # read-through from Redis
            v = await self.redis.get(f"CACHE:{k}")
            if v is not None:
                self.cache.put(k, v)
                self.cache.state[k] = "S"
        else:
            CACHE_HIT.labels(self.node_id).inc()
        return web.json_response({"key": k, "value": v, "state": self.cache.state.get(k, "I")})

    async def http_set(self, request):
        body = await request.json()
        k, v = body["key"], body["value"]
        self.cache.put(k, v)
        self.cache.state[k] = "M"
        await self.redis.set(f"CACHE:{k}", v)
        # propagate update to others -> they go to S
        await self.redis.publish("CACHE_BCAST", json.dumps({"src": self.node_id, "type": "update", "key": k, "value": v}))
        return web.json_response({"status": "ok"})

    async def http_invalidate(self, request):
        body = await request.json()
        k = body["key"]
        self.cache.state[k] = "I"
        if k in self.cache.store:
            del self.cache.store[k]
        await self.redis.publish("CACHE_BCAST", json.dumps({"src": self.node_id, "type": "invalidate", "key": k}))
        return web.json_response({"status": "invalidated"})

    async def http_state(self, request):
        return web.json_response({"size": len(self.cache.store), "states": self.cache.state})

    async def run(self):
        await self.init_http()
        asyncio.create_task(self.bcast_loop())
        while True:
            await asyncio.sleep(1)

async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--peers", nargs="*", default=[])
    args = parser.parse_args()
    node = CacheNode(args.id, args.port, args.peers or [])
    await node.run()

if __name__ == "__main__":
    asyncio.run(main())

