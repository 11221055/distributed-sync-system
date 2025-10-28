import argparse, asyncio, json, time
from aiohttp import web
import redis.asyncio as aioredis
from src.utils.config import settings
from src.utils.metrics import REQ_COUNTER, REQ_LAT, LOCK_CONTENTION
from src.nodes.base_node import BaseNode
from src.consensus.raft import RaftNode
from src.nodes.swagger import openapi
from src.nodes.swagger import openapi
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST

async def metrics(request):
    data = generate_latest()
    return web.Response(body=data, content_type=CONTENT_TYPE_LATEST)

class LockManager(BaseNode):
    def __init__(self, node_id: str, port: int, peers: list[str]):
        super().__init__(node_id)
        self.port = port
        self.http_base = f"http://localhost:{port}"
        self.peers = [p for p in peers if not p.endswith(str(port))] + [self.http_base]
        self.raft = RaftNode(node_id, self.peers)
        self.redis = aioredis.Redis(host=settings.redis_host, port=settings.redis_port, db=settings.redis_db, decode_responses=True)

    async def init_http(self):
        app = web.Application(middlewares=[self.metrics_mw])
        app.add_routes([
            web.post("/lock/acquire", self.acquire_lock),
            web.post("/lock/release", self.release_lock),
            web.get("/lock/state", self.get_state),
            web.get("/raft/role", self.get_role),
            web.get("/metrics", metrics),
        ])
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "0.0.0.0", self.port, ssl_context=None)
        await site.start()

    @web.middleware
    async def metrics_mw(self, request, handler):
        start = time.perf_counter()
        try:
            resp = await handler(request)
            return resp
        finally:
            REQ_COUNTER.labels(self.node_id, "lock", request.path, request.method).inc()
            REQ_LAT.labels(self.node_id, "lock", request.path).observe(time.perf_counter() - start)

    async def get_role(self, request):
        return web.json_response({"id": self.node_id, "leader": self.raft.leader(), "is_leader": self.raft.is_leader()})

    async def acquire_lock(self, request):
        body = await request.json()
        resource = body["resource"]
        owner = body["owner"]
        mode = body.get("mode", "exclusive")  # or "shared"

        # Deadlock wait-for graph key: WFG:{owner} -> set of owners it waits for
        holders = await self.redis.smembers(f"LOCK:{resource}:holders")
        # Exclusive rule
        if mode == "exclusive" and holders and (len(holders) > (1 if owner in holders else 0)):
            LOCK_CONTENTION.labels(resource).inc()
            await self.redis.sadd(f"WFG:{owner}", *holders)
            return web.json_response({"status": "wait"}, status=409)
        # Shared rule
        if mode == "shared":
            # if exclusive exists (marked by token)
            exclusive = await self.redis.get(f"LOCK:{resource}:exclusive")
            if exclusive and exclusive != owner:
                LOCK_CONTENTION.labels(resource).inc()
                await self.redis.sadd(f"WFG:{owner}", exclusive)
                return web.json_response({"status": "wait"}, status=409)

        # Apply through raft (leader only in demo)
        if not self.raft.is_leader():
            return web.json_response({"error": "not leader"}, status=503)

        self.raft.append_command({"op": "acquire", "resource": resource, "owner": owner, "mode": mode})
        await self.redis.sadd(f"LOCK:{resource}:holders", owner)
        if mode == "exclusive":
            await self.redis.set(f"LOCK:{resource}:exclusive", owner)
        await self.redis.delete(f"WFG:{owner}")
        return web.json_response({"status": "acquired"})

    async def release_lock(self, request):
        body = await request.json()
        resource = body["resource"]
        owner = body["owner"]
        if not self.raft.is_leader():
            return web.json_response({"error": "not leader"}, status=503)
        self.raft.append_command({"op": "release", "resource": resource, "owner": owner})
        await self.redis.srem(f"LOCK:{resource}:holders", owner)
        ex = await self.redis.get(f"LOCK:{resource}:exclusive")
        if ex == owner:
            await self.redis.delete(f"LOCK:{resource}:exclusive")
        return web.json_response({"status": "released"})

    async def get_state(self, request):
        keys = await self.redis.keys("LOCK:*:holders")
        state = {}
        for k in keys:
            res = k.split(":")[1]
            holders = await self.redis.smembers(k)
            ex = await self.redis.get(f"LOCK:{res}:exclusive")
            state[res] = {"holders": list(holders), "exclusive": ex}
        return web.json_response(state)

    async def run(self):
        await self.start_bg(self.raft.run())
        await self.init_http()
        await self.run_forever()

async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--peers", nargs="*", default=[])
    args = parser.parse_args()
    node = LockManager(args.id, args.port, args.peers or [])
    await node.run()

if __name__ == "__main__":
    asyncio.run(main())

