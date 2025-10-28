import asyncio, signal, contextlib

class BaseNode:
    def __init__(self, node_id: str):
        self.node_id = node_id
        self._tasks = []

    async def start_bg(self, coro):
        t = asyncio.create_task(coro)
        self._tasks.append(t)
        return t

    async def run_forever(self):
        loop = asyncio.get_event_loop()
        stop = asyncio.Event()

        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)

        await stop.wait()

        for t in self._tasks:
            t.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await t