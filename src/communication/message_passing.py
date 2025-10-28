import aiohttp
import asyncio
from typing import List

async def broadcast_json(peers: List[str], path: str, payload: dict, timeout=2.0):
    async with aiohttp.ClientSession() as session:
        tasks = []
        for p in peers:
            url = f"{p}{path}"
            tasks.append(asyncio.create_task(session.post(url, json=payload, timeout=timeout)))
        results = await asyncio.gather(*tasks, return_exceptions=True)
        return results