#!/usr/bin/env python3
import asyncio
from src.utils.config import load_config
from src.nodes.cache_node import CacheNode

async def main():
    node = CacheNode(load_config())
    await node.start()
    try:
        await asyncio.sleep(float('inf'))
    finally:
        await node.stop()

if __name__ == "__main__":
    asyncio.run(main())
