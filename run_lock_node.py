#!/usr/bin/env python3
import asyncio
from src.utils.config import load_config
from src.nodes.lock_manager import LockManagerNode

async def main():
    node = LockManagerNode(load_config())
    await node.start()
    try:
        await asyncio.sleep(float('inf'))
    finally:
        await node.stop()

if __name__ == "__main__":
    asyncio.run(main())
