#!/usr/bin/env python3
import asyncio
import os
from src.utils.config import load_config
from src.consensus.pbft import PBFTNode

async def main():
    byzantine = os.getenv("PBFT_BYZANTINE", "false").lower() == "true"
    node = PBFTNode(load_config(), byzantine=byzantine)
    await node.start()
    try:
        await asyncio.sleep(float('inf'))
    finally:
        await node.stop()

if __name__ == "__main__":
    asyncio.run(main())
