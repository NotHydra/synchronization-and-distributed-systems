import asyncio
import time
from typing import Any, Callable, Dict, List, Optional

import aiohttp


class MessageBus:
    """Async HTTP message bus for inter-node communication."""

    def __init__(self, node_id: str, timeout: float = 2.0):
        self.node_id = node_id
        self.timeout = timeout
        self._session: Optional[aiohttp.ClientSession] = None
        self._handlers: Dict[str, Callable] = {}

    async def start(self):
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=self.timeout),
            connector=aiohttp.TCPConnector(limit=200, limit_per_host=20),
        )

    async def stop(self):
        if self._session:
            await self._session.close()

    def register_handler(self, msg_type: str, handler: Callable):
        self._handlers[msg_type] = handler

    async def dispatch(self, msg_type: str, sender: str, payload: Dict[str, Any]) -> Any:
        handler = self._handlers.get(msg_type)
        if handler:
            if asyncio.iscoroutinefunction(handler):
                return await handler(sender, payload)
            return handler(sender, payload)
        return None

    async def send(
        self,
        target_url: str,
        msg_type: str,
        payload: Dict[str, Any],
        timeout: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        if not self._session:
            return None
        message = {
            "type": msg_type,
            "sender": self.node_id,
            "timestamp": time.time(),
            "payload": payload,
        }
        try:
            t = timeout or self.timeout
            async with self._session.post(
                f"{target_url}/message",
                json=message,
                timeout=aiohttp.ClientTimeout(total=t),
            ) as resp:
                if resp.status == 200:
                    return await resp.json()
                return None
        except (aiohttp.ClientError, asyncio.TimeoutError):
            return None

    async def broadcast(
        self,
        peers: List[str],
        msg_type: str,
        payload: Dict[str, Any],
        timeout: Optional[float] = None,
    ) -> Dict[str, Optional[Dict[str, Any]]]:
        tasks = {peer: self.send(peer, msg_type, payload, timeout) for peer in peers}
        results = await asyncio.gather(*tasks.values(), return_exceptions=True)
        return {
            peer: (result if not isinstance(result, Exception) else None)
            for peer, result in zip(tasks.keys(), results)
        }

    async def broadcast_collect(
        self,
        peers: List[str],
        msg_type: str,
        payload: Dict[str, Any],
        timeout: Optional[float] = None,
    ) -> List[Dict[str, Any]]:
        results = await self.broadcast(peers, msg_type, payload, timeout)
        return [r for r in results.values() if r is not None]
