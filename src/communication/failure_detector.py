import asyncio
import time
import logging
from typing import Callable, Dict, List, Optional, Set

import aiohttp


class NodeStatus:
    def __init__(self, node_url: str):
        self.url = node_url
        self.is_alive = True
        self.last_seen: float = time.time()
        self.failure_count: int = 0
        self.consecutive_failures: int = 0


class FailureDetector:
    """Heartbeat-based failure detector with phi-accrual inspired logic."""

    def __init__(
        self,
        node_id: str,
        peers: List[str],
        heartbeat_interval: float = 1.0,
        failure_threshold: int = 3,
        on_node_down: Optional[Callable[[str], None]] = None,
        on_node_up: Optional[Callable[[str], None]] = None,
    ):
        self.node_id = node_id
        self.peers = list(peers)
        self.heartbeat_interval = heartbeat_interval
        self.failure_threshold = failure_threshold
        self.on_node_down = on_node_down
        self.on_node_up = on_node_up
        self.logger = logging.getLogger(f"{node_id}.failure_detector")
        self._statuses: Dict[str, NodeStatus] = {url: NodeStatus(url) for url in peers}
        self._session: Optional[aiohttp.ClientSession] = None
        self._task: Optional[asyncio.Task] = None
        self._running = False

    async def start(self):
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=self.heartbeat_interval * 0.8),
        )
        self._running = True
        self._task = asyncio.create_task(self._heartbeat_loop())
        self.logger.info(f"Failure detector started, monitoring {len(self.peers)} peers")

    async def stop(self):
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        if self._session:
            await self._session.close()

    def is_alive(self, peer_url: str) -> bool:
        status = self._statuses.get(peer_url)
        return status.is_alive if status else False

    def alive_peers(self) -> List[str]:
        return [url for url, s in self._statuses.items() if s.is_alive]

    def dead_peers(self) -> List[str]:
        return [url for url, s in self._statuses.items() if not s.is_alive]

    def get_status(self) -> Dict[str, dict]:
        return {
            url: {
                "alive": s.is_alive,
                "last_seen": s.last_seen,
                "failure_count": s.failure_count,
                "consecutive_failures": s.consecutive_failures,
            }
            for url, s in self._statuses.items()
        }

    def add_peer(self, peer_url: str):
        if peer_url not in self._statuses:
            self._statuses[peer_url] = NodeStatus(peer_url)
            self.peers.append(peer_url)

    def remove_peer(self, peer_url: str):
        self._statuses.pop(peer_url, None)
        if peer_url in self.peers:
            self.peers.remove(peer_url)

    async def _check_peer(self, url: str):
        status = self._statuses[url]
        try:
            async with self._session.get(f"{url}/health") as resp:
                if resp.status == 200:
                    was_dead = not status.is_alive
                    status.is_alive = True
                    status.last_seen = time.time()
                    status.consecutive_failures = 0
                    if was_dead and self.on_node_up:
                        self.logger.info(f"Node {url} is back up")
                        if asyncio.iscoroutinefunction(self.on_node_up):
                            await self.on_node_up(url)
                        else:
                            self.on_node_up(url)
                else:
                    await self._mark_failure(status)
        except (aiohttp.ClientError, asyncio.TimeoutError):
            await self._mark_failure(status)

    async def _mark_failure(self, status: NodeStatus):
        status.consecutive_failures += 1
        status.failure_count += 1
        if status.consecutive_failures >= self.failure_threshold and status.is_alive:
            status.is_alive = False
            self.logger.warning(f"Node {status.url} marked as DOWN after {status.consecutive_failures} failures")
            if self.on_node_down:
                if asyncio.iscoroutinefunction(self.on_node_down):
                    await self.on_node_down(status.url)
                else:
                    self.on_node_down(status.url)

    async def _heartbeat_loop(self):
        while self._running:
            tasks = [self._check_peer(url) for url in list(self._statuses.keys())]
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            await asyncio.sleep(self.heartbeat_interval)
