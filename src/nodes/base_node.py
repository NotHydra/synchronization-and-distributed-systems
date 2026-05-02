import asyncio
import json
import logging
import time
from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional

import aiohttp
from aiohttp import web

from src.utils.config import NodeConfig
from src.utils.metrics import MetricsCollector


def setup_logger(node_id: str, log_level: str = "INFO") -> logging.Logger:
    logger = logging.getLogger(node_id)
    logger.setLevel(getattr(logging, log_level.upper(), logging.INFO))
    if not logger.handlers:
        handler = logging.StreamHandler()
        formatter = logging.Formatter(
            '{"time": "%(asctime)s", "node": "%(name)s", "level": "%(levelname)s", "msg": %(message)s}'
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    return logger


class BaseNode(ABC):
    def __init__(self, config: NodeConfig):
        self.config = config
        self.node_id = config.node_id
        self.host = config.host
        self.port = config.port
        self.logger = setup_logger(self.node_id, config.log_level)
        self.metrics = MetricsCollector(self.node_id)
        self._app = web.Application()
        self._runner: Optional[web.AppRunner] = None
        self._session: Optional[aiohttp.ClientSession] = None
        self._running = False
        self._setup_routes()

    def _setup_routes(self):
        self._app.router.add_post("/message", self._handle_message_http)
        self._app.router.add_get("/health", self._handle_health)
        self._app.router.add_get("/metrics", self._handle_metrics)
        self.setup_routes(self._app)

    def setup_routes(self, app: web.Application):
        """Override to add node-specific routes."""
        pass

    async def start(self):
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=5.0),
            connector=aiohttp.TCPConnector(limit=100),
        )
        self._runner = web.AppRunner(self._app)
        await self._runner.setup()
        site = web.TCPSite(self._runner, self.host, self.port)
        await site.start()
        self._running = True
        self.logger.info(f'"Node {self.node_id} started on {self.host}:{self.port}"')
        await self.on_start()

    async def stop(self):
        self._running = False
        await self.on_stop()
        if self._session:
            await self._session.close()
        if self._runner:
            await self._runner.cleanup()
        self.logger.info(f'"Node {self.node_id} stopped"')

    async def on_start(self):
        """Override for node-specific startup logic."""
        pass

    async def on_stop(self):
        """Override for node-specific shutdown logic."""
        pass

    async def send_message(
        self,
        target_url: str,
        msg_type: str,
        payload: Dict[str, Any],
        timeout: float = 2.0,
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
            async with self._session.post(
                f"{target_url}/message",
                json=message,
                timeout=aiohttp.ClientTimeout(total=timeout),
            ) as resp:
                if resp.status == 200:
                    return await resp.json()
                self.logger.warning(f'"send_message to {target_url} failed: HTTP {resp.status}"')
                return None
        except (aiohttp.ClientError, asyncio.TimeoutError) as e:
            self.logger.debug(f'"send_message to {target_url} error: {e}"')
            return None

    async def broadcast(
        self,
        peers: List[str],
        msg_type: str,
        payload: Dict[str, Any],
        timeout: float = 2.0,
    ) -> List[Optional[Dict[str, Any]]]:
        tasks = [self.send_message(peer, msg_type, payload, timeout) for peer in peers]
        return await asyncio.gather(*tasks, return_exceptions=False)

    async def _handle_message_http(self, request: web.Request) -> web.Response:
        try:
            data = await request.json()
            msg_type = data.get("type", "")
            sender = data.get("sender", "unknown")
            payload = data.get("payload", {})
            self.metrics.counter("messages_received_total", "Total messages received").inc()
            result = await self.handle_message(msg_type, sender, payload)
            return web.json_response(result or {"status": "ok"})
        except json.JSONDecodeError:
            return web.json_response({"error": "invalid json"}, status=400)
        except Exception as e:
            self.logger.error(f'"handle_message error: {e}"')
            return web.json_response({"error": str(e)}, status=500)

    @abstractmethod
    async def handle_message(
        self, msg_type: str, sender: str, payload: Dict[str, Any]
    ) -> Optional[Dict[str, Any]]:
        """Handle incoming messages from peers."""
        pass

    async def _handle_health(self, request: web.Request) -> web.Response:
        return web.json_response({
            "status": "healthy",
            "node_id": self.node_id,
            "node_type": self.config.node_type,
            "timestamp": time.time(),
        })

    async def _handle_metrics(self, request: web.Request) -> web.Response:
        accept = request.headers.get("Accept", "")
        if "application/json" in accept:
            return web.json_response(self.metrics.snapshot())
        return web.Response(text=self.metrics.render(), content_type="text/plain")
