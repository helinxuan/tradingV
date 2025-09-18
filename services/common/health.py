"""轻量级健康检查 HTTP 端点工具。"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from aiohttp import web
import structlog

logger = structlog.get_logger()


@dataclass
class HealthStatus:
    """健康状态信息。"""

    status: str = "starting"
    details: Dict[str, Any] = field(default_factory=dict)
    last_error: Optional[str] = None
    updated_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    def as_dict(self) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "status": self.status,
            "updated_at": self.updated_at.isoformat(),
            "details": self.details,
        }
        if self.last_error:
            payload["last_error"] = self.last_error
        return payload


class HealthReporter:
    """在后台启动简单的健康检查 HTTP 服务。"""

    def __init__(self, service_name: str):
        self._service_name = service_name
        self._status = HealthStatus()
        self._app = web.Application()
        self._app.add_routes([web.get("/health", self._handle_health)])
        self._runner: Optional[web.AppRunner] = None
        self._site: Optional[web.BaseSite] = None
        self._lock = asyncio.Lock()

    async def start(self, port: int, host: str = "0.0.0.0") -> None:
        """启动健康检查 HTTP 服务。"""

        if self._runner:
            return

        logger.info(
            "Starting health endpoint",
            service=self._service_name,
            host=host,
            port=port,
        )

        self._runner = web.AppRunner(self._app)
        await self._runner.setup()
        self._site = web.TCPSite(self._runner, host=host, port=port)
        await self._site.start()

    async def stop(self) -> None:
        """停止健康检查 HTTP 服务。"""

        if self._site:
            logger.info("Stopping health endpoint", service=self._service_name)
            await self._site.stop()
            self._site = None
        if self._runner:
            await self._runner.cleanup()
            self._runner = None

    async def set_status(
        self,
        status: str,
        *,
        details: Optional[Dict[str, Any]] = None,
        error: Optional[str] = None,
    ) -> None:
        """更新健康状态。"""

        async with self._lock:
            self._status.status = status
            if details is not None:
                self._status.details = details
            if error is not None:
                self._status.last_error = error
            if error is None and status == "healthy":
                # 清理上一条错误信息
                self._status.last_error = None
            self._status.updated_at = datetime.now(timezone.utc)

    async def _handle_health(self, request: web.Request) -> web.Response:
        async with self._lock:
            payload = {
                "service": self._service_name,
                **self._status.as_dict(),
            }

        status_code = 200 if payload["status"] == "healthy" else 503
        return web.json_response(payload, status=status_code)
