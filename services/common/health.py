"""Utility helpers for lightweight service health endpoints."""

from __future__ import annotations

import asyncio
import inspect
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Dict, Optional, Union

from aiohttp import web
import structlog
from prometheus_client import CollectorRegistry, CONTENT_TYPE_LATEST, generate_latest

logger = structlog.get_logger()

HealthStatusResult = Union[
    str,
    Dict[str, Any],
    tuple[str, Dict[str, Any]],
    Awaitable[Union[str, Dict[str, Any], tuple[str, Dict[str, Any]]]],
]


@dataclass
class HealthState:
    """Normalized health information returned to clients."""

    status: str = "unknown"
    details: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        payload = {"status": self.status}
        payload.update(self.details)
        return payload


class ServiceHealthServer:
    """Expose HTTP endpoints for health, metrics and SLO snapshots."""

    def __init__(
        self,
        port: int,
        status_provider: Callable[[], HealthStatusResult],
        *,
        metrics_registry: Optional[CollectorRegistry] = None,
        metrics_endpoint: str = "/metrics",
        slo_provider: Optional[Callable[[], Dict[str, Any]]] = None,
        slo_endpoint: str = "/slo",
    ):
        self.port = port
        self._status_provider = status_provider
        self._app = web.Application()
        self._app.add_routes([web.get("/health", self._handle_health)])
        self._runner: Optional[web.AppRunner] = None
        self._site: Optional[web.TCPSite] = None
        self._lock = asyncio.Lock()
        self._metrics_registry = metrics_registry
        self._metrics_endpoint = metrics_endpoint
        self._slo_provider = slo_provider
        self._slo_endpoint = slo_endpoint

        if self._metrics_registry is not None:
            self._app.add_routes([web.get(self._metrics_endpoint, self._handle_metrics)])
        if self._slo_provider is not None:
            self._app.add_routes([web.get(self._slo_endpoint, self._handle_slo)])

    async def start(self) -> None:
        """Start the HTTP endpoint if it is not already running."""

        async with self._lock:
            if self._runner is not None:
                return

            self._runner = web.AppRunner(self._app)
            await self._runner.setup()
            self._site = web.TCPSite(self._runner, "0.0.0.0", self.port)
            await self._site.start()
            logger.info("Health server started", port=self.port)

    async def stop(self) -> None:
        """Stop the HTTP endpoint."""

        async with self._lock:
            site, runner = self._site, self._runner
            self._site = None
            self._runner = None

        if site:
            await site.stop()
        if runner:
            await runner.cleanup()
            logger.info("Health server stopped", port=self.port)

    async def _handle_health(self, request: web.Request) -> web.Response:
        try:
            state = await self._resolve_status()
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.error("Health status provider failed", error=str(exc))
            payload = {"status": "unhealthy", "error": str(exc)}
            return web.json_response(payload, status=500)

        status_value = str(state.status).lower()
        if status_value in {"healthy", "ok", "ready"}:
            http_status = 200
        elif status_value in {"starting", "initializing"}:
            http_status = 503
        elif status_value in {"degraded", "warning"}:
            http_status = 200
        else:
            http_status = 503

        return web.json_response(state.to_dict(), status=http_status)

    async def _handle_metrics(self, request: web.Request) -> web.Response:
        if self._metrics_registry is None:
            raise web.HTTPNotFound()

        payload = generate_latest(self._metrics_registry)
        return web.Response(body=payload, headers={"Content-Type": CONTENT_TYPE_LATEST})

    async def _handle_slo(self, request: web.Request) -> web.Response:
        if self._slo_provider is None:
            raise web.HTTPNotFound()

        try:
            snapshot = self._slo_provider()
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.error("SLO provider failed", error=str(exc))
            raise web.HTTPInternalServerError(text=str(exc))

        return web.json_response(snapshot)

    async def _resolve_status(self) -> HealthState:
        """Invoke the status provider and normalize the response."""

        result = self._status_provider()
        if inspect.isawaitable(result):
            result = await result  # type: ignore[assignment]

        if isinstance(result, tuple) and len(result) == 2:
            status, details = result
            details_dict = dict(details) if isinstance(details, dict) else {"details": details}
            return HealthState(status=status, details=details_dict)

        if isinstance(result, dict):
            status = str(result.get("status", "unknown"))
            details = {k: v for k, v in result.items() if k != "status"}
            return HealthState(status=status, details=details)

        if isinstance(result, str):
            return HealthState(status=result)

        return HealthState(status="unknown", details={"value": repr(result)})


__all__ = ["ServiceHealthServer", "HealthState"]
