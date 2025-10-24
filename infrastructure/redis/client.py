"""Async Redis client helpers for real-time services."""
from __future__ import annotations

from typing import Any, Optional

import redis.asyncio as redis
import structlog

logger = structlog.get_logger()


async def create_redis_pool(
    host: str,
    port: int,
    *,
    db: int = 0,
    password: Optional[str] = None,
    ssl: bool = False,
    decode_responses: bool = True,
    health_check_interval: int = 30,
    **kwargs: Any,
) -> redis.Redis:
    """Create and ping an asyncio Redis client.

    Parameters
    ----------
    host: str
        Redis host address.
    port: int
        Redis port number.
    db: int, optional
        Database index to select (default 0).
    password: str, optional
        Password used for authentication.
    ssl: bool, optional
        Whether to use SSL/TLS when connecting.
    decode_responses: bool, optional
        Decode bytes to strings automatically (default True).
    health_check_interval: int, optional
        Interval in seconds for connection health checks.
    **kwargs: Any
        Additional keyword arguments forwarded to :class:`redis.Redis`.

    Returns
    -------
    redis.Redis
        A ready-to-use asyncio Redis client.
    """

    client = redis.Redis(
        host=host,
        port=port,
        db=db,
        password=password,
        ssl=ssl,
        decode_responses=decode_responses,
        health_check_interval=health_check_interval,
        **kwargs,
    )

    try:
        await client.ping()
        logger.info("Connected to Redis", host=host, port=port, db=db)
    except Exception:
        logger.error("Failed to connect to Redis", host=host, port=port, db=db)
        await client.close()
        raise

    return client


__all__ = ["create_redis_pool"]
