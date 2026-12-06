"""Async client used by tests, the demo and the benchmark."""
from __future__ import annotations

import asyncio
from typing import Any

from .protocol import (
    T_REQ,
    T_STATUS_REQ,
    recv_frame,
    send_frame,
)


async def _open(host: str, port: int, connect_timeout: float = 3.0):
    return await asyncio.wait_for(
        asyncio.open_connection(host, port), timeout=connect_timeout
    )


async def send_request(
    host: str,
    port: int,
    request_id: str,
    op: str,
    args: dict[str, Any] | None = None,
    *,
    idempotency_key: str | None = None,
    timeout: float = 20.0,
    deadline_ms: int | None = None,
) -> dict[str, Any]:
    """Open one front connection, send one REQ, read the single RESP, close."""
    reader, writer = await _open(host, port)
    try:
        req: dict[str, Any] = {
            "type": T_REQ,
            "id": request_id,
            "op": op,
            "args": args or {},
            "idempotency_key": idempotency_key,
        }
        if deadline_ms is not None:
            req["deadline_ms"] = deadline_ms
        await send_frame(writer, req)
        return await asyncio.wait_for(recv_frame(reader), timeout=timeout)
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except (ConnectionError, OSError):
            pass


async def send_status(host: str, port: int, request_id: str, *, timeout: float = 5.0) -> dict[str, Any]:
    """Query the persisted status/resolution of a correlation."""
    reader, writer = await _open(host, port)
    try:
        await send_frame(writer, {"type": T_STATUS_REQ, "id": request_id})
        return await asyncio.wait_for(recv_frame(reader), timeout=timeout)
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except (ConnectionError, OSError):
            pass
