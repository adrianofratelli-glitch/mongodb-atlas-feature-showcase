"""Utilidades comuns: relógio, idade de checkpoint e SSE."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone
from typing import Any

from fastapi import Request
from fastapi.responses import StreamingResponse

from . import metricas

def _now() -> datetime:
    return datetime.now(timezone.utc)


def _idade_checkpoint_s(saved: dict | None, agora: datetime | None = None) -> float | None:
    """Idade do checkpoint pelo `updated_at` gravado (o PyMongo devolve datetime sem fuso, em UTC)."""
    quando = (saved or {}).get("updated_at")
    if not isinstance(quando, datetime):
        return None
    if quando.tzinfo is None:
        quando = quando.replace(tzinfo=timezone.utc)
    return ((agora or _now()) - quando).total_seconds()


def _sse(payload: dict[str, Any]) -> str:
    return f"data: {json.dumps(payload, default=str)}\n\n"


async def _sse_stream(request: Request, hub: metricas.Hub, hello: dict[str, Any]):
    """Gerador SSE comum às três colunas: evento inicial + broadcast + keepalive."""
    q = hub.subscribe()
    try:
        yield _sse(hello)
        while True:
            if await request.is_disconnected():
                break
            try:
                payload = await asyncio.wait_for(q.get(), timeout=15)
            except asyncio.TimeoutError:
                yield ": keepalive\n\n"
                continue
            yield _sse(payload)
    finally:
        hub.unsubscribe(q)


def _sse_response(request: Request, hub: metricas.Hub, hello: dict[str, Any]) -> StreamingResponse:
    return StreamingResponse(
        _sse_stream(request, hub, hello),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no", "Connection": "keep-alive"},
    )
