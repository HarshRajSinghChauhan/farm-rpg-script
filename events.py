"""Shared SSE event bus and URL formatting helpers for Farm RPG controllers."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import json
from typing import Any


def utc_now() -> datetime:
    """Return current timezone-aware UTC datetime."""
    return datetime.now(timezone.utc)


def format_url_template(template: str, fallback: str, params: dict[str, Any]) -> str:
    """Resolve a URL template using fallback when custom template is empty."""
    raw = template.strip() or fallback
    try:
        resolved = raw.format(**params)
    except Exception:
        resolved = raw
    if not resolved.startswith(("http://", "https://")) and "base_url" in params:
        base = str(params["base_url"]).rstrip("/")
        resolved = f"{base}?{resolved.lstrip('?')}"
    return resolved


class EventBus:
    """In-memory Server-Sent Events fan-out bus shared across workers."""

    def __init__(self) -> None:
        self._subscribers: set[asyncio.Queue[str]] = set()

    def subscribe(self) -> asyncio.Queue[str]:
        """Register an SSE subscriber queue."""
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=100)
        self._subscribers.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue[str]) -> None:
        """Unregister an SSE subscriber queue."""
        self._subscribers.discard(queue)

    def broadcast(self, event_name: str, payload: Any) -> None:
        """Push a formatted SSE event to all connected clients without blocking."""
        if not self._subscribers:
            return
        frame = f"event: {event_name}\ndata: {json.dumps(payload, default=str)}\n\n"
        stale: list[asyncio.Queue[str]] = []
        for queue in self._subscribers:
            try:
                if queue.full():
                    queue.get_nowait()
                queue.put_nowait(frame)
            except Exception:
                stale.append(queue)
        for queue in stale:
            self._subscribers.discard(queue)
