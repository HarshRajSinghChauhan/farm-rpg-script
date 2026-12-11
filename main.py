"""Render Web Service entrypoint: /healthz endpoint + fish & plant workers."""

import asyncio
from datetime import datetime, timezone
import os
import time
from typing import Any

import aiohttp
from aiohttp import web

from config import build_headers, env_flag
from fish import run_fish_loop
from plant import run_plant_loop


def _init_state() -> dict[str, Any]:
    return {
        "started_at": datetime.now(timezone.utc).isoformat(),
        "started_monotonic": time.monotonic(),
        "fish": {"enabled": env_flag("ENABLE_FISH", True), "cycles": 0},
        "plant": {"enabled": env_flag("ENABLE_PLANT", True), "cycles": 0},
    }


async def healthz(_request: web.Request) -> web.Response:
    """Return service health and worker heartbeat metadata for Render & cron pings."""
    state: dict[str, Any] = _request.app["state"]
    uptime = round(time.monotonic() - state["started_monotonic"], 2)
    payload = {
        "status": "ok",
        "started_at": state["started_at"],
        "uptime_seconds": uptime,
        "fish": state["fish"],
        "plant": state["plant"],
    }
    return web.json_response(payload, status=200)


async def start_workers(app: web.Application) -> None:
    """Create shared HTTP client session and launch enabled background loops."""
    state = app["state"]
    headers = build_headers()

    timeout = aiohttp.ClientTimeout(total=15)
    session = aiohttp.ClientSession(timeout=timeout)
    app["http_session"] = session

    tasks: list[asyncio.Task[None]] = []
    if state["fish"]["enabled"]:
        tasks.append(
            asyncio.create_task(
                run_fish_loop(session, headers, state["fish"]),
                name="fish-worker",
            )
        )
    if state["plant"]["enabled"]:
        tasks.append(
            asyncio.create_task(
                run_plant_loop(session, headers, state["plant"]),
                name="plant-worker",
            )
        )
    app["worker_tasks"] = tasks
    print(f"[STARTUP] Started {len(tasks)} worker task(s).")


async def stop_workers(app: web.Application) -> None:
    """Cancel background tasks and close the shared HTTP session on shutdown."""
    tasks: list[asyncio.Task[None]] = app.get("worker_tasks", [])
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)

    session: aiohttp.ClientSession | None = app.get("http_session")
    if session is not None and not session.closed:
        await session.close()


def create_app() -> web.Application:
    """Build and configure the aiohttp web application."""
    app = web.Application()
    app["state"] = _init_state()

    app.router.add_get("/", healthz)
    app.router.add_get("/healthz", healthz)
    app.router.add_get("/healtz", healthz)
    app.router.add_get("/health", healthz)

    app.on_startup.append(start_workers)
    app.on_cleanup.append(stop_workers)
    return app


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "10000"))
    web.run_app(create_app(), host="0.0.0.0", port=port)
