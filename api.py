"""REST & Server-Sent Events (SSE) API routes for the Farm RPG dashboard."""

from __future__ import annotations

import asyncio
import json
from typing import Any, Awaitable, Callable

from aiohttp import web

from config import get_cors_origins, get_dashboard_secret
from craft import CraftController
from events import EventBus
from explore import ExploreController
from fish import FishController
from plant import PlantController


Handler = Callable[[web.Request], Awaitable[web.StreamResponse]]


@web.middleware
async def cors_middleware(request: web.Request, handler: Handler) -> web.StreamResponse:
    """Attach CORS headers and respond to preflight OPTIONS requests."""
    allowed = get_cors_origins()
    origin = request.headers.get("Origin", "")
    allow_origin = "*" if "*" in allowed else (origin if origin in allowed else allowed[0])

    cors_headers = {
        "Access-Control-Allow-Origin": allow_origin,
        "Access-Control-Allow-Methods": "GET, POST, PUT, OPTIONS",
        "Access-Control-Allow-Headers": "Content-Type, Authorization, X-Dashboard-Secret",
        "Access-Control-Max-Age": "86400",
    }

    if request.method == "OPTIONS":
        return web.Response(status=204, headers=cors_headers)

    response = await handler(request)
    if not response.prepared:
        response.headers.update(cors_headers)
    return response


@web.middleware
async def auth_middleware(request: web.Request, handler: Handler) -> web.StreamResponse:
    """Enforce optional DASHBOARD_SECRET on /api/* endpoints."""
    secret = get_dashboard_secret()
    if not secret or not request.path.startswith("/api/"):
        return await handler(request)

    provided = request.headers.get("X-Dashboard-Secret", "").strip()
    if not provided:
        auth_header = request.headers.get("Authorization", "").strip()
        if auth_header.lower().startswith("bearer "):
            provided = auth_header[7:].strip()
    if not provided:
        provided = request.query.get("secret", "").strip()

    if provided != secret:
        return web.json_response({"error": "Unauthorized"}, status=401)

    return await handler(request)


def _plant(request: web.Request) -> PlantController:
    return request.app["plant_controller"]


def _fish(request: web.Request) -> FishController:
    return request.app["fish_controller"]


def _explore(request: web.Request) -> ExploreController:
    return request.app["explore_controller"]


def _craft(request: web.Request) -> CraftController:
    return request.app["craft_controller"]


def _events(request: web.Request) -> EventBus:
    return request.app["event_bus"]


def _build_full_overview(request: web.Request) -> dict[str, Any]:
    plant = _plant(request)
    fish = _fish(request)
    explore = _explore(request)
    craft = _craft(request)
    return {
        "plant": {
            "config": plant.get_public_config(),
            "state": plant.get_public_state(),
            "logs": list(plant.logs)[:80],
        },
        "fish": {
            "config": fish.get_public_config(),
            "state": fish.get_public_state(),
            "logs": list(fish.logs)[:80],
        },
        "explore": {
            "config": explore.get_public_config(),
            "state": explore.get_public_state(),
            "logs": list(explore.logs)[:80],
        },
        "craft": {
            "config": craft.get_public_config(),
            "state": craft.get_public_state(),
            "logs": list(craft.logs)[:80],
        },
        "settings": plant.get_public_settings(),
    }


async def get_full_overview(request: web.Request) -> web.Response:
    """Return combined Plant + Fish overview and settings from memory."""
    return web.json_response(_build_full_overview(request))


async def get_plant_overview(request: web.Request) -> web.Response:
    """Return crop config, live state, settings, and logs from memory."""
    ctrl = _plant(request)
    return web.json_response(
        {
            "config": ctrl.get_public_config(),
            "state": ctrl.get_public_state(),
            "settings": ctrl.get_public_settings(),
            "logs": list(ctrl.logs)[:80],
        }
    )


async def get_plant_config(request: web.Request) -> web.Response:
    """Return current crop planting configuration from memory."""
    return web.json_response(_plant(request).get_public_config())


async def put_plant_config(request: web.Request) -> web.Response:
    """Update crop planting configuration in Postgres and wake the worker."""
    ctrl = _plant(request)
    try:
        payload: dict[str, Any] = await request.json()
        return web.json_response(await ctrl.update_config(payload))
    except (ValueError, TypeError) as exc:
        return web.json_response({"error": str(exc)}, status=400)


async def get_plant_state(request: web.Request) -> web.Response:
    """Return current plant state & computed remaining_seconds from memory."""
    return web.json_response(_plant(request).get_public_state())


async def post_plant_action(request: web.Request) -> web.Response:
    """Trigger immediate plant worker actions."""
    ctrl = _plant(request)
    session = request.app["http_session"]
    try:
        payload: dict[str, Any] = await request.json()
        action = str(payload.get("action", "")).strip()
        return web.json_response(await ctrl.trigger_action(action, session))
    except (ValueError, TypeError, RuntimeError) as exc:
        return web.json_response({"error": str(exc)}, status=400)


async def get_plant_catalog(request: web.Request) -> web.Response:
    """Return cached DB seed/crop catalog from memory."""
    return web.json_response({"catalog": _plant(request).catalog})


async def get_plant_logs(request: web.Request) -> web.Response:
    """Return recent in-memory plant activity logs."""
    return web.json_response({"logs": list(_plant(request).logs)})


async def get_fish_overview(request: web.Request) -> web.Response:
    """Return fishing config, live state, and logs from memory."""
    ctrl = _fish(request)
    return web.json_response(
        {
            "config": ctrl.get_public_config(),
            "state": ctrl.get_public_state(),
            "logs": list(ctrl.logs)[:80],
        }
    )


async def get_fish_config(request: web.Request) -> web.Response:
    """Return current fishing configuration from memory."""
    return web.json_response(_fish(request).get_public_config())


async def put_fish_config(request: web.Request) -> web.Response:
    """Update fishing configuration in Postgres and wake the worker."""
    ctrl = _fish(request)
    try:
        payload: dict[str, Any] = await request.json()
        return web.json_response(await ctrl.update_config(payload))
    except (ValueError, TypeError) as exc:
        return web.json_response({"error": str(exc)}, status=400)


async def get_fish_state(request: web.Request) -> web.Response:
    """Return live in-memory fishing state."""
    return web.json_response(_fish(request).get_public_state())


async def post_fish_action(request: web.Request) -> web.Response:
    """Trigger immediate fishing worker actions."""
    ctrl = _fish(request)
    session = request.app["http_session"]
    try:
        payload: dict[str, Any] = await request.json()
        action = str(payload.get("action", "")).strip()
        return web.json_response(await ctrl.trigger_action(action, session))
    except (ValueError, TypeError) as exc:
        return web.json_response({"error": str(exc)}, status=400)


async def get_fish_logs(request: web.Request) -> web.Response:
    """Return recent in-memory fishing activity logs."""
    return web.json_response({"logs": list(_fish(request).logs)})


async def get_explore_overview(request: web.Request) -> web.Response:
    """Return exploring config, live state, and logs from memory."""
    ctrl = _explore(request)
    return web.json_response(
        {
            "config": ctrl.get_public_config(),
            "state": ctrl.get_public_state(),
            "logs": list(ctrl.logs)[:80],
        }
    )


async def get_explore_config(request: web.Request) -> web.Response:
    """Return current exploring configuration from memory."""
    return web.json_response(_explore(request).get_public_config())


async def put_explore_config(request: web.Request) -> web.Response:
    """Update exploring configuration in Postgres and wake the worker."""
    ctrl = _explore(request)
    try:
        payload: dict[str, Any] = await request.json()
        return web.json_response(await ctrl.update_config(payload))
    except (ValueError, TypeError) as exc:
        return web.json_response({"error": str(exc)}, status=400)


async def get_explore_state(request: web.Request) -> web.Response:
    """Return live in-memory exploring state."""
    return web.json_response(_explore(request).get_public_state())


async def post_explore_action(request: web.Request) -> web.Response:
    """Trigger immediate exploring worker actions."""
    ctrl = _explore(request)
    session = request.app["http_session"]
    try:
        payload: dict[str, Any] = await request.json()
        action = str(payload.get("action", "")).strip()
        return web.json_response(await ctrl.trigger_action(action, session))
    except (ValueError, TypeError) as exc:
        return web.json_response({"error": str(exc)}, status=400)


async def get_explore_logs(request: web.Request) -> web.Response:
    """Return recent in-memory exploring activity logs."""
    return web.json_response({"logs": list(_explore(request).logs)})


async def get_craft_overview(request: web.Request) -> web.Response:
    """Return crafting config, live state, inventory snapshot, and logs from memory."""
    ctrl = _craft(request)
    return web.json_response(
        {
            "config": ctrl.get_public_config(),
            "state": ctrl.get_public_state(),
            "logs": list(ctrl.logs)[:80],
        }
    )


async def get_craft_config(request: web.Request) -> web.Response:
    """Return current crafting queue configuration from memory."""
    return web.json_response(_craft(request).get_public_config())


async def put_craft_config(request: web.Request) -> web.Response:
    """Update crafting queue configuration in Postgres and wake the worker."""
    ctrl = _craft(request)
    try:
        payload: dict[str, Any] = await request.json()
        return web.json_response(await ctrl.update_config(payload))
    except (ValueError, TypeError) as exc:
        return web.json_response({"error": str(exc)}, status=400)


async def get_craft_state(request: web.Request) -> web.Response:
    """Return live in-memory crafting state and cached inventory."""
    return web.json_response(_craft(request).get_public_state())


async def post_craft_action(request: web.Request) -> web.Response:
    """Trigger immediate crafting or inventory sync actions."""
    ctrl = _craft(request)
    session = request.app["http_session"]
    try:
        payload: dict[str, Any] = await request.json()
        action = str(payload.get("action", "")).strip()
        return web.json_response(await ctrl.trigger_action(action, session, payload))
    except (ValueError, TypeError, RuntimeError) as exc:
        return web.json_response({"error": str(exc)}, status=400)


async def get_craft_logs(request: web.Request) -> web.Response:
    """Return recent in-memory crafting activity logs."""
    return web.json_response({"logs": list(_craft(request).logs)})


async def get_settings(request: web.Request) -> web.Response:
    """Return masked session settings metadata."""
    return web.json_response(_plant(request).get_public_settings())


async def put_settings(request: web.Request) -> web.Response:
    """Update Farm RPG cookie or User-Agent override in Postgres."""
    ctrl = _plant(request)
    try:
        payload: dict[str, Any] = await request.json()
        return web.json_response(await ctrl.update_settings(payload))
    except (ValueError, TypeError) as exc:
        return web.json_response({"error": str(exc)}, status=400)


async def get_auth_check(_request: web.Request) -> web.Response:
    """Verify dashboard secret (if enabled) and return auth status."""
    return web.json_response({"ok": True, "auth_enabled": bool(get_dashboard_secret())})


async def sse_events(request: web.Request) -> web.StreamResponse:
    """Stream live Plant & Fish state/config/log events over SSE (zero DB polling)."""
    bus = _events(request)
    allowed = get_cors_origins()
    origin = request.headers.get("Origin", "")
    allow_origin = "*" if "*" in allowed else (origin if origin in allowed else allowed[0])

    response = web.StreamResponse(
        status=200,
        headers={
            "Content-Type": "text/event-stream",
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
            "Access-Control-Allow-Origin": allow_origin,
        },
    )
    await response.prepare(request)

    init_payload = _build_full_overview(request)
    await response.write(
        f"event: init\ndata: {json.dumps(init_payload, default=str)}\n\n".encode("utf-8")
    )

    queue = bus.subscribe()
    try:
        while True:
            try:
                frame = await asyncio.wait_for(queue.get(), timeout=25)
                await response.write(frame.encode("utf-8"))
            except asyncio.TimeoutError:
                await response.write(b": keepalive\n\n")
    except (asyncio.CancelledError, ConnectionResetError):
        pass
    finally:
        bus.unsubscribe(queue)

    return response


def register_api_routes(app: web.Application) -> None:
    """Mount all dashboard API endpoints on the aiohttp application."""
    app.router.add_get("/api/auth/check", get_auth_check)
    app.router.add_get("/api/overview", get_full_overview)

    app.router.add_get("/api/plant/overview", get_plant_overview)
    app.router.add_get("/api/plant/config", get_plant_config)
    app.router.add_put("/api/plant/config", put_plant_config)
    app.router.add_get("/api/plant/state", get_plant_state)
    app.router.add_post("/api/plant/action", post_plant_action)
    app.router.add_get("/api/plant/logs", get_plant_logs)
    app.router.add_get("/api/plant/catalog", get_plant_catalog)

    app.router.add_get("/api/fish/overview", get_fish_overview)
    app.router.add_get("/api/fish/config", get_fish_config)
    app.router.add_put("/api/fish/config", put_fish_config)
    app.router.add_get("/api/fish/state", get_fish_state)
    app.router.add_post("/api/fish/action", post_fish_action)
    app.router.add_get("/api/fish/logs", get_fish_logs)

    app.router.add_get("/api/explore/overview", get_explore_overview)
    app.router.add_get("/api/explore/config", get_explore_config)
    app.router.add_put("/api/explore/config", put_explore_config)
    app.router.add_get("/api/explore/state", get_explore_state)
    app.router.add_post("/api/explore/action", post_explore_action)
    app.router.add_get("/api/explore/logs", get_explore_logs)

    app.router.add_get("/api/craft/overview", get_craft_overview)
    app.router.add_get("/api/craft/config", get_craft_config)
    app.router.add_put("/api/craft/config", put_craft_config)
    app.router.add_get("/api/craft/state", get_craft_state)
    app.router.add_post("/api/craft/action", post_craft_action)
    app.router.add_get("/api/craft/logs", get_craft_logs)

    app.router.add_get("/api/settings", get_settings)
    app.router.add_put("/api/settings", put_settings)
    app.router.add_get("/api/events", sse_events)
