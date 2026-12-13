"""Render Web Service entrypoint: /healthz, dashboard API, and all 4 worker loops."""

import asyncio
from copy import deepcopy
from datetime import datetime, timezone
import os
import time
from typing import Any

import aiohttp
from aiohttp import web

from api import auth_middleware, cors_middleware, register_api_routes
from config import env_flag, get_database_url
from craft import CraftController, DEFAULT_CRAFT_QUEUE
from db import Database
from events import EventBus
from explore import ExploreController
from fish import FishController
from maintenance import MaintenanceManager
from plant import DEFAULT_CROP_CATALOG, PlantController


def _init_state() -> dict[str, Any]:
    return {
        "started_at": datetime.now(timezone.utc).isoformat(),
        "started_monotonic": time.monotonic(),
        "fish": {"enabled": env_flag("ENABLE_FISH", True)},
        "plant": {"enabled": env_flag("ENABLE_PLANT", True)},
        "explore": {"enabled": env_flag("ENABLE_EXPLORE", True)},
        "craft": {"enabled": env_flag("ENABLE_CRAFT", True)},
    }


async def healthz(request: web.Request) -> web.Response:
    """Return service health, DB op counts, and worker status for Render & cron pings."""
    state: dict[str, Any] = request.app["state"]
    plant_ctrl: PlantController | None = request.app.get("plant_controller")
    fish_ctrl: FishController | None = request.app.get("fish_controller")
    explore_ctrl: ExploreController | None = request.app.get("explore_controller")
    craft_ctrl: CraftController | None = request.app.get("craft_controller")
    db: Database | None = request.app.get("db")
    uptime = round(time.monotonic() - state["started_monotonic"], 2)

    payload: dict[str, Any] = {
        "status": "ok",
        "started_at": state["started_at"],
        "uptime_seconds": uptime,
        "fish": fish_ctrl.get_public_state() if fish_ctrl else state["fish"],
        "plant": plant_ctrl.get_public_state() if plant_ctrl else state["plant"],
        "explore": explore_ctrl.get_public_state() if explore_ctrl else state["explore"],
        "craft": craft_ctrl.get_public_state() if craft_ctrl else state["craft"],
        "db": db.stats if db else {"connected": False},
    }
    return web.json_response(payload, status=200)


async def start_workers(app: web.Application) -> None:
    """Connect Postgres once, load cached state, and launch background loops."""
    state = app["state"]

    db = Database(get_database_url())
    await db.connect()
    bootstrap = await db.load_bootstrap()
    if not bootstrap.get("crop_catalog"):
        await db.save_crop_catalog(DEFAULT_CROP_CATALOG)
        bootstrap["crop_catalog"] = [dict(item) for item in DEFAULT_CROP_CATALOG]
    if not bootstrap["craft_config"].get("recipes"):
        bootstrap["craft_config"]["recipes"] = deepcopy(DEFAULT_CRAFT_QUEUE)
        bootstrap["craft_config"]["enabled"] = True
        bootstrap["craft_config"]["interval_seconds"] = 60
        bootstrap["craft_config"]["hold_explore_during_craft"] = True
        bootstrap["craft_config"]["sync_on_hour"] = True
        await db.save_craft_config(bootstrap["craft_config"])
    app["db"] = db

    event_bus = EventBus()
    app["event_bus"] = event_bus

    shared_settings = dict(bootstrap["settings"])
    app["shared_settings"] = shared_settings

    maintenance = MaintenanceManager(shared_settings=shared_settings, event_bus=event_bus)
    app["maintenance_manager"] = maintenance

    plant_ctrl = PlantController(
        db=db,
        event_bus=event_bus,
        shared_settings=shared_settings,
        bootstrap=bootstrap,
        worker_enabled_env=state["plant"]["enabled"],
        maintenance=maintenance,
    )
    fish_ctrl = FishController(
        db=db,
        event_bus=event_bus,
        shared_settings=shared_settings,
        bootstrap=bootstrap,
        worker_enabled_env=state["fish"]["enabled"],
        maintenance=maintenance,
    )
    explore_ctrl = ExploreController(
        db=db,
        event_bus=event_bus,
        shared_settings=shared_settings,
        bootstrap=bootstrap,
        worker_enabled_env=state["explore"]["enabled"],
        maintenance=maintenance,
    )
    craft_ctrl = CraftController(
        db=db,
        event_bus=event_bus,
        shared_settings=shared_settings,
        bootstrap=bootstrap,
        worker_enabled_env=state["craft"]["enabled"],
        explore_ctrl=explore_ctrl,
        maintenance=maintenance,
    )
    maintenance.register_controllers(plant_ctrl, fish_ctrl, explore_ctrl, craft_ctrl)
    app["plant_controller"] = plant_ctrl
    app["fish_controller"] = fish_ctrl
    app["explore_controller"] = explore_ctrl
    app["craft_controller"] = craft_ctrl

    timeout = aiohttp.ClientTimeout(total=15)
    session = aiohttp.ClientSession(timeout=timeout)
    app["http_session"] = session

    tasks = [
        asyncio.create_task(maintenance.run_loop(), name="maintenance-worker"),
        asyncio.create_task(plant_ctrl.run_loop(session), name="plant-worker"),
        asyncio.create_task(fish_ctrl.run_loop(session), name="fish-worker"),
        asyncio.create_task(explore_ctrl.run_loop(session), name="explore-worker"),
        asyncio.create_task(craft_ctrl.run_loop(session), name="craft-worker"),
    ]
    app["worker_tasks"] = tasks
    print(f"[STARTUP] Connected DB and started {len(tasks)} worker task(s).")


async def stop_workers(app: web.Application) -> None:
    """Persist state cleanly, cancel background tasks, and close HTTP & DB pools."""
    tasks: list[asyncio.Task[None]] = app.get("worker_tasks", [])
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)

    session: aiohttp.ClientSession | None = app.get("http_session")
    if session is not None and not session.closed:
        await session.close()

    db: Database | None = app.get("db")
    if db is not None:
        await db.close()


def create_app() -> web.Application:
    """Build and configure the aiohttp web application."""
    app = web.Application(middlewares=[cors_middleware, auth_middleware])
    app["state"] = _init_state()

    app.router.add_get("/", healthz)
    app.router.add_get("/healthz", healthz)
    app.router.add_get("/healtz", healthz)
    app.router.add_get("/health", healthz)
    register_api_routes(app)

    app.on_startup.append(start_workers)
    app.on_cleanup.append(stop_workers)
    return app


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "10000"))
    web.run_app(create_app(), host="0.0.0.0", port=port)
