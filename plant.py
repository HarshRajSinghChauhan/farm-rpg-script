"""Configurable async crop planting & harvesting controller for Farm RPG."""

from __future__ import annotations

import asyncio
from collections import deque
from datetime import datetime, timedelta
import html as html_lib
import re
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

import aiohttp

from config import build_headers, get_env_cookie
from craft import parse_inventory_html
from db import Database
from events import EventBus, format_url_template, utc_now
from maintenance import (
    DEFAULT_MAINTENANCE_ENABLED,
    DEFAULT_MAINTENANCE_END,
    DEFAULT_MAINTENANCE_START,
    DEFAULT_MAINTENANCE_TZ,
    compute_maintenance_status,
    parse_hhmm,
    resolve_timezone,
)

if TYPE_CHECKING:
    from maintenance import MaintenanceManager


DEFAULT_CROP_CATALOG: list[dict[str, Any]] = [
    {"key": "pepper", "name": "Peppers", "seed_id": 12, "buy_item_id": 12, "crop_id": 11, "sell_item_id": 11, "base_wait_seconds": 60, "wait_seconds": 60, "price_silver": 9, "unlock_level": None, "locked": False, "sort_order": 0},
    {"key": "carrot", "name": "Carrot", "seed_id": 20, "buy_item_id": 20, "crop_id": 19, "sell_item_id": 19, "base_wait_seconds": 120, "wait_seconds": 120, "price_silver": 18, "unlock_level": None, "locked": False, "sort_order": 1},
    {"key": "peas", "name": "Peas", "seed_id": 28, "buy_item_id": 28, "crop_id": 27, "sell_item_id": 27, "base_wait_seconds": 180, "wait_seconds": 72, "price_silver": 29, "unlock_level": None, "locked": False, "sort_order": 2},
    {"key": "cucumber", "name": "Cucumber", "seed_id": 30, "buy_item_id": 30, "crop_id": 29, "sell_item_id": 29, "base_wait_seconds": 240, "wait_seconds": 144, "price_silver": 38, "unlock_level": None, "locked": False, "sort_order": 3},
    {"key": "eggplant", "name": "Eggplant", "seed_id": 14, "buy_item_id": 14, "crop_id": 13, "sell_item_id": 13, "base_wait_seconds": 300, "wait_seconds": 180, "price_silver": 47, "unlock_level": None, "locked": False, "sort_order": 4},
    {"key": "radish", "name": "Radish", "seed_id": 32, "buy_item_id": 32, "crop_id": 31, "sell_item_id": 31, "base_wait_seconds": 600, "wait_seconds": 360, "price_silver": 100, "unlock_level": None, "locked": False, "sort_order": 5},
    {"key": "onion", "name": "Onion", "seed_id": 34, "buy_item_id": 34, "crop_id": None, "sell_item_id": None, "base_wait_seconds": 900, "wait_seconds": 900, "price_silver": 159, "unlock_level": None, "locked": False, "sort_order": 6},
    {"key": "hops", "name": "Hops", "seed_id": 47, "buy_item_id": 47, "crop_id": 46, "sell_item_id": 46, "base_wait_seconds": 1200, "wait_seconds": 480, "price_silver": 212, "unlock_level": None, "locked": False, "sort_order": 7},
    {"key": "potato", "name": "Potato", "seed_id": 49, "buy_item_id": 49, "crop_id": None, "sell_item_id": None, "base_wait_seconds": 1500, "wait_seconds": 1500, "price_silver": 267, "unlock_level": None, "locked": False, "sort_order": 8},
    {"key": "tomato", "name": "Tomato", "seed_id": 16, "buy_item_id": 16, "crop_id": 15, "sell_item_id": 15, "base_wait_seconds": 1800, "wait_seconds": 1800, "price_silver": 330, "unlock_level": None, "locked": False, "sort_order": 9},
    {"key": "leek", "name": "Leek", "seed_id": 51, "buy_item_id": 51, "crop_id": 50, "sell_item_id": 50, "base_wait_seconds": 3600, "wait_seconds": 1440, "price_silver": 680, "unlock_level": None, "locked": False, "sort_order": 10},
    {"key": "sugar_cane", "name": "Sugar Cane", "seed_id": 1307, "buy_item_id": 1307, "crop_id": None, "sell_item_id": None, "base_wait_seconds": 5400, "wait_seconds": 5400, "price_silver": 1050, "unlock_level": None, "locked": False, "sort_order": 11},
    {"key": "watermelon", "name": "Watermelon", "seed_id": 60, "buy_item_id": 60, "crop_id": None, "sell_item_id": None, "base_wait_seconds": 7200, "wait_seconds": 7200, "price_silver": 1400, "unlock_level": None, "locked": False, "sort_order": 12},
    {"key": "corn", "name": "Corn", "seed_id": 64, "buy_item_id": 64, "crop_id": 65, "sell_item_id": 65, "base_wait_seconds": 14400, "wait_seconds": 2305, "price_silver": 2960, "unlock_level": None, "locked": False, "sort_order": 13},
    {"key": "cabbage", "name": "Cabbage", "seed_id": 66, "buy_item_id": 66, "crop_id": 67, "sell_item_id": 67, "base_wait_seconds": 28800, "wait_seconds": 28800, "price_silver": 6080, "unlock_level": None, "locked": False, "sort_order": 14},
    {"key": "pine", "name": "Pine Tree", "seed_id": 410, "buy_item_id": 410, "crop_id": 409, "sell_item_id": 409, "base_wait_seconds": 28800, "wait_seconds": 28800, "price_silver": 9000, "unlock_level": None, "locked": False, "sort_order": 15},
    {"key": "pumpkin", "name": "Pumpkin", "seed_id": 68, "buy_item_id": 68, "crop_id": 69, "sell_item_id": 69, "base_wait_seconds": 43200, "wait_seconds": 43200, "price_silver": 9360, "unlock_level": None, "locked": False, "sort_order": 16},
    {"key": "wheat", "name": "Wheat", "seed_id": 70, "buy_item_id": 70, "crop_id": 71, "sell_item_id": 71, "base_wait_seconds": 86400, "wait_seconds": 86400, "price_silver": 19440, "unlock_level": None, "locked": False, "sort_order": 17},
    {"key": "mushroom", "name": "Mushroom", "seed_id": 395, "buy_item_id": 395, "crop_id": 43, "sell_item_id": 43, "base_wait_seconds": 5400, "wait_seconds": 5400, "price_silver": 3000, "unlock_level": 60, "locked": True, "sort_order": 18},
    {"key": "broccoli", "name": "Broccoli", "seed_id": 257, "buy_item_id": 257, "crop_id": None, "sell_item_id": None, "base_wait_seconds": 172800, "wait_seconds": 172800, "price_silver": 42880, "unlock_level": 60, "locked": True, "sort_order": 19},
    {"key": "cotton", "name": "Cotton", "seed_id": 255, "buy_item_id": 255, "crop_id": None, "sell_item_id": None, "base_wait_seconds": 345600, "wait_seconds": 345600, "price_silver": 84000, "unlock_level": 70, "locked": True, "sort_order": 20},
    {"key": "sunflower", "name": "Sunflower", "seed_id": 374, "buy_item_id": 374, "crop_id": None, "sell_item_id": None, "base_wait_seconds": 518400, "wait_seconds": 518400, "price_silver": 126000, "unlock_level": 80, "locked": True, "sort_order": 21},
    {"key": "beet", "name": "Beet", "seed_id": 449, "buy_item_id": 449, "crop_id": None, "sell_item_id": None, "base_wait_seconds": 777600, "wait_seconds": 777600, "price_silver": 189000, "unlock_level": 90, "locked": True, "sort_order": 22},
    {"key": "rice", "name": "Rice", "seed_id": 631, "buy_item_id": 631, "crop_id": None, "sell_item_id": None, "base_wait_seconds": 864000, "wait_seconds": 864000, "price_silver": 200000, "unlock_level": 91, "locked": True, "sort_order": 23},
]

_FARM_ID_RE = re.compile(r'<div[^>]*id=["\']farmid["\'][^>]*>\s*(\d+)\s*</div>', re.IGNORECASE)
_STORE_LI_RE = re.compile(r'<li[^>]*class=["\'][^"\']*close-panel[^"\']*["\'][^>]*>(.*?)</li>', re.DOTALL | re.IGNORECASE)
_STRONG_RE = re.compile(r"<strong>(.*?)</strong>", re.DOTALL | re.IGNORECASE)
_HARVEST_RE = re.compile(r"Harvest every\s+(?:(\d+)\s+)?(minute|minutes|hour|hours)", re.IGNORECASE)
_DATA_ID_RE = re.compile(r'data-id=["\'](\d+)["\']', re.IGNORECASE)
_DATA_PRICE_RE = re.compile(r'data-price=["\'](\d+)["\']', re.IGNORECASE)
_LOCKED_RE = re.compile(r"<button[^>]*disabled[^>]*>\s*Level\s+(\d+)\s*</button>", re.IGNORECASE)


def _crop_key_from_seed_name(seed_name: str) -> str:
    base = re.sub(r"\s+(Seeds|Spores)$", "", seed_name.strip(), flags=re.IGNORECASE)
    key = re.sub(r"[^a-z0-9]+", "_", base.lower()).strip("_")
    return "pepper" if key == "peppers" else key


def _display_name_from_seed_name(seed_name: str) -> str:
    base = re.sub(r"\s+(Seeds|Spores)$", "", seed_name.strip(), flags=re.IGNORECASE)
    return "Peppers" if base.lower() == "pepper" else base


def parse_store_html(page_html: str) -> dict[str, Any]:
    """Parse farm_id and all seed/spore items from Farm RPG store.php HTML."""
    farm_m = _FARM_ID_RE.search(page_html)
    farm_id = farm_m.group(1).strip() if farm_m else None

    seeds: list[dict[str, Any]] = []
    for idx, match in enumerate(_STORE_LI_RE.finditer(page_html)):
        block = match.group(1)
        harvest_m = _HARVEST_RE.search(block)
        if not harvest_m:
            continue
        id_m = _DATA_ID_RE.search(block)
        strong_m = _STRONG_RE.search(block)
        if not id_m or not strong_m:
            continue

        seed_id = int(id_m.group(1))
        raw_title = re.sub(r"<[^>]+>", " ", strong_m.group(1))
        raw_title = re.sub(r"\bNEW\b!?", "", html_lib.unescape(raw_title), flags=re.IGNORECASE)
        seed_name = " ".join(raw_title.split())

        num = int(harvest_m.group(1) or 1)
        unit = harvest_m.group(2).lower()
        base_wait_seconds = num * (3600 if unit.startswith("hour") else 60)

        price_m = _DATA_PRICE_RE.search(block)
        price_silver = int(price_m.group(1)) if price_m else 0

        lock_m = _LOCKED_RE.search(block)
        locked = lock_m is not None
        unlock_level = int(lock_m.group(1)) if lock_m else None

        seeds.append(
            {
                "key": _crop_key_from_seed_name(seed_name),
                "name": _display_name_from_seed_name(seed_name),
                "seed_id": seed_id,
                "buy_item_id": seed_id,
                "base_wait_seconds": base_wait_seconds,
                "price_silver": price_silver,
                "unlock_level": unlock_level,
                "locked": locked,
                "sort_order": idx,
            }
        )

    return {"farm_id": farm_id, "seeds": seeds}


def _utc_now() -> datetime:
    return utc_now()


def build_plant_urls(cfg: dict[str, Any]) -> dict[str, str]:
    """Resolve effective Farm RPG worker URLs from config & optional templates."""
    base_url = str(cfg.get("base_url") or "https://farmrpg.com/worker.php").split("?")[0].strip().rstrip("/")
    sell_qty = int(cfg.get("sell_qty", 364))
    raw_sacrifice_qty = cfg.get("sacrifice_qty")
    sacrifice_qty = int(raw_sacrifice_qty) if raw_sacrifice_qty is not None else sell_qty
    sacrifice_special = int(cfg.get("sacrifice_special", 0))
    raw_sacrifice_item = str(cfg.get("sacrifice_item") or "").strip() or str(cfg.get("crop_name") or "").strip()
    sacrifice_item = quote(raw_sacrifice_item, safe="")
    crop_name = quote(str(cfg.get("crop_name") or "").strip(), safe="")

    params = {
        "base_url": base_url,
        "farm_id": str(cfg.get("farm_id", "")).strip(),
        "buy_item_id": int(cfg.get("buy_item_id", 65)),
        "buy_qty": int(cfg.get("buy_qty", 28)),
        "sell_item_id": int(cfg.get("sell_item_id", 11)),
        "sell_qty": sell_qty,
        "wait_seconds": int(cfg.get("wait_seconds", 2305)),
        "crop_name": crop_name,
        "sacrifice_item": sacrifice_item,
        "sacrifice_qty": sacrifice_qty,
        "sacrifice_special": sacrifice_special,
        "item": sacrifice_item,
        "amt": sacrifice_qty,
        "special": sacrifice_special,
    }

    buy_default = "{base_url}?go=buyitem&id={buy_item_id}&qty={buy_qty}"
    plant_default = "{base_url}?id={farm_id}&go=plantall"
    harvest_default = "{base_url}?id={farm_id}&go=harvestall"
    if cfg.get("sell_mode") == "all_crops":
        sell_default = "{base_url}?go=sellallusercrops"
    else:
        sell_default = "{base_url}?go=sellitem&id={sell_item_id}&qty={sell_qty}"
    sacrifice_default = "{base_url}?go=sacrificeitem&item={sacrifice_item}&amt={sacrifice_qty}&special={sacrifice_special}"

    return {
        "buy_url": format_url_template(str(cfg.get("buy_url_template", "")), buy_default, params),
        "plant_url": format_url_template(str(cfg.get("plant_url_template", "")), plant_default, params),
        "harvest_url": format_url_template(str(cfg.get("harvest_url_template", "")), harvest_default, params),
        "sell_url": format_url_template(str(cfg.get("sell_url_template", "")), sell_default, params),
        "sacrifice_url": format_url_template(str(cfg.get("sacrifice_url_template", "")), sacrifice_default, params),
    }


class PlantController:
    """Manages in-memory crop config/state, SSE broadcasts, and DB persistence."""

    def __init__(
        self,
        db: Database,
        event_bus: EventBus,
        shared_settings: dict[str, Any],
        bootstrap: dict[str, dict[str, Any]],
        worker_enabled_env: bool = True,
        maintenance: MaintenanceManager | None = None,
    ) -> None:
        self.db = db
        self.events = event_bus
        self.settings = shared_settings
        self.maintenance = maintenance
        self.config: dict[str, Any] = dict(bootstrap["plant_config"])
        self.state: dict[str, Any] = dict(bootstrap["plant_state"])
        raw_catalog = bootstrap.get("crop_catalog") or []
        self.catalog: list[dict[str, Any]] = (
            list(raw_catalog) if raw_catalog else [dict(item) for item in DEFAULT_CROP_CATALOG]
        )
        self.worker_enabled_env = worker_enabled_env

        self.logs: deque[dict[str, Any]] = deque(maxlen=200)
        self._wake_event = asyncio.Event()
        self._pending_action: str | None = None
        self._action_lock = asyncio.Lock()

        if not worker_enabled_env:
            self.config["enabled"] = False

    def add_log(self, level: str, action: str, message: str, status: int | None = None) -> None:
        """Append an in-memory log entry (zero DB operations) and notify SSE clients."""
        entry = {
            "id": f"{_utc_now().timestamp():.6f}",
            "timestamp": _utc_now().isoformat(),
            "level": level,
            "action": action,
            "message": message,
            "status": status,
        }
        self.logs.appendleft(entry)
        print(f"[PLANT:{action.upper()}] {message}")
        self.events.broadcast("plant_log", entry)

    def get_public_settings(self) -> dict[str, Any]:
        """Return settings without exposing raw cookie value."""
        db_cookie = str(self.settings.get("farmrpg_cookie") or "").strip()
        env_cookie = get_env_cookie()
        maint_status = (
            self.maintenance.get_status()
            if self.maintenance is not None
            else compute_maintenance_status(self.settings)
        )
        return {
            "has_db_cookie": bool(db_cookie),
            "has_env_cookie": bool(env_cookie),
            "cookie_source": "database" if db_cookie else ("env" if env_cookie else "missing"),
            "user_agent": self.settings.get("user_agent", ""),
            "maintenance_enabled": bool(
                self.settings.get("maintenance_enabled", DEFAULT_MAINTENANCE_ENABLED)
            ),
            "maintenance_start": str(
                self.settings.get("maintenance_start") or DEFAULT_MAINTENANCE_START
            ),
            "maintenance_end": str(
                self.settings.get("maintenance_end") or DEFAULT_MAINTENANCE_END
            ),
            "maintenance_tz": str(
                self.settings.get("maintenance_tz") or DEFAULT_MAINTENANCE_TZ
            ),
            "maintenance_status": maint_status,
            "updated_at": self.settings.get("updated_at"),
        }

    def get_public_config(self) -> dict[str, Any]:
        """Return current crop configuration plus resolved effective URLs and DB catalog."""
        return {
            **self.config,
            "resolved_urls": build_plant_urls(self.config),
            "presets": self.catalog,
        }

    def get_public_state(self) -> dict[str, Any]:
        """Return live state with dynamically computed remaining seconds."""
        now = _utc_now()
        harvest_at: datetime | None = self.state.get("harvest_at")
        planted_at: datetime | None = self.state.get("planted_at")
        last_run_at: datetime | None = self.state.get("last_run_at")
        updated_at: datetime | None = self.state.get("updated_at")

        remaining_seconds: float = 0.0
        if harvest_at is not None:
            remaining_seconds = max(0.0, (harvest_at - now).total_seconds())

        return {
            "phase": self.state.get("phase", "idle"),
            "enabled": bool(self.config.get("enabled", True)),
            "auto_action": self.config.get("auto_action", "sell"),
            "cycle_count": int(self.state.get("cycle_count", 0)),
            "total_cycles": int(self.state.get("total_cycles", 0)),
            "sell_every_cycles": int(self.config.get("sell_every_cycles", 13)),
            "wait_seconds": int(self.config.get("wait_seconds", 2305)),
            "remaining_seconds": round(remaining_seconds, 2),
            "planted_at": planted_at.isoformat() if planted_at else None,
            "harvest_at": harvest_at.isoformat() if harvest_at else None,
            "last_status": self.state.get("last_status"),
            "last_run_at": last_run_at.isoformat() if last_run_at else None,
            "last_error": self.state.get("last_error"),
            "updated_at": updated_at.isoformat() if updated_at else None,
            "server_time": now.isoformat(),
            "db_stats": self.db.stats,
        }

    def _broadcast_state(self) -> None:
        self.events.broadcast("plant_state", self.get_public_state())

    def _broadcast_config(self) -> None:
        self.events.broadcast("plant_config", self.get_public_config())

    async def update_settings(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Update Farm RPG cookie, User-Agent, and maintenance break schedule in DB."""
        cookie = self.settings.get("farmrpg_cookie", "")
        if "farmrpg_cookie" in payload:
            cookie = str(payload["farmrpg_cookie"] or "").strip()
        user_agent = self.settings.get("user_agent", "")
        if "user_agent" in payload:
            user_agent = str(payload["user_agent"] or "").strip()

        maint_enabled = bool(
            payload["maintenance_enabled"]
            if "maintenance_enabled" in payload and payload["maintenance_enabled"] is not None
            else self.settings.get("maintenance_enabled", DEFAULT_MAINTENANCE_ENABLED)
        )
        maint_start = str(
            payload.get("maintenance_start")
            if payload.get("maintenance_start") is not None
            else self.settings.get("maintenance_start", DEFAULT_MAINTENANCE_START)
        ).strip()
        maint_end = str(
            payload.get("maintenance_end")
            if payload.get("maintenance_end") is not None
            else self.settings.get("maintenance_end", DEFAULT_MAINTENANCE_END)
        ).strip()
        maint_tz = str(
            payload.get("maintenance_tz")
            if payload.get("maintenance_tz") is not None
            else self.settings.get("maintenance_tz", DEFAULT_MAINTENANCE_TZ)
        ).strip()

        parse_hhmm(maint_start, "maintenance_start")
        parse_hhmm(maint_end, "maintenance_end")
        resolve_timezone(maint_tz)

        updated_at = await self.db.save_app_settings(
            cookie,
            user_agent,
            maintenance_enabled=maint_enabled,
            maintenance_start=maint_start,
            maintenance_end=maint_end,
            maintenance_tz=maint_tz,
        )
        self.settings["farmrpg_cookie"] = cookie
        self.settings["user_agent"] = user_agent
        self.settings["maintenance_enabled"] = maint_enabled
        self.settings["maintenance_start"] = maint_start
        self.settings["maintenance_end"] = maint_end
        self.settings["maintenance_tz"] = maint_tz
        self.settings["updated_at"] = updated_at

        if self.maintenance is not None:
            maint_status = self.maintenance.refresh_now(notify_workers=True)
            self.events.broadcast("maintenance", maint_status)

        self.add_log("info", "settings", "Updated session & maintenance settings.")
        self.events.broadcast("settings", self.get_public_settings())
        self._broadcast_state()
        return self.get_public_settings()

    async def update_config(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Validate, persist, and immediately apply updated plant configuration."""
        merged = {**self.config}

        str_fields = [
            "crop_key",
            "crop_name",
            "farm_id",
            "auto_action",
            "sell_mode",
            "sacrifice_item",
            "base_url",
            "buy_url_template",
            "plant_url_template",
            "harvest_url_template",
            "sell_url_template",
            "sacrifice_url_template",
        ]
        for key in str_fields:
            if key in payload and payload[key] is not None:
                merged[key] = str(payload[key]).strip()

        int_fields = [
            "buy_item_id",
            "buy_qty",
            "wait_seconds",
            "sell_item_id",
            "sell_qty",
            "sell_every_cycles",
            "sacrifice_qty",
            "sacrifice_special",
        ]
        for key in int_fields:
            if key in payload and payload[key] is not None:
                merged[key] = int(payload[key])

        if "enabled" in payload and payload["enabled"] is not None:
            merged["enabled"] = bool(payload["enabled"])

        if merged.get("auto_action", "sell") not in {"sell", "sacrifice"}:
            raise ValueError("auto_action must be 'sell' or 'sacrifice'.")
        if merged["wait_seconds"] < 1:
            raise ValueError("wait_seconds must be at least 1 second.")
        if merged["buy_qty"] < 1:
            raise ValueError("buy_qty must be at least 1.")
        if merged["sell_qty"] < 1:
            raise ValueError("sell_qty must be at least 1.")
        if merged.get("sacrifice_qty") is not None and int(merged["sacrifice_qty"]) < 1:
            raise ValueError("sacrifice_qty must be at least 1.")
        if int(merged.get("sacrifice_special", 0)) < 0:
            raise ValueError("sacrifice_special must be 0 or greater.")
        if merged["sell_every_cycles"] < 0:
            raise ValueError("sell_every_cycles must be 0 or greater.")
        if merged["sell_mode"] not in {"item", "all_crops"}:
            raise ValueError("sell_mode must be 'item' or 'all_crops'.")
        if not merged["farm_id"]:
            raise ValueError("farm_id cannot be empty.")

        recalc_timer = bool(payload.get("recalculate_timer", False))
        updated_at = await self.db.save_plant_config(merged)
        merged["updated_at"] = updated_at
        self.config = merged

        if recalc_timer and self.state.get("planted_at") is not None:
            self.state["harvest_at"] = self.state["planted_at"] + timedelta(
                seconds=int(self.config["wait_seconds"])
            )
            await self._persist_state()

        self.add_log(
            "info",
            "config",
            f"Saved config: {merged['crop_name']} (buy={merged['buy_item_id']}x{merged['buy_qty']}, "
            f"wait={merged['wait_seconds']}s, {merged.get('auto_action', 'sell')} every {merged['sell_every_cycles']} cycles).",
        )
        self._broadcast_config()
        self._broadcast_state()
        self._wake_event.set()
        return self.get_public_config()

    async def trigger_action(
        self,
        action: str,
        session: aiohttp.ClientSession,
    ) -> dict[str, Any]:
        """Handle immediate user actions from the dashboard."""
        valid = {
            "start",
            "pause",
            "harvest_now",
            "sell_now",
            "sacrifice_now",
            "buy_now",
            "plant_now",
            "reset_timer",
            "recalculate_timer",
            "sync_store",
        }
        if action not in valid:
            raise ValueError(f"Unsupported action '{action}'.")

        if action == "start":
            self.config["enabled"] = True
            await self.db.save_plant_config(self.config)
            self.add_log("info", "control", "Worker resumed by user.")
            self._broadcast_config()
            self._broadcast_state()
            self._wake_event.set()
            return self.get_public_state()

        if action == "pause":
            self.config["enabled"] = False
            await self.db.save_plant_config(self.config)
            self.state["phase"] = "paused"
            await self._persist_state()
            self.add_log("info", "control", "Worker paused by user.")
            self._broadcast_config()
            self._broadcast_state()
            self._wake_event.set()
            return self.get_public_state()

        if action == "reset_timer":
            self.state["planted_at"] = None
            self.state["harvest_at"] = None
            self.state["cycle_count"] = 0
            self.state["last_error"] = None
            self.state["phase"] = "idle" if self.config["enabled"] else "paused"
            await self._persist_state()
            self.add_log("info", "timer", "Grow timer and cycle count reset.")
            self._broadcast_state()
            self._wake_event.set()
            return self.get_public_state()

        if action == "recalculate_timer":
            planted_at = self.state.get("planted_at")
            if planted_at is None:
                raise ValueError("No active planted_at timestamp to recalculate from.")
            self.state["harvest_at"] = planted_at + timedelta(seconds=int(self.config["wait_seconds"]))
            await self._persist_state()
            self.add_log(
                "info",
                "timer",
                f"Recalculated harvest_at using wait={self.config['wait_seconds']}s.",
            )
            self._broadcast_state()
            self._wake_event.set()
            return self.get_public_state()

        if action == "sync_store":
            await self.sync_store_catalog(session)
            return self.get_public_state()

        if action == "harvest_now":
            if self.config["enabled"]:
                self._pending_action = "harvest_now"
                self.add_log("info", "harvest", "Immediate harvest requested.")
                self._wake_event.set()
            else:
                await self._harvest_and_maybe_sell(session)
                self.state["phase"] = "paused"
                await self._persist_state()
                self._broadcast_state()
            return self.get_public_state()

        if action in {"sell_now", "sacrifice_now"}:
            step = "sell" if action == "sell_now" else "sacrifice"
            async with self._action_lock:
                await self._execute_single_step(session, step)
                self.state["cycle_count"] = 0
                await self._persist_state()
                self._broadcast_state()
            return self.get_public_state()

        if action in {"buy_now", "plant_now"}:
            step = "buy" if action == "buy_now" else "plant"
            async with self._action_lock:
                await self._execute_single_step(session, step)
                if step == "plant":
                    now = _utc_now()
                    self.state["planted_at"] = now
                    self.state["harvest_at"] = now + timedelta(seconds=int(self.config["wait_seconds"]))
                    self.state["phase"] = "growing" if self.config["enabled"] else "paused"
                    await self._persist_state()
                self._broadcast_state()
            return self.get_public_state()

        return self.get_public_state()

    async def sync_store_catalog(self, session: aiohttp.ClientSession) -> list[dict[str, Any]]:
        """Fetch store.php (and inventory.php for missing crop IDs) and persist catalog in DB."""
        headers = self._current_headers()
        async with session.get("https://farmrpg.com/store.php", headers=headers) as resp:
            status = resp.status
            store_html = await resp.text()
        if status < 200 or status >= 300:
            raise RuntimeError(f"store.php returned HTTP {status}")

        parsed = parse_store_html(store_html)
        if not parsed["seeds"]:
            raise RuntimeError(
                "Parsed 0 seeds from store.php (check if Farm RPG session cookie expired)."
            )

        inv_by_name: dict[str, int] = {}
        try:
            async with session.get("https://farmrpg.com/inventory.php", headers=headers) as inv_resp:
                if 200 <= inv_resp.status < 300:
                    inv_parsed = parse_inventory_html(await inv_resp.text())
                    for item in inv_parsed["items"]:
                        inv_by_name[item["name"].strip().lower()] = int(item["item_id"])
        except Exception:
            pass

        existing_by_key = {item["key"]: item for item in self.catalog}
        existing_by_seed = {int(item["seed_id"]): item for item in self.catalog}
        merged: list[dict[str, Any]] = []

        for seed in parsed["seeds"]:
            prev = existing_by_key.get(seed["key"]) or existing_by_seed.get(seed["seed_id"]) or {}
            crop_name = prev.get("name") or seed["name"]
            crop_id = prev.get("crop_id")
            if crop_id is None:
                crop_id = (
                    inv_by_name.get(crop_name.lower())
                    or inv_by_name.get(seed["name"].lower())
                )
            wait_seconds = int(prev.get("wait_seconds") or seed["base_wait_seconds"])
            merged.append(
                {
                    "key": prev.get("key") or seed["key"],
                    "name": crop_name,
                    "seed_id": seed["seed_id"],
                    "buy_item_id": seed["seed_id"],
                    "crop_id": crop_id,
                    "sell_item_id": crop_id,
                    "base_wait_seconds": seed["base_wait_seconds"],
                    "wait_seconds": wait_seconds,
                    "price_silver": seed["price_silver"],
                    "unlock_level": seed["unlock_level"],
                    "locked": seed["locked"],
                    "sort_order": seed["sort_order"],
                }
            )

        await self.db.save_crop_catalog(merged)
        self.catalog = merged

        if parsed["farm_id"] and not str(self.config.get("farm_id") or "").strip():
            self.config["farm_id"] = parsed["farm_id"]
            await self.db.save_plant_config(self.config)

        self.add_log(
            "info",
            "catalog",
            f"Synced {len(merged)} seeds from store.php (farm_id={parsed['farm_id'] or self.config['farm_id']}).",
            status=status,
        )
        self._broadcast_config()
        self._broadcast_state()
        return merged

    async def _persist_state(self) -> None:
        self.state["updated_at"] = _utc_now()
        try:
            await self.db.save_plant_state(self.state)
        except Exception as exc:
            self.db.stats["last_error"] = str(exc)
            print(f"[DB ERROR] Failed to persist plant_state: {exc}")

    def _current_headers(self) -> dict[str, str]:
        return build_headers(
            cookie_override=self.settings.get("farmrpg_cookie"),
            user_agent_override=self.settings.get("user_agent"),
        )

    async def _get(
        self,
        session: aiohttp.ClientSession,
        url: str,
        action_name: str,
    ) -> int:
        headers = self._current_headers()
        async with session.get(url, headers=headers) as response:
            body = await response.text()
            status = response.status
        snippet = " ".join(body.split())[:140]
        level = "info" if 200 <= status < 300 else "warn"
        msg = f"HTTP {status} -> {url}"
        if snippet:
            msg = f"{msg} | {snippet}"
        self.add_log(level, action_name, msg, status=status)
        return status

    async def _execute_single_step(self, session: aiohttp.ClientSession, step: str) -> int:
        urls = build_plant_urls(self.config)
        url_key = f"{step}_url"
        status = await self._get(session, urls[url_key], step)
        self.state["last_status"] = status
        self.state["last_run_at"] = _utc_now()
        self.state["last_error"] = None
        return status

    async def _sleep_until_harvest_or_wake(self) -> str:
        """Sleep until self.state['harvest_at'] without polling the DB; wake on events."""
        while True:
            self._wake_event.clear()
            if self._pending_action is not None:
                action = self._pending_action
                self._pending_action = None
                return action
            if not self.config.get("enabled", True):
                return "paused"
            if self.maintenance is not None and self.maintenance.is_paused:
                return "maintenance"

            harvest_at: datetime | None = self.state.get("harvest_at")
            if harvest_at is None:
                return "reset"

            remaining = (harvest_at - _utc_now()).total_seconds()
            if remaining <= 0:
                return "harvest_due"

            try:
                await asyncio.wait_for(self._wake_event.wait(), timeout=remaining)
            except asyncio.TimeoutError:
                return "harvest_due"

    async def _harvest_and_maybe_sell(self, session: aiohttp.ClientSession) -> None:
        async with self._action_lock:
            self.state["phase"] = "harvesting"
            self._broadcast_state()
            await self._execute_single_step(session, "harvest")

            self.state["total_cycles"] = int(self.state.get("total_cycles", 0)) + 1
            self.state["planted_at"] = None
            self.state["harvest_at"] = None

            sell_every = int(self.config.get("sell_every_cycles", 13))
            cycle_count = int(self.state.get("cycle_count", 0))
            if sell_every > 0 and cycle_count >= sell_every:
                auto_action = self.config.get("auto_action", "sell")
                if auto_action == "sacrifice":
                    self.state["phase"] = "sacrificing"
                    step = "sacrifice"
                else:
                    self.state["phase"] = "selling"
                    step = "sell"
                self._broadcast_state()
                await self._execute_single_step(session, step)
                self.state["cycle_count"] = 0

    async def run_loop(self, session: aiohttp.ClientSession) -> None:
        """Main crop loop: recovers existing timer on startup, zero DB polling."""
        startup_harvest_at: datetime | None = self.state.get("harvest_at")
        if startup_harvest_at is not None:
            rem = (startup_harvest_at - _utc_now()).total_seconds()
            if rem > 0:
                self.add_log(
                    "info",
                    "recovery",
                    f"Restored grow timer from DB: {int(rem)}s left until harvest.",
                )
            else:
                self.add_log(
                    "info",
                    "recovery",
                    f"Crop matured {int(abs(rem))}s ago during downtime; harvesting immediately.",
                )

        while True:
            try:
                if not self.config.get("enabled", True):
                    if self.state.get("phase") != "paused":
                        self.state["phase"] = "paused"
                        await self._persist_state()
                        self._broadcast_state()
                    self._wake_event.clear()
                    await self._wake_event.wait()
                    continue

                if self.maintenance is not None and self.maintenance.is_paused:
                    if self.state.get("phase") != "maintenance":
                        self.state["phase"] = "maintenance"
                        await self._persist_state()
                        self._broadcast_state()
                    await self.maintenance.wait_if_paused()
                    continue

                # If a grow timer is already active (recovered from DB), resume waiting for it.
                harvest_at: datetime | None = self.state.get("harvest_at")
                if harvest_at is not None:
                    self.state["phase"] = "growing"
                    self._broadcast_state()
                    outcome = await self._sleep_until_harvest_or_wake()
                    if outcome in {"paused", "reset", "maintenance"}:
                        continue
                    if outcome in {"harvest_due", "harvest_now"}:
                        await self._harvest_and_maybe_sell(session)
                        # If user paused during/right after, persist cleared harvest_at
                        if not self.config.get("enabled", True):
                            self.state["phase"] = "paused"
                            await self._persist_state()
                            self._broadcast_state()
                        continue

                if self.maintenance is not None and self.maintenance.is_paused:
                    continue

                # Fresh cycle: Buy -> Plant -> Persist 1 row -> Wait -> Harvest (-> Sell)
                async with self._action_lock:
                    self.state["phase"] = "buying"
                    self._broadcast_state()
                    await self._execute_single_step(session, "buy")

                    self.state["phase"] = "planting"
                    self._broadcast_state()
                    await self._execute_single_step(session, "plant")

                    now = _utc_now()
                    wait_seconds = int(self.config.get("wait_seconds", 2305))
                    harvest_at = now + timedelta(seconds=wait_seconds)
                    self.state["cycle_count"] = int(self.state.get("cycle_count", 0)) + 1
                    self.state["planted_at"] = now
                    self.state["harvest_at"] = harvest_at
                    self.state["phase"] = "growing"
                    self.state["last_error"] = None
                    # Single DB write per crop cycle
                    await self._persist_state()
                    self._broadcast_state()

                self.add_log(
                    "info",
                    "growing",
                    f"Planted {self.config['crop_name']} (cycle {self.state['cycle_count']}/"
                    f"{self.config['sell_every_cycles']}). Waiting {wait_seconds}s.",
                )

                outcome = await self._sleep_until_harvest_or_wake()
                if outcome in {"paused", "reset", "maintenance"}:
                    continue
                if outcome in {"harvest_due", "harvest_now"}:
                    await self._harvest_and_maybe_sell(session)
                    if not self.config.get("enabled", True):
                        self.state["phase"] = "paused"
                        await self._persist_state()
                        self._broadcast_state()

            except asyncio.CancelledError:
                await self._persist_state()
                raise
            except Exception as exc:
                self.state["phase"] = "error"
                self.state["last_error"] = str(exc)
                self.add_log("error", "error", str(exc))
                await self._persist_state()
                self._broadcast_state()
                self._wake_event.clear()
                try:
                    await asyncio.wait_for(self._wake_event.wait(), timeout=15)
                except asyncio.TimeoutError:
                    pass
