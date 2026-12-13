"""Configurable multi-location async exploring & optional crafting controller."""

from __future__ import annotations

import asyncio
from collections import deque
import random
from typing import TYPE_CHECKING, Any

import aiohttp

from config import build_headers
from db import Database
from events import EventBus, format_url_template, utc_now

if TYPE_CHECKING:
    from maintenance import MaintenanceManager


EXPLORE_LOCATIONS: list[dict[str, Any]] = [
    {"key": "small_cave", "name": "Small Cave", "location_id": 1},
    {"key": "small_spring", "name": "Small Spring", "location_id": 2},
    {"key": "highland_hills", "name": "Highland Hills", "location_id": 3},
    {"key": "cane_pole_ridge", "name": "Cane Pole Ridge", "location_id": 4},
    {"key": "misty_forest", "name": "Misty Forest", "location_id": 5},
    {"key": "black_rock_canyon", "name": "Black Rock Canyon", "location_id": 6},
    {"key": "forest", "name": "Forest", "location_id": 7},
    {"key": "mount_banon", "name": "Mount Banon", "location_id": 8},
    {"key": "ember_lagoon", "name": "Ember Lagoon", "location_id": 9},
]


def _default_slot_from_cfg(cfg: dict[str, Any]) -> dict[str, Any]:
    return {
        "location_key": str(cfg.get("location_key", "small_spring")),
        "location_name": str(cfg.get("location_name", "Small Spring")),
        "location_id": int(cfg.get("location_id", 2)),
        "count": max(1, int(cfg.get("explores_per_cycle", 1))),
        "explore_url_template": "",
    }


def normalize_explore_plan(raw_plan: Any, fallback_cfg: dict[str, Any]) -> list[dict[str, Any]]:
    """Validate and normalize explore_plan slots; falls back to 1 slot if empty."""
    if not isinstance(raw_plan, list) or len(raw_plan) == 0:
        return [_default_slot_from_cfg(fallback_cfg)]

    slots: list[dict[str, Any]] = []
    for item in raw_plan:
        if not isinstance(item, dict):
            raise ValueError("Each explore_plan slot must be an object.")
        count = int(item.get("count", 1))
        if count < 1:
            raise ValueError("Each location slot must have count >= 1.")
        slots.append(
            {
                "location_key": str(item.get("location_key") or "custom").strip(),
                "location_name": str(
                    item.get("location_name") or f"Zone #{item.get('location_id', 1)}"
                ).strip(),
                "location_id": int(item.get("location_id", 2)),
                "count": count,
                "explore_url_template": str(item.get("explore_url_template") or "").strip(),
            }
        )

    total = sum(slot["count"] for slot in slots)
    if not (1 <= total <= 25):
        raise ValueError("Total explores per batch must be between 1 and 25.")
    return slots


def build_slot_explore_url(
    cfg: dict[str, Any],
    slot: dict[str, Any],
    total_slots: int = 1,
) -> str:
    """Resolve the explore URL for a single location slot."""
    base_url = (
        str(cfg.get("base_url") or "https://farmrpg.com/worker.php")
        .split("?")[0]
        .strip()
        .rstrip("/")
    )
    params = {
        "base_url": base_url,
        "location_id": int(slot.get("location_id", 2)),
        "craft_item_id": int(cfg.get("craft_item_id", 112)),
        "craft_qty": int(cfg.get("craft_qty", 1)),
    }
    explore_default = "{base_url}?go=explore&id={location_id}"
    slot_tpl = str(slot.get("explore_url_template") or "").strip()
    global_tpl = str(cfg.get("explore_url_template") or "").strip()
    if slot_tpl:
        template = slot_tpl
    elif global_tpl and (total_slots == 1 or "{location_id}" in global_tpl):
        template = global_tpl
    else:
        template = ""
    return format_url_template(template, explore_default, params)


def build_explore_urls(cfg: dict[str, Any]) -> dict[str, Any]:
    """Resolve effective Farm RPG exploring slot URLs and optional craft URL."""
    base_url = (
        str(cfg.get("base_url") or "https://farmrpg.com/worker.php")
        .split("?")[0]
        .strip()
        .rstrip("/")
    )
    slots = normalize_explore_plan(cfg.get("explore_plan"), cfg)
    explore_slots = [
        {
            "location_name": slot["location_name"],
            "count": slot["count"],
            "url": build_slot_explore_url(cfg, slot, total_slots=len(slots)),
        }
        for slot in slots
    ]
    params = {
        "base_url": base_url,
        "location_id": int(slots[0]["location_id"]),
        "craft_item_id": int(cfg.get("craft_item_id", 112)),
        "craft_qty": int(cfg.get("craft_qty", 1)),
    }
    craft_default = "{base_url}?go=craftitem&id={craft_item_id}&qty={craft_qty}"
    return {
        "explore_url": explore_slots[0]["url"],
        "explore_slots": explore_slots,
        "craft_url": format_url_template(str(cfg.get("craft_url_template", "")), craft_default, params),
    }


def _estimate_explores_per_sec(cfg: dict[str, Any]) -> float:
    explores = max(1, int(cfg.get("explores_per_cycle", 1)))
    avg_delay_ms = (int(cfg.get("delay_min_ms", 600)) + int(cfg.get("delay_max_ms", 600))) / 2.0
    if avg_delay_ms <= 0:
        return float(explores)
    return round(explores / (avg_delay_ms / 1000.0), 2)


class ExploreController:
    """Manages configurable exploring worker with zero hot-loop DB writes."""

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
        self.config: dict[str, Any] = dict(bootstrap["explore_config"])
        self.config["explore_plan"] = normalize_explore_plan(
            self.config.get("explore_plan"), self.config
        )
        self.config["explores_per_cycle"] = sum(s["count"] for s in self.config["explore_plan"])

        self.state: dict[str, Any] = dict(bootstrap["explore_state"])
        self.logs: deque[dict[str, Any]] = deque(maxlen=150)

        self._wake_event = asyncio.Event()
        self._allow_event = asyncio.Event()
        self._allow_event.set()
        self._hold_count = 0
        self._action_lock = asyncio.Lock()

        if not worker_enabled_env:
            self.config["enabled"] = False

    @property
    def is_held(self) -> bool:
        return self._hold_count > 0

    async def acquire_hold(self) -> bool:
        """Pause exploration cleanly for crafting/selling; returns True if exploration was active."""
        was_enabled = bool(self.config.get("enabled", False))
        self._hold_count += 1
        self._allow_event.clear()
        self._wake_event.set()
        async with self._action_lock:
            pass
        if was_enabled:
            self.state["phase"] = "held"
            self._broadcast_state()
        return was_enabled

    def release_hold(self) -> None:
        """Resume exploration after crafting/selling completes."""
        self._hold_count = max(0, self._hold_count - 1)
        if self._hold_count == 0:
            self._allow_event.set()
            if self.maintenance is not None and self.maintenance.is_paused and self.config.get("enabled", False):
                self.state["phase"] = "maintenance"
            elif self.config.get("enabled", False):
                self.state["phase"] = "exploring"
            elif self.state.get("phase") == "held":
                self.state["phase"] = "paused"
            self._broadcast_state()

    def add_log(self, level: str, action: str, message: str, status: int | None = None) -> None:
        """Append an in-memory log entry (0 DB ops) and broadcast via SSE."""
        entry = {
            "id": f"{utc_now().timestamp():.6f}",
            "timestamp": utc_now().isoformat(),
            "level": level,
            "action": action,
            "message": message,
            "status": status,
        }
        self.logs.appendleft(entry)
        print(f"[EXPLORE:{action.upper()}] {message}")
        self.events.broadcast("explore_log", entry)

    def get_public_config(self) -> dict[str, Any]:
        """Return current exploring configuration, explore_plan, URLs, and presets."""
        return {
            **self.config,
            "estimated_explores_per_sec": _estimate_explores_per_sec(self.config),
            "resolved_urls": build_explore_urls(self.config),
            "locations": EXPLORE_LOCATIONS,
        }

    def get_public_state(self) -> dict[str, Any]:
        """Return live in-memory exploring stats."""
        last_run_at = self.state.get("last_run_at")
        updated_at = self.state.get("updated_at")
        slots = normalize_explore_plan(self.config.get("explore_plan"), self.config)
        return {
            "phase": self.state.get("phase", "paused"),
            "enabled": bool(self.config.get("enabled", False)),
            "cycle_count": int(self.state.get("cycle_count", 0)),
            "total_cycles": int(self.state.get("total_cycles", 0)),
            "total_explores": int(self.state.get("total_explores", 0)),
            "explores_per_cycle": sum(s["count"] for s in slots),
            "active_slots": [
                {"name": s["location_name"], "count": s["count"]} for s in slots
            ],
            "craft_every_cycles": int(self.config.get("craft_every_cycles", 1)),
            "estimated_explores_per_sec": _estimate_explores_per_sec(self.config),
            "last_status": self.state.get("last_status"),
            "last_run_at": last_run_at.isoformat() if last_run_at else None,
            "last_error": self.state.get("last_error"),
            "updated_at": updated_at.isoformat() if updated_at else None,
            "db_stats": self.db.stats,
        }

    def _broadcast_state(self) -> None:
        self.events.broadcast("explore_state", self.get_public_state())

    def _broadcast_config(self) -> None:
        self.events.broadcast("explore_config", self.get_public_config())

    async def _persist_state(self) -> None:
        """Persist counters only on pause, reset, or shutdown."""
        self.state["updated_at"] = utc_now()
        try:
            await self.db.save_explore_state(self.state)
        except Exception as exc:
            self.db.stats["last_error"] = str(exc)
            print(f"[DB ERROR] Failed to persist explore_state: {exc}")

    async def update_config(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Validate, save to Postgres, and apply exploring config immediately."""
        merged = {**self.config}

        for key in (
            "location_key",
            "location_name",
            "base_url",
            "explore_url_template",
            "craft_url_template",
        ):
            if key in payload and payload[key] is not None:
                merged[key] = str(payload[key]).strip()

        for key in (
            "location_id",
            "explores_per_cycle",
            "delay_min_ms",
            "delay_max_ms",
            "craft_item_id",
            "craft_qty",
            "craft_every_cycles",
        ):
            if key in payload and payload[key] is not None:
                merged[key] = int(payload[key])

        for key in ("enabled", "auto_craft"):
            if key in payload and payload[key] is not None:
                merged[key] = bool(payload[key])

        if "explore_plan" in payload and payload["explore_plan"] is not None:
            slots = normalize_explore_plan(payload["explore_plan"], merged)
            merged["explore_plan"] = slots
            merged["explores_per_cycle"] = sum(s["count"] for s in slots)
            merged["location_key"] = slots[0]["location_key"]
            merged["location_name"] = slots[0]["location_name"]
            merged["location_id"] = slots[0]["location_id"]
        else:
            merged["explore_plan"] = [_default_slot_from_cfg(merged)]

        if not (1 <= merged["explores_per_cycle"] <= 25):
            raise ValueError("explores_per_cycle must be between 1 and 25.")
        if merged["delay_min_ms"] < 50:
            raise ValueError("delay_min_ms must be at least 50 ms.")
        if merged["delay_max_ms"] < merged["delay_min_ms"]:
            raise ValueError("delay_max_ms must be >= delay_min_ms.")
        if merged["craft_qty"] < 1:
            raise ValueError("craft_qty must be at least 1.")
        if merged["craft_every_cycles"] < 1:
            raise ValueError("craft_every_cycles must be at least 1.")

        updated_at = await self.db.save_explore_config(merged)
        merged["updated_at"] = updated_at
        self.config = merged

        summary = ", ".join(f"{s['count']}x {s['location_name']}" for s in merged["explore_plan"])
        self.add_log(
            "info",
            "config",
            f"Saved explore plan: [{summary}] ({merged['delay_min_ms']}-{merged['delay_max_ms']}ms, "
            f"~{_estimate_explores_per_sec(merged)}/s).",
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
        """Handle immediate exploring dashboard actions."""
        valid = {"start", "pause", "explore_now", "craft_now", "reset_stats"}
        if action not in valid:
            raise ValueError(f"Unsupported exploring action '{action}'.")

        if action == "start":
            self.config["enabled"] = True
            await self.db.save_explore_config(self.config)
            self.state["last_error"] = None
            self.add_log("info", "control", "Exploring worker started by user.")
            self._broadcast_config()
            self._broadcast_state()
            self._wake_event.set()
            return self.get_public_state()

        if action == "pause":
            self.config["enabled"] = False
            await self.db.save_explore_config(self.config)
            self.state["phase"] = "paused"
            await self._persist_state()
            self.add_log("info", "control", "Exploring worker paused by user.")
            self._broadcast_config()
            self._broadcast_state()
            self._wake_event.set()
            return self.get_public_state()

        if action == "reset_stats":
            self.state["cycle_count"] = 0
            self.state["total_cycles"] = 0
            self.state["total_explores"] = 0
            self.state["last_error"] = None
            await self._persist_state()
            self.add_log("info", "control", "Exploring counters reset.")
            self._broadcast_state()
            return self.get_public_state()

        if action == "explore_now":
            async with self._action_lock:
                await self._run_explore_batch(session)
                self._broadcast_state()
            return self.get_public_state()

        if action == "craft_now":
            async with self._action_lock:
                await self._run_craft(session)
                self._broadcast_state()
            return self.get_public_state()

        return self.get_public_state()

    def _current_headers(self) -> dict[str, str]:
        headers = build_headers(
            cookie_override=self.settings.get("farmrpg_cookie"),
            user_agent_override=self.settings.get("user_agent"),
        )
        headers["x-requested-with"] = "XMLHttpRequest"
        return headers

    async def _get(
        self,
        session: aiohttp.ClientSession,
        url: str,
    ) -> tuple[int, str]:
        async with session.get(url, headers=self._current_headers()) as resp:
            return resp.status, await resp.text()

    async def _run_explore_batch(self, session: aiohttp.ClientSession) -> None:
        slots = normalize_explore_plan(self.config.get("explore_plan"), self.config)
        requests_plan: list[tuple[int, str, str]] = []
        for idx, slot in enumerate(slots):
            url = build_slot_explore_url(self.config, slot, total_slots=len(slots))
            for _ in range(slot["count"]):
                requests_plan.append((idx, slot["location_name"], url))

        results = await asyncio.gather(
            *(self._get(session, url) for _, _, url in requests_plan),
            return_exceptions=True,
        )

        slot_ok: list[int] = [0] * len(slots)
        slot_total: list[int] = [s["count"] for s in slots]
        total_ok = 0
        last_status: int | None = None
        last_snippet = ""
        errors: list[str] = []

        for (slot_idx, _, _), res in zip(requests_plan, results):
            if isinstance(res, Exception):
                errors.append(str(res))
            else:
                status, body = res
                last_status = status
                snippet = " ".join(body.split())[:100]
                if snippet:
                    last_snippet = snippet
                if 200 <= status < 300:
                    slot_ok[slot_idx] += 1
                    total_ok += 1
                else:
                    errors.append(f"HTTP {status}")

        total_count = len(requests_plan)
        self.state["cycle_count"] = int(self.state.get("cycle_count", 0)) + 1
        self.state["total_cycles"] = int(self.state.get("total_cycles", 0)) + 1
        self.state["total_explores"] = int(self.state.get("total_explores", 0)) + total_count
        self.state["last_status"] = last_status
        self.state["last_run_at"] = utc_now()
        self.state["last_error"] = "; ".join(errors[:2]) if errors else None

        level = "info" if total_ok == total_count else ("warn" if total_ok > 0 else "error")
        parts = [
            f"{slot['location_name']} {slot_ok[i]}/{slot_total[i]}"
            for i, slot in enumerate(slots)
        ]
        msg = ", ".join(parts)
        if last_snippet:
            msg = f"{msg} | {last_snippet}"
        if errors:
            msg = f"{msg} | Errors: {errors[0]}"
        self.add_log(level, "explore", msg, status=last_status)

    async def _post(
        self,
        session: aiohttp.ClientSession,
        url: str,
    ) -> tuple[int, str]:
        async with session.post(url, headers=self._current_headers()) as resp:
            return resp.status, await resp.text()

    async def _run_craft(self, session: aiohttp.ClientSession) -> None:
        urls = build_explore_urls(self.config)
        self.state["phase"] = "crafting"
        self._broadcast_state()
        status, body = await self._post(session, urls["craft_url"])
        snippet = " ".join(body.split())[:100]
        self.state["last_status"] = status
        self.state["last_run_at"] = utc_now()
        self.add_log(
            "info" if 200 <= status < 300 else "warn",
            "craft",
            f"Craft item #{self.config['craft_item_id']}×{self.config['craft_qty']} HTTP {status}"
            + (f" | {snippet}" if snippet else ""),
            status=status,
        )

    async def run_loop(self, session: aiohttp.ClientSession) -> None:
        """Continuously explore with zero DB writes in the hot loop."""
        while True:
            try:
                if not self.config.get("enabled", False):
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

                if not self._allow_event.is_set():
                    await self._allow_event.wait()
                    continue

                async with self._action_lock:
                    if not self._allow_event.is_set() or (
                        self.maintenance is not None and self.maintenance.is_paused
                    ):
                        continue
                    self.state["phase"] = "exploring"
                    await self._run_explore_batch(session)

                    if self.config.get("auto_craft", False):
                        every = max(1, int(self.config.get("craft_every_cycles", 1)))
                        if self.state["cycle_count"] >= every:
                            await self._run_craft(session)
                            self.state["cycle_count"] = 0

                    if self.config.get("enabled", False):
                        self.state["phase"] = "exploring"
                    self._broadcast_state()

                min_s = int(self.config.get("delay_min_ms", 600)) / 1000.0
                max_s = int(self.config.get("delay_max_ms", 600)) / 1000.0
                delay = random.uniform(min_s, max(min_s, max_s))

                self._wake_event.clear()
                try:
                    await asyncio.wait_for(self._wake_event.wait(), timeout=delay)
                except asyncio.TimeoutError:
                    pass

            except asyncio.CancelledError:
                await self._persist_state()
                raise
            except Exception as exc:
                self.state["phase"] = "error"
                self.state["last_error"] = str(exc)
                self.add_log("error", "error", str(exc))
                self._broadcast_state()
                self._wake_event.clear()
                try:
                    await asyncio.wait_for(self._wake_event.wait(), timeout=5)
                except asyncio.TimeoutError:
                    pass
