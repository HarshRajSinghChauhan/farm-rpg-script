"""Configurable multi-location async fishing controller for Farm RPG."""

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


FISH_LOCATIONS: list[dict[str, Any]] = [
    {"key": "small_pond", "name": "Small Pond", "location_id": 1, "r_param": 314615, "bamt": 1, "p_param": 727, "q_param": 574},
    {"key": "farm_pond", "name": "Farm Pond", "location_id": 2, "r_param": 369661, "bamt": 1, "p_param": 195, "q_param": 477},
    {"key": "farm_pond_alt", "name": "Farm Pond (Alt)", "location_id": 2, "r_param": 184701, "bamt": 1, "p_param": 481, "q_param": 500},
    {"key": "forest_pond", "name": "Forest Pond", "location_id": 3, "r_param": 284642, "bamt": 1, "p_param": 253, "q_param": 475},
    {"key": "lake_tempest", "name": "Lake Tempest", "location_id": 4, "r_param": 307859, "bamt": 1, "p_param": 282, "q_param": 487},
    {"key": "small_island", "name": "Small Island", "location_id": 5, "r_param": 479033, "bamt": 1, "p_param": 532, "q_param": 571},
    {"key": "crystal_river", "name": "Crystal River", "location_id": 6, "r_param": 344295, "bamt": 1, "p_param": 47, "q_param": 468},
    {"key": "emerald_beach", "name": "Emerald Beach", "location_id": 7, "r_param": 395927, "bamt": 1, "p_param": 534, "q_param": 588},
    {"key": "vast_ocean", "name": "Vast Ocean", "location_id": 8, "r_param": 150207, "bamt": 1, "p_param": 534, "q_param": 588},
    {"key": "lake_minerva", "name": "Lake Minerva", "location_id": 9, "r_param": 167538, "bamt": 1, "p_param": 268, "q_param": 521},
    {"key": "large_island", "name": "Large Island", "location_id": 10, "r_param": 272371, "bamt": 1, "p_param": 225, "q_param": 576},
]


def _default_slot_from_cfg(cfg: dict[str, Any]) -> dict[str, Any]:
    return {
        "location_key": str(cfg.get("location_key", "vast_ocean")),
        "location_name": str(cfg.get("location_name", "Vast Ocean")),
        "location_id": int(cfg.get("location_id", 8)),
        "r_param": int(cfg.get("r_param", 150207)),
        "bamt": int(cfg.get("bamt", 1)),
        "p_param": int(cfg.get("p_param", 534)),
        "q_param": int(cfg.get("q_param", 588)),
        "casts": max(1, int(cfg.get("casts_per_cycle", 4))),
        "fish_url_template": "",
    }


def normalize_cast_plan(raw_plan: Any, fallback_cfg: dict[str, Any]) -> list[dict[str, Any]]:
    """Validate and normalize cast_plan slots; falls back to 1 slot if empty."""
    if not isinstance(raw_plan, list) or len(raw_plan) == 0:
        return [_default_slot_from_cfg(fallback_cfg)]

    slots: list[dict[str, Any]] = []
    for item in raw_plan:
        if not isinstance(item, dict):
            raise ValueError("Each cast_plan slot must be an object.")
        casts = int(item.get("casts", 1))
        bamt = int(item.get("bamt", 1))
        if casts < 1:
            raise ValueError("Each location slot must have at least 1 cast.")
        if bamt < 1:
            raise ValueError("bamt must be at least 1.")
        slots.append(
            {
                "location_key": str(item.get("location_key") or "custom").strip(),
                "location_name": str(item.get("location_name") or f"Location #{item.get('location_id', 1)}").strip(),
                "location_id": int(item.get("location_id", 8)),
                "r_param": int(item.get("r_param", 0)),
                "bamt": bamt,
                "p_param": int(item.get("p_param", 0)),
                "q_param": int(item.get("q_param", 0)),
                "casts": casts,
                "fish_url_template": str(item.get("fish_url_template") or "").strip(),
            }
        )

    total_casts = sum(slot["casts"] for slot in slots)
    if not (1 <= total_casts <= 25):
        raise ValueError("Total casts across all location slots must be between 1 and 25.")
    return slots


def build_slot_fish_url(cfg: dict[str, Any], slot: dict[str, Any], total_slots: int = 1) -> str:
    """Resolve the fishing URL for a single location slot."""
    base_url = str(cfg.get("base_url") or "https://farmrpg.com/worker.php").split("?")[0].strip().rstrip("/")
    params = {
        "base_url": base_url,
        "location_id": int(slot.get("location_id", 8)),
        "r_param": int(slot.get("r_param", 150207)),
        "bamt": int(slot.get("bamt", 1)),
        "p_param": int(slot.get("p_param", 534)),
        "q_param": int(slot.get("q_param", 588)),
        "buy_item_id": int(cfg.get("buy_item_id", 18)),
        "buy_qty": int(cfg.get("buy_qty", 80)),
        "sell_item_id": int(cfg.get("sell_item_id", 18)),
        "sell_qty": int(cfg.get("sell_qty", 80)),
    }
    fish_default = (
        "{base_url}?go=fishcaught&id={location_id}&r={r_param}&bamt={bamt}&p={p_param}&q={q_param}"
    )
    slot_tpl = str(slot.get("fish_url_template") or "").strip()
    global_tpl = str(cfg.get("fish_url_template") or "").strip()
    if slot_tpl:
        template = slot_tpl
    elif global_tpl and (total_slots == 1 or "{location_id}" in global_tpl):
        template = global_tpl
    else:
        template = ""
    return format_url_template(template, fish_default, params)


def build_fish_urls(cfg: dict[str, Any]) -> dict[str, Any]:
    """Resolve effective Farm RPG fishing slot URLs, bait-buy, and sell URLs."""
    base_url = str(cfg.get("base_url") or "https://farmrpg.com/worker.php").split("?")[0].strip().rstrip("/")
    slots = normalize_cast_plan(cfg.get("cast_plan"), cfg)
    fish_slots = [
        {
            "location_name": slot["location_name"],
            "casts": slot["casts"],
            "url": build_slot_fish_url(cfg, slot, total_slots=len(slots)),
        }
        for slot in slots
    ]

    params = {
        "base_url": base_url,
        "location_id": int(slots[0]["location_id"]),
        "r_param": int(slots[0]["r_param"]),
        "bamt": int(slots[0]["bamt"]),
        "p_param": int(slots[0]["p_param"]),
        "q_param": int(slots[0]["q_param"]),
        "buy_item_id": int(cfg.get("buy_item_id", 18)),
        "buy_qty": int(cfg.get("buy_qty", 80)),
        "sell_item_id": int(cfg.get("sell_item_id", 18)),
        "sell_qty": int(cfg.get("sell_qty", 80)),
    }

    buy_default = "{base_url}?go=buyitem&id={buy_item_id}&qty={buy_qty}"
    sell_mode = cfg.get("sell_mode", "all_fish")
    if sell_mode == "all_items":
        sell_default = "{base_url}?go=sellalluseritems"
    elif sell_mode == "item":
        sell_default = "{base_url}?go=sellitem&id={sell_item_id}&qty={sell_qty}"
    else:
        sell_default = "{base_url}?go=sellalluserfish"

    return {
        "fish_url": fish_slots[0]["url"],
        "fish_slots": fish_slots,
        "buy_url": format_url_template(str(cfg.get("buy_url_template", "")), buy_default, params),
        "sell_url": format_url_template(str(cfg.get("sell_url_template", "")), sell_default, params),
    }


def _estimate_casts_per_sec(cfg: dict[str, Any]) -> float:
    casts = max(1, int(cfg.get("casts_per_cycle", 4)))
    avg_delay_ms = (int(cfg.get("delay_min_ms", 500)) + int(cfg.get("delay_max_ms", 800))) / 2.0
    if avg_delay_ms <= 0:
        return float(casts)
    return round(casts / (avg_delay_ms / 1000.0), 2)


class FishController:
    """Manages configurable multi-location fishing worker with zero hot-loop DB writes."""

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
        self.config: dict[str, Any] = dict(bootstrap["fish_config"])
        self.config["cast_plan"] = normalize_cast_plan(self.config.get("cast_plan"), self.config)
        self.config["casts_per_cycle"] = sum(s["casts"] for s in self.config["cast_plan"])

        self.state: dict[str, Any] = dict(bootstrap["fish_state"])
        self.logs: deque[dict[str, Any]] = deque(maxlen=150)

        self._wake_event = asyncio.Event()
        self._action_lock = asyncio.Lock()

        if not worker_enabled_env:
            self.config["enabled"] = False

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
        print(f"[FISH:{action.upper()}] {message}")
        self.events.broadcast("fish_log", entry)

    def get_public_config(self) -> dict[str, Any]:
        """Return current fishing configuration, cast_plan, URLs, and location presets."""
        return {
            **self.config,
            "estimated_casts_per_sec": _estimate_casts_per_sec(self.config),
            "resolved_urls": build_fish_urls(self.config),
            "locations": FISH_LOCATIONS,
        }

    def get_public_state(self) -> dict[str, Any]:
        """Return live in-memory fishing stats."""
        last_run_at = self.state.get("last_run_at")
        updated_at = self.state.get("updated_at")
        slots = normalize_cast_plan(self.config.get("cast_plan"), self.config)
        return {
            "phase": self.state.get("phase", "idle"),
            "enabled": bool(self.config.get("enabled", True)),
            "cycle_count": int(self.state.get("cycle_count", 0)),
            "total_cycles": int(self.state.get("total_cycles", 0)),
            "total_casts": int(self.state.get("total_casts", 0)),
            "casts_per_cycle": sum(s["casts"] for s in slots),
            "active_slots": [
                {"name": s["location_name"], "casts": s["casts"]} for s in slots
            ],
            "buy_sell_every_cycles": int(self.config.get("buy_sell_every_cycles", 20)),
            "estimated_casts_per_sec": _estimate_casts_per_sec(self.config),
            "last_status": self.state.get("last_status"),
            "last_run_at": last_run_at.isoformat() if last_run_at else None,
            "last_error": self.state.get("last_error"),
            "updated_at": updated_at.isoformat() if updated_at else None,
            "db_stats": self.db.stats,
        }

    def _broadcast_state(self) -> None:
        self.events.broadcast("fish_state", self.get_public_state())

    def _broadcast_config(self) -> None:
        self.events.broadcast("fish_config", self.get_public_config())

    async def _persist_state(self) -> None:
        """Persist counters only on pause or shutdown (never inside hot loop)."""
        self.state["updated_at"] = utc_now()
        try:
            await self.db.save_fish_state(self.state)
        except Exception as exc:
            self.db.stats["last_error"] = str(exc)
            print(f"[DB ERROR] Failed to persist fish_state: {exc}")

    async def update_config(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Validate, save to Postgres, and apply multi-location fishing config immediately."""
        merged = {**self.config}

        str_fields = [
            "location_key",
            "location_name",
            "sell_mode",
            "base_url",
            "fish_url_template",
            "buy_url_template",
            "sell_url_template",
        ]
        for key in str_fields:
            if key in payload and payload[key] is not None:
                merged[key] = str(payload[key]).strip()

        int_fields = [
            "location_id",
            "r_param",
            "bamt",
            "p_param",
            "q_param",
            "casts_per_cycle",
            "delay_min_ms",
            "delay_max_ms",
            "buy_item_id",
            "buy_qty",
            "sell_item_id",
            "sell_qty",
            "buy_sell_every_cycles",
        ]
        for key in int_fields:
            if key in payload and payload[key] is not None:
                merged[key] = int(payload[key])

        for key in ("enabled", "auto_buy_bait", "auto_sell"):
            if key in payload and payload[key] is not None:
                merged[key] = bool(payload[key])

        if "cast_plan" in payload and payload["cast_plan"] is not None:
            slots = normalize_cast_plan(payload["cast_plan"], merged)
            merged["cast_plan"] = slots
            merged["casts_per_cycle"] = sum(s["casts"] for s in slots)
            # Mirror slot 0 into top-level location columns for backwards compatibility
            merged["location_key"] = slots[0]["location_key"]
            merged["location_name"] = slots[0]["location_name"]
            merged["location_id"] = slots[0]["location_id"]
            merged["r_param"] = slots[0]["r_param"]
            merged["bamt"] = slots[0]["bamt"]
            merged["p_param"] = slots[0]["p_param"]
            merged["q_param"] = slots[0]["q_param"]
        else:
            merged["cast_plan"] = [_default_slot_from_cfg(merged)]

        if not (1 <= merged["casts_per_cycle"] <= 25):
            raise ValueError("casts_per_cycle must be between 1 and 25.")
        if merged["delay_min_ms"] < 50:
            raise ValueError("delay_min_ms must be at least 50 ms.")
        if merged["delay_max_ms"] < merged["delay_min_ms"]:
            raise ValueError("delay_max_ms must be >= delay_min_ms.")
        if merged["bamt"] < 1:
            raise ValueError("bamt must be at least 1.")
        if merged["buy_qty"] < 1 or merged["sell_qty"] < 1:
            raise ValueError("buy_qty and sell_qty must be at least 1.")
        if merged["buy_sell_every_cycles"] < 0:
            raise ValueError("buy_sell_every_cycles must be 0 or greater.")
        if merged["sell_mode"] not in {"all_fish", "all_items", "item"}:
            raise ValueError("sell_mode must be 'all_fish', 'all_items', or 'item'.")

        updated_at = await self.db.save_fish_config(merged)
        merged["updated_at"] = updated_at
        self.config = merged

        summary = ", ".join(f"{s['casts']}x {s['location_name']}" for s in merged["cast_plan"])
        self.add_log(
            "info",
            "config",
            f"Saved cast plan: [{summary}] ({merged['delay_min_ms']}-{merged['delay_max_ms']}ms, "
            f"~{_estimate_casts_per_sec(merged)} casts/s).",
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
        """Handle immediate fishing dashboard actions."""
        valid = {"start", "pause", "cast_now", "buy_now", "sell_now", "reset_stats"}
        if action not in valid:
            raise ValueError(f"Unsupported fishing action '{action}'.")

        if action == "start":
            self.config["enabled"] = True
            await self.db.save_fish_config(self.config)
            self.state["last_error"] = None
            self.add_log("info", "control", "Fishing worker resumed by user.")
            self._broadcast_config()
            self._broadcast_state()
            self._wake_event.set()
            return self.get_public_state()

        if action == "pause":
            self.config["enabled"] = False
            await self.db.save_fish_config(self.config)
            self.state["phase"] = "paused"
            await self._persist_state()
            self.add_log("info", "control", "Fishing worker paused by user.")
            self._broadcast_config()
            self._broadcast_state()
            self._wake_event.set()
            return self.get_public_state()

        if action == "reset_stats":
            self.state["cycle_count"] = 0
            self.state["total_cycles"] = 0
            self.state["total_casts"] = 0
            self.state["last_error"] = None
            await self._persist_state()
            self.add_log("info", "control", "Fishing cycle and cast counters reset.")
            self._broadcast_state()
            return self.get_public_state()

        if action == "cast_now":
            async with self._action_lock:
                await self._run_cast_batch(session)
                self._broadcast_state()
            return self.get_public_state()

        if action in {"buy_now", "sell_now"}:
            async with self._action_lock:
                urls = build_fish_urls(self.config)
                url_key = "buy_url" if action == "buy_now" else "sell_url"
                step = "buy" if action == "buy_now" else "sell"
                status, body = await self._post(session, urls[url_key])
                snippet = " ".join(body.split())[:120]
                self.state["last_status"] = status
                self.state["last_run_at"] = utc_now()
                if step == "sell":
                    self.state["cycle_count"] = 0
                self.add_log(
                    "info" if 200 <= status < 300 else "warn",
                    step,
                    f"Manual {step}: HTTP {status}" + (f" | {snippet}" if snippet else ""),
                    status=status,
                )
                self._broadcast_state()
            return self.get_public_state()

        return self.get_public_state()

    def _current_headers(self) -> dict[str, str]:
        return build_headers(
            cookie_override=self.settings.get("farmrpg_cookie"),
            user_agent_override=self.settings.get("user_agent"),
        )

    async def _post(
        self,
        session: aiohttp.ClientSession,
        url: str,
    ) -> tuple[int, str]:
        async with session.post(url, headers=self._current_headers()) as resp:
            return resp.status, await resp.text()

    async def _run_cast_batch(self, session: aiohttp.ClientSession) -> None:
        slots = normalize_cast_plan(self.config.get("cast_plan"), self.config)
        requests_plan: list[tuple[int, str, str]] = []
        for idx, slot in enumerate(slots):
            url = build_slot_fish_url(self.config, slot, total_slots=len(slots))
            for _ in range(slot["casts"]):
                requests_plan.append((idx, slot["location_name"], url))

        results = await asyncio.gather(
            *(self._post(session, url) for _, _, url in requests_plan),
            return_exceptions=True,
        )

        slot_ok: list[int] = [0] * len(slots)
        slot_total: list[int] = [s["casts"] for s in slots]
        total_ok = 0
        last_status: int | None = None
        errors: list[str] = []

        for (slot_idx, _, _), res in zip(requests_plan, results):
            if isinstance(res, Exception):
                errors.append(str(res))
            else:
                status, _ = res
                last_status = status
                if 200 <= status < 300:
                    slot_ok[slot_idx] += 1
                    total_ok += 1
                else:
                    errors.append(f"HTTP {status}")

        total_casts = len(requests_plan)
        self.state["cycle_count"] = int(self.state.get("cycle_count", 0)) + 1
        self.state["total_cycles"] = int(self.state.get("total_cycles", 0)) + 1
        self.state["total_casts"] = int(self.state.get("total_casts", 0)) + total_casts
        self.state["last_status"] = last_status
        self.state["last_run_at"] = utc_now()
        self.state["last_error"] = "; ".join(errors[:2]) if errors else None

        level = "info" if total_ok == total_casts else ("warn" if total_ok > 0 else "error")
        parts = [
            f"{slot['location_name']} {slot_ok[i]}/{slot_total[i]}"
            for i, slot in enumerate(slots)
        ]
        msg = (
            f"{', '.join(parts)} "
            f"(cycle {self.state['cycle_count']}/{self.config['buy_sell_every_cycles']})"
        )
        if errors:
            msg = f"{msg} | Errors: {errors[0]}"
        self.add_log(level, "cast", msg, status=last_status)

    async def _run_buy_and_sell(self, session: aiohttp.ClientSession) -> None:
        urls = build_fish_urls(self.config)
        if self.config.get("auto_buy_bait", True):
            self.state["phase"] = "buying"
            self._broadcast_state()
            status_buy, text_buy = await self._post(session, urls["buy_url"])
            snippet = " ".join(text_buy.split())[:100]
            self.add_log(
                "info" if 200 <= status_buy < 300 else "warn",
                "buy",
                f"Bait buy HTTP {status_buy}" + (f" | {snippet}" if snippet else ""),
                status=status_buy,
            )

        if self.config.get("auto_sell", True):
            self.state["phase"] = "selling"
            self._broadcast_state()
            status_sell, text_sell = await self._post(session, urls["sell_url"])
            snippet = " ".join(text_sell.split())[:100]
            self.add_log(
                "info" if 200 <= status_sell < 300 else "warn",
                "sell",
                f"Fish sell HTTP {status_sell}" + (f" | {snippet}" if snippet else ""),
                status=status_sell,
            )

    async def run_loop(self, session: aiohttp.ClientSession) -> None:
        """Continuously fish with zero DB writes in the hot loop."""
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

                async with self._action_lock:
                    if self.maintenance is not None and self.maintenance.is_paused:
                        continue
                    self.state["phase"] = "fishing"
                    await self._run_cast_batch(session)

                    every = int(self.config.get("buy_sell_every_cycles", 20))
                    if every > 0 and self.state["cycle_count"] >= every:
                        await self._run_buy_and_sell(session)
                        self.state["cycle_count"] = 0

                    if self.config.get("enabled", True):
                        self.state["phase"] = "fishing"
                    self._broadcast_state()

                min_s = int(self.config.get("delay_min_ms", 500)) / 1000.0
                max_s = int(self.config.get("delay_max_ms", 800)) / 1000.0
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
