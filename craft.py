"""Inventory-aware multi-recipe crafting controller with auto-buy, auto-sell, and explore-hold."""

from __future__ import annotations

import asyncio
from collections import deque
from copy import deepcopy
import html as html_lib
import re
from typing import TYPE_CHECKING, Any

import aiohttp

from config import build_headers
from db import Database
from events import EventBus, format_url_template, utc_now

if TYPE_CHECKING:
    from explore import ExploreController
    from maintenance import MaintenanceManager


DEFAULT_CRAFT_QUEUE: list[dict[str, Any]] = [
    {
        "key": "board",
        "name": "Board",
        "item_id": 21,
        "enabled": True,
        "ingredients": [{"item_id": 35, "name": "Wood", "qty": 5, "auto_buy": False}],
        "keep_reserve": 0,
        "max_per_cycle": 0,
        "stop_at_owned": 0,
        "auto_sell": False,
        "sell_keep": 0,
    },
    {
        "key": "wooden_plank",
        "name": "Wooden Plank",
        "item_id": 36,
        "enabled": True,
        "ingredients": [
            {"item_id": 21, "name": "Board", "qty": 4, "auto_buy": False},
            {"item_id": 38, "name": "Nails", "qty": 4, "auto_buy": True},
        ],
        "keep_reserve": 0,
        "max_per_cycle": 0,
        "stop_at_owned": 0,
        "auto_sell": False,
        "sell_keep": 0,
    },
    {
        "key": "sturdy_shield",
        "name": "Sturdy Shield",
        "item_id": 167,
        "enabled": True,
        "ingredients": [
            {"item_id": 36, "name": "Wooden Plank", "qty": 1, "auto_buy": False},
            {"item_id": 22, "name": "Iron", "qty": 6, "auto_buy": True},
            {"item_id": 38, "name": "Nails", "qty": 6, "auto_buy": True},
        ],
        "keep_reserve": 0,
        "max_per_cycle": 0,
        "stop_at_owned": 0,
        "auto_sell": True,
        "sell_keep": 0,
    },
]

CRAFT_PRESETS: list[dict[str, Any]] = [
    *deepcopy(DEFAULT_CRAFT_QUEUE),
    {
        "key": "mushroom_paste",
        "name": "Mushroom Paste",
        "item_id": 75,
        "enabled": True,
        "ingredients": [{"item_id": 43, "name": "Mushroom", "qty": 3, "auto_buy": False}],
        "keep_reserve": 0,
        "max_per_cycle": 0,
        "stop_at_owned": 0,
        "auto_sell": False,
        "sell_keep": 0,
    },
    {
        "key": "white_parchment",
        "name": "White Parchment",
        "item_id": 81,
        "enabled": True,
        "ingredients": [{"item_id": 42, "name": "Feathers", "qty": 3, "auto_buy": False}],
        "keep_reserve": 0,
        "max_per_cycle": 0,
        "stop_at_owned": 0,
        "auto_sell": False,
        "sell_keep": 0,
    },
    {
        "key": "green_parchment",
        "name": "Green Parchment",
        "item_id": 74,
        "enabled": True,
        "ingredients": [{"item_id": 52, "name": "Fern Leaf", "qty": 3, "auto_buy": False}],
        "keep_reserve": 0,
        "max_per_cycle": 0,
        "stop_at_owned": 0,
        "auto_sell": False,
        "sell_keep": 0,
    },
    {
        "key": "purple_parchment",
        "name": "Purple Parchment",
        "item_id": 73,
        "enabled": True,
        "ingredients": [{"item_id": 53, "name": "Purple Flower", "qty": 3, "auto_buy": False}],
        "keep_reserve": 0,
        "max_per_cycle": 0,
        "stop_at_owned": 0,
        "auto_sell": False,
        "sell_keep": 0,
    },
]

_CAP_RE = re.compile(
    r"cannot have more than\s*<strong>\s*([\d,]+)\s*</strong>",
    re.IGNORECASE,
)
_ITEM_LINK_RE = re.compile(
    r'<a\s+[^>]*href=["\']item\.php\?id=(\d+)["\'][^>]*>(.*?)</a>',
    re.DOTALL | re.IGNORECASE,
)
_STRONG_RE = re.compile(r"<strong>(.*?)</strong>", re.DOTALL | re.IGNORECASE)
_QTY_RE = re.compile(
    r'<div[^>]*class=["\'][^"\']*item-after[^"\']*["\'][^>]*>\s*([\d,]+)\s*</div>',
    re.IGNORECASE,
)


def parse_inventory_html(page_html: str) -> dict[str, Any]:
    """Parse inventory cap and item quantities from Farm RPG inventory.php HTML."""
    cap_match = _CAP_RE.search(page_html)
    inventory_cap = int(cap_match.group(1).replace(",", "")) if cap_match else None

    items: list[dict[str, Any]] = []
    quantities: dict[int, int] = {}

    for match in _ITEM_LINK_RE.finditer(page_html):
        item_id = int(match.group(1))
        block = match.group(2)
        name_m = _STRONG_RE.search(block)
        qty_m = _QTY_RE.search(block)
        if not name_m or not qty_m:
            continue
        name = html_lib.unescape(" ".join(name_m.group(1).split()))
        qty = int(qty_m.group(1).replace(",", ""))
        quantities[item_id] = qty
        items.append({"item_id": item_id, "name": name, "qty": qty})

    return {
        "inventory_cap": inventory_cap,
        "quantities": quantities,
        "items": items,
    }


def normalize_recipes(raw_recipes: Any) -> list[dict[str, Any]]:
    """Validate and normalize craft_config.recipes; seeds Sturdy Shield chain if empty."""
    if not isinstance(raw_recipes, list) or len(raw_recipes) == 0:
        return deepcopy(DEFAULT_CRAFT_QUEUE)

    normalized: list[dict[str, Any]] = []
    for item in raw_recipes:
        if not isinstance(item, dict):
            raise ValueError("Each recipe must be an object.")
        item_id = int(item.get("item_id", 0))
        if item_id < 1:
            raise ValueError("Recipe item_id must be >= 1.")

        raw_ings = item.get("ingredients")
        if not isinstance(raw_ings, list) or len(raw_ings) == 0:
            raise ValueError(f"Recipe #{item_id} must have at least 1 ingredient.")

        ingredients: list[dict[str, Any]] = []
        for ing in raw_ings:
            if not isinstance(ing, dict):
                raise ValueError("Each ingredient must be an object.")
            ing_id = int(ing.get("item_id", 0))
            ing_qty = int(ing.get("qty", 1))
            if ing_id < 1 or ing_qty < 1:
                raise ValueError("Ingredient item_id and qty must be >= 1.")
            ingredients.append(
                {
                    "item_id": ing_id,
                    "name": str(ing.get("name") or f"Item #{ing_id}").strip(),
                    "qty": ing_qty,
                    "auto_buy": bool(ing.get("auto_buy", False)),
                }
            )

        normalized.append(
            {
                "key": str(item.get("key") or f"item_{item_id}").strip(),
                "name": str(item.get("name") or f"Item #{item_id}").strip(),
                "item_id": item_id,
                "enabled": bool(item.get("enabled", True)),
                "ingredients": ingredients,
                "keep_reserve": max(0, int(item.get("keep_reserve", 0))),
                "max_per_cycle": max(0, int(item.get("max_per_cycle", 0))),
                "stop_at_owned": max(0, int(item.get("stop_at_owned", 0))),
                "auto_sell": bool(item.get("auto_sell", False)),
                "sell_keep": max(0, int(item.get("sell_keep", 0))),
            }
        )
    return normalized


def _worker_url(cfg: dict[str, Any], template_key: str, default_tpl: str, item_id: int, qty: int) -> str:
    base_url = (
        str(cfg.get("base_url") or "https://farmrpg.com/worker.php")
        .split("?")[0]
        .strip()
        .rstrip("/")
    )
    params = {"base_url": base_url, "item_id": int(item_id), "qty": int(qty)}
    return format_url_template(str(cfg.get(template_key) or ""), default_tpl, params)


def build_buy_url(cfg: dict[str, Any], item_id: int, qty: int) -> str:
    """Resolve URL for buying missing crafting ingredients."""
    return _worker_url(cfg, "buy_url_template", "{base_url}?go=buyitem&id={item_id}&qty={qty}", item_id, qty)


def build_craft_url(cfg: dict[str, Any], item_id: int, qty: int) -> str:
    """Resolve POST URL for crafting an item."""
    return _worker_url(cfg, "craft_url_template", "{base_url}?go=craftitem&id={item_id}&qty={qty}", item_id, qty)


def build_sell_url(cfg: dict[str, Any], item_id: int, qty: int) -> str:
    """Resolve URL for selling crafted output."""
    return _worker_url(cfg, "sell_url_template", "{base_url}?go=sellitem&id={item_id}&qty={qty}", item_id, qty)


def compute_craft_plan(
    recipe: dict[str, Any],
    owned: dict[int, int],
    inventory_cap: int | None,
) -> tuple[int, int]:
    """Return (total_craftable, max_sub_batch) respecting non-buyable mats and inventory_cap."""
    keep_reserve = int(recipe.get("keep_reserve", 0))
    non_buyable = [ing for ing in recipe["ingredients"] if not ing.get("auto_buy", False)]
    buyable = [ing for ing in recipe["ingredients"] if ing.get("auto_buy", False)]

    if non_buyable:
        max_from_mats = min(
            max(0, owned.get(ing["item_id"], 0) - keep_reserve) // ing["qty"]
            for ing in non_buyable
        )
    else:
        max_from_mats = max(1, int(recipe.get("max_per_cycle", 0)) or 1)

    if max_from_mats <= 0:
        return 0, 0

    current_owned = owned.get(recipe["item_id"], 0)
    stop_at = int(recipe.get("stop_at_owned", 0))
    effective_cap: int | None = None
    if stop_at > 0 and inventory_cap is not None:
        effective_cap = min(stop_at, inventory_cap)
    elif stop_at > 0:
        effective_cap = stop_at
    elif inventory_cap is not None:
        effective_cap = inventory_cap

    # If auto_sell is enabled, sub-batches free up output inventory room by selling immediately
    total_target = max_from_mats
    if effective_cap is not None and not recipe.get("auto_sell", False):
        room = max(0, effective_cap - current_owned)
        total_target = min(total_target, room)

    max_per_cycle = int(recipe.get("max_per_cycle", 0))
    if max_per_cycle > 0:
        total_target = min(total_target, max_per_cycle)

    if total_target <= 0:
        return 0, 0

    max_sub_batch = total_target
    if inventory_cap is not None and buyable:
        cap_for_buy = min(
            max(0, inventory_cap - keep_reserve) // ing["qty"]
            for ing in buyable
        )
        if cap_for_buy <= 0:
            return 0, 0
        max_sub_batch = min(max_sub_batch, cap_for_buy)
    if effective_cap is not None and recipe.get("auto_sell", False):
        # Ensure each sub-batch fits output item cap even before sell runs
        room = max(0, effective_cap - current_owned)
        if room <= 0:
            return 0, 0
        max_sub_batch = min(max_sub_batch, room)

    return total_target, max(1, max_sub_batch)


def compute_craftable_qty(
    recipe: dict[str, Any],
    owned: dict[int, int],
    inventory_cap: int | None,
) -> int:
    """Return total craftable quantity for compatibility with single-number checks."""
    total_target, max_sub_batch = compute_craft_plan(recipe, owned, inventory_cap)
    return min(total_target, max_sub_batch) if recipe.get("ingredients") and any(i.get("auto_buy") for i in recipe["ingredients"]) else total_target


class CraftController:
    """Manages inventory-aware crafting queue with zero hot-loop DB writes."""

    def __init__(
        self,
        db: Database,
        event_bus: EventBus,
        shared_settings: dict[str, Any],
        bootstrap: dict[str, dict[str, Any]],
        worker_enabled_env: bool = True,
        explore_ctrl: ExploreController | None = None,
        maintenance: MaintenanceManager | None = None,
    ) -> None:
        self.db = db
        self.events = event_bus
        self.settings = shared_settings
        self.explore_ctrl = explore_ctrl
        self.maintenance = maintenance
        self.config: dict[str, Any] = dict(bootstrap["craft_config"])
        self.config["recipes"] = normalize_recipes(self.config.get("recipes"))
        self.state: dict[str, Any] = dict(bootstrap["craft_state"])
        self.logs: deque[dict[str, Any]] = deque(maxlen=150)

        self.inventory_items: list[dict[str, Any]] = []
        self.inventory_synced_at: str | None = None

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
        print(f"[CRAFT:{action.upper()}] {message}")
        self.events.broadcast("craft_log", entry)

    def get_public_config(self) -> dict[str, Any]:
        """Return current crafting config, presets, and sample resolved URLs."""
        recipes = normalize_recipes(self.config.get("recipes"))
        sample_id = recipes[-1]["item_id"] if recipes else 167
        return {
            **self.config,
            "recipes": recipes,
            "presets": CRAFT_PRESETS,
            "resolved_urls": {
                "inventory_url": str(
                    self.config.get("inventory_url") or "https://farmrpg.com/inventory.php"
                ),
                "sample_buy_url": build_buy_url(self.config, 38, 1),
                "sample_craft_url": build_craft_url(self.config, sample_id, 1),
                "sample_sell_url": build_sell_url(self.config, sample_id, 1),
            },
        }

    def get_public_state(self) -> dict[str, Any]:
        """Return live in-memory crafting stats and latest inventory snapshot."""
        last_run_at = self.state.get("last_run_at")
        updated_at = self.state.get("updated_at")
        return {
            "phase": self.state.get("phase", "paused"),
            "enabled": bool(self.config.get("enabled", True)),
            "total_cycles": int(self.state.get("total_cycles", 0)),
            "total_crafted": int(self.state.get("total_crafted", 0)),
            "inventory_cap": self.state.get("inventory_cap"),
            "inventory_synced_at": self.inventory_synced_at,
            "inventory_items": self.inventory_items,
            "last_status": self.state.get("last_status"),
            "last_run_at": last_run_at.isoformat() if last_run_at else None,
            "last_error": self.state.get("last_error"),
            "updated_at": updated_at.isoformat() if updated_at else None,
            "db_stats": self.db.stats,
        }

    def _broadcast_state(self) -> None:
        self.events.broadcast("craft_state", self.get_public_state())

    def _broadcast_config(self) -> None:
        self.events.broadcast("craft_config", self.get_public_config())

    async def _persist_state(self) -> None:
        """Persist counters only on pause, reset, or shutdown."""
        self.state["updated_at"] = utc_now()
        try:
            await self.db.save_craft_state(self.state)
        except Exception as exc:
            self.db.stats["last_error"] = str(exc)
            print(f"[DB ERROR] Failed to persist craft_state: {exc}")

    async def update_config(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Validate, save to Postgres, and apply crafting queue config immediately."""
        merged = {**self.config}

        for key in (
            "base_url",
            "inventory_url",
            "buy_url_template",
            "craft_url_template",
            "sell_url_template",
        ):
            if key in payload and payload[key] is not None:
                merged[key] = str(payload[key]).strip()

        if "interval_seconds" in payload and payload["interval_seconds"] is not None:
            merged["interval_seconds"] = int(payload["interval_seconds"])

        for key in ("enabled", "check_inventory", "hold_explore_during_craft", "sync_on_hour"):
            if key in payload and payload[key] is not None:
                merged[key] = bool(payload[key])

        if "recipes" in payload and payload["recipes"] is not None:
            merged["recipes"] = normalize_recipes(payload["recipes"])
        else:
            merged["recipes"] = normalize_recipes(merged.get("recipes"))

        if merged["interval_seconds"] < 1:
            raise ValueError("interval_seconds must be at least 1 second.")

        updated_at = await self.db.save_craft_config(merged)
        merged["updated_at"] = updated_at
        self.config = merged

        enabled_names = [r["name"] for r in merged["recipes"] if r["enabled"]]
        self.add_log(
            "info",
            "config",
            f"Saved {len(merged['recipes'])} recipe(s) ({len(enabled_names)} active, "
            f"every {merged['interval_seconds']}s, hold_explore={merged.get('hold_explore_during_craft', True)}).",
        )
        self._broadcast_config()
        self._broadcast_state()
        self._wake_event.set()
        return self.get_public_config()

    async def trigger_action(
        self,
        action: str,
        session: aiohttp.ClientSession,
        payload: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Handle immediate crafting dashboard actions."""
        valid = {"start", "pause", "sync_inventory", "craft_cycle_now", "craft_item_now", "reset_stats"}
        if action not in valid:
            raise ValueError(f"Unsupported crafting action '{action}'.")

        if action == "start":
            self.config["enabled"] = True
            await self.db.save_craft_config(self.config)
            self.state["last_error"] = None
            self.add_log("info", "control", "Crafting worker started by user.")
            self._broadcast_config()
            self._broadcast_state()
            self._wake_event.set()
            return self.get_public_state()

        if action == "pause":
            self.config["enabled"] = False
            await self.db.save_craft_config(self.config)
            self.state["phase"] = "paused"
            await self._persist_state()
            self.add_log("info", "control", "Crafting worker paused by user.")
            self._broadcast_config()
            self._broadcast_state()
            self._wake_event.set()
            return self.get_public_state()

        if action == "reset_stats":
            self.state["total_cycles"] = 0
            self.state["total_crafted"] = 0
            self.state["last_error"] = None
            await self._persist_state()
            self.add_log("info", "control", "Crafting counters reset.")
            self._broadcast_state()
            return self.get_public_state()

        if action == "sync_inventory":
            async with self._action_lock:
                await self._fetch_inventory(session)
                self._broadcast_state()
            return self.get_public_state()

        if action == "craft_cycle_now":
            async with self._action_lock:
                await self._run_craft_cycle(session)
                if not self.config.get("enabled", True):
                    self.state["phase"] = "paused"
                self._broadcast_state()
            return self.get_public_state()

        if action == "craft_item_now":
            data = payload or {}
            item_id = int(data.get("item_id", 0))
            qty = max(1, int(data.get("qty", 1)))
            name = str(data.get("name") or f"Item #{item_id}")
            if item_id < 1:
                raise ValueError("item_id must be >= 1.")
            async with self._action_lock:
                await self._craft_item(session, item_id, qty, name)
                if not self.config.get("enabled", True):
                    self.state["phase"] = "paused"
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

    async def _fetch_inventory(self, session: aiohttp.ClientSession) -> dict[int, int]:
        url = str(self.config.get("inventory_url") or "https://farmrpg.com/inventory.php").strip()
        self.state["phase"] = "scanning"
        self._broadcast_state()
        async with session.get(url, headers=self._current_headers()) as resp:
            status = resp.status
            body = await resp.text()
        self.state["last_status"] = status
        self.state["last_run_at"] = utc_now()
        if status < 200 or status >= 300:
            raise RuntimeError(f"inventory.php returned HTTP {status}")

        parsed = parse_inventory_html(body)
        if not parsed["items"]:
            raise RuntimeError(
                "Parsed 0 items from inventory.php (check if Farm RPG session cookie expired)."
            )

        self.inventory_items = parsed["items"]
        self.inventory_synced_at = utc_now().isoformat()
        if parsed["inventory_cap"] is not None:
            self.state["inventory_cap"] = parsed["inventory_cap"]
        self.add_log(
            "info",
            "inventory",
            f"Synced {len(parsed['items'])} items (cap={self.state.get('inventory_cap')}).",
            status=status,
        )
        return parsed["quantities"]

    async def _buy_item(
        self,
        session: aiohttp.ClientSession,
        item_id: int,
        qty: int,
        name: str,
    ) -> bool:
        url = build_buy_url(self.config, item_id, qty)
        self.state["phase"] = "buying"
        self._broadcast_state()
        async with session.post(url, headers=self._current_headers()) as resp:
            status = resp.status
            body = await resp.text()
        clean_body = " ".join(body.split())[:120]
        lower = clean_body.lower()
        failed = status < 200 or status >= 300 or "not enough" in lower or "error" in lower
        self.state["last_status"] = status
        self.state["last_run_at"] = utc_now()
        self.add_log(
            "warn" if failed else "info",
            "buy",
            f"Bought {name} (#{item_id}) × {qty} -> HTTP {status}"
            + (f" ({clean_body})" if clean_body else ""),
            status=status,
        )
        return not failed

    async def _craft_item(
        self,
        session: aiohttp.ClientSession,
        item_id: int,
        qty: int,
        name: str,
    ) -> bool:
        url = build_craft_url(self.config, item_id, qty)
        self.state["phase"] = "crafting"
        self._broadcast_state()
        async with session.post(url, headers=self._current_headers()) as resp:
            status = resp.status
            body = await resp.text()

        clean_body = " ".join(body.split())[:120]
        ok = 200 <= status < 300 and "success" in clean_body.lower()
        self.state["last_status"] = status
        self.state["last_run_at"] = utc_now()
        if ok:
            self.state["total_crafted"] = int(self.state.get("total_crafted", 0)) + qty
        self.add_log(
            "info" if ok else "warn",
            "craft",
            f"{name} (#{item_id}) × {qty} -> HTTP {status} ({clean_body or 'empty'})",
            status=status,
        )
        return ok

    async def _sell_item(
        self,
        session: aiohttp.ClientSession,
        item_id: int,
        qty: int,
        name: str,
    ) -> bool:
        url = build_sell_url(self.config, item_id, qty)
        self.state["phase"] = "selling"
        self._broadcast_state()
        async with session.post(url, headers=self._current_headers()) as resp:
            status = resp.status
            body = await resp.text()
        clean_body = " ".join(body.split())[:100]
        ok = 200 <= status < 300
        self.add_log(
            "info" if ok else "warn",
            "sell",
            f"Sold {name} (#{item_id}) × {qty} -> HTTP {status}"
            + (f" ({clean_body})" if clean_body else ""),
            status=status,
        )
        return ok

    def _has_pending_work(
        self,
        enabled_recipes: list[dict[str, Any]],
        owned: dict[int, int],
        cap: int | None,
    ) -> bool:
        """Simulate the recipe chain in memory to decide if Explore needs to be held."""
        sim_owned = dict(owned)
        for recipe in enabled_recipes:
            total_target, _ = compute_craft_plan(recipe, sim_owned, cap)
            if total_target > 0:
                return True
            if recipe.get("auto_sell", False):
                if sim_owned.get(recipe["item_id"], 0) > int(recipe.get("sell_keep", 0)):
                    return True
        return False

    async def _run_craft_cycle(self, session: aiohttp.ClientSession) -> None:
        recipes = normalize_recipes(self.config.get("recipes"))
        enabled_recipes = [r for r in recipes if r.get("enabled", True)]
        if not enabled_recipes:
            self.add_log("warn", "cycle", "No enabled recipes in queue.")
            return

        check_inv = bool(self.config.get("check_inventory", True))
        owned: dict[int, int] = {}
        if check_inv:
            owned = await self._fetch_inventory(session)

        cap: int | None = self.state.get("inventory_cap")

        if check_inv and not self._has_pending_work(enabled_recipes, owned, cap):
            self.state["total_cycles"] = int(self.state.get("total_cycles", 0)) + 1
            self.state["last_error"] = None
            self.add_log("info", "cycle", "Checked inventory: nothing ready to craft or sell.")
            return

        held_explore = False
        if self.config.get("hold_explore_during_craft", True) and self.explore_ctrl is not None:
            was_active = await self.explore_ctrl.acquire_hold()
            held_explore = True
            if was_active:
                self.add_log("info", "hold", "Holding exploration while buying, crafting & selling.")

        crafted_any = False
        try:
            for recipe in enabled_recipes:
                if self.maintenance is not None and self.maintenance.is_paused:
                    break
                if check_inv:
                    total_target, max_sub_batch = compute_craft_plan(recipe, owned, cap)
                    remaining = total_target
                    while remaining > 0:
                        if self.maintenance is not None and self.maintenance.is_paused:
                            break
                        batch_qty = min(remaining, max_sub_batch)
                        # Auto-buy any missing buyable ingredients for this sub-batch
                        buy_failed = False
                        for ing in recipe["ingredients"]:
                            if not ing.get("auto_buy", False):
                                continue
                            needed = batch_qty * ing["qty"] + int(recipe.get("keep_reserve", 0))
                            have = owned.get(ing["item_id"], 0)
                            if have < needed:
                                buy_qty = needed - have
                                bought = await self._buy_item(
                                    session, ing["item_id"], buy_qty, ing["name"]
                                )
                                if not bought:
                                    buy_failed = True
                                    break
                                owned[ing["item_id"]] = have + buy_qty

                        if buy_failed:
                            break

                        ok = await self._craft_item(
                            session, recipe["item_id"], batch_qty, recipe["name"]
                        )
                        if not ok:
                            break

                        crafted_any = True
                        owned[recipe["item_id"]] = owned.get(recipe["item_id"], 0) + batch_qty
                        for ing in recipe["ingredients"]:
                            owned[ing["item_id"]] = max(
                                0, owned.get(ing["item_id"], 0) - ing["qty"] * batch_qty
                            )
                        remaining -= batch_qty

                        if recipe.get("auto_sell", False):
                            sell_keep = int(recipe.get("sell_keep", 0))
                            sell_qty = max(0, owned.get(recipe["item_id"], 0) - sell_keep)
                            if sell_qty > 0:
                                sold_ok = await self._sell_item(
                                    session, recipe["item_id"], sell_qty, recipe["name"]
                                )
                                if sold_ok:
                                    owned[recipe["item_id"]] = max(
                                        0, owned.get(recipe["item_id"], 0) - sell_qty
                                    )

                    # Also sell any already-owned ready shields even if 0 new ones were crafted
                    if recipe.get("auto_sell", False):
                        sell_keep = int(recipe.get("sell_keep", 0))
                        sell_qty = max(0, owned.get(recipe["item_id"], 0) - sell_keep)
                        if sell_qty > 0:
                            sold_ok = await self._sell_item(
                                session, recipe["item_id"], sell_qty, recipe["name"]
                            )
                            if sold_ok:
                                owned[recipe["item_id"]] = max(
                                    0, owned.get(recipe["item_id"], 0) - sell_qty
                                )
                else:
                    qty = max(1, int(recipe.get("max_per_cycle", 0)) or 1)
                    ok = await self._craft_item(session, recipe["item_id"], qty, recipe["name"])
                    if ok:
                        crafted_any = True
                        if recipe.get("auto_sell", False):
                            await self._sell_item(session, recipe["item_id"], qty, recipe["name"])

            if check_inv and (crafted_any or owned):
                for entry in self.inventory_items:
                    eid = entry["item_id"]
                    if eid in owned:
                        entry["qty"] = owned[eid]

            self.state["total_cycles"] = int(self.state.get("total_cycles", 0)) + 1
            self.state["last_error"] = None
        finally:
            if held_explore and self.explore_ctrl is not None:
                self.explore_ctrl.release_hold()
                if self.explore_ctrl.config.get("enabled", False):
                    self.add_log("info", "hold", "Resumed exploration.")

    def _next_sleep_seconds(self) -> float:
        interval = float(max(1, int(self.config.get("interval_seconds", 60))))
        if not self.config.get("sync_on_hour", True):
            return interval
        now = utc_now()
        # Wake 3 seconds past :00 of every hour to catch Sawmill drops
        sec_into_hour = now.minute * 60 + now.second + now.microsecond / 1_000_000.0
        sec_to_next_hour = 3600.0 - sec_into_hour + 3.0
        if sec_to_next_hour <= 0:
            sec_to_next_hour += 3600.0
        return min(interval, sec_to_next_hour)

    async def run_loop(self, session: aiohttp.ClientSession) -> None:
        """Periodically scan inventory & craft enabled recipes without DB polling."""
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
                    await self._run_craft_cycle(session)
                    if self.maintenance is not None and self.maintenance.is_paused:
                        self.state["phase"] = "maintenance"
                    elif self.config.get("enabled", True):
                        self.state["phase"] = "waiting"
                    self._broadcast_state()

                delay = self._next_sleep_seconds()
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
                    await asyncio.wait_for(self._wake_event.wait(), timeout=10)
                except asyncio.TimeoutError:
                    pass
