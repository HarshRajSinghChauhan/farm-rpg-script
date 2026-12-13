"""PostgreSQL persistence layer via asyncpg with zero-polling design.

All reads are loaded once at startup into in-memory state; runtime writes
happen only on explicit config updates, cycle transitions, pauses, errors,
or graceful shutdown to keep Prisma Postgres usage well under quota.
"""

from __future__ import annotations

from datetime import datetime
import json
from typing import Any

import asyncpg


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS app_settings (
    id SMALLINT PRIMARY KEY DEFAULT 1,
    farmrpg_cookie TEXT NOT NULL DEFAULT '',
    user_agent TEXT NOT NULL DEFAULT '',
    maintenance_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    maintenance_start TEXT NOT NULL DEFAULT '23:58',
    maintenance_end TEXT NOT NULL DEFAULT '00:12',
    maintenance_tz TEXT NOT NULL DEFAULT 'America/Chicago',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE app_settings ADD COLUMN IF NOT EXISTS maintenance_enabled BOOLEAN NOT NULL DEFAULT TRUE;
ALTER TABLE app_settings ADD COLUMN IF NOT EXISTS maintenance_start TEXT NOT NULL DEFAULT '23:58';
ALTER TABLE app_settings ADD COLUMN IF NOT EXISTS maintenance_end TEXT NOT NULL DEFAULT '00:12';
ALTER TABLE app_settings ADD COLUMN IF NOT EXISTS maintenance_tz TEXT NOT NULL DEFAULT 'America/Chicago';

CREATE TABLE IF NOT EXISTS plant_config (
    id SMALLINT PRIMARY KEY DEFAULT 1,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    crop_key TEXT NOT NULL DEFAULT 'corn',
    crop_name TEXT NOT NULL DEFAULT 'Corn',
    farm_id TEXT NOT NULL DEFAULT '1229750',
    buy_item_id INTEGER NOT NULL DEFAULT 65,
    buy_qty INTEGER NOT NULL DEFAULT 28,
    wait_seconds INTEGER NOT NULL DEFAULT 2305,
    auto_action TEXT NOT NULL DEFAULT 'sell',
    sell_mode TEXT NOT NULL DEFAULT 'item',
    sell_item_id INTEGER NOT NULL DEFAULT 11,
    sell_qty INTEGER NOT NULL DEFAULT 364,
    sell_every_cycles INTEGER NOT NULL DEFAULT 13,
    sacrifice_item TEXT NOT NULL DEFAULT '',
    sacrifice_qty INTEGER NULL,
    sacrifice_special INTEGER NOT NULL DEFAULT 0,
    base_url TEXT NOT NULL DEFAULT 'https://farmrpg.com/worker.php',
    buy_url_template TEXT NOT NULL DEFAULT '',
    plant_url_template TEXT NOT NULL DEFAULT '',
    harvest_url_template TEXT NOT NULL DEFAULT '',
    sell_url_template TEXT NOT NULL DEFAULT '',
    sacrifice_url_template TEXT NOT NULL DEFAULT '',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE plant_config ADD COLUMN IF NOT EXISTS auto_action TEXT NOT NULL DEFAULT 'sell';
ALTER TABLE plant_config ADD COLUMN IF NOT EXISTS sacrifice_item TEXT NOT NULL DEFAULT '';
ALTER TABLE plant_config ADD COLUMN IF NOT EXISTS sacrifice_qty INTEGER NULL;
ALTER TABLE plant_config ADD COLUMN IF NOT EXISTS sacrifice_special INTEGER NOT NULL DEFAULT 0;
ALTER TABLE plant_config ADD COLUMN IF NOT EXISTS sacrifice_url_template TEXT NOT NULL DEFAULT '';

CREATE TABLE IF NOT EXISTS plant_state (
    id SMALLINT PRIMARY KEY DEFAULT 1,
    phase TEXT NOT NULL DEFAULT 'idle',
    cycle_count INTEGER NOT NULL DEFAULT 0,
    total_cycles INTEGER NOT NULL DEFAULT 0,
    planted_at TIMESTAMPTZ NULL,
    harvest_at TIMESTAMPTZ NULL,
    paused_remaining_seconds DOUBLE PRECISION NULL,
    last_status INTEGER NULL,
    last_run_at TIMESTAMPTZ NULL,
    last_error TEXT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS fish_config (
    id SMALLINT PRIMARY KEY DEFAULT 1,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    location_key TEXT NOT NULL DEFAULT 'vast_ocean',
    location_name TEXT NOT NULL DEFAULT 'Vast Ocean',
    location_id INTEGER NOT NULL DEFAULT 8,
    r_param INTEGER NOT NULL DEFAULT 150207,
    bamt INTEGER NOT NULL DEFAULT 1,
    p_param INTEGER NOT NULL DEFAULT 534,
    q_param INTEGER NOT NULL DEFAULT 588,
    casts_per_cycle INTEGER NOT NULL DEFAULT 4,
    delay_min_ms INTEGER NOT NULL DEFAULT 500,
    delay_max_ms INTEGER NOT NULL DEFAULT 800,
    auto_buy_bait BOOLEAN NOT NULL DEFAULT TRUE,
    buy_item_id INTEGER NOT NULL DEFAULT 18,
    buy_qty INTEGER NOT NULL DEFAULT 80,
    auto_sell BOOLEAN NOT NULL DEFAULT TRUE,
    sell_mode TEXT NOT NULL DEFAULT 'all_fish',
    sell_item_id INTEGER NOT NULL DEFAULT 18,
    sell_qty INTEGER NOT NULL DEFAULT 80,
    buy_sell_every_cycles INTEGER NOT NULL DEFAULT 20,
    base_url TEXT NOT NULL DEFAULT 'https://farmrpg.com/worker.php',
    fish_url_template TEXT NOT NULL DEFAULT '',
    buy_url_template TEXT NOT NULL DEFAULT '',
    sell_url_template TEXT NOT NULL DEFAULT '',
    cast_plan JSONB NOT NULL DEFAULT '[]'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE fish_config ADD COLUMN IF NOT EXISTS cast_plan JSONB NOT NULL DEFAULT '[]'::jsonb;

CREATE TABLE IF NOT EXISTS fish_state (
    id SMALLINT PRIMARY KEY DEFAULT 1,
    phase TEXT NOT NULL DEFAULT 'idle',
    cycle_count INTEGER NOT NULL DEFAULT 0,
    total_cycles INTEGER NOT NULL DEFAULT 0,
    total_casts INTEGER NOT NULL DEFAULT 0,
    last_status INTEGER NULL,
    last_run_at TIMESTAMPTZ NULL,
    last_error TEXT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS explore_config (
    id SMALLINT PRIMARY KEY DEFAULT 1,
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    location_key TEXT NOT NULL DEFAULT 'small_spring',
    location_name TEXT NOT NULL DEFAULT 'Small Spring',
    location_id INTEGER NOT NULL DEFAULT 2,
    explores_per_cycle INTEGER NOT NULL DEFAULT 1,
    delay_min_ms INTEGER NOT NULL DEFAULT 600,
    delay_max_ms INTEGER NOT NULL DEFAULT 600,
    explore_plan JSONB NOT NULL DEFAULT '[]'::jsonb,
    auto_craft BOOLEAN NOT NULL DEFAULT FALSE,
    craft_item_id INTEGER NOT NULL DEFAULT 112,
    craft_qty INTEGER NOT NULL DEFAULT 1,
    craft_every_cycles INTEGER NOT NULL DEFAULT 1,
    base_url TEXT NOT NULL DEFAULT 'https://farmrpg.com/worker.php',
    explore_url_template TEXT NOT NULL DEFAULT '',
    craft_url_template TEXT NOT NULL DEFAULT '',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS explore_state (
    id SMALLINT PRIMARY KEY DEFAULT 1,
    phase TEXT NOT NULL DEFAULT 'paused',
    cycle_count INTEGER NOT NULL DEFAULT 0,
    total_cycles INTEGER NOT NULL DEFAULT 0,
    total_explores INTEGER NOT NULL DEFAULT 0,
    last_status INTEGER NULL,
    last_run_at TIMESTAMPTZ NULL,
    last_error TEXT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS craft_config (
    id SMALLINT PRIMARY KEY DEFAULT 1,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    check_inventory BOOLEAN NOT NULL DEFAULT TRUE,
    interval_seconds INTEGER NOT NULL DEFAULT 60,
    hold_explore_during_craft BOOLEAN NOT NULL DEFAULT TRUE,
    sync_on_hour BOOLEAN NOT NULL DEFAULT TRUE,
    recipes JSONB NOT NULL DEFAULT '[]'::jsonb,
    base_url TEXT NOT NULL DEFAULT 'https://farmrpg.com/worker.php',
    inventory_url TEXT NOT NULL DEFAULT 'https://farmrpg.com/inventory.php',
    buy_url_template TEXT NOT NULL DEFAULT '',
    craft_url_template TEXT NOT NULL DEFAULT '',
    sell_url_template TEXT NOT NULL DEFAULT '',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE craft_config ADD COLUMN IF NOT EXISTS hold_explore_during_craft BOOLEAN NOT NULL DEFAULT TRUE;
ALTER TABLE craft_config ADD COLUMN IF NOT EXISTS sync_on_hour BOOLEAN NOT NULL DEFAULT TRUE;
ALTER TABLE craft_config ADD COLUMN IF NOT EXISTS buy_url_template TEXT NOT NULL DEFAULT '';

CREATE TABLE IF NOT EXISTS craft_state (
    id SMALLINT PRIMARY KEY DEFAULT 1,
    phase TEXT NOT NULL DEFAULT 'paused',
    total_cycles INTEGER NOT NULL DEFAULT 0,
    total_crafted INTEGER NOT NULL DEFAULT 0,
    inventory_cap INTEGER NULL,
    last_status INTEGER NULL,
    last_run_at TIMESTAMPTZ NULL,
    last_error TEXT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS crop_catalog (
    crop_key TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    seed_id INTEGER NOT NULL,
    crop_id INTEGER NULL,
    base_wait_seconds INTEGER NOT NULL,
    wait_seconds INTEGER NOT NULL,
    price_silver INTEGER NOT NULL DEFAULT 0,
    unlock_level INTEGER NULL,
    locked BOOLEAN NOT NULL DEFAULT FALSE,
    sort_order INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO app_settings (id) VALUES (1) ON CONFLICT (id) DO NOTHING;
INSERT INTO plant_config (id) VALUES (1) ON CONFLICT (id) DO NOTHING;
INSERT INTO plant_state (id) VALUES (1) ON CONFLICT (id) DO NOTHING;
INSERT INTO fish_config (id) VALUES (1) ON CONFLICT (id) DO NOTHING;
INSERT INTO fish_state (id) VALUES (1) ON CONFLICT (id) DO NOTHING;
INSERT INTO explore_config (id) VALUES (1) ON CONFLICT (id) DO NOTHING;
INSERT INTO explore_state (id) VALUES (1) ON CONFLICT (id) DO NOTHING;
INSERT INTO craft_config (id) VALUES (1) ON CONFLICT (id) DO NOTHING;
INSERT INTO craft_state (id) VALUES (1) ON CONFLICT (id) DO NOTHING;
"""


class Database:
    """Thin asyncpg wrapper that counts operations and avoids polling."""

    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        self._pool: asyncpg.Pool | None = None
        self.stats: dict[str, Any] = {
            "connected": False,
            "reads": 0,
            "writes": 0,
            "last_error": None,
        }

    async def connect(self) -> None:
        """Create the connection pool and ensure schema & seed rows exist."""
        self._pool = await asyncpg.create_pool(
            dsn=self._dsn,
            min_size=1,
            max_size=3,
            command_timeout=15,
        )
        async with self._pool.acquire() as conn:
            await conn.execute(SCHEMA_SQL)
        self.stats["connected"] = True
        self.stats["writes"] += 1
        self.stats["last_error"] = None

    async def close(self) -> None:
        """Close the asyncpg connection pool."""
        if self._pool is not None:
            await self._pool.close()
            self._pool = None
        self.stats["connected"] = False

    def _require_pool(self) -> asyncpg.Pool:
        if self._pool is None:
            raise RuntimeError("Database pool is not initialized.")
        return self._pool

    async def load_bootstrap(self) -> dict[str, dict[str, Any]]:
        """Load settings, plant_config, and plant_state in a single query."""
        pool = self._require_pool()
        query = """
            SELECT
                s.farmrpg_cookie AS s_farmrpg_cookie,
                s.user_agent AS s_user_agent,
                s.maintenance_enabled AS s_maintenance_enabled,
                s.maintenance_start AS s_maintenance_start,
                s.maintenance_end AS s_maintenance_end,
                s.maintenance_tz AS s_maintenance_tz,
                s.updated_at AS s_updated_at,
                c.enabled AS c_enabled,
                c.crop_key AS c_crop_key,
                c.crop_name AS c_crop_name,
                c.farm_id AS c_farm_id,
                c.buy_item_id AS c_buy_item_id,
                c.buy_qty AS c_buy_qty,
                c.wait_seconds AS c_wait_seconds,
                c.auto_action AS c_auto_action,
                c.sell_mode AS c_sell_mode,
                c.sell_item_id AS c_sell_item_id,
                c.sell_qty AS c_sell_qty,
                c.sell_every_cycles AS c_sell_every_cycles,
                c.sacrifice_item AS c_sacrifice_item,
                c.sacrifice_qty AS c_sacrifice_qty,
                c.sacrifice_special AS c_sacrifice_special,
                c.base_url AS c_base_url,
                c.buy_url_template AS c_buy_url_template,
                c.plant_url_template AS c_plant_url_template,
                c.harvest_url_template AS c_harvest_url_template,
                c.sell_url_template AS c_sell_url_template,
                c.sacrifice_url_template AS c_sacrifice_url_template,
                c.updated_at AS c_updated_at,
                st.phase AS st_phase,
                st.cycle_count AS st_cycle_count,
                st.total_cycles AS st_total_cycles,
                st.planted_at AS st_planted_at,
                st.harvest_at AS st_harvest_at,
                st.paused_remaining_seconds AS st_paused_remaining_seconds,
                st.last_status AS st_last_status,
                st.last_run_at AS st_last_run_at,
                st.last_error AS st_last_error,
                st.updated_at AS st_updated_at,
                fc.enabled AS fc_enabled,
                fc.location_key AS fc_location_key,
                fc.location_name AS fc_location_name,
                fc.location_id AS fc_location_id,
                fc.r_param AS fc_r_param,
                fc.bamt AS fc_bamt,
                fc.p_param AS fc_p_param,
                fc.q_param AS fc_q_param,
                fc.casts_per_cycle AS fc_casts_per_cycle,
                fc.delay_min_ms AS fc_delay_min_ms,
                fc.delay_max_ms AS fc_delay_max_ms,
                fc.auto_buy_bait AS fc_auto_buy_bait,
                fc.buy_item_id AS fc_buy_item_id,
                fc.buy_qty AS fc_buy_qty,
                fc.auto_sell AS fc_auto_sell,
                fc.sell_mode AS fc_sell_mode,
                fc.sell_item_id AS fc_sell_item_id,
                fc.sell_qty AS fc_sell_qty,
                fc.buy_sell_every_cycles AS fc_buy_sell_every_cycles,
                fc.base_url AS fc_base_url,
                fc.fish_url_template AS fc_fish_url_template,
                fc.buy_url_template AS fc_buy_url_template,
                fc.sell_url_template AS fc_sell_url_template,
                fc.cast_plan AS fc_cast_plan,
                fc.updated_at AS fc_updated_at,
                fs.phase AS fs_phase,
                fs.cycle_count AS fs_cycle_count,
                fs.total_cycles AS fs_total_cycles,
                fs.total_casts AS fs_total_casts,
                fs.last_status AS fs_last_status,
                fs.last_run_at AS fs_last_run_at,
                fs.last_error AS fs_last_error,
                fs.updated_at AS fs_updated_at,
                ec.enabled AS ec_enabled,
                ec.location_key AS ec_location_key,
                ec.location_name AS ec_location_name,
                ec.location_id AS ec_location_id,
                ec.explores_per_cycle AS ec_explores_per_cycle,
                ec.delay_min_ms AS ec_delay_min_ms,
                ec.delay_max_ms AS ec_delay_max_ms,
                ec.explore_plan AS ec_explore_plan,
                ec.auto_craft AS ec_auto_craft,
                ec.craft_item_id AS ec_craft_item_id,
                ec.craft_qty AS ec_craft_qty,
                ec.craft_every_cycles AS ec_craft_every_cycles,
                ec.base_url AS ec_base_url,
                ec.explore_url_template AS ec_explore_url_template,
                ec.craft_url_template AS ec_craft_url_template,
                ec.updated_at AS ec_updated_at,
                es.phase AS es_phase,
                es.cycle_count AS es_cycle_count,
                es.total_cycles AS es_total_cycles,
                es.total_explores AS es_total_explores,
                es.last_status AS es_last_status,
                es.last_run_at AS es_last_run_at,
                es.last_error AS es_last_error,
                es.updated_at AS es_updated_at,
                cc.enabled AS cc_enabled,
                cc.check_inventory AS cc_check_inventory,
                cc.interval_seconds AS cc_interval_seconds,
                cc.hold_explore_during_craft AS cc_hold_explore_during_craft,
                cc.sync_on_hour AS cc_sync_on_hour,
                cc.recipes AS cc_recipes,
                cc.base_url AS cc_base_url,
                cc.inventory_url AS cc_inventory_url,
                cc.buy_url_template AS cc_buy_url_template,
                cc.craft_url_template AS cc_craft_url_template,
                cc.sell_url_template AS cc_sell_url_template,
                cc.updated_at AS cc_updated_at,
                cs.phase AS cs_phase,
                cs.total_cycles AS cs_total_cycles,
                cs.total_crafted AS cs_total_crafted,
                cs.inventory_cap AS cs_inventory_cap,
                cs.last_status AS cs_last_status,
                cs.last_run_at AS cs_last_run_at,
                cs.last_error AS cs_last_error,
                cs.updated_at AS cs_updated_at,
                COALESCE(
                    (
                        SELECT jsonb_agg(
                            jsonb_build_object(
                                'key', cat.crop_key,
                                'name', cat.name,
                                'seed_id', cat.seed_id,
                                'buy_item_id', cat.seed_id,
                                'crop_id', cat.crop_id,
                                'sell_item_id', cat.crop_id,
                                'base_wait_seconds', cat.base_wait_seconds,
                                'wait_seconds', cat.wait_seconds,
                                'price_silver', cat.price_silver,
                                'unlock_level', cat.unlock_level,
                                'locked', cat.locked,
                                'sort_order', cat.sort_order
                            )
                            ORDER BY cat.sort_order, cat.seed_id
                        )
                        FROM crop_catalog cat
                    ),
                    '[]'::jsonb
                ) AS crop_catalog
            FROM app_settings s
            CROSS JOIN plant_config c
            CROSS JOIN plant_state st
            CROSS JOIN fish_config fc
            CROSS JOIN fish_state fs
            CROSS JOIN explore_config ec
            CROSS JOIN explore_state es
            CROSS JOIN craft_config cc
            CROSS JOIN craft_state cs
            WHERE s.id = 1 AND c.id = 1 AND st.id = 1 AND fc.id = 1 AND fs.id = 1 AND ec.id = 1 AND es.id = 1 AND cc.id = 1 AND cs.id = 1
        """
        async with pool.acquire() as conn:
            row = await conn.fetchrow(query)
        self.stats["reads"] += 1
        if row is None:
            raise RuntimeError("Bootstrap rows missing from database.")

        return {
            "settings": {
                "farmrpg_cookie": row["s_farmrpg_cookie"],
                "user_agent": row["s_user_agent"],
                "maintenance_enabled": (
                    row["s_maintenance_enabled"]
                    if row["s_maintenance_enabled"] is not None
                    else True
                ),
                "maintenance_start": row["s_maintenance_start"] or "23:58",
                "maintenance_end": row["s_maintenance_end"] or "00:12",
                "maintenance_tz": row["s_maintenance_tz"] or "America/Chicago",
                "updated_at": _iso(row["s_updated_at"]),
            },
            "plant_config": {
                "enabled": row["c_enabled"],
                "crop_key": row["c_crop_key"],
                "crop_name": row["c_crop_name"],
                "farm_id": row["c_farm_id"],
                "buy_item_id": row["c_buy_item_id"],
                "buy_qty": row["c_buy_qty"],
                "wait_seconds": row["c_wait_seconds"],
                "auto_action": row["c_auto_action"] or "sell",
                "sell_mode": row["c_sell_mode"],
                "sell_item_id": row["c_sell_item_id"],
                "sell_qty": row["c_sell_qty"],
                "sell_every_cycles": row["c_sell_every_cycles"],
                "sacrifice_item": row["c_sacrifice_item"] or "",
                "sacrifice_qty": (
                    row["c_sacrifice_qty"]
                    if row["c_sacrifice_qty"] is not None
                    else row["c_sell_qty"]
                ),
                "sacrifice_special": (
                    row["c_sacrifice_special"]
                    if row["c_sacrifice_special"] is not None
                    else 0
                ),
                "base_url": row["c_base_url"],
                "buy_url_template": row["c_buy_url_template"],
                "plant_url_template": row["c_plant_url_template"],
                "harvest_url_template": row["c_harvest_url_template"],
                "sell_url_template": row["c_sell_url_template"],
                "sacrifice_url_template": row["c_sacrifice_url_template"] or "",
                "updated_at": _iso(row["c_updated_at"]),
            },
            "plant_state": {
                "phase": row["st_phase"],
                "cycle_count": row["st_cycle_count"],
                "total_cycles": row["st_total_cycles"],
                "planted_at": row["st_planted_at"],
                "harvest_at": row["st_harvest_at"],
                "paused_remaining_seconds": row["st_paused_remaining_seconds"],
                "last_status": row["st_last_status"],
                "last_run_at": row["st_last_run_at"],
                "last_error": row["st_last_error"],
                "updated_at": row["st_updated_at"],
            },
            "fish_config": {
                "enabled": row["fc_enabled"],
                "location_key": row["fc_location_key"],
                "location_name": row["fc_location_name"],
                "location_id": row["fc_location_id"],
                "r_param": row["fc_r_param"],
                "bamt": row["fc_bamt"],
                "p_param": row["fc_p_param"],
                "q_param": row["fc_q_param"],
                "casts_per_cycle": row["fc_casts_per_cycle"],
                "delay_min_ms": row["fc_delay_min_ms"],
                "delay_max_ms": row["fc_delay_max_ms"],
                "auto_buy_bait": row["fc_auto_buy_bait"],
                "buy_item_id": row["fc_buy_item_id"],
                "buy_qty": row["fc_buy_qty"],
                "auto_sell": row["fc_auto_sell"],
                "sell_mode": row["fc_sell_mode"],
                "sell_item_id": row["fc_sell_item_id"],
                "sell_qty": row["fc_sell_qty"],
                "buy_sell_every_cycles": row["fc_buy_sell_every_cycles"],
                "base_url": row["fc_base_url"],
                "fish_url_template": row["fc_fish_url_template"],
                "buy_url_template": row["fc_buy_url_template"],
                "sell_url_template": row["fc_sell_url_template"],
                "cast_plan": _decode_json_list(row["fc_cast_plan"]),
                "updated_at": _iso(row["fc_updated_at"]),
            },
            "fish_state": {
                "phase": row["fs_phase"],
                "cycle_count": row["fs_cycle_count"],
                "total_cycles": row["fs_total_cycles"],
                "total_casts": row["fs_total_casts"],
                "last_status": row["fs_last_status"],
                "last_run_at": row["fs_last_run_at"],
                "last_error": row["fs_last_error"],
                "updated_at": row["fs_updated_at"],
            },
            "explore_config": {
                "enabled": row["ec_enabled"],
                "location_key": row["ec_location_key"],
                "location_name": row["ec_location_name"],
                "location_id": row["ec_location_id"],
                "explores_per_cycle": row["ec_explores_per_cycle"],
                "delay_min_ms": row["ec_delay_min_ms"],
                "delay_max_ms": row["ec_delay_max_ms"],
                "explore_plan": _decode_json_list(row["ec_explore_plan"]),
                "auto_craft": row["ec_auto_craft"],
                "craft_item_id": row["ec_craft_item_id"],
                "craft_qty": row["ec_craft_qty"],
                "craft_every_cycles": row["ec_craft_every_cycles"],
                "base_url": row["ec_base_url"],
                "explore_url_template": row["ec_explore_url_template"],
                "craft_url_template": row["ec_craft_url_template"],
                "updated_at": _iso(row["ec_updated_at"]),
            },
            "explore_state": {
                "phase": row["es_phase"],
                "cycle_count": row["es_cycle_count"],
                "total_cycles": row["es_total_cycles"],
                "total_explores": row["es_total_explores"],
                "last_status": row["es_last_status"],
                "last_run_at": row["es_last_run_at"],
                "last_error": row["es_last_error"],
                "updated_at": row["es_updated_at"],
            },
            "craft_config": {
                "enabled": row["cc_enabled"],
                "check_inventory": row["cc_check_inventory"],
                "interval_seconds": row["cc_interval_seconds"],
                "hold_explore_during_craft": row["cc_hold_explore_during_craft"],
                "sync_on_hour": row["cc_sync_on_hour"],
                "recipes": _decode_json_list(row["cc_recipes"]),
                "base_url": row["cc_base_url"],
                "inventory_url": row["cc_inventory_url"],
                "buy_url_template": row["cc_buy_url_template"],
                "craft_url_template": row["cc_craft_url_template"],
                "sell_url_template": row["cc_sell_url_template"],
                "updated_at": _iso(row["cc_updated_at"]),
            },
            "craft_state": {
                "phase": row["cs_phase"],
                "total_cycles": row["cs_total_cycles"],
                "total_crafted": row["cs_total_crafted"],
                "inventory_cap": row["cs_inventory_cap"],
                "last_status": row["cs_last_status"],
                "last_run_at": row["cs_last_run_at"],
                "last_error": row["cs_last_error"],
                "updated_at": row["cs_updated_at"],
            },
            "crop_catalog": _decode_json_list(row["crop_catalog"]),
        }

    async def save_app_settings(
        self,
        cookie: str,
        user_agent: str,
        maintenance_enabled: bool = True,
        maintenance_start: str = "23:58",
        maintenance_end: str = "00:12",
        maintenance_tz: str = "America/Chicago",
    ) -> str:
        """Persist cookie, user-agent, and maintenance schedule settings in app_settings."""
        pool = self._require_pool()
        query = """
            UPDATE app_settings
            SET farmrpg_cookie = $1,
                user_agent = $2,
                maintenance_enabled = $3,
                maintenance_start = $4,
                maintenance_end = $5,
                maintenance_tz = $6,
                updated_at = NOW()
            WHERE id = 1
            RETURNING updated_at
        """
        async with pool.acquire() as conn:
            updated_at = await conn.fetchval(
                query,
                cookie,
                user_agent,
                bool(maintenance_enabled),
                str(maintenance_start),
                str(maintenance_end),
                str(maintenance_tz),
            )
        self.stats["writes"] += 1
        return _iso(updated_at) or ""

    async def save_plant_config(self, cfg: dict[str, Any]) -> str:
        """Persist crop planting configuration in plant_config."""
        pool = self._require_pool()
        query = """
            UPDATE plant_config
            SET enabled = $1,
                crop_key = $2,
                crop_name = $3,
                farm_id = $4,
                buy_item_id = $5,
                buy_qty = $6,
                wait_seconds = $7,
                auto_action = $8,
                sell_mode = $9,
                sell_item_id = $10,
                sell_qty = $11,
                sell_every_cycles = $12,
                sacrifice_item = $13,
                sacrifice_qty = $14,
                sacrifice_special = $15,
                base_url = $16,
                buy_url_template = $17,
                plant_url_template = $18,
                harvest_url_template = $19,
                sell_url_template = $20,
                sacrifice_url_template = $21,
                updated_at = NOW()
            WHERE id = 1
            RETURNING updated_at
        """
        async with pool.acquire() as conn:
            updated_at = await conn.fetchval(
                query,
                bool(cfg["enabled"]),
                str(cfg["crop_key"]),
                str(cfg["crop_name"]),
                str(cfg["farm_id"]),
                int(cfg["buy_item_id"]),
                int(cfg["buy_qty"]),
                int(cfg["wait_seconds"]),
                str(cfg.get("auto_action") or "sell"),
                str(cfg["sell_mode"]),
                int(cfg["sell_item_id"]),
                int(cfg["sell_qty"]),
                int(cfg["sell_every_cycles"]),
                str(cfg.get("sacrifice_item") or ""),
                int(cfg["sacrifice_qty"]) if cfg.get("sacrifice_qty") is not None else int(cfg["sell_qty"]),
                int(cfg.get("sacrifice_special", 0)),
                str(cfg["base_url"]),
                str(cfg["buy_url_template"]),
                str(cfg["plant_url_template"]),
                str(cfg["harvest_url_template"]),
                str(cfg["sell_url_template"]),
                str(cfg.get("sacrifice_url_template") or ""),
            )
        self.stats["writes"] += 1
        return _iso(updated_at) or ""

    async def save_plant_state(self, st: dict[str, Any]) -> None:
        """Persist current plant timer & cycle counters in plant_state."""
        pool = self._require_pool()
        query = """
            UPDATE plant_state
            SET phase = $1,
                cycle_count = $2,
                total_cycles = $3,
                planted_at = $4,
                harvest_at = $5,
                paused_remaining_seconds = $6,
                last_status = $7,
                last_run_at = $8,
                last_error = $9,
                updated_at = NOW()
            WHERE id = 1
        """
        async with pool.acquire() as conn:
            await conn.execute(
                query,
                str(st["phase"]),
                int(st["cycle_count"]),
                int(st["total_cycles"]),
                st.get("planted_at"),
                st.get("harvest_at"),
                st.get("paused_remaining_seconds"),
                st.get("last_status"),
                st.get("last_run_at"),
                st.get("last_error"),
            )
        self.stats["writes"] += 1

    async def save_fish_config(self, cfg: dict[str, Any]) -> str:
        """Persist fishing configuration in fish_config."""
        pool = self._require_pool()
        query = """
            UPDATE fish_config
            SET enabled = $1,
                location_key = $2,
                location_name = $3,
                location_id = $4,
                r_param = $5,
                bamt = $6,
                p_param = $7,
                q_param = $8,
                casts_per_cycle = $9,
                delay_min_ms = $10,
                delay_max_ms = $11,
                auto_buy_bait = $12,
                buy_item_id = $13,
                buy_qty = $14,
                auto_sell = $15,
                sell_mode = $16,
                sell_item_id = $17,
                sell_qty = $18,
                buy_sell_every_cycles = $19,
                base_url = $20,
                fish_url_template = $21,
                buy_url_template = $22,
                sell_url_template = $23,
                cast_plan = $24::jsonb,
                updated_at = NOW()
            WHERE id = 1
            RETURNING updated_at
        """
        async with pool.acquire() as conn:
            updated_at = await conn.fetchval(
                query,
                bool(cfg["enabled"]),
                str(cfg["location_key"]),
                str(cfg["location_name"]),
                int(cfg["location_id"]),
                int(cfg["r_param"]),
                int(cfg["bamt"]),
                int(cfg["p_param"]),
                int(cfg["q_param"]),
                int(cfg["casts_per_cycle"]),
                int(cfg["delay_min_ms"]),
                int(cfg["delay_max_ms"]),
                bool(cfg["auto_buy_bait"]),
                int(cfg["buy_item_id"]),
                int(cfg["buy_qty"]),
                bool(cfg["auto_sell"]),
                str(cfg["sell_mode"]),
                int(cfg["sell_item_id"]),
                int(cfg["sell_qty"]),
                int(cfg["buy_sell_every_cycles"]),
                str(cfg["base_url"]),
                str(cfg["fish_url_template"]),
                str(cfg["buy_url_template"]),
                str(cfg["sell_url_template"]),
                json.dumps(cfg.get("cast_plan") or []),
            )
        self.stats["writes"] += 1
        return _iso(updated_at) or ""

    async def save_fish_state(self, st: dict[str, Any]) -> None:
        """Persist fishing counters on pause/stop (never called inside the hot loop)."""
        pool = self._require_pool()
        query = """
            UPDATE fish_state
            SET phase = $1,
                cycle_count = $2,
                total_cycles = $3,
                total_casts = $4,
                last_status = $5,
                last_run_at = $6,
                last_error = $7,
                updated_at = NOW()
            WHERE id = 1
        """
        async with pool.acquire() as conn:
            await conn.execute(
                query,
                str(st["phase"]),
                int(st["cycle_count"]),
                int(st["total_cycles"]),
                int(st["total_casts"]),
                st.get("last_status"),
                st.get("last_run_at"),
                st.get("last_error"),
            )
        self.stats["writes"] += 1

    async def save_explore_config(self, cfg: dict[str, Any]) -> str:
        """Persist exploring configuration in explore_config."""
        pool = self._require_pool()
        query = """
            UPDATE explore_config
            SET enabled = $1,
                location_key = $2,
                location_name = $3,
                location_id = $4,
                explores_per_cycle = $5,
                delay_min_ms = $6,
                delay_max_ms = $7,
                explore_plan = $8::jsonb,
                auto_craft = $9,
                craft_item_id = $10,
                craft_qty = $11,
                craft_every_cycles = $12,
                base_url = $13,
                explore_url_template = $14,
                craft_url_template = $15,
                updated_at = NOW()
            WHERE id = 1
            RETURNING updated_at
        """
        async with pool.acquire() as conn:
            updated_at = await conn.fetchval(
                query,
                bool(cfg["enabled"]),
                str(cfg["location_key"]),
                str(cfg["location_name"]),
                int(cfg["location_id"]),
                int(cfg["explores_per_cycle"]),
                int(cfg["delay_min_ms"]),
                int(cfg["delay_max_ms"]),
                json.dumps(cfg.get("explore_plan") or []),
                bool(cfg["auto_craft"]),
                int(cfg["craft_item_id"]),
                int(cfg["craft_qty"]),
                int(cfg["craft_every_cycles"]),
                str(cfg["base_url"]),
                str(cfg["explore_url_template"]),
                str(cfg["craft_url_template"]),
            )
        self.stats["writes"] += 1
        return _iso(updated_at) or ""

    async def save_explore_state(self, st: dict[str, Any]) -> None:
        """Persist exploring counters on pause/stop (never called inside hot loop)."""
        pool = self._require_pool()
        query = """
            UPDATE explore_state
            SET phase = $1,
                cycle_count = $2,
                total_cycles = $3,
                total_explores = $4,
                last_status = $5,
                last_run_at = $6,
                last_error = $7,
                updated_at = NOW()
            WHERE id = 1
        """
        async with pool.acquire() as conn:
            await conn.execute(
                query,
                str(st["phase"]),
                int(st["cycle_count"]),
                int(st["total_cycles"]),
                int(st["total_explores"]),
                st.get("last_status"),
                st.get("last_run_at"),
                st.get("last_error"),
            )
        self.stats["writes"] += 1

    async def save_craft_config(self, cfg: dict[str, Any]) -> str:
        """Persist crafting queue configuration in craft_config."""
        pool = self._require_pool()
        query = """
            UPDATE craft_config
            SET enabled = $1,
                check_inventory = $2,
                interval_seconds = $3,
                hold_explore_during_craft = $4,
                sync_on_hour = $5,
                recipes = $6::jsonb,
                base_url = $7,
                inventory_url = $8,
                buy_url_template = $9,
                craft_url_template = $10,
                sell_url_template = $11,
                updated_at = NOW()
            WHERE id = 1
            RETURNING updated_at
        """
        async with pool.acquire() as conn:
            updated_at = await conn.fetchval(
                query,
                bool(cfg["enabled"]),
                bool(cfg["check_inventory"]),
                int(cfg["interval_seconds"]),
                bool(cfg.get("hold_explore_during_craft", True)),
                bool(cfg.get("sync_on_hour", True)),
                json.dumps(cfg.get("recipes") or []),
                str(cfg["base_url"]),
                str(cfg["inventory_url"]),
                str(cfg.get("buy_url_template") or ""),
                str(cfg["craft_url_template"]),
                str(cfg["sell_url_template"]),
            )
        self.stats["writes"] += 1
        return _iso(updated_at) or ""

    async def save_craft_state(self, st: dict[str, Any]) -> None:
        """Persist crafting counters on pause/reset/shutdown."""
        pool = self._require_pool()
        query = """
            UPDATE craft_state
            SET phase = $1,
                total_cycles = $2,
                total_crafted = $3,
                inventory_cap = $4,
                last_status = $5,
                last_run_at = $6,
                last_error = $7,
                updated_at = NOW()
            WHERE id = 1
        """
        async with pool.acquire() as conn:
            await conn.execute(
                query,
                str(st["phase"]),
                int(st["total_cycles"]),
                int(st["total_crafted"]),
                st.get("inventory_cap"),
                st.get("last_status"),
                st.get("last_run_at"),
                st.get("last_error"),
            )
        self.stats["writes"] += 1

    async def save_crop_catalog(self, items: list[dict[str, Any]]) -> None:
        """Upsert the full crop seed/crop catalog in a single transaction."""
        pool = self._require_pool()
        query = """
            INSERT INTO crop_catalog (
                crop_key, name, seed_id, crop_id, base_wait_seconds, wait_seconds,
                price_silver, unlock_level, locked, sort_order, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NOW())
            ON CONFLICT (crop_key) DO UPDATE SET
                name = EXCLUDED.name,
                seed_id = EXCLUDED.seed_id,
                crop_id = COALESCE(EXCLUDED.crop_id, crop_catalog.crop_id),
                base_wait_seconds = EXCLUDED.base_wait_seconds,
                wait_seconds = EXCLUDED.wait_seconds,
                price_silver = EXCLUDED.price_silver,
                unlock_level = EXCLUDED.unlock_level,
                locked = EXCLUDED.locked,
                sort_order = EXCLUDED.sort_order,
                updated_at = NOW()
        """
        records = [
            (
                str(item["key"]),
                str(item["name"]),
                int(item["seed_id"]),
                int(item["crop_id"]) if item.get("crop_id") is not None else None,
                int(item["base_wait_seconds"]),
                int(item["wait_seconds"]),
                int(item.get("price_silver", 0)),
                int(item["unlock_level"]) if item.get("unlock_level") is not None else None,
                bool(item.get("locked", False)),
                int(item.get("sort_order", idx)),
            )
            for idx, item in enumerate(items)
        ]
        async with pool.acquire() as conn:
            async with conn.transaction():
                await conn.executemany(query, records)
        self.stats["writes"] += 1


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _decode_json_list(value: Any) -> list[dict[str, Any]]:
    if isinstance(value, str):
        parsed = json.loads(value)
        return parsed if isinstance(parsed, list) else []
    if isinstance(value, list):
        return value
    return []
