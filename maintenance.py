"""Scheduled Farm RPG maintenance break coordinator for all worker loops."""

from __future__ import annotations

import asyncio
from datetime import datetime, time, timedelta, timezone, tzinfo
import re
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from events import EventBus, utc_now


DEFAULT_MAINTENANCE_ENABLED = True
DEFAULT_MAINTENANCE_START = "23:58"
DEFAULT_MAINTENANCE_END = "00:12"
DEFAULT_MAINTENANCE_TZ = "America/Chicago"

_HHMM_RE = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)$")


class _USCentralFallbackTz(tzinfo):
    """Built-in US Central Time (CST/CDT) fallback when system tzdata is unavailable."""

    def _is_dst(self, dt: datetime) -> bool:
        year = dt.year
        # DST starts 2nd Sunday of March at 02:00 standard time
        mar1 = datetime(year, 3, 1)
        mar_sun1 = 1 + (6 - mar1.weekday()) % 7
        dst_start = datetime(year, 3, mar_sun1 + 7, 2, 0)
        # DST ends 1st Sunday of November at 02:00 daylight time (01:00 standard time)
        nov1 = datetime(year, 11, 1)
        nov_sun1 = 1 + (6 - nov1.weekday()) % 7
        dst_end = datetime(year, 11, nov_sun1, 1, 0)
        naive = dt.replace(tzinfo=None)
        return dst_start <= naive < dst_end

    def utcoffset(self, dt: datetime | None) -> timedelta:
        if dt is not None and self._is_dst(dt):
            return timedelta(hours=-5)
        return timedelta(hours=-6)

    def dst(self, dt: datetime | None) -> timedelta:
        if dt is not None and self._is_dst(dt):
            return timedelta(hours=1)
        return timedelta(0)

    def tzname(self, dt: datetime | None) -> str:
        if dt is not None and self._is_dst(dt):
            return "CDT"
        return "CST"


def resolve_timezone(tz_name: str) -> tzinfo:
    """Resolve an IANA timezone name, falling back cleanly for US Central if tzdata is absent."""
    cleaned = (tz_name or DEFAULT_MAINTENANCE_TZ).strip() or DEFAULT_MAINTENANCE_TZ
    if cleaned.upper() == "UTC":
        return timezone.utc
    try:
        return ZoneInfo(cleaned)
    except ZoneInfoNotFoundError:
        if cleaned in {"America/Chicago", "US/Central", "CST6CDT"}:
            return _USCentralFallbackTz()
        raise ValueError(f"Unknown timezone '{cleaned}'.")


def parse_hhmm(value: str, field_name: str = "time") -> tuple[int, int]:
    """Validate and parse an HH:MM 24-hour time string."""
    cleaned = str(value or "").strip()
    match = _HHMM_RE.match(cleaned)
    if not match:
        raise ValueError(f"{field_name} must be in 24-hour HH:MM format (e.g. 23:58).")
    return int(match.group(1)), int(match.group(2))


def _local_window_bounds(
    anchor_date: datetime,
    start_t: time,
    end_t: time,
    tz: tzinfo,
) -> tuple[datetime, datetime]:
    """Build UTC-converted (start, end) bounds for a maintenance window starting on anchor_date."""
    start_local = datetime.combine(anchor_date.date(), start_t, tzinfo=tz)
    end_date = anchor_date.date() if end_t > start_t else (anchor_date.date() + timedelta(days=1))
    end_local = datetime.combine(end_date, end_t, tzinfo=tz)
    return start_local.astimezone(timezone.utc), end_local.astimezone(timezone.utc)


def compute_maintenance_status(
    settings: dict[str, Any],
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Compute whether Farm RPG maintenance pause is active right now and next transition time."""
    now = now_utc or utc_now()
    enabled = bool(settings.get("maintenance_enabled", DEFAULT_MAINTENANCE_ENABLED))
    start_str = str(settings.get("maintenance_start") or DEFAULT_MAINTENANCE_START).strip()
    end_str = str(settings.get("maintenance_end") or DEFAULT_MAINTENANCE_END).strip()
    tz_name = str(settings.get("maintenance_tz") or DEFAULT_MAINTENANCE_TZ).strip()

    tz = resolve_timezone(tz_name)
    start_hh, start_mm = parse_hhmm(start_str, "maintenance_start")
    end_hh, end_mm = parse_hhmm(end_str, "maintenance_end")
    start_t = time(start_hh, start_mm)
    end_t = time(end_hh, end_mm)

    now_local = now.astimezone(tz)
    tz_abbr = now_local.tzname() or tz_name
    server_time_str = f"{now_local.strftime('%Y-%m-%d %H:%M:%S')} {tz_abbr}"
    window_label = f"{start_str}–{end_str} {tz_abbr}"

    if not enabled or start_t == end_t:
        return {
            "enabled": enabled,
            "active": False,
            "start": start_str,
            "end": end_str,
            "timezone": tz_name,
            "tz_abbr": tz_abbr,
            "window_label": window_label,
            "server_time_str": server_time_str,
            "ends_at": None,
            "next_start_at": None,
            "next_end_at": None,
            "seconds_until_change": None,
        }

    # Check yesterday's window (handles midnight-crossing windows like 23:58 -> 00:12), today's, and tomorrow's
    candidates = [
        _local_window_bounds(now_local - timedelta(days=1), start_t, end_t, tz),
        _local_window_bounds(now_local, start_t, end_t, tz),
        _local_window_bounds(now_local + timedelta(days=1), start_t, end_t, tz),
    ]

    for win_start, win_end in candidates:
        if win_start <= now < win_end:
            rem = max(0.5, (win_end - now).total_seconds())
            return {
                "enabled": True,
                "active": True,
                "start": start_str,
                "end": end_str,
                "timezone": tz_name,
                "tz_abbr": tz_abbr,
                "window_label": window_label,
                "server_time_str": server_time_str,
                "ends_at": win_end.isoformat(),
                "next_start_at": win_start.isoformat(),
                "next_end_at": win_end.isoformat(),
                "seconds_until_change": round(rem, 2),
            }

    future = [(ws, we) for ws, we in candidates if ws > now]
    next_start, next_end = min(future, key=lambda pair: pair[0])
    rem = max(0.5, (next_start - now).total_seconds())
    return {
        "enabled": True,
        "active": False,
        "start": start_str,
        "end": end_str,
        "timezone": tz_name,
        "tz_abbr": tz_abbr,
        "window_label": window_label,
        "server_time_str": server_time_str,
        "ends_at": None,
        "next_start_at": next_start.isoformat(),
        "next_end_at": next_end.isoformat(),
        "seconds_until_change": round(rem, 2),
    }


class MaintenanceManager:
    """Coordinates clean pre/post-maintenance pause & state-preserving resume across all workers."""

    def __init__(self, shared_settings: dict[str, Any], event_bus: EventBus) -> None:
        self.settings = shared_settings
        self.events = event_bus
        self._controllers: list[Any] = []
        self._clear_event = asyncio.Event()
        self._wake_event = asyncio.Event()

        status = compute_maintenance_status(self.settings)
        self._active = bool(status["active"])
        if self._active:
            self._clear_event.clear()
        else:
            self._clear_event.set()

    @property
    def is_paused(self) -> bool:
        return not self._clear_event.is_set()

    def register_controllers(self, *controllers: Any) -> None:
        """Register worker controllers that should pause/resume around maintenance."""
        self._controllers = [ctrl for ctrl in controllers if ctrl is not None]

    def get_status(self, now_utc: datetime | None = None) -> dict[str, Any]:
        return compute_maintenance_status(self.settings, now_utc=now_utc)

    async def wait_if_paused(self) -> None:
        """Block until the active maintenance window ends."""
        await self._clear_event.wait()

    def refresh_now(self, notify_workers: bool = True) -> dict[str, Any]:
        """Re-evaluate maintenance state immediately and wake workers on transitions."""
        status = self.get_status()
        next_active = bool(status["active"])
        changed = next_active != self._active
        self._active = next_active

        if next_active:
            self._clear_event.clear()
        else:
            self._clear_event.set()

        if changed and notify_workers:
            msg = (
                f"Maintenance break ({status['window_label']}): pausing active workers until {status['end']} {status['tz_abbr']}."
                if next_active
                else f"Maintenance break ended ({status['window_label']}): resuming workers from saved state."
            )
            for ctrl in self._controllers:
                if ctrl.config.get("enabled", False):
                    ctrl.add_log("info", "maintenance", msg)
                wake = getattr(ctrl, "_wake_event", None)
                if wake is not None:
                    wake.set()
            self.events.broadcast("maintenance", status)

        self._wake_event.set()
        return status

    async def run_loop(self) -> None:
        """Sleep precisely until the next maintenance boundary without polling the DB."""
        while True:
            try:
                status = self.refresh_now(notify_workers=True)
                sleep_sec = status.get("seconds_until_change")
                timeout = min(float(sleep_sec), 3600.0) if sleep_sec is not None else 3600.0

                self._wake_event.clear()
                try:
                    await asyncio.wait_for(self._wake_event.wait(), timeout=max(1.0, timeout))
                except asyncio.TimeoutError:
                    pass
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                print(f"[MAINTENANCE ERROR] {exc}")
                self._wake_event.clear()
                try:
                    await asyncio.wait_for(self._wake_event.wait(), timeout=30.0)
                except asyncio.TimeoutError:
                    pass
