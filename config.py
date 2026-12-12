"""Shared configuration, environment loading, and HTTP header helpers."""

import os
from pathlib import Path

from dotenv import load_dotenv

# Load local .env if present (Render injects environment variables directly).
load_dotenv(Path(__file__).resolve().parent / ".env")

DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/158.0.0.0 Safari/537.36"
)


def env_flag(name: str, default: bool = True) -> bool:
    """Parse a boolean environment variable."""
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def get_database_url() -> str:
    """Return the PostgreSQL connection string from the environment."""
    url = os.environ.get("DATABASE_URL", "").strip()
    if not url:
        raise RuntimeError(
            "DATABASE_URL environment variable is missing or empty. "
            "Set your Prisma PostgreSQL connection string in .env or Render."
        )
    return url


def get_dashboard_secret() -> str:
    """Return optional dashboard API secret (empty string disables auth)."""
    return os.environ.get("DASHBOARD_SECRET", "").strip()


def get_cors_origins() -> list[str]:
    """Return allowed CORS origins from CORS_ORIGINS env var."""
    raw = os.environ.get("CORS_ORIGINS", "*").strip()
    if not raw or raw == "*":
        return ["*"]
    return [item.strip() for item in raw.split(",") if item.strip()]


def get_env_cookie() -> str:
    """Return fallback Farm RPG session cookie from environment."""
    return os.environ.get("FARMRPG_COOKIE", "").strip()


def get_cookie(override_cookie: str | None = None) -> str:
    """Resolve active Farm RPG cookie from DB override or environment."""
    if override_cookie and override_cookie.strip():
        return override_cookie.strip()
    env_cookie = get_env_cookie()
    if env_cookie:
        return env_cookie
    raise RuntimeError(
        "FARMRPG_COOKIE is missing. Set it in Render env vars or via the Dashboard Settings."
    )


def build_headers(
    cookie_override: str | None = None,
    user_agent_override: str | None = None,
) -> dict[str, str]:
    """Build standard Farm RPG AJAX request headers."""
    user_agent = (
        user_agent_override.strip()
        if user_agent_override and user_agent_override.strip()
        else os.environ.get("FARMRPG_USER_AGENT", DEFAULT_USER_AGENT)
    )
    return {
        "Cookie": get_cookie(cookie_override),
        "accept": "*/*",
        "accept-language": "en-US,en;q=0.9",
        "origin": "https://farmrpg.com",
        "priority": "u=1, i",
        "referer": "https://farmrpg.com/index.php",
        "sec-ch-ua": '"Chromium";v="158", "Not.A/Brand";v="24", "Google Chrome";v="158"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "User-Agent": user_agent,
    }
