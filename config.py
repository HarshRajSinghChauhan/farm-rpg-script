"""Shared configuration and HTTP header helpers for Farm RPG workers."""

import os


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


def get_cookie() -> str:
    """Return the required Farm RPG session cookie from the environment."""
    cookie = os.environ.get("FARMRPG_COOKIE", "").strip()
    if not cookie:
        raise RuntimeError(
            "FARMRPG_COOKIE environment variable is missing or empty. "
            "Set it in Render's Environment Variables tab before starting."
        )
    return cookie


def build_headers() -> dict[str, str]:
    """Build standard Farm RPG AJAX request headers."""
    return {
        "Cookie": get_cookie(),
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
        "User-Agent": os.environ.get("FARMRPG_USER_AGENT", DEFAULT_USER_AGENT),
    }
