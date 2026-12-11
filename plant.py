"""Async exploring loop for Farm RPG."""

import asyncio
from datetime import datetime, timezone
from typing import Any

import aiohttp

# small cave
# url = "https://farmrpg.com/worker.php?go=explore&id=1"

# small spring
# url = "https://farmrpg.com/worker.php?go=explore&id=2"

# highland hills
# url = "https://farmrpg.com/worker.php?go=explore&id=3"

# Cane Pole
# url = "https://farmrpg.com/worker.php?go=explore&id=4"

# Misty forest
# url = "https://farmrpg.com/worker.php?go=explore&id=5"

# Forest
# url = "https://farmrpg.com/worker.php?go=explore&id=7"

# Black Rock Canyon
url = "https://farmrpg.com/worker.php?go=explore&id=6"

# Mount banon
# url = "https://farmrpg.com/worker.php?go=explore&id=8"

# Ember lagoon
# url = "https://farmrpg.com/worker.php?go=explore&id=9"

# url1 = "https://farmrpg.com/worker.php?go=craftitem&id=112&qty=1"


async def run_plant_loop(
    session: aiohttp.ClientSession,
    headers: dict[str, str],
    stats: dict[str, Any] | None = None,
) -> None:
    """Continuously run explore requests until cancelled."""
    while True:
        try:
            async with session.get(url, headers=headers) as response:
                text = await response.text()
                print(f"[PLANT] Status: {response.status}")
                print(text[:200])

                if stats is not None:
                    stats["cycles"] = stats.get("cycles", 0) + 1
                    stats["last_status"] = response.status
                    stats["last_run_at"] = datetime.now(timezone.utc).isoformat()
                    stats["last_error"] = None

            # delay to avoid spamming server
            await asyncio.sleep(0.9)

        except asyncio.CancelledError:
            raise
        except Exception as exc:
            print("[PLANT] Error:", exc)
            if stats is not None:
                stats["last_error"] = str(exc)
            await asyncio.sleep(10)


if __name__ == "__main__":
    from config import build_headers

    async def _standalone() -> None:
        timeout = aiohttp.ClientTimeout(total=15)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            await run_plant_loop(session, build_headers())

    asyncio.run(_standalone())
