"""Async crop planting and harvesting loop for Farm RPG."""

import asyncio
from datetime import datetime, timezone
from typing import Any

import aiohttp

#Pepper 12, 60
##Eggplant Id: 14, 180 sec
##Hops Id: 47, 480 sec, Rune 16
# Radish ID: 32, 360sec
# Cucumber ID: 30, 144 seconds
# Leeks ID: 51, 1440 seconds, Rune 10
# Corn Id: 65 , 2305, rune 11
# Peas Id: 28, 72

buy_url = "https://farmrpg.com/worker.php?go=buyitem&id=65&qty=28"
plant_url = "https://farmrpg.com/worker.php?id=1229750&go=plantall"
harvest_url = "https://farmrpg.com/worker.php?id=1229750&go=harvestall"
sell_url = "https://farmrpg.com/worker.php?go=sellitem&id=11&qty=364"
# sell_url = "https://farmrpg.com/worker.php?go=sellallusercrops"

WAIT_TIME = 2305


async def _get(
    session: aiohttp.ClientSession,
    url: str,
    headers: dict[str, str],
) -> int:
    """Send a GET request and return HTTP status code."""
    async with session.get(url, headers=headers) as response:
        await response.read()
        return response.status


async def run_plant_loop(
    session: aiohttp.ClientSession,
    headers: dict[str, str],
    stats: dict[str, Any] | None = None,
) -> None:
    """Continuously buy, plant, wait, harvest, and periodically sell crops."""
    count = 0
    while True:
        try:
            count += 1
            # Step 1: Buy item
            status_buy = await _get(session, buy_url, headers)
            print("Buy:", status_buy)

            # Step 2: Plant all
            status_plant = await _get(session, plant_url, headers)
            print("Plant:", status_plant)

            # Wait
            print(f"Waiting {WAIT_TIME} seconds...")
            await asyncio.sleep(WAIT_TIME)

            # Step 3: Harvest all
            status_harvest = await _get(session, harvest_url, headers)
            print("Harvest:", status_harvest, "count:", count)

            if stats is not None:
                stats["cycles"] = stats.get("cycles", 0) + 1
                stats["last_status"] = status_harvest
                stats["last_run_at"] = datetime.now(timezone.utc).isoformat()
                stats["last_error"] = None

            if count == 13:
                status_sell = await _get(session, sell_url, headers)
                print("Sold:", status_sell)
                count = 0

        except asyncio.CancelledError:
            raise
        except Exception as exc:
            print("[PLANT] Error:", exc)
            if stats is not None:
                stats["last_error"] = str(exc)
            await asyncio.sleep(10)  # small delay before retry


if __name__ == "__main__":
    from config import build_headers

    async def _standalone() -> None:
        timeout = aiohttp.ClientTimeout(total=15)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            await run_plant_loop(session, build_headers())

    asyncio.run(_standalone())
