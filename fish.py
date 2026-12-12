"""Async fishing loop for Farm RPG."""

import asyncio
from datetime import datetime, timezone
import random
from typing import Any

import aiohttp

url_fish_farm_pond = "https://farmrpg.com/worker.php?go=fishcaught&id=2&r=369661&bamt=1&p=195&q=477"
url_fish_small_pond = "https://farmrpg.com/worker.php?go=fishcaught&id=1&r=314615&bamt=1&p=727&q=574"
url_fish_forest_pond = "https://farmrpg.com/worker.php?go=fishcaught&id=3&r=284642&bamt=1&p=253&q=475"
url_fish_lake_tempest = "https://farmrpg.com/worker.php?go=fishcaught&id=4&r=307859&bamt=1&p=282&q=487"
url_fish_small_island = "https://farmrpg.com/worker.php?go=fishcaught&id=5&r=479033&bamt=1&p=532&q=571" #replaced
url_fish_crystal_river = "https://farmrpg.com/worker.php?go=fishcaught&id=6&r=344295&bamt=1&p=47&q=468"
url_fish_emerald = "https://farmrpg.com/worker.php?go=fishcaught&id=7&r=395927&bamt=1&p=534&q=588"
url_fish_vast = "https://farmrpg.com/worker.php?go=fishcaught&id=8&r=150207&bamt=1&p=534&q=588"
# url_fish_lake = "https://farmrpg.com/worker.php?go=fishcaught&id=6&r=444260&bamt=1&p=496&q=578"

# url_fish_lake_minerva = "https://farmrpg.com/worker.php?go=fishcaught&id=9&r=167538&bamt=1&p=268&q=521"

url_fish_large_island = "https://farmrpg.com/worker.php?go=fishcaught&id=10&r=272371&bamt=1&p=225&q=576"
# NEW one
url_fish_new = "https://farmrpg.com/worker.php?go=fishcaught&id=2&r=184701&bamt=1&p=481&q=500"

url_buy = "https://farmrpg.com/worker.php?go=buyitem&id=18&qty=80"
url_sell = "https://farmrpg.com/worker.php?go=sellalluserfish"
# url_sell = "https://farmrpg.com/worker.php?go=sellalluseritems"

MAX_COUNT = 20  # adjusted from 60 -> 43


async def post(
    session: aiohttp.ClientSession,
    url: str,
    headers: dict[str, str],
) -> tuple[int, str]:
    """Send a POST request and return status code and response body."""
    async with session.post(url, headers=headers) as resp:
        return resp.status, await resp.text()


async def fish_cycle(
    session: aiohttp.ClientSession,
    headers: dict[str, str],
    count: int,
) -> int | None:
    """Run one batch of concurrent fishing requests and return the last HTTP status."""
    tasks = [
        # post(session, url_fish_farm_pond, headers),
        # post(session, url_fish_small_pond, headers),
        # post(session, url_fish_forest_pond, headers),
        # post(session, url_fish_lake_tempest, headers),
        # post(session, url_fish_small_island, headers),
        # post(session, url_fish_crystal_river, headers),
        # post(session, url_fish_emerald, headers),
        post(session, url_fish_vast, headers)
        for _ in range(4)
    ]

    results = await asyncio.gather(*tasks, return_exceptions=True)
    last_status: int | None = None

    for i, res in enumerate(results):
        if isinstance(res, Exception):
            print(f"[FISH ERROR] {res}")
        else:
            status, _ = res
            last_status = status
            print(f"[FISH {i}] {count} -> {status}")

    print("---------------------------------------------")
    return last_status


async def buy_and_sell(
    session: aiohttp.ClientSession,
    headers: dict[str, str],
) -> None:
    """Buy bait and sell caught fish."""
    status_buy, text_buy = await post(session, url_buy, headers)
    print("[BUY] ->", status_buy, text_buy)

    status_sell, text_sell = await post(session, url_sell, headers)
    print("[SELL] ->", status_sell, text_sell)


async def run_fish_loop(
    session: aiohttp.ClientSession,
    headers: dict[str, str],
    stats: dict[str, Any] | None = None,
) -> None:
    """Continuously run fishing cycles until cancelled."""
    count = 0
    while True:
        try:
            last_status = await fish_cycle(session, headers, count)
            count += 1

            if stats is not None:
                stats["cycles"] = stats.get("cycles", 0) + 1
                stats["last_status"] = last_status
                stats["last_run_at"] = datetime.now(timezone.utc).isoformat()
                stats["last_error"] = None

            if count >= MAX_COUNT:
                await buy_and_sell(session, headers)
                count = 0

        except asyncio.CancelledError:
            raise
        except Exception as exc:
            print("[FISH] Error:", exc)
            if stats is not None:
                stats["last_error"] = str(exc)

        await asyncio.sleep(random.uniform(0.5, 0.8))


if __name__ == "__main__":
    from config import build_headers

    async def _standalone() -> None:
        timeout = aiohttp.ClientTimeout(total=15)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            await run_fish_loop(session, build_headers())

    asyncio.run(_standalone())
