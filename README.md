# farm-rpg-script

Async Farm RPG workers wrapped in an `aiohttp` web server for Render's Free Web Service tier, backed by Prisma PostgreSQL with zero-polling in-memory state caching.

## Endpoints

- `GET /healthz` (aliases: `/healtz`, `/health`, `/`) — returns `200 OK` JSON with uptime, DB op counts, and worker status.
- `GET /api/overview` — combined Plant + Fish config, state, logs, and masked settings (from memory, 0 DB ops).
- `GET /api/plant/overview`, `GET/PUT /api/plant/config`, `GET /api/plant/state`, `POST /api/plant/action`, `GET /api/plant/logs` — Crop planting controls & persistent grow timer.
- `GET /api/fish/overview`, `GET/PUT /api/fish/config`, `GET /api/fish/state`, `POST /api/fish/action`, `GET /api/fish/logs` — Fishing location, casts/sec, bait, and sell controls.
- `GET /api/explore/overview`, `GET/PUT /api/explore/config`, `GET /api/explore/state`, `POST /api/explore/action`, `GET /api/explore/logs` — Exploring zones, rate, and optional auto-craft controls.
- `GET /api/craft/overview`, `GET/PUT /api/craft/config`, `GET /api/craft/state`, `POST /api/craft/action`, `GET /api/craft/logs` — Inventory-aware crafting queue, dependency chaining, and live inventory snapshot.
- `GET /api/settings` / `PUT /api/settings` — read cookie source metadata or update `FARMRPG_COOKIE` / `User-Agent` in Postgres.
- `GET /api/events` — unified Server-Sent Events (SSE) stream pushing live Plant & Fish updates without polling.

## Render Deployment

1. Connect `render-deploy/` to Render as a **Web Service** (or **Blueprint** using `render.yaml`).
2. **Build Command:** `pip install -r requirements.txt`
3. **Start Command:** `python -u main.py`
4. **Health Check Path:** `/healthz`
5. **Environment Variables:**
   - `DATABASE_URL` — your Prisma PostgreSQL direct connection string (`postgres://...`)
   - `FARMRPG_COOKIE` — fallback Farm RPG session cookie string (can also be updated from the dashboard)
   - `DASHBOARD_SECRET` — optional secret to protect `/api/*` endpoints
   - `CORS_ORIGINS` — `*` or your deployed frontend origin
   - `PYTHONUNBUFFERED` — `1`
   - `ENABLE_FISH` — `true` (optional)
   - `ENABLE_PLANT` — `true` (optional)
   - `ENABLE_EXPLORE` — `true` (optional)
