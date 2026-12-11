# farm-rpg-script

Async Farm RPG fishing & exploring workers wrapped in an `aiohttp` web server for Render's Free Web Service tier.

## Endpoints

- `GET /healthz` (aliases: `/healtz`, `/health`, `/`) — returns `200 OK` JSON with uptime and worker status.

## Render Deployment

1. Connect this repository to Render as a **Web Service** (or **Blueprint** using `render.yaml`).
2. **Build Command:** `pip install -r requirements.txt`
3. **Start Command:** `python -u main.py`
4. **Health Check Path:** `/healthz`
5. **Environment Variables:**
   - `FARMRPG_COOKIE` — your Farm RPG session cookie string
   - `PYTHONUNBUFFERED` — `1`
   - `ENABLE_FISH` — `true` (optional)
   - `ENABLE_PLANT` — `true` (optional)
