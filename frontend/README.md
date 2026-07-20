# Frontend

Django app: server-rendered leaderboard + conflict history, with the page's
own JS connecting straight to the `api` service's WebSocket for live updates.
No build step, no `node_modules`, no client-side routing.

- `GET /` — leaderboard (fetched server-side from `api`'s `GET /leaderboard`)
  plus a live-updating conflict feed (browser JS subscribes to `api`'s
  `ws://.../ws/live`)
- `GET /history/` — recent conflict history (from `api`'s
  `GET /conflicts/history`, which replays a capped Redis stream)

Run locally: `python manage.py runserver 0.0.0.0:8080` (or `make frontend`
from the repo root). Configuration is two env vars — see `.env.example` at
the repo root:

- `WIKIWARS_API_URL` — server-side call target (Django → api)
- `WIKIWARS_WS_URL` — browser-facing WebSocket URL (must be reachable from
  the user's browser, not just from inside Docker)

Tests: `python manage.py test`.
