# WikiWars 🔥📖

Real-time detection of Wikipedia edit wars, powered by the Wikimedia EventStreams
firehose, Kafka, and Redis.

> Visualizers for Wikipedia edits exist (Listen to Wikipedia, Wikistream).
> Streaming *conflict detection* — spotting edit wars as they happen — does not.
> That's what this builds.

## Architecture

```
Wikimedia EventStreams (SSE)
        │
        ▼
┌───────────────┐     ┌─────────────────┐     ┌──────────────┐
│   ingestion    │───▶│      Kafka       │───▶│  processor    │
│  (SSE→Kafka)   │     │ topic: raw-edits │     │ (conflict     │
└───────────────┘     └─────────────────┘     │  detection)   │
                                               └──────┬───────┘
                                                      │ hot state,
                                                      │ pub/sub,
                                                      │ history stream
                                                      ▼
                                               ┌──────────────┐
                              WebSocket        │    Redis      │
        Browser ◀──────────────────────────────│  (only        │
             │   └── api (FastAPI) ◀────────────│   datastore)  │
             │        ▲                        └──────────────┘
             └────────┘
          (Django frontend fetches
           from api server-side;
           browser JS talks to
           api's WebSocket directly)
```

**Services**

| Directory     | Role                                                              |
|---------------|-------------------------------------------------------------------|
| `ingestion/`  | Consumes Wikimedia SSE stream, produces raw edit events to Kafka  |
| `processor/`  | Kafka consumer. Detects reverts & computes per-article conflict scores; writes hot state + a capped history stream to Redis |
| `api/`        | FastAPI app. REST endpoints + WebSocket that pushes live conflict events to the browser |
| `frontend/`   | Django app — server-rendered leaderboard + history pages; the page's own JS connects to the api's WebSocket for live updates |
| `infra/`      | docker-compose for the whole stack: Kafka, Redis, and all four app services |

**Datastore:** Redis only — no Postgres. Per-article sliding-window state
(`edits:*`, `reverts:*`, `editors:*`, `leaderboard`) expires with the
window; detected conflicts are additionally appended to a capped Redis
Stream (`conflicts:history`) for replay, which the API exposes via
`GET /conflicts/history`.

## Quickstart

### Option A: everything in Docker (recommended)

```bash
cp .env.example .env   # at minimum, set WIKIMEDIA_CONTACT to a real contact
make up                # builds and starts kafka, redis, ingestion, processor, api, frontend
```

Then open:
- `http://localhost:8080` — leaderboard + live conflict feed
- `http://localhost:8080/history/` — recent conflict history
- `http://localhost:8000/leaderboard` — raw API JSON
- `ws://localhost:8000/ws/live` — raw WebSocket feed

Tear down with `make down`.

### Option B: run services locally

```bash
python3 -m venv venv
source venv/bin/activate
make install                                                   # Python deps for all 4 services
docker compose -f infra/docker-compose.yml up -d kafka redis   # just infra

# In separate terminals (or `make dev`-style tmux/etc.):
make ingest      # start streaming Wikipedia edits into Kafka
make process     # start the conflict detector
make api         # start the API + WebSocket server on :8000
make frontend    # start the Django frontend on :8080

# Watch it live
curl localhost:8000/leaderboard          # top conflicted articles right now
curl localhost:8000/conflicts/history    # recent conflict history
websocat ws://localhost:8000/ws/live     # live event stream
```

## Testing

Each Python service has its own unit tests (no live Kafka/Redis required —
fakes/fakeredis stand in):

```bash
python -m pytest ingestion/tests api/tests processor/tests
cd frontend && python manage.py test
```

See [ingestion/TESTING.md](ingestion/TESTING.md) for an end-to-end test
against the real Wikimedia stream and a real Kafka broker.

## Roadmap

- [x] Phase 0: Scaffolding
- [x] Phase 1: SSE → Kafka → console (see edits flowing)
- [x] Phase 2: Revert detection via `mw-undo`/`mw-rollback` tags
- [x] Phase 3: Conflict scoring w/ sliding windows in Redis; live leaderboard API
- [x] Phase 4: Frontend with live leaderboard + conflict feed (Django, not React)
- [ ] Phase 5: SHA1-based manual revert detection (Action API enrichment)
- [ ] Phase 6: Watchlists + alerting; conflict history is now served from a
      Redis stream rather than Postgres — a proper time-series/analytics
      store is still a future option if the history needs grow beyond what
      a capped stream can hold
