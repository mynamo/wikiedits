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
                                                      │ pub/sub
                                                      ▼
                                               ┌──────────────┐
                              WebSocket        │    Redis      │
        Browser ◀──────────────────────────────│  + Postgres   │
                 └── api (FastAPI) ◀───────────│  (history)    │
                                               └──────────────┘
```

**Services**

| Directory     | Role                                                              |
|---------------|-------------------------------------------------------------------|
| `ingestion/`  | Consumes Wikimedia SSE stream, produces raw edit events to Kafka  |
| `processor/`  | Kafka consumer. Detects reverts & computes per-article conflict scores; writes hot state to Redis |
| `api/`        | FastAPI app. REST endpoints + WebSocket that pushes live conflict events to the browser |
| `frontend/`   | React app (placeholder for now) — live "controversy leaderboard"  |
| `infra/`      | docker-compose for Kafka, Redis, Postgres                         |

## Quickstart

python3 -m venv venv
source venv/bin/activate

```bash
# 1. Start infrastructure (Kafka, Redis, Postgres)
make infra-up

# 2. In separate terminals (or use `make dev`):
make ingest      # start streaming Wikipedia edits into Kafka
make process     # start the conflict detector
make api         # start the API + WebSocket server on :8000

# 3. Watch it live
curl localhost:8000/leaderboard          # top conflicted articles right now
websocat ws://localhost:8000/ws/live     # live event stream
```

## Roadmap

- [x] Phase 0: Scaffolding
- [ ] Phase 1: SSE → Kafka → console (see edits flowing)
- [ ] Phase 2: Revert detection via `mw-undo`/`mw-rollback` tags
- [ ] Phase 3: Conflict scoring w/ sliding windows in Redis; live leaderboard API
- [ ] Phase 4: React frontend with live map/leaderboard
- [ ] Phase 5: SHA1-based manual revert detection (Action API enrichment)
- [ ] Phase 6: Watchlists + alerting, historical replay from Postgres
