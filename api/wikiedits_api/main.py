"""
API service: serves the frontend.

- REST:      GET /leaderboard      -> top-N most conflicted articles right now
             GET /trending         -> top-N most-edited articles right now
             GET /stats            -> global counters (total edits seen worldwide)
             GET /article/{title}  -> current window stats for one article
             GET /conflicts/history -> most recent conflict events (Redis stream
                                      replay — no Postgres involved)
             POST /decode/kafka    -> decode a raw Kafka key/value pair (hex or
                                      base64) back into the wiki:title key and
                                      the parsed JSON edit event
- WebSocket: /ws/live              -> pushes conflict events as they're detected
                                      (bridged from Redis pub/sub channel "conflicts")

Run: uvicorn wikiedits_api.main:app --reload --port 8000
"""

import asyncio
import base64
import binascii
import json
import os
from typing import Optional

import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
HISTORY_STREAM = "conflicts:history"

app = FastAPI(title="WikiWars API")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # tighten in production
    allow_methods=["*"],
    allow_headers=["*"],
)

r = aioredis.from_url(REDIS_URL, decode_responses=True)


class KafkaDecodeRequest(BaseModel):
    key: Optional[str] = None
    value: Optional[str] = None
    encoding: str = "hex"  # "hex" or "base64"


def _decode_bytes(data: str, encoding: str) -> bytes:
    try:
        if encoding == "hex":
            return bytes.fromhex(data)
        if encoding == "base64":
            return base64.b64decode(data, validate=True)
    except (ValueError, binascii.Error) as exc:
        raise HTTPException(status_code=400, detail=f"could not decode {encoding} data: {exc}")
    raise HTTPException(status_code=400, detail=f"unsupported encoding: {encoding!r} (use 'hex' or 'base64')")


@app.get("/health")
async def health():
    return {"ok": True}


@app.post("/decode/kafka")
async def decode_kafka_record(req: KafkaDecodeRequest):
    """Decode a raw wiki.raw-edits Kafka key/value pair — e.g. copy-pasted
    from `kafka-console-consumer` or a hex dump — back into the original
    "wiki:title" key string and the parsed JSON edit event."""
    if req.key is None and req.value is None:
        raise HTTPException(status_code=400, detail="provide at least one of 'key' or 'value'")

    result = {}

    if req.key is not None:
        raw_key = _decode_bytes(req.key, req.encoding)
        try:
            result["key"] = raw_key.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise HTTPException(status_code=400, detail=f"key is not valid utf-8: {exc}")

    if req.value is not None:
        raw_value = _decode_bytes(req.value, req.encoding)
        try:
            text = raw_value.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise HTTPException(status_code=400, detail=f"value is not valid utf-8: {exc}")
        try:
            result["value"] = json.loads(text)
        except json.JSONDecodeError:
            result["value"] = text  # not JSON — return the raw decoded text

    return result


@app.get("/leaderboard")
async def leaderboard(n: int = 20):
    """Top-N most conflicted articles right now (from Redis zset)."""
    raw = await r.zrevrange("leaderboard", 0, n - 1, withscores=True)
    return [
        {"article": member, "score": score}
        for member, score in raw
        if score > 0
    ]


@app.get("/stats")
async def stats():
    """Global counters for the dashboard. `total_edits` is the cumulative
    number of edits the pipeline has seen across all wikis since it started."""
    total = await r.get("stats:edits:total")
    return {"total_edits": int(total or 0)}


@app.get("/trending")
async def trending(n: int = 20):
    """Top-N most-edited articles right now, ranked by raw edit volume in the
    window (distinct from /leaderboard, which weights reverts). A decent proxy
    for 'what's happening on Wikipedia right now'."""
    raw = await r.zrevrange("trending", 0, n - 1, withscores=True)
    return [
        {"article": member, "edits": int(score)}
        for member, score in raw
        if score > 0
    ]


@app.get("/article/{wiki}/{title}")
async def article_stats(wiki: str, title: str):
    base = f"{wiki}:{title}"
    pipe = r.pipeline()
    pipe.zcard(f"edits:{base}")
    pipe.zcard(f"reverts:{base}")
    pipe.scard(f"editors:{base}")
    edits, reverts, editors = await pipe.execute()
    return {
        "article": base,
        "window_edits": edits,
        "window_reverts": reverts,
        "window_editors": editors,
    }


@app.get("/conflicts/history")
async def conflicts_history(n: int = 50):
    """Most recent conflict events, newest first, replayed from the capped
    Redis stream the processor writes to (this is our only datastore — no
    Postgres/separate history DB)."""
    entries = await r.xrevrange(HISTORY_STREAM, count=n)
    events = []
    for entry_id, fields in entries:
        event = dict(fields)
        for key in ("score", "ts"):
            if key in event:
                event[key] = float(event[key])
        for key in ("revert_count", "editor_count"):
            if key in event:
                event[key] = int(float(event[key]))
        event["id"] = entry_id
        events.append(event)
    return events


@app.websocket("/ws/live")
async def ws_live(ws: WebSocket):
    """Bridge Redis pub/sub 'conflicts' channel to the browser."""
    await ws.accept()
    pubsub = r.pubsub()
    await pubsub.subscribe("conflicts")
    try:
        async for message in pubsub.listen():
            if message["type"] == "message":
                await ws.send_text(message["data"])
    except WebSocketDisconnect:
        pass
    finally:
        await pubsub.unsubscribe("conflicts")
        await pubsub.close()
