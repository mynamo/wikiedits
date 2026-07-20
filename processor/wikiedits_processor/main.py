"""
Processor service: consumes raw edits from Kafka, detects reverts, maintains
per-article sliding-window conflict scores in Redis, and emits conflict
events when an article crosses the "edit war" threshold.

Conflict scoring (v1, deliberately simple — tune later):
    score = reverts_in_window * 3 + distinct_editors_in_window
    An article is "in conflict" when score >= CONFLICT_THRESHOLD
    within a WINDOW_SECONDS sliding window.

Redis data model:
    zset    edits:{wiki}:{title}    -> member=rev_id,   score=timestamp
    zset    reverts:{wiki}:{title}  -> member=rev_id,   score=timestamp
    set     editors:{wiki}:{title}  -> editor names (EXPIREd with window)
    zset    leaderboard              -> member=wiki:title, score=conflict score
    zset    trending                 -> member=wiki:title, score=edits in window
    str     stats:edits:total        -> cumulative count of every edit seen (all wikis)
    pub/sub channel "conflicts"      -> JSON conflict events for the API's WebSocket
    stream  conflicts:history        -> capped append-only log of conflict events,
                                        for replay/history (no Postgres — Redis is
                                        the only datastore)
"""

import json
import logging
import os
import re
import time

import redis
from confluent_kafka import Consumer, KafkaError

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("processor")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC_RAW", "wiki.raw-edits")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

WINDOW_SECONDS = int(os.getenv("WINDOW_SECONDS", "3600"))     # 1h sliding window
CONFLICT_THRESHOLD = float(os.getenv("CONFLICT_THRESHOLD", "8"))
ONLY_WIKI = os.getenv("ONLY_WIKI", "enwiki")                   # start focused; "" = all wikis

HISTORY_STREAM = "conflicts:history"
HISTORY_MAXLEN = int(os.getenv("HISTORY_MAXLEN", "10000"))    # capped log, not unbounded storage

TOTAL_EDITS_KEY = "stats:edits:total"    # cumulative count of every edit seen worldwide

# Revert detection. In theory MediaWiki tags undo/rollback edits for us, but
# the `mediawiki.recentchange` SSE stream does NOT carry a `tags` field, so in
# practice we fall back to matching the edit summary. MediaWiki's undo/rollback
# UI writes recognisable comments ("Reverted edits by...", "Undid revision...",
# "Restored revision..."). Manual reverts with no telltale comment still need
# SHA1 comparison via the Action API — that's Phase 5.
REVERT_TAGS = {"mw-undo", "mw-rollback", "mw-manual-revert"}
REVERT_COMMENT_RE = re.compile(
    r"\b(?:reverted|undid revision|restored revision|rollback|reverting)\b",
    re.IGNORECASE,
)


def is_revert(change: dict) -> bool:
    if REVERT_TAGS & set(change.get("tags") or []):
        return True
    return bool(REVERT_COMMENT_RE.search(change.get("comment") or ""))


def article_keys(wiki: str, title: str) -> dict:
    base = f"{wiki}:{title}"
    return {
        "edits": f"edits:{base}",
        "reverts": f"reverts:{base}",
        "editors": f"editors:{base}",
        "id": base,
    }


def process_edit(r: redis.Redis, change: dict) -> None:
    # Count every edit that reaches us (all wikis, bots included) before any
    # filtering — this powers the "edits worldwide" stat on the dashboard.
    r.incr(TOTAL_EDITS_KEY)

    wiki = change.get("wiki", "")
    if ONLY_WIKI and wiki != ONLY_WIKI:
        return
    if change.get("bot"):
        return  # bot edits are noise for conflict detection

    title = change.get("title", "")
    now = time.time()
    keys = article_keys(wiki, title)
    rev_id = str(change.get("revision", {}).get("new", now))
    revert = is_revert(change)

    pipe = r.pipeline()
    cutoff = now - WINDOW_SECONDS

    pipe.zadd(keys["edits"], {rev_id: now})
    pipe.zremrangebyscore(keys["edits"], 0, cutoff)
    pipe.expire(keys["edits"], WINDOW_SECONDS)

    if revert:
        pipe.zadd(keys["reverts"], {rev_id: now})
    pipe.zremrangebyscore(keys["reverts"], 0, cutoff)
    pipe.expire(keys["reverts"], WINDOW_SECONDS)

    editor = change.get("user", "?")
    pipe.sadd(keys["editors"], editor)
    pipe.expire(keys["editors"], WINDOW_SECONDS)

    pipe.zcard(keys["reverts"])
    pipe.scard(keys["editors"])
    pipe.zcard(keys["edits"])
    results = pipe.execute()

    revert_count, editor_count, edit_count = results[-3], results[-2], results[-1]
    score = revert_count * 3 + editor_count

    r.zadd("leaderboard", {keys["id"]: score})
    # "Trending" = raw edit volume in the window (distinct from the conflict
    # leaderboard, which weights reverts). Good proxy for "what's happening now".
    r.zadd("trending", {keys["id"]: edit_count})

    if score >= CONFLICT_THRESHOLD and revert_count >= 2:
        event = {
            "wiki": wiki,
            "title": title,
            "score": score,
            "revert_count": revert_count,
            "editor_count": editor_count,
            "trigger_editor": editor,
            "ts": now,
        }
        r.publish("conflicts", json.dumps(event))
        r.xadd(HISTORY_STREAM, event, maxlen=HISTORY_MAXLEN, approximate=True)
        log.warning("CONFLICT %s (score=%.1f, reverts=%d, editors=%d)", title, score, revert_count, editor_count)


def _on_assign(consumer: Consumer, partitions) -> None:
    log.info("Assigned partitions: %s", [(p.topic, p.partition) for p in partitions])


def handle_message(msg, r: redis.Redis) -> None:
    """Handle one poll() result: a real Kafka-level error, an expected
    end-of-partition marker, or a message to decode and process."""
    if msg.error():
        if msg.error().code() == KafkaError._PARTITION_EOF:
            return
        log.error("Kafka error: %s", msg.error())
        return
    try:
        change = json.loads(msg.value())
        process_edit(r, change)
    except Exception:  # noqa: BLE001
        log.exception("Failed processing message")


def run(consumer: Consumer, r: redis.Redis) -> None:
    consumer.subscribe([TOPIC], on_assign=_on_assign)
    log.info("Consuming %s -> conflict detection (window=%ss, threshold=%s)", TOPIC, WINDOW_SECONDS, CONFLICT_THRESHOLD)

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        handle_message(msg, r)


if __name__ == "__main__":
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": "conflict-detector",
            "auto.offset.reset": "latest",
        }
    )
    r = redis.from_url(REDIS_URL, decode_responses=True)
    try:
        run(consumer, r)
    except KeyboardInterrupt:
        log.info("Interrupted; closing consumer")
    finally:
        consumer.close()
