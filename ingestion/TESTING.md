# Testing the ingestion service

## 1. Setup

```bash
cd "wikiedits"                 # repo root
python3 -m venv .venv
source .venv/bin/activate
pip install -r ingestion/requirements-dev.txt
```

## 2. Unit tests (no Docker, no network)

Cover event filtering (`should_keep`), key construction (`make_key`, the
`wiki:title` partition key), and the BufferError backoff/retry logic in
`produce_with_retry`, using fakes for `SSEClient` and the Kafka `Producer`.

```bash
python -m pytest ingestion/tests -v
```

Expect 8 passed.

## 3. Integration test (real Kafka + live Wikimedia stream)

This runs the actual ingestion service against the public Wikimedia
`recentchange` firehose and confirms events really land on the Kafka topic
with the expected `wiki:title` keys.

**a. Start Docker Desktop, then bring up Kafka:**

```bash
docker compose -f infra/docker-compose.yml up -d kafka
```

Wait ~10-15s for the broker to finish starting, then check it's healthy:

```bash
docker compose -f infra/docker-compose.yml ps
docker logs wikiedits-kafka --tail 20
```

**b. In one terminal, run the ingestion service:**

```bash
source .venv/bin/activate
python -m ingestion.wikiedits_ingest.main
```

You should see log lines like:

```
INFO Connecting to https://stream.wikimedia.org/v2/stream/recentchange
INFO Produced 500 events (last: enwiki:Some_Article)
```

Let it run for 10-20 seconds (Wikipedia's firehose is high-volume, so this
is enough to accumulate a few hundred events), then leave it running or
stop it with `Ctrl+C` — it flushes the producer before exiting.

**c. In a second terminal, watch the topic with Kafka's console consumer:**

```bash
docker exec -it wikiedits-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic wiki.raw-edits \
  --property print.key=true \
  --property key.separator=" | " \
  --from-beginning \
  --max-messages 10
```

**What to check:**
- Messages appear (confirms ingestion → Kafka is actually wired up).
- Each key looks like `enwiki:Some_Article_Title` — confirms the
  `wiki:title` partitioning key is being set correctly.
- The value is the raw Wikimedia JSON event (`type`, `title`, `wiki`,
  `user`, `revision`, `tags`, etc.) — confirms no data is being mangled in
  transit.

**d. Confirm partition assignment (optional, but proves the partitioning
claim from the design doc):**

```bash
docker exec -it wikiedits-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic wiki.raw-edits \
  --property print.key=true \
  --property print.partition=true \
  --from-beginning \
  --max-messages 30
```

Look for the same key (same article) appearing more than once — it should
always show the same partition number, while different articles may land
on different partitions.

**e. Tear down:**

```bash
docker compose -f infra/docker-compose.yml down
```

## 4. Manual failure-mode checks

- **Kill Kafka mid-stream** (`docker stop wikiedits-kafka`) while ingestion
  is running — it should log delivery failures via `delivery_report` but
  keep running rather than crashing.
- **Ctrl+C the ingestion process** — it should log "Interrupted; flushing
  producer before exit" and exit cleanly rather than hanging.
