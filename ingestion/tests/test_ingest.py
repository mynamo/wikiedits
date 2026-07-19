import json

import pytest

from wikiedits_ingest import main as ingest_main


class FakeEvent:
    def __init__(self, event, data):
        self.event = event
        self.data = data


class FakeSSEClient:
    def __init__(self, events):
        self._events = events

    def events(self):
        return iter(self._events)


class FakeResponse:
    def raise_for_status(self):
        pass


class FakeProducer:
    def __init__(self, fail_times=0):
        self.produced = []
        self.polls = 0
        self.flushes = []
        self._fail_times = fail_times

    def produce(self, topic, key, value, callback=None):
        if self._fail_times > 0:
            self._fail_times -= 1
            raise BufferError("queue full")
        self.produced.append((topic, key, value))

    def poll(self, timeout=0):
        self.polls += 1

    def flush(self, timeout=0):
        self.flushes.append(timeout)


@pytest.mark.parametrize(
    "change_type,expected",
    [("edit", True), ("new", True), ("categorize", False), ("log", False)],
)
def test_should_keep(change_type, expected):
    assert ingest_main.should_keep({"type": change_type}) is expected


def test_make_key_uses_wiki_and_title():
    change = {"wiki": "enwiki", "title": "Python (programming language)"}
    assert ingest_main.make_key(change) == "enwiki:Python (programming language)"


def test_make_key_defaults_missing_fields():
    assert ingest_main.make_key({}) == "?:?"


def test_produce_with_retry_backs_off_on_buffer_error():
    producer = FakeProducer(fail_times=2)
    ingest_main.produce_with_retry(producer, "topic", "key", b"value")

    assert producer.produced == [("topic", b"key", b"value")]
    assert producer.polls == 2  # one backoff poll per failed attempt


def test_run_filters_events_and_produces_kept_ones(monkeypatch):
    events = [
        FakeEvent("message", json.dumps({"type": "edit", "wiki": "enwiki", "title": "A"})),
        FakeEvent("message", json.dumps({"type": "categorize", "wiki": "enwiki", "title": "B"})),
        FakeEvent("message", "not json"),
        FakeEvent("other", json.dumps({"type": "edit", "wiki": "enwiki", "title": "C"})),
        FakeEvent("message", json.dumps({"type": "new", "wiki": "dewiki", "title": "D"})),
    ]

    monkeypatch.setattr(ingest_main.requests, "get", lambda *a, **k: FakeResponse())
    monkeypatch.setattr(ingest_main, "SSEClient", lambda response: FakeSSEClient(events))

    producer = FakeProducer()
    ingest_main.run(producer)

    keys = [key.decode() for _, key, _ in producer.produced]
    assert keys == ["enwiki:A", "dewiki:D"]
