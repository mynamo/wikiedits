from fastapi.testclient import TestClient

from wikiedits_api import main as api_main
from wikiedits_api.main import app

client = TestClient(app)


class FakeAsyncRedis:
    def __init__(self, entries):
        self._entries = entries

    async def xrevrange(self, name, count=None):
        entries = self._entries
        if count is not None:
            entries = entries[:count]
        return entries


def test_conflicts_history_returns_typed_fields(monkeypatch):
    entries = [
        (
            "1690000000000-0",
            {
                "wiki": "enwiki",
                "title": "A",
                "score": "8.0",
                "revert_count": "2",
                "editor_count": "2",
                "trigger_editor": "bob",
                "ts": "1690000000.123",
            },
        ),
    ]
    monkeypatch.setattr(api_main, "r", FakeAsyncRedis(entries))

    resp = client.get("/conflicts/history")
    assert resp.status_code == 200
    assert resp.json() == [
        {
            "wiki": "enwiki",
            "title": "A",
            "score": 8.0,
            "revert_count": 2,
            "editor_count": 2,
            "trigger_editor": "bob",
            "ts": 1690000000.123,
            "id": "1690000000000-0",
        }
    ]


def test_conflicts_history_passes_n_through_to_stream_query(monkeypatch):
    calls = []

    class RecordingFakeRedis(FakeAsyncRedis):
        async def xrevrange(self, name, count=None):
            calls.append((name, count))
            return await super().xrevrange(name, count=count)

    monkeypatch.setattr(api_main, "r", RecordingFakeRedis([]))

    resp = client.get("/conflicts/history?n=5")
    assert resp.status_code == 200
    assert resp.json() == []
    assert calls == [(api_main.HISTORY_STREAM, 5)]
