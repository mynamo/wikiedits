from fastapi.testclient import TestClient

from wikiedits_api import main as api_main
from wikiedits_api.main import app

client = TestClient(app)


class FakeAsyncRedis:
    def __init__(self, value):
        self._value = value

    async def get(self, name):
        return self._value


def test_stats_returns_total_edits(monkeypatch):
    monkeypatch.setattr(api_main, "r", FakeAsyncRedis("12345"))
    resp = client.get("/stats")
    assert resp.status_code == 200
    assert resp.json() == {"total_edits": 12345}


def test_stats_defaults_to_zero_when_counter_missing(monkeypatch):
    monkeypatch.setattr(api_main, "r", FakeAsyncRedis(None))
    resp = client.get("/stats")
    assert resp.status_code == 200
    assert resp.json() == {"total_edits": 0}
