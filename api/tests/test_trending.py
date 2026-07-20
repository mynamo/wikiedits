from fastapi.testclient import TestClient

from wikiedits_api import main as api_main
from wikiedits_api.main import app

client = TestClient(app)


class FakeAsyncRedis:
    def __init__(self, ranking):
        self._ranking = ranking  # list of (member, score), already sorted desc

    async def zrevrange(self, name, start, end, withscores=False):
        sliced = self._ranking[start : end + 1]
        if withscores:
            return sliced
        return [m for m, _ in sliced]


def test_trending_returns_edit_counts(monkeypatch):
    ranking = [("enwiki:Hot", 42.0), ("enwiki:Warm", 10.0)]
    monkeypatch.setattr(api_main, "r", FakeAsyncRedis(ranking))

    resp = client.get("/trending")
    assert resp.status_code == 200
    assert resp.json() == [
        {"article": "enwiki:Hot", "edits": 42},
        {"article": "enwiki:Warm", "edits": 10},
    ]


def test_trending_omits_zero_score_entries(monkeypatch):
    ranking = [("enwiki:Hot", 3.0), ("enwiki:Cold", 0.0)]
    monkeypatch.setattr(api_main, "r", FakeAsyncRedis(ranking))

    resp = client.get("/trending?n=5")
    assert resp.status_code == 200
    assert resp.json() == [{"article": "enwiki:Hot", "edits": 3}]
