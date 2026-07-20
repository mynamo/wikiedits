import json

import fakeredis
import pytest
from confluent_kafka import KafkaError

from wikiedits_processor import main as proc_main


@pytest.fixture
def r():
    return fakeredis.FakeStrictRedis(decode_responses=True)


def spy_publish(r):
    """Wrap r.publish so tests can assert what was published, while still
    exercising the real fakeredis pub/sub code path."""
    calls = []
    original = r.publish

    def wrapped(channel, message):
        calls.append((channel, message))
        return original(channel, message)

    r.publish = wrapped
    return calls


def edit(wiki="enwiki", title="Some_Article", user="alice", bot=False, tags=None, comment="", rev=1):
    return {
        "wiki": wiki,
        "title": title,
        "user": user,
        "bot": bot,
        "tags": tags or [],
        "comment": comment,
        "revision": {"old": rev - 1, "new": rev},
    }


def test_article_keys_format():
    keys = proc_main.article_keys("enwiki", "Some_Article")
    assert keys == {
        "edits": "edits:enwiki:Some_Article",
        "reverts": "reverts:enwiki:Some_Article",
        "editors": "editors:enwiki:Some_Article",
        "id": "enwiki:Some_Article",
    }


def test_process_edit_skips_non_matching_wiki(r, monkeypatch):
    monkeypatch.setattr(proc_main, "ONLY_WIKI", "enwiki")
    proc_main.process_edit(r, edit(wiki="dewiki"))
    assert r.zcard("edits:dewiki:Some_Article") == 0
    assert r.zscore("leaderboard", "dewiki:Some_Article") is None


def test_total_edits_counter_counts_everything_before_filtering(r, monkeypatch):
    monkeypatch.setattr(proc_main, "ONLY_WIKI", "enwiki")
    proc_main.process_edit(r, edit(wiki="enwiki", user="alice"))   # kept
    proc_main.process_edit(r, edit(wiki="dewiki", user="bob"))     # filtered (wiki)
    proc_main.process_edit(r, edit(wiki="enwiki", bot=True))       # filtered (bot)

    # All three still count toward the worldwide total.
    assert r.get(proc_main.TOTAL_EDITS_KEY) == "3"


def test_process_edit_skips_bot_edits(r, monkeypatch):
    monkeypatch.setattr(proc_main, "ONLY_WIKI", "enwiki")
    proc_main.process_edit(r, edit(bot=True))
    assert r.zcard("edits:enwiki:Some_Article") == 0


def test_process_edit_records_edit_and_editor(r, monkeypatch):
    monkeypatch.setattr(proc_main, "ONLY_WIKI", "enwiki")
    proc_main.process_edit(r, edit(user="alice", rev=1))

    assert r.zcard("edits:enwiki:Some_Article") == 1
    assert r.sismember("editors:enwiki:Some_Article", "alice")
    # 0 reverts * 3 + 1 distinct editor = 1
    assert r.zscore("leaderboard", "enwiki:Some_Article") == 1


def test_process_edit_detects_revert_via_tags(r, monkeypatch):
    monkeypatch.setattr(proc_main, "ONLY_WIKI", "enwiki")
    proc_main.process_edit(r, edit(user="alice", tags=["mw-undo"], rev=1))
    assert r.zcard("reverts:enwiki:Some_Article") == 1


def test_process_edit_ignores_non_revert_tags(r, monkeypatch):
    monkeypatch.setattr(proc_main, "ONLY_WIKI", "enwiki")
    proc_main.process_edit(r, edit(user="alice", tags=["wikieditor"], rev=1))
    assert r.zcard("reverts:enwiki:Some_Article") == 0


@pytest.mark.parametrize(
    "comment",
    [
        "Reverted edits by [[Special:Contributions/1.2.3.4|1.2.3.4]] to last version",
        "Undid revision 1364952295 by Someone",
        "Restored revision 1309651611 by Someone",
        "Reverting possible vandalism",
    ],
)
def test_process_edit_detects_revert_via_comment(r, monkeypatch, comment):
    monkeypatch.setattr(proc_main, "ONLY_WIKI", "enwiki")
    proc_main.process_edit(r, edit(user="alice", comment=comment, rev=1))
    assert r.zcard("reverts:enwiki:Some_Article") == 1


def test_process_edit_ignores_ordinary_comment(r, monkeypatch):
    monkeypatch.setattr(proc_main, "ONLY_WIKI", "enwiki")
    proc_main.process_edit(r, edit(user="alice", comment="Added a citation and fixed a typo", rev=1))
    assert r.zcard("reverts:enwiki:Some_Article") == 0


def test_process_edit_updates_trending_by_edit_volume(r, monkeypatch):
    monkeypatch.setattr(proc_main, "ONLY_WIKI", "enwiki")
    proc_main.process_edit(r, edit(user="alice", rev=1))
    proc_main.process_edit(r, edit(user="bob", rev=2))
    proc_main.process_edit(r, edit(title="Quiet_Article", user="carol", rev=3))

    # Some_Article had 2 edits, Quiet_Article had 1.
    assert r.zscore("trending", "enwiki:Some_Article") == 2
    assert r.zscore("trending", "enwiki:Quiet_Article") == 1
    top = r.zrevrange("trending", 0, 0)
    assert top == ["enwiki:Some_Article"]


def test_process_edit_publishes_conflict_when_threshold_crossed(r, monkeypatch):
    monkeypatch.setattr(proc_main, "ONLY_WIKI", "enwiki")
    monkeypatch.setattr(proc_main, "CONFLICT_THRESHOLD", 8)
    calls = spy_publish(r)

    # Two reverts by two different editors: score = 2*3 + 2 = 8 >= threshold, reverts >= 2
    proc_main.process_edit(r, edit(user="alice", tags=["mw-undo"], rev=1))
    proc_main.process_edit(r, edit(user="bob", tags=["mw-rollback"], rev=2))

    assert len(calls) == 1
    channel, message = calls[0]
    assert channel == "conflicts"
    event = json.loads(message)
    assert event["wiki"] == "enwiki"
    assert event["title"] == "Some_Article"
    assert event["revert_count"] == 2
    assert event["editor_count"] == 2
    assert event["score"] == 8

    history = r.xrange(proc_main.HISTORY_STREAM)
    assert len(history) == 1
    _, fields = history[0]
    assert fields["title"] == "Some_Article"
    assert fields["revert_count"] == "2"


def test_process_edit_no_conflict_below_threshold(r, monkeypatch):
    monkeypatch.setattr(proc_main, "ONLY_WIKI", "enwiki")
    monkeypatch.setattr(proc_main, "CONFLICT_THRESHOLD", 8)
    calls = spy_publish(r)

    proc_main.process_edit(r, edit(user="alice", tags=["mw-undo"], rev=1))

    assert calls == []


class FakeError:
    def __init__(self, code):
        self._code = code

    def code(self):
        return self._code

    def __str__(self):
        return f"FakeError({self._code})"


class FakeMsg:
    def __init__(self, value=None, error=None):
        self._value = value
        self._error = error

    def value(self):
        return self._value

    def error(self):
        return self._error


def test_handle_message_processes_valid_message(r, monkeypatch):
    monkeypatch.setattr(proc_main, "ONLY_WIKI", "enwiki")
    msg = FakeMsg(value=json.dumps(edit(user="alice")).encode())
    proc_main.handle_message(msg, r)
    assert r.zcard("edits:enwiki:Some_Article") == 1


def test_handle_message_ignores_partition_eof(r):
    msg = FakeMsg(error=FakeError(KafkaError._PARTITION_EOF))
    proc_main.handle_message(msg, r)  # should not raise


def test_handle_message_logs_real_kafka_error_without_crashing(r):
    msg = FakeMsg(error=FakeError(KafkaError._TRANSPORT))
    proc_main.handle_message(msg, r)  # should not raise


def test_handle_message_catches_bad_json_without_crashing(r):
    msg = FakeMsg(value=b"not json")
    proc_main.handle_message(msg, r)  # should not raise
