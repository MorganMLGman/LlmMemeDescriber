"""Session / OAuth-state / PKCE-state stores: expiry, one-shot consumption and the Redis-backed variant."""
import fnmatch
import json
from datetime import datetime, timedelta, timezone

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from llm_memedescriber.auth import sessions
from llm_memedescriber.auth.sessions import RedisSessionManager, SessionManager


def _age(entry_holder, key, seconds, field="created_at"):
    """Pretend the stored entry was created `seconds` ago."""
    entry = entry_holder[key]
    entry[field] = datetime.now(timezone.utc) - timedelta(seconds=seconds)


class TestInMemorySessions:
    def test_expired_session_is_dropped_on_read(self):
        manager = SessionManager(expiry_seconds=60)
        sid = manager.create_session("u", {"sub": "u"})
        _age(manager._sessions, sid, 61)

        assert manager.get_session(sid) is None
        assert sid not in manager._sessions

    def test_read_refreshes_last_activity_but_not_expiry(self):
        manager = SessionManager(expiry_seconds=60)
        sid = manager.create_session("u", {"sub": "u"})
        _age(manager._sessions, sid, 30, field="last_activity")
        before = manager._sessions[sid]["last_activity"]

        assert manager.get_session(sid)["last_activity"] > before

    def test_cleanup_with_nothing_expired_keeps_everything(self):
        manager = SessionManager(expiry_seconds=60)
        sid = manager.create_session("u", {"sub": "u"})

        manager.cleanup_expired()

        assert manager.get_session(sid) is not None

    def test_session_ids_are_unique(self):
        manager = SessionManager()
        assert len({manager.create_session("u", {}) for _ in range(50)}) == 50


class TestInMemoryOAuthState:
    def test_state_is_consumed_by_the_first_verification(self):
        manager = SessionManager()
        manager.store_oauth_state("s1")

        assert manager.verify_oauth_state("s1") is True
        assert manager.verify_oauth_state("s1") is False

    def test_unknown_state_is_rejected_before_and_after_any_state_was_stored(self):
        manager = SessionManager()
        assert manager.verify_oauth_state("nope") is False   # nothing stored yet
        manager.store_oauth_state("other")
        assert manager.verify_oauth_state("nope") is False

    def test_expired_state_is_rejected_and_removed(self):
        manager = SessionManager()
        manager.store_oauth_state("s1")
        manager._oauth_states["s1"] = datetime.now(timezone.utc) - timedelta(seconds=301)

        assert manager.verify_oauth_state("s1") is False
        assert "s1" not in manager._oauth_states

    def test_several_states_live_side_by_side(self):
        manager = SessionManager()
        manager.store_oauth_state("a")
        manager.store_oauth_state("b")

        assert manager.verify_oauth_state("b") is True
        assert manager.verify_oauth_state("a") is True

    def test_state_just_inside_the_window_is_accepted(self):
        manager = SessionManager()
        manager.store_oauth_state("s1")
        manager._oauth_states["s1"] = datetime.now(timezone.utc) - timedelta(seconds=290)

        assert manager.verify_oauth_state("s1") is True


class TestInMemoryPkceState:
    def test_pkce_data_round_trips_once(self):
        manager = SessionManager()
        manager.store_pkce_state("s1", {"code_verifier": "v"})

        assert manager.get_pkce_state("s1") == {"code_verifier": "v"}
        assert manager.get_pkce_state("s1") is None

    def test_several_pkce_states_live_side_by_side(self):
        manager = SessionManager()
        manager.store_pkce_state("a", {"code_verifier": "va"})
        manager.store_pkce_state("b", {"code_verifier": "vb"})

        assert manager.get_pkce_state("b") == {"code_verifier": "vb"}
        assert manager.get_pkce_state("a") == {"code_verifier": "va"}

    def test_unknown_state_returns_none_before_and_after_any_state_was_stored(self):
        manager = SessionManager()
        assert manager.get_pkce_state("nope") is None
        manager.store_pkce_state("other", {"code_verifier": "v"})
        assert manager.get_pkce_state("nope") is None

    def test_expired_pkce_data_is_not_returned(self):
        manager = SessionManager()
        manager.store_pkce_state("s1", {"code_verifier": "v"})
        _age(manager._pkce_states, "s1", 301)

        assert manager.get_pkce_state("s1") is None
        assert "s1" not in manager._pkce_states


class FakeRedis:
    """The slice of redis-py the session manager uses. Set `fail` to make every call raise that error."""

    def __init__(self):
        self.data = {}
        self.ttls = {}
        self.fail = None

    def _check(self):
        if self.fail:
            raise self.fail

    def ping(self):
        self._check()
        return True

    def setex(self, key, ttl, value):
        self._check()
        self.data[key] = value
        self.ttls[key] = ttl

    def get(self, key):
        self._check()
        return self.data.get(key)

    def expire(self, key, ttl):
        self._check()
        self.ttls[key] = ttl

    def delete(self, key):
        self._check()
        existed = key in self.data
        self.data.pop(key, None)
        return int(existed)

    def scan(self, cursor, match=None, count=None):
        self._check()
        return 0, [k for k in self.data if fnmatch.fnmatch(k, match or "*")]


@pytest.fixture
def fake_redis(monkeypatch):
    fake = FakeRedis()
    monkeypatch.setattr(sessions.redis, "from_url", lambda *a, **kw: fake)
    return fake


@pytest.fixture
def manager(fake_redis):
    return RedisSessionManager("redis://x", "pw", expiry_seconds=120)


DOWN = RedisConnectionError("down")


def test_constructor_fails_loudly_when_redis_is_unreachable(fake_redis):
    fake_redis.fail = DOWN

    with pytest.raises(RedisConnectionError):
        RedisSessionManager("redis://x", "pw")


def test_session_round_trip_stores_json_with_expiry(manager, fake_redis):
    sid = manager.create_session("u1", {"sub": "u1", "email": "u@x"})

    assert fake_redis.ttls[f"session:{sid}"] == 120
    assert json.loads(fake_redis.data[f"session:{sid}"])["user_id"] == "u1"
    assert manager.get_session(sid)["user_info"] == {"sub": "u1", "email": "u@x"}


def test_reading_a_session_slides_its_ttl(manager, fake_redis):
    sid = manager.create_session("u1", {})
    fake_redis.ttls[f"session:{sid}"] = 5

    manager.get_session(sid)

    assert fake_redis.ttls[f"session:{sid}"] == 120


def test_unknown_session_is_none(manager):
    assert manager.get_session("missing") is None


def test_revoke_deletes_once(manager):
    sid = manager.create_session("u1", {})

    assert manager.revoke_session(sid) is True
    assert manager.revoke_session(sid) is False
    assert manager.get_session(sid) is None


def test_stats_cache_round_trip_and_miss(manager, fake_redis):
    assert manager.get_cached_stats() is None   # miss

    assert manager.cache_stats({"memes": 3}, ttl_seconds=30) is True

    assert fake_redis.ttls["cache:stats"] == 30
    assert manager.get_cached_stats() == {"memes": 3}


def test_cleanup_counts_only_sessions_and_survives_an_empty_store(manager, fake_redis, caplog):
    caplog.set_level("DEBUG", logger=sessions.logger.name)
    manager.cleanup_expired()   # nothing stored: no log line
    assert "Active sessions" not in caplog.text

    manager.create_session("u1", {})
    manager.create_session("u2", {})
    manager.store_oauth_state("not-a-session")
    manager.cleanup_expired()

    assert "Active sessions in Redis: 2" in caplog.text


def test_oauth_state_is_consumed_once(manager, fake_redis):
    assert manager.store_oauth_state("s1", ttl_seconds=45) is True
    assert fake_redis.ttls["oauth_state:s1"] == 45

    assert manager.verify_oauth_state("s1") is True
    assert manager.verify_oauth_state("s1") is False
    assert manager.verify_oauth_state("never-stored") is False


def test_pkce_state_round_trips_once(manager, fake_redis):
    assert manager.store_pkce_state("s1", {"code_verifier": "v"}) is True

    assert manager.get_pkce_state("s1") == {"code_verifier": "v"}
    assert manager.get_pkce_state("s1") is None


def test_create_session_does_not_hide_a_redis_outage(manager, fake_redis):
    fake_redis.fail = DOWN

    with pytest.raises(RedisConnectionError):
        manager.create_session("u", {})


@pytest.mark.parametrize("call, expected", [
    (lambda m: m.revoke_session("x"), False),
    (lambda m: m.cache_stats({"a": 1}), False),
    (lambda m: m.get_cached_stats(), None),
    (lambda m: m.store_oauth_state("s"), False),
    (lambda m: m.verify_oauth_state("s"), False),
    (lambda m: m.store_pkce_state("s", {"code_verifier": "v"}), False),
    (lambda m: m.get_pkce_state("s"), None),
    (lambda m: m.get_session("s"), None),
    (lambda m: m.cleanup_expired(), None),
], ids=["revoke", "cache_stats", "get_stats", "store_oauth", "verify_oauth", "store_pkce", "get_pkce", "get_session",
        "cleanup"])
def test_redis_outage_is_reported_not_raised(manager, fake_redis, call, expected):
    fake_redis.fail = DOWN

    assert call(manager) is expected
