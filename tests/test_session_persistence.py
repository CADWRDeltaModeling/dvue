import asyncio
from types import SimpleNamespace
from uuid import uuid4

import panel as pn
import pytest

from dvue import session_persistence as sp
from dvue.session_persistence import SessionManager


class BrokenCache:
    def get(self, *args, **kwargs):
        raise OSError("database unavailable")

    def set(self, *args, **kwargs):
        raise OSError("database unavailable")


def test_session_manager_tolerates_unavailable_disk_cache():
    manager = SessionManager(persist=False)
    manager._session_cache = BrokenCache()

    assert manager.load_state("user") == {}
    manager.save_state("user", {"selection": [1]})


# ── an unopenable session cache must not abort the app ───────────────────────


def _failing_cache(monkeypatch, error, fail_times=None):
    """Make diskcache.Cache raise *error* (always, or *fail_times* times)."""
    import diskcache

    calls = []

    def fake_cache(path, *args, **kwargs):
        calls.append(path)
        if fail_times is None or len(calls) <= fail_times:
            raise error
        return BrokenCache()

    monkeypatch.setattr(diskcache, "Cache", fake_cache)
    monkeypatch.setattr(sp.time, "sleep", lambda seconds: None)
    return calls


def test_unopenable_session_cache_disables_persistence_instead_of_crashing(
    monkeypatch, tmp_path
):
    import sqlite3

    # The exact failure that crashed the Azure container on startup when two
    # containers overlapped on the shared folder.
    calls = _failing_cache(monkeypatch, sqlite3.OperationalError("unable to open database file"))

    manager = SessionManager(persist=True, cache_dir=tmp_path)

    assert manager._session_cache is None
    assert len(calls) == 3  # retried before giving up
    assert manager.load_state("user") == {}
    manager.save_state("user", {"selection": [1]})  # still a no-op, not an error


def test_transient_session_cache_error_is_retried(monkeypatch, tmp_path):
    import sqlite3

    calls = _failing_cache(
        monkeypatch, sqlite3.OperationalError("database is locked"), fail_times=1
    )

    manager = SessionManager(persist=True, cache_dir=tmp_path)

    assert manager._session_cache is not None
    assert len(calls) == 2


def test_session_cache_directory_errors_are_also_tolerated(monkeypatch, tmp_path):
    from pathlib import Path

    def no_mkdir(self, *args, **kwargs):
        raise PermissionError("read-only share")

    monkeypatch.setattr(sp.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(Path, "mkdir", no_mkdir)

    assert SessionManager(persist=True, cache_dir=tmp_path / "x")._session_cache is None


# ── bounded registry ─────────────────────────────────────────────────────────


def test_registry_is_capped_for_many_cookieless_users():
    manager = SessionManager(max_entries=8, registry_ttl=None)

    # Every cookie-less request is a "new user" with its own uuid.
    for _ in range(500):
        manager.set_entry(
            manager.make_reg_key(uuid4().hex, "newui"), {"ui": object()},
            evict_on_destroy=False,
        )

    assert manager.registry_size == 8


def test_registry_evicts_least_recently_used_first():
    manager = SessionManager(max_entries=2, registry_ttl=None)
    manager.set_entry("a", {"n": 1}, evict_on_destroy=False)
    manager.set_entry("b", {"n": 2}, evict_on_destroy=False)
    manager.get_entry("a")  # "a" is now the most recent
    manager.set_entry("c", {"n": 3}, evict_on_destroy=False)

    assert manager.get_entry("b") is None
    assert manager.get_entry("a") == {"n": 1}
    assert manager.get_entry("c") == {"n": 3}


def test_registry_entries_expire(monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(sp.time, "monotonic", lambda: clock[0])
    manager = SessionManager(registry_ttl=60)
    manager.set_entry("user:newui", {"ui": 1}, evict_on_destroy=False)

    clock[0] += 30
    assert manager.get_entry("user:newui") == {"ui": 1}  # a hit refreshes it
    clock[0] += 61
    assert manager.get_entry("user:newui") is None
    assert manager.registry_size == 0


def test_evict_only_removes_the_entry_a_session_owns():
    manager = SessionManager()
    old, new = {"ui": "old"}, {"ui": "new"}
    manager.set_entry("user:newui", old, evict_on_destroy=False)
    manager.set_entry("user:newui", new, evict_on_destroy=False)

    manager.evict("user:newui", old)  # the old session is destroyed late

    assert manager.get_entry("user:newui") is new
    manager.evict("user:newui", new)
    assert manager.get_entry("user:newui") is None


def test_set_entry_evicts_when_the_session_is_destroyed(monkeypatch):
    callbacks = []
    monkeypatch.setattr(pn.state, "on_session_destroyed", callbacks.append)
    manager = SessionManager()
    entry = {"ui": 1}
    manager.set_entry("user:newui", entry)

    assert manager.get_entry("user:newui") is entry
    callbacks[0](SimpleNamespace())  # Bokeh destroys the session
    assert manager.registry_size == 0


def test_set_entry_outside_a_session_still_stores(monkeypatch):
    def no_session(callback):
        raise RuntimeError("no curdoc")

    monkeypatch.setattr(pn.state, "on_session_destroyed", no_session)
    manager = SessionManager()
    manager.set_entry("user:newui", {"ui": 1})

    assert manager.registry_size == 1


# ── platform probes ──────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "agent",
    ["AlwaysOn", "HealthCheck/1.0", "ReadyForRequest/1.0 (HealthCheck)", "healthcheck"],
)
def test_platform_probe_user_agents_are_recognised(agent):
    assert sp.is_platform_probe(SimpleNamespace(headers={"User-Agent": agent}))


@pytest.mark.parametrize(
    "agent",
    [None, "", "Mozilla/5.0 (Windows NT 10.0) AppleWebKit/537.36 Chrome/120 Safari/537.36"],
)
def test_browsers_and_missing_agents_are_not_probes(agent):
    headers = {} if agent is None else {"User-Agent": agent}
    assert not sp.is_platform_probe(SimpleNamespace(headers=headers))


class _FakeDocHandlerBase:
    """Stands in for Panel's DocHandler: records whether the app was served."""

    def __init__(self, user_agent, cookie=None):
        self.request = SimpleNamespace(
            headers={"User-Agent": user_agent}, cookies={}, path="/"
        )
        self._cookie = cookie
        self.status = None
        self.body = None
        self.set_cookies = []
        self.served = 0

    def get_cookie(self, name):
        return self._cookie

    def set_cookie(self, name, value, **kwargs):
        self.set_cookies.append(name)

    def set_status(self, status):
        self.status = status

    def set_header(self, *args):
        pass

    def finish(self, body=None):
        self.body = body

    async def get(self, *args, **kwargs):
        self.served += 1


def _run(user_agent, cookie=None):
    cls = sp._make_session_doc_handler(
        _FakeDocHandlerBase, "dvue_user_id", sp.DEFAULT_PROBE_USER_AGENTS
    )
    handler = cls(user_agent, cookie)
    asyncio.run(handler.get())
    return handler


def test_probe_request_is_answered_without_serving_the_app():
    handler = _run("AlwaysOn")

    assert handler.served == 0
    assert handler.status == 200 and handler.body == "ok"
    assert handler.set_cookies == []  # no user id is minted for a ping


def test_browser_request_gets_a_cookie_and_serves_the_app():
    handler = _run("Mozilla/5.0 Chrome/120")

    assert handler.served == 1
    assert handler.set_cookies == ["dvue_user_id"]
    assert handler.request.cookies["dvue_user_id"]


def test_returning_browser_keeps_its_cookie():
    handler = _run("Mozilla/5.0 Chrome/120", cookie="abc")

    assert handler.served == 1
    assert handler.set_cookies == []


def test_stateless_app_is_served_without_an_identity_cookie():
    sp._STATELESS_PATHS.clear()
    sp._STATELESS_PATHS.update({"dash"})
    try:
        cls = sp._make_session_doc_handler(
            _FakeDocHandlerBase, "dvue_user_id", sp.DEFAULT_PROBE_USER_AGENTS
        )
        handler = cls("Mozilla/5.0 Chrome/120")
        handler.request.path = "/dash/"  # trailing slash and all
        asyncio.run(handler.get())
        assert handler.served == 1 and handler.set_cookies == []
        assert "dvue_user_id" not in handler.request.cookies

        other = cls("Mozilla/5.0 Chrome/120")
        other.request.path = "/datastore"
        asyncio.run(other.get())
        assert other.set_cookies == ["dvue_user_id"]  # the stateful apps are unchanged
    finally:
        sp._STATELESS_PATHS.clear()


def test_install_replaces_the_stateless_paths_on_every_call():
    try:
        sp.install_session_handler(stateless_paths=["/a/", "b"])
        assert sp._STATELESS_PATHS == {"a", "b"}
        sp.install_session_handler(stateless_paths=["c"])
        assert sp._STATELESS_PATHS == {"c"}  # even though the handler itself is installed only once
    finally:
        sp._STATELESS_PATHS.clear()


def test_health_route_is_a_plain_tornado_handler():
    from tornado.testing import AsyncHTTPTestCase
    from tornado.web import Application

    class _Case(AsyncHTTPTestCase):
        def get_app(self):
            return Application(sp.health_patterns("/health"))

        def runTest(self):
            response = self.fetch("/health")
            assert response.code == 200 and response.body == f"ok boot={sp._PROCESS_BOOT}".encode()
            assert self.fetch("/health", method="HEAD").code == 200

    case = _Case()
    case.setUp()
    try:
        case.runTest()
    finally:
        case.tearDown()


def test_ready_route_reports_warm_up_state():
    from tornado.testing import AsyncHTTPTestCase
    from tornado.web import Application

    state = {"ready": False}

    class _Case(AsyncHTTPTestCase):
        def get_app(self):
            return Application(
                sp.health_patterns(
                    "/health",
                    ready_path="/ready",
                    is_ready=lambda: (state["ready"], "ready" if state["ready"] else "restoring cache"),
                )
            )

        def runTest(self):
            # Liveness is independent of readiness: a cold app is alive.
            assert self.fetch("/health").code == 200
            cold = self.fetch("/ready")
            assert cold.code == 503 and b"restoring cache" in cold.body
            state["ready"] = True
            warm = self.fetch("/ready")
            assert warm.code == 200 and warm.body == f"ready boot={sp._PROCESS_BOOT}".encode()
            assert self.fetch("/ready", method="HEAD").code == 200

    case = _Case()
    case.setUp()
    try:
        case.runTest()
    finally:
        case.tearDown()


def test_ready_route_treats_a_failing_check_as_not_ready():
    from tornado.testing import AsyncHTTPTestCase
    from tornado.web import Application

    def broken():
        raise RuntimeError("boom")

    class _Case(AsyncHTTPTestCase):
        def get_app(self):
            return Application(sp.health_patterns("/health", "/ready", broken))

        def runTest(self):
            response = self.fetch("/ready")
            assert response.code == 503 and b"boom" in response.body

    case = _Case()
    case.setUp()
    try:
        case.runTest()
    finally:
        case.tearDown()


def test_health_route_alone_has_no_ready_route():
    paths = [path for path, _ in sp.health_patterns("/health")]
    assert paths == ["/health"]
