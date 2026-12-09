"""dvue.session_persistence — Two-layer Panel session persistence.

Provides reusable building blocks for persisting UI state across browser
restarts and server restarts in Panel applications built with dvue.

Layer 1 — in-memory registry
    While the server is running, a returning user's browser sends the
    persistent ``dvue_user_id`` cookie → the existing manager and DataUI
    objects are reused from ``_MANAGER_REGISTRY``.  Panel automatically
    mirrors all widget state (table selection, plot tabs, param values) into
    the new Bokeh Document.  No deserialization needed.

Layer 2 — diskcache (server-restart fallback)
    After a server restart the registry is empty.  Picklable params
    (``time_range``, ``selection``) are restored from a ``diskcache.Cache``
    into a freshly constructed manager.

Typical usage in a CLI entry-point::

    from dvue.session_persistence import serve_session_app

    def my_command(files, port=0):
        def build_manager():
            return MyTimeSeriesDataUIManager(*files)

        serve_session_app(build_manager, title="My App", port=port)

The entry-point **must** be launched programmatically (``python run_server.py``
or via a CLI that calls ``pn.serve(callable)``) — **not** via ``panel serve``.
The ``install_session_handler()`` patch must execute before
``BokehServer.__init__()``, which ``panel serve`` does not guarantee.

See Also
--------
``.github/session-management.md`` and ``.github/session-persistence-plan.md``
for the full design rationale.
"""

from __future__ import annotations

import logging
from pathlib import Path
import threading
import time
from uuid import uuid4

import pandas as pd
import panel as pn

from . import mui

logger = logging.getLogger(__name__)

_handler_installed = False  # guard against double-patching

# Identifies this server process in /health and /ready responses (``boot=<epoch>``)
# so a deploy script can tell a freshly started app from the old instance that is
# still answering while the platform swaps containers.
_PROCESS_BOOT = int(time.time())

# Substrings (matched case-insensitively against the User-Agent) used by Azure
# App Service for its own requests: Always On pings ("AlwaysOn"), Health check
# pings ("HealthCheck/1.0") and the container warm-up probe
# ("ReadyForRequest/1.0 (HealthCheck)").  Azure does not document these, so the
# list is overridable via ``install_session_handler(probe_user_agents=...)``;
# the dedicated :func:`health_patterns` route is the supported way to be probed.
DEFAULT_PROBE_USER_AGENTS = ("alwayson", "healthcheck", "readyforrequest")

# Paths (without slashes, e.g. ``"d1641-compliance"``) of apps that keep no per-visitor state:
# they are served without the identity cookie.  Updated by every ``install_session_handler`` call.
_STATELESS_PATHS: set = set()


def is_stateless_request(request) -> bool:
    """True when *request* is for an app registered as stateless (it gets no identity cookie)."""
    return (request.path or "").strip("/") in _STATELESS_PATHS


def is_platform_probe(request, tokens=DEFAULT_PROBE_USER_AGENTS) -> bool:
    """Return True when *request* looks like a platform ping, not a real user."""
    user_agent = (request.headers.get("User-Agent") or "").lower()
    return bool(user_agent) and any(token in user_agent for token in tokens)


def _make_session_doc_handler(base, cookie_name, probe_tokens):
    """Build the cookie-aware document handler on top of Panel's *base*."""

    class _SessionAwareDocHandler(base):
        _COOKIE_NAME = cookie_name

        async def get(self, *args, **kwargs):
            # Platform pings must not construct (and Bokeh must not retain) a
            # full application session; answer them without touching the app.
            if is_platform_probe(self.request, probe_tokens):
                self.set_status(200)
                self.set_header("Cache-Control", "no-store")
                self.finish("ok")
                return
            if is_stateless_request(self.request):
                # No identity cookie: nothing about this visitor is stored or looked up.
                await super().get(*args, **kwargs)
                return
            user_id = self.get_cookie(self._COOKIE_NAME)
            if not user_id:
                user_id = uuid4().hex
                self.set_cookie(
                    self._COOKIE_NAME, user_id, expires_days=365, path="/"
                )
                # Inject into Tornado SimpleCookie so pn.state.cookies
                # sees the value on the very first visit, before the
                # browser has echoed the cookie back.
                self.request.cookies[self._COOKIE_NAME] = user_id
                # Cookie-less requests that are not recognised probes each
                # build a full session; log the agent so unknown platform
                # pings can be added to ``probe_user_agents``.
                logger.info(
                    "cookie-less request to %s from User-Agent %r",
                    self.request.path,
                    self.request.headers.get("User-Agent"),
                )
            await super().get(*args, **kwargs)

    return _SessionAwareDocHandler


def health_patterns(path: str = "/health", ready_path: "str | None" = None, is_ready=None) -> list:
    """Return ``extra_patterns`` for ``pn.serve`` exposing cheap health routes.

    ``path`` is a liveness route: always ``200 ok`` once the server is up.  Point
    Azure's Health check at it -- a cold app must not be restarted for being cold.

    With *ready_path* and *is_ready* a readiness route is added as well.
    ``is_ready()`` returns ``(ready, detail)``; the route answers ``200`` when
    ready and ``503`` with the detail otherwise.  Deploy scripts poll it to know
    when a restarted app is warm.

    The handlers are plain Tornado ``RequestHandler`` s that never touch
    Panel/Bokeh, so a probe costs nothing and cannot create an application
    session.
    """
    from tornado.web import RequestHandler

    boot = f"boot={_PROCESS_BOOT}"

    class _HealthHandler(RequestHandler):
        def get(self):
            self.set_header("Cache-Control", "no-store")
            self.set_header("Content-Type", "text/plain; charset=utf-8")
            self.write(f"ok {boot}")

        def head(self):
            self.set_header("Cache-Control", "no-store")

    patterns = [(path, _HealthHandler)]

    if ready_path and is_ready is not None:

        class _ReadyHandler(RequestHandler):
            def _answer(self):
                try:
                    ready, detail = is_ready()
                except Exception as exc:  # a broken check means "not ready"
                    ready, detail = False, f"readiness check failed: {exc}"
                self.set_status(200 if ready else 503)
                self.set_header("Cache-Control", "no-store")
                self.set_header("Content-Type", "text/plain; charset=utf-8")
                return f"{detail or ('ready' if ready else 'warming')} {boot}"

            def get(self):
                self.write(self._answer())

            def head(self):
                self._answer()

        patterns.append((ready_path, _ReadyHandler))
    return patterns


def install_session_handler(
    cookie_name: str = "dvue_user_id",
    probe_user_agents=DEFAULT_PROBE_USER_AGENTS,
    stateless_paths=(),
) -> None:
    """Patch Bokeh's first per-app URL handler to set a persistent user-ID cookie.

    Overrides Bokeh's ``DocHandler`` so that:

    * On first visit: a ``uuid4().hex`` value is generated, set as a
      response cookie (365-day lifetime), **and** injected into
      ``request.cookies`` so ``pn.state.cookies`` and Panel's
      ``session_key_func`` see it within the *same* HTTP request — before
      the browser has sent it back.
    * On subsequent visits: the browser sends the cookie in the request and
      it is read normally.
    * Requests from the hosting platform's own pings (Azure Always On /
      Health check, recognised by ``probe_user_agents``) get a tiny ``200 ok``
      and never build an application session.

    Must be called **before** ``pn.serve()`` / ``BokehServer.__init__()``.
    Idempotent: safe to call multiple times.

    Parameters
    ----------
    cookie_name:
        Cookie key to use.  Default ``"dvue_user_id"``.  Apps may use their
        own name (e.g. ``"myapp_user_id"``) to avoid collisions on shared
        origins.
    probe_user_agents:
        Lower-case User-Agent substrings identifying platform pings that are
        answered without building the app.
    stateless_paths:
        App paths (``"d1641-compliance"``) served without the identity cookie,
        for dashboards that keep nothing per visitor.  Replaces the previous
        set on every call, even when the handler is already installed.
    """
    global _handler_installed
    _STATELESS_PATHS.clear()
    _STATELESS_PATHS.update(str(p).strip("/") for p in stateless_paths)
    if _handler_installed:
        return
    try:
        from bokeh.server.urls import per_app_patterns
        from panel.io.server import DocHandler

        _SessionAwareDocHandler = _make_session_doc_handler(
            DocHandler, cookie_name, tuple(probe_user_agents)
        )

        # Locate DocHandler by class rather than by fixed index.
        # Older Bokeh/Panel placed DocHandler at index 0; newer Panel
        # rewrites per_app_patterns so that WSHandler is at index 0 and
        # DocHandler moves to the last position.  Patching index 0 in the
        # new layout overwrote WSHandler, causing BokehTornado to raise
        # "Couldn't find websocket path".
        for _i, _p in enumerate(per_app_patterns):
            if _p[1] is DocHandler:
                per_app_patterns[_i] = (_p[0], _SessionAwareDocHandler)
                _handler_installed = True
                break
        else:
            logger.warning(
                "dvue.session_persistence: DocHandler not found in "
                "per_app_patterns; session persistence will be disabled."
            )
    except Exception:
        logger.warning(
            "dvue.session_persistence: could not install session cookie handler; "
            "session persistence will be disabled.",
            exc_info=True,
        )


_TTL = 30 * 24 * 3600  # 30-day diskcache TTL


_SCALARS = (bool, int, float, str, type(None))


def _plain(value):
    """*value* as plain picklable Python data, or ``_SKIP`` when it is not."""
    if isinstance(value, _SCALARS):
        return value
    if isinstance(value, (list, tuple)):
        items = [_plain(v) for v in value]
        return _SKIP if any(i is _SKIP for i in items) else items
    if hasattr(value, "item") and not hasattr(value, "__len__"):  # numpy scalar
        return _plain(value.item())
    return _SKIP


_SKIP = object()


def manager_persist_params(mgr) -> list:
    """Names of the manager params a reload should bring back.

    The transform/display params of ``TimeSeriesDataUIManager`` (its URL-sync
    map) plus whatever the application lists in ``_PERSIST_PARAMS``.
    ``time_range`` is saved separately.
    """
    names = list(getattr(mgr, "_URL_PARAM_MAP", {}))
    names += [n for n in getattr(mgr, "_PERSIST_PARAMS", ()) if n not in names]
    return [n for n in names if n != "time_range" and n in mgr.param]


def _param_values(obj, names) -> dict:
    values = {}
    for name in names:
        if name not in obj.param:
            continue
        value = _plain(getattr(obj, name))
        if value is not _SKIP:
            values[name] = value
    return values


def _apply_params(obj, values) -> None:
    """Set each saved value, skipping ones the param no longer accepts."""
    for name, value in (values or {}).items():
        if name not in obj.param or obj.param[name].constant or obj.param[name].readonly:
            continue
        try:
            setattr(obj, name, value)
        except Exception:
            logger.debug(
                "dvue.session_persistence: could not restore %s=%r", name, value,
                exc_info=True,
            )


def url_query_keys(mgr) -> set:
    """Names of the URL query parameters the app reads and writes for *mgr*."""
    from .dataui import DataUI

    return set(DataUI._URL_QUERY_KEYS) | set(getattr(mgr, "_URL_PARAM_MAP", {}).values())


def location_params() -> dict:
    """The current page's query parameters (``{}`` outside a live session)."""
    try:
        location = pn.state.location
        return dict(location.query_params or {}) if location else {}
    except Exception:
        return {}


def app_url_params(mgr, query_params) -> dict:
    """The non-empty app parameters of *query_params*, as strings."""
    keys = url_query_keys(mgr)
    return {k: str(v) for k, v in (query_params or {}).items() if k in keys and v not in ("", None)}


def is_permalink(mgr, query_params, saved) -> bool:
    """True when the URL is a link someone shared, not the user's own address bar.

    The app writes the options a user changes into the URL, so a plain reload
    also carries parameters.  Those match the URL stored with the saved state
    (``saved["url"]``); anything else is a permalink and must win over saved
    state, otherwise one link would render differently for different people.
    """
    url = app_url_params(mgr, query_params)
    return bool(url) and url != (saved or {}).get("url", {})


def snapshot(mgr, ui) -> dict:
    """Return a picklable dict of the current UI state for diskcache storage.

    Only plain Python values are stored (ISO date strings, scalars, lists of
    catalog row names) — no live Panel/HoloViews/Bokeh objects.

    Parameters
    ----------
    mgr:
        A ``DataUIManager`` (or ``TimeSeriesDataUIManager``) instance.
    ui:
        The ``DataUI`` instance wrapping *mgr*.

    Returns
    -------
    dict
        ``time_range`` and ``selection`` (row positions, kept for older
        entries) plus ``mgr_params`` / ``ui_params`` (transform and display
        options), ``selection_keys`` (row names), ``map_filter_keys``, ``url`` (the app's
        query parameters, to tell a reload from a shared link),
        ``sidebar_tab`` and ``display_history`` (plots opened from the action
        bar).
    """
    tr = getattr(mgr, "time_range", None)
    tbl = getattr(ui, "display_table", None)
    tabs = getattr(ui, "_sidebar_tabs", None)
    map_keys = None
    if getattr(ui, "_map_filter_station_ids", None) is not None and hasattr(ui, "_dfcat"):
        # Row names, not station ids/index labels: those can shift when the catalog changes.
        if "name" in ui._dfcat.columns:
            map_keys = _plain(ui._dfcat["name"].tolist())
        map_keys = None if map_keys is _SKIP else map_keys
    return {
        "time_range": (
            [pd.Timestamp(tr[0]).isoformat(), pd.Timestamp(tr[1]).isoformat()]
            if tr
            else None
        ),
        "selection": list(tbl.selection or []) if tbl is not None else [],
        "selection_keys": _plain(ui.selected_row_keys()) if hasattr(ui, "selected_row_keys") else [],
        "mgr_params": _param_values(mgr, manager_persist_params(mgr)),
        "ui_params": _param_values(ui, getattr(ui, "_PERSIST_PARAMS", ())),
        "map_filter_keys": map_keys,
        "sidebar_tab": getattr(tabs, "active", None),
        "url": app_url_params(mgr, location_params()),
        "display_history": [
            {"action": h["action"], "keys": _plain(h["keys"])}
            for h in getattr(ui, "_display_history", [])
            if _plain(h["keys"]) is not _SKIP
        ],
    }


def restore(mgr, saved: dict) -> None:
    """Apply a diskcache *saved* dict to a freshly created manager.

    Call this *before* the ``DataUI`` is built: the manager's params (time
    range, transforms, and application filters such as the repository level)
    shape the catalog and the widgets.  Use :func:`restore_ui` afterwards for
    the table, map and plots.

    Safe for managers without a ``time_range`` param (e.g. those that extend
    ``DataUIManager`` directly rather than ``TimeSeriesDataUIManager``).
    """
    tr = saved.get("time_range")
    if tr and "time_range" in mgr.param:
        try:
            mgr.time_range = (
                pd.Timestamp(tr[0]).to_pydatetime(),
                pd.Timestamp(tr[1]).to_pydatetime(),
            )
        except Exception:
            logger.debug(
                "dvue.session_persistence: could not restore time_range",
                exc_info=True,
            )
    _apply_params(mgr, saved.get("mgr_params"))


def restore_ui(ui, saved: dict, closed=None) -> None:
    """Bring a ``DataUI`` that is already on its page back to the state in *saved*.

    Equivalent to :func:`restore_ui_before_render` followed by
    :func:`restore_ui_after_render`.  Prefer the two-step form with
    ``DataUI.populate_page`` (see :mod:`dvue.deferred`) so the options and
    selection are in place before the browser first renders the widgets.
    """
    restore_ui_before_render(ui, saved)
    restore_ui_after_render(ui, saved, closed)


def restore_ui_before_render(ui, saved: dict) -> None:
    """Restore the view options, map filter, table selection and sidebar tab.

    Call while the view's components exist but are not yet attached to the
    page: changing a selection of widgets the browser is already building makes
    the client raise errors, whereas initial values are simply rendered.
    """
    if not saved:
        return
    _apply_params(ui, saved.get("ui_params"))
    filter_keys = saved.get("map_filter_keys")
    if filter_keys and getattr(ui, "map_filters_table", False) and "name" in ui._dfcat.columns:
        try:
            base = ui._dfcat
            rows = base[base["name"].isin(set(filter_keys))]
            idcol = getattr(ui, "_station_id_column", None)
            if len(rows):
                ids = rows[idcol] if idcol and idcol in rows.columns else rows.index
                ui._map_filter_station_ids = set(ids.tolist())
                ui._refresh_table_with_map_filter()
        except Exception:
            logger.debug("dvue.session_persistence: could not restore map filter", exc_info=True)
    keys = saved.get("selection_keys")
    if keys:
        positions = ui.positions_for_row_keys(keys)
        if positions:
            ui.display_table.selection = positions
    tabs = getattr(ui, "_sidebar_tabs", None)
    tab = saved.get("sidebar_tab")
    if tabs is not None and isinstance(tab, int) and 0 <= tab < len(tabs):
        tabs.active = tab
    # What is re-opened is what stays in the history (and so in later snapshots).
    if getattr(ui, "_replayable_actions", None):
        ui._display_history = _plots_to_replay(ui, saved)


def _plots_to_replay(ui, saved) -> list:
    """The saved plots a reload re-opens, per ``DataUI.replay_plots``."""
    history = [dict(h) for h in (saved or {}).get("display_history") or []]
    mode = getattr(ui, "replay_plots", "last")
    if mode == "off":
        return []
    return history if mode == "all" else history[-1:]


def watch_session():
    """A ``threading.Event`` that is set when the current browser session is destroyed."""
    closed = threading.Event()
    try:
        pn.state.on_session_destroyed(lambda session_context: closed.set())
    except Exception:  # no active session (tests, scripts)
        logger.debug("could not register session-destroyed watcher", exc_info=True)
    return closed


def restore_ui_after_render(ui, saved: dict, closed=None) -> None:
    """Re-open the saved plots once the browser has rendered the page.

    Waits for the browser's own report that the page is rendered
    (``DataUI.wait_until_rendered``) rather than a fixed delay; if that never
    arrives within ``_RENDER_TIMEOUT`` it carries on, since losing the user's
    plots is worse than a race the delay only ever papered over.  Stops if the
    session is destroyed (a second reload) before it finishes, and keeps
    autosave paused meanwhile so a half-restored state is never saved.
    """
    entries = _plots_to_replay(ui, saved)
    if not entries or not getattr(ui, "_replayable_actions", None):
        return
    keys = (saved or {}).get("selection_keys") or []
    closed = closed if closed is not None else watch_session()
    ui._autosave_paused = True  # before scheduling: nothing may save a half-restored state

    async def _replay():
        finished = False
        try:
            wait = getattr(ui, "wait_until_rendered", None)
            if wait is not None and not await wait(_RENDER_TIMEOUT):
                logger.warning(
                    "dvue.session_persistence: no render report from the browser within "
                    "%.0fs; re-opening plots anyway", _RENDER_TIMEOUT,
                )
            finished = await _replay_display(ui, entries, keys, closed)
        finally:
            if finished or not closed.is_set():
                ui._autosave_paused = False
                if finished and hasattr(ui, "notify_state_changed"):
                    ui.notify_state_changed()  # save the fully restored state

    _run_async(_replay)


def _run_async(coroutine_function) -> None:
    """Schedule *coroutine_function* on the session's event loop."""
    pn.state.execute(coroutine_function)


_RENDER_TIMEOUT = 10.0  # seconds to wait for the browser's "rendered" report


def _select(ui, positions) -> None:
    if sorted(ui.display_table.selection or []) != sorted(positions):
        ui.display_table.selection = positions


async def _replay_display(ui, entries, final_keys, closed, timeout=120.0) -> bool:
    """Re-open *entries* in order, then put the selection back.

    Returns ``False`` if *closed* was set (the session went away) before it finished.
    """
    import asyncio

    for entry in entries:
        if closed.is_set():
            return False
        callback = ui._replayable_actions.get(entry["action"])
        positions = ui.positions_for_row_keys(entry["keys"])
        if callback is None or not positions:
            continue
        _select(ui, positions)
        callback(None, ui)
        waited = 0.0
        await asyncio.sleep(0.3)
        while ui._display_panel.loading and waited < timeout:
            if closed.is_set():
                return False
            await asyncio.sleep(0.3)
            waited += 0.3
    if closed.is_set():
        return False
    _select(ui, ui.positions_for_row_keys(final_keys))
    return True


def attach_autosave(mgr, ui, save) -> None:
    """Call ``save(snapshot(mgr, ui))`` whenever the persisted state changes."""
    def _save(*_events):
        if getattr(ui, "_autosave_paused", False):
            return
        try:
            save(snapshot(mgr, ui))
        except Exception:
            logger.debug("dvue.session_persistence: autosave failed", exc_info=True)

    manager_names = manager_persist_params(mgr)
    if "time_range" in mgr.param:
        manager_names.append("time_range")
    mgr.param.watch(_save, manager_names)
    ui.param.watch(
        _save,
        [n for n in getattr(ui, "_PERSIST_PARAMS", ()) if n in ui.param] + ["_state_version"],
    )
    if getattr(ui, "display_table", None) is not None:
        ui.display_table.param.watch(_save, "selection")
    tabs = getattr(ui, "_sidebar_tabs", None)
    if tabs is not None:
        tabs.param.watch(_save, "active")

def serve_session_app(
    build_manager_fn,
    title: str,
    port: int = 0,
    crs=None,
    station_id_column: str | None = None,
    cookie_name: str = "dvue_user_id",
    cache_dir: str | Path | None = None,
    persist: bool = False,
    **pn_serve_kwargs,
) -> None:
    """Launch a session-aware Panel app for a single dvue manager.

    Calls :func:`install_session_handler`, builds the per-session Bokeh app
    factory (``make_app``), and hands it to ``pn.serve()``.

    The two-layer persistence contract:

    * **Registry hit** (server running, returning user): existing ``mgr``,
      ``DataUI``, and ``VanillaTemplate`` are reused.  Only per-Document hooks
      (URL/location sync) are re-registered via ``pn.state.onload``.
    * **Registry miss** (new user or server restart): ``build_manager_fn()`` is
      called, and — when *persist* is ``True`` — diskcache params are restored
      and live-save watchers are wired via ``pn.state.onload``.

    Parameters
    ----------
    build_manager_fn:
        Zero-argument callable that constructs and returns a fresh
        ``DataUIManager`` (or subclass) instance.  Called at most once per
        unique user identity (UUID cookie).
    title:
        Browser window/tab title; also used as the URL path key
        (lower-cased, spaces → hyphens).
    port:
        TCP port for the Bokeh server.  ``0`` selects a random available port.
    crs:
        Cartopy CRS passed as ``DataUI(mgr, crs=crs)``.  ``None`` → no map.
    station_id_column:
        Column name passed as ``DataUI(mgr, station_id_column=...)``.
        ``None`` → DataUI default.
    cookie_name:
        Name of the persistent user-identity cookie.  Default
        ``"dvue_user_id"``.  Pass a custom name to avoid collisions when
        multiple dvue apps are served on the same origin.
    cache_dir:
        Directory for the diskcache session store.  Only used when *persist*
        is ``True``.  Defaults to ``~/.dvue_sessions``.
    persist:
        When ``True``, enable Layer 2 disk persistence: save/restore
        ``time_range`` and table ``selection`` across server restarts using
        diskcache.  Defaults to ``False``.
    **pn_serve_kwargs:
        Extra keyword arguments forwarded verbatim to ``pn.serve()``.

    Notes
    -----
    ``num_procs=1`` is required for Layer 1 (registry) to work: the
    ``_registry`` dict is in-process and not shared across OS processes.
    Layer 2 (diskcache) works with any ``num_procs`` because diskcache uses
    file-locking and is safe for concurrent multi-process access.
    """
    install_session_handler(cookie_name=cookie_name)

    # Suppress the harmless Bokeh race-condition noise where the browser sends
    # patch messages for model IDs that no longer exist after a document rebuild.
    class _SuppressUnknownRef(logging.Filter):
        def filter(self, record):
            return "UnknownReferenceError" not in record.getMessage()

    logging.getLogger("bokeh.server.protocol_handler").addFilter(_SuppressUnknownRef())

    # Layer 2: diskcache — only when persist=True
    if persist:
        _cache_dir = Path(cache_dir) if cache_dir else Path.home() / ".dvue_sessions"
        _cache_dir.mkdir(parents=True, exist_ok=True)
        import diskcache
        _session_cache = diskcache.Cache(str(_cache_dir))

        def _load_state(user_id: str) -> dict:
            return _session_cache.get(user_id, default={})

        def _save_state(user_id: str, state: dict) -> None:
            _session_cache.set(user_id, state, expire=_TTL)
    else:
        def _load_state(user_id: str) -> dict:
            return {}

        def _save_state(user_id: str, state: dict) -> None:
            pass

    # Probe manager once for view-layer hints (crs, station_id_column) when
    # the caller did not provide them.  Caller-provided values always win.
    _effective_crs = crs
    _effective_sic = station_id_column
    if _effective_crs is None or _effective_sic is None:
        _probe = build_manager_fn()
        if _effective_crs is None:
            _effective_crs = getattr(_probe, "crs", None)
        if _effective_sic is None:
            _effective_sic = getattr(_probe, "station_id_column", None)
        del _probe

    # In-memory registry: user_id → {"mgr": ..., "ui": ..., "template": ...}
    _registry: dict = {}

    def make_app():
        from dvue.dataui import DataUI

        user_id = pn.state.cookies.get(cookie_name, "")

        if user_id and user_id in _registry:
            # Registry hit: reuse existing objects; only re-register
            # per-Document hooks (location/URL sync binds to curdoc).
            entry = _registry[user_id]
            mgr, ui, tmpl = entry["mgr"], entry["ui"], entry["template"]
            pn.state.onload(lambda: (ui.setup_location_sync(), ui.setup_url_sync()))
            tmpl.servable()
            return

        # New user or server restart: build a fresh manager.
        mgr = build_manager_fn()
        saved = _load_state(user_id) if user_id else {}
        if saved:
            restore(mgr, saved)

        dataui_kwargs: dict = {}
        if _effective_crs is not None:
            dataui_kwargs["crs"] = _effective_crs
        if _effective_sic is not None:
            dataui_kwargs["station_id_column"] = _effective_sic

        ui = DataUI(mgr, **dataui_kwargs)
        tmpl = ui.create_view(title=title)
        tmpl.servable()

        if user_id:
            _registry[user_id] = {"mgr": mgr, "ui": ui, "template": tmpl}

        def _on_load():
            # Wire live-persistence watchers so any param change is
            # immediately flushed to diskcache (only when persist=True).
            if persist:
                def _do_save(event=None):
                    if user_id:
                        _save_state(user_id, snapshot(mgr, ui))

                if "time_range" in mgr.param:
                    mgr.param.watch(_do_save, "time_range")
                if hasattr(ui, "display_table"):
                    ui.display_table.param.watch(_do_save, "selection")

        pn.state.onload(_on_load)

    # Sanitize title into a URL-safe Bokeh app-route key.
    # Replace spaces and any non-alphanumeric characters (e.g. em-dashes, slashes)
    # with hyphens, then collapse consecutive hyphens and strip leading/trailing.
    import re as _re
    app_key = _re.sub(r"[^a-z0-9]+", "-", title.lower()).strip("-") or "app"

    # Bokeh's default session_token_expiration (300s) expires the reconnect
    # token after a few minutes idle, so the browser's automatic reconnect
    # fails permanently with "Token is expired" until the page is reloaded.
    pn_serve_kwargs.setdefault("session_token_expiration", 2_592_000)

    pn.serve(
        {app_key: make_app},
        port=port,
        show=True,
        # Bounded: cookie-less requests (health checks, crawlers) each spin
        # up a fresh registry entry that never reconnects. Letting these
        # accumulate for days leaks memory until the process is OOM-killed,
        # dropping every real user's connection at once. The in-memory
        # `_registry` above (keyed by user_id) is what gives real users
        # cross-reload continuity, so Bokeh's raw Document does not need a
        # long lifetime.
        unused_session_lifetime_milliseconds=1_800_000,
        **pn_serve_kwargs,
    )


# ---------------------------------------------------------------------------
# Desktop-mode helpers
# ---------------------------------------------------------------------------

def _find_free_port() -> int:
    """Return an available TCP port assigned by the OS."""
    import socket
    with socket.socket() as s:
        s.bind(("", 0))
        return s.getsockname()[1]


def _wait_for_server(port: int, timeout: float = 15.0) -> None:
    """Block until a TCP listener is ready on localhost:*port*.

    Raises
    ------
    TimeoutError
        If the server does not respond within *timeout* seconds.
    """
    import socket
    import time
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("localhost", port), timeout=0.5):
                return
        except (ConnectionRefusedError, OSError):
            time.sleep(0.1)
    raise TimeoutError(
        f"Panel server did not become ready on port {port} within {timeout:.0f}s"
    )


def serve_desktop_app(
    build_manager_fn,
    title: str,
    port: int = 0,
    server_timeout: float = 15.0,
    crs=None,
    station_id_column: str | None = None,
    cookie_name: str = "dvue_user_id",
    cache_dir: str | Path | None = None,
    persist: bool = False,
    **pn_serve_kwargs,
) -> None:
    """Launch a session-aware Panel app in a native desktop window via pywebview.

    Drop-in replacement for :func:`serve_session_app` that opens the app in a
    native OS window (using ``pywebview``) instead of a browser tab.  All
    session-persistence behaviour (cookie, in-memory registry, optional
    diskcache) is identical.

    The window starts maximised so it fills the available screen space on all
    platforms.  The user can resize it freely after launch.

    Parameters
    ----------
    build_manager_fn:
        Zero-argument callable returning a fresh ``DataUIManager`` instance.
    title:
        Window title; also used as the URL path key (lower-cased, spaces →
        hyphens).
    port:
        TCP port for the Bokeh/Panel server.  ``0`` (default) selects a free
        port automatically — the port is reserved *before* the server thread
        starts so the URL is known for the webview call.
    server_timeout:
        Seconds to wait for the Panel server to become ready before raising
        ``TimeoutError``.  Default ``15.0``.
    crs:
        Cartopy CRS passed as ``DataUI(mgr, crs=crs)``.  ``None`` → no map.
    station_id_column:
        Column name passed as ``DataUI(mgr, station_id_column=...)``.
    cookie_name:
        Name of the persistent user-identity cookie.  Default
        ``"dvue_user_id"``.
    cache_dir:
        Directory for the diskcache session store.  Only used when *persist*
        is ``True``.  Defaults to ``~/.dvue_sessions``.
    persist:
        Enable Layer 2 disk persistence across server restarts via diskcache.
        Default ``False``.
    **pn_serve_kwargs:
        Extra keyword arguments forwarded verbatim to ``pn.serve()``.

    Raises
    ------
    ImportError
        If ``pywebview`` is not installed.
    TimeoutError
        If the Panel server is not ready within *server_timeout* seconds.

    Notes
    -----
    * Must be launched as a regular Python script, **not** via ``panel serve``.
      ``install_session_handler()`` must run before ``BokehServer.__init__()``.
    * ``num_procs=1`` is required for the in-memory registry (Layer 1) to work.
    * The Panel server thread is a **daemon** — it exits automatically when the
      webview window is closed.

    Examples
    --------
    Minimal usage::

        from dvue.session_persistence import serve_desktop_app

        def build_manager():
            return MyTimeSeriesDataUIManager(*files)

        serve_desktop_app(build_manager, title="My App")
    """
    try:
        import webview
    except ImportError as exc:
        raise ImportError(
            "pywebview is required for desktop mode.  Install it with:\n"
            "    pip install pywebview"
        ) from exc

    import threading
    import tornado.ioloop as _tornado_ioloop

    # Reserve a free port before starting the server thread so we know the URL.
    if port == 0:
        port = _find_free_port()

    # Mutable dict shared between the pywebview GUI thread and the Panel/Tornado
    # event loop.  Populated once the first Panel session starts (_on_load).
    _app_state: dict = {}  # keys: "mgr", "ui", "ioloop"

    def _on_drag(e):  # noqa: ARG001
        """Intercept dragenter/dragover to prevent browser's default behaviour."""

    def _on_file_drop(e):
        """Receive pywebview drop event; schedule a confirmation form on the IOLoop."""
        paths = [
            f["pywebviewFullPath"]
            for f in (e.get("dataTransfer") or {}).get("files", [])
            if f.get("pywebviewFullPath")
        ]
        if not paths:
            return
        ioloop = _app_state.get("ioloop")
        if ioloop is None:
            logger.warning("serve_desktop_app: drop received before session ready; ignoring")
            return
        # add_callback is documented as thread-safe in Tornado — no queue needed.
        ioloop.add_callback(_show_drop_confirm, paths)

    def _show_drop_confirm(paths: list) -> None:
        """Build and show a confirmation form for dropped file paths.

        Runs inside the Panel/Tornado event loop (scheduled via add_callback).
        """
        import os
        ui = _app_state.get("ui")
        mgr = _app_state.get("mgr")
        if ui is None or mgr is None:
            return

        labels = [os.path.basename(p) for p in paths]
        header = pn.pane.Markdown(
            "### Add dropped file(s)\n\n"
            + "\n".join(f"- `{p}`" for p in paths),
            sizing_mode="stretch_width",
        )
        add_btn = mui.Button(
            name="Add", button_type="success", icon="folder-plus", width=120
        )
        cancel_btn = mui.Button(
            name="Cancel", button_type="light", width=100
        )
        status = pn.pane.Markdown("", sizing_mode="stretch_width")

        def _on_confirm(evt):  # noqa: ARG001
            add_btn.disabled = True
            cancel_btn.disabled = True
            status.object = "_Loading\u2026_"
            curdoc = pn.state.curdoc

            def _do_add():
                total_added: list = []
                errors: list = []
                for path in paths:
                    try:
                        added = mgr.add_source_files(path)
                        total_added.extend(added)
                    except Exception as exc:
                        errors.append(f"`{os.path.basename(path)}`: {exc}")

                def _done():
                    if total_added:
                        try:
                            from dvue.actions import TransformToCatalogAction
                            TransformToCatalogAction._refresh_table(ui, mgr)
                        except Exception as exc:
                            logger.warning(
                                "serve_desktop_app: table refresh failed: %s", exc
                            )
                        msg = (
                            f"**Added {len(total_added)} reference(s)** from "
                            f"{', '.join(f'`{l}`' for l in labels)}."
                        )
                    else:
                        msg = "_No new references were added._"
                    if errors:
                        msg += "\n\n**Errors:**\n" + "\n".join(
                            f"- {e}" for e in errors
                        )
                    status.object = msg

                curdoc.add_next_tick_callback(_done)

            import threading as _th
            _th.Thread(target=_do_add, daemon=True).start()

        def _on_cancel(evt):  # noqa: ARG001
            ui.show_in_display_panel("Cancelled", pn.pane.Markdown("_Drop cancelled._"))

        add_btn.on_click(_on_confirm)
        cancel_btn.on_click(_on_cancel)
        form = pn.Column(
            header,
            pn.Row(add_btn, cancel_btn),
            status,
            sizing_mode="stretch_width",
        )
        ui.show_in_display_panel("File Dropped", form)

    def _bind_drop_events(window):
        """Register document-level drag-and-drop handlers after the window loads."""
        try:
            from webview.dom import DOMEventHandler
            window.dom.document.events.dragenter += DOMEventHandler(
                _on_drag, True, True
            )
            window.dom.document.events.dragover += DOMEventHandler(
                _on_drag, True, True, debounce=200
            )
            window.dom.document.events.drop += DOMEventHandler(
                _on_file_drop, True, True
            )
        except Exception as _exc:  # pragma: no cover
            logger.warning("Could not bind drop events: %s", _exc)

    # --- Build the same session-aware make_app factory as serve_session_app ---
    install_session_handler(cookie_name=cookie_name)

    class _SuppressUnknownRef(logging.Filter):
        def filter(self, record):
            return "UnknownReferenceError" not in record.getMessage()

    logging.getLogger("bokeh.server.protocol_handler").addFilter(_SuppressUnknownRef())

    if persist:
        _cache_dir = Path(cache_dir) if cache_dir else Path.home() / ".dvue_sessions"
        _cache_dir.mkdir(parents=True, exist_ok=True)
        import diskcache
        _session_cache = diskcache.Cache(str(_cache_dir))

        def _load_state(user_id: str) -> dict:
            return _session_cache.get(user_id, default={})

        def _save_state(user_id: str, state: dict) -> None:
            _session_cache.set(user_id, state, expire=_TTL)
    else:
        def _load_state(user_id: str) -> dict:
            return {}

        def _save_state(user_id: str, state: dict) -> None:
            pass

    # Probe manager once for view-layer hints (crs, station_id_column) when
    # the caller did not provide them.  Caller-provided values always win.
    _effective_crs = crs
    _effective_sic = station_id_column
    if _effective_crs is None or _effective_sic is None:
        _probe = build_manager_fn()
        if _effective_crs is None:
            _effective_crs = getattr(_probe, "crs", None)
        if _effective_sic is None:
            _effective_sic = getattr(_probe, "station_id_column", None)
        del _probe

    _registry: dict = {}

    def make_app():
        from dvue.dataui import DataUI

        user_id = pn.state.cookies.get(cookie_name, "")

        if user_id and user_id in _registry:
            entry = _registry[user_id]
            mgr, ui, tmpl = entry["mgr"], entry["ui"], entry["template"]
            pn.state.onload(lambda: (ui.setup_location_sync(), ui.setup_url_sync()))
            tmpl.servable()
            return

        mgr = build_manager_fn()
        saved = _load_state(user_id) if user_id else {}
        if saved:
            restore(mgr, saved)

        dataui_kwargs: dict = {}
        if _effective_crs is not None:
            dataui_kwargs["crs"] = _effective_crs
        if _effective_sic is not None:
            dataui_kwargs["station_id_column"] = _effective_sic

        ui = DataUI(mgr, **dataui_kwargs)
        tmpl = ui.create_view(title=title)
        tmpl.servable()

        # Expose mgr/ui to the drop-event handler as soon as they exist.
        _app_state["mgr"] = mgr
        _app_state["ui"] = ui

        if user_id:
            _registry[user_id] = {"mgr": mgr, "ui": ui, "template": tmpl}

        def _on_load():
            # Capture the running Tornado IOLoop so the pywebview GUI thread can
            # schedule confirmation callbacks via IOLoop.add_callback (thread-safe).
            _app_state["ioloop"] = _tornado_ioloop.IOLoop.current()

            if persist:
                def _do_save(event=None):
                    if user_id:
                        _save_state(user_id, snapshot(mgr, ui))

                if "time_range" in mgr.param:
                    mgr.param.watch(_do_save, "time_range")
                if hasattr(ui, "display_table"):
                    ui.display_table.param.watch(_do_save, "selection")

        pn.state.onload(_on_load)

    import re as _re
    app_key = _re.sub(r"[^a-z0-9]+", "-", title.lower()).strip("-") or "app"
    url = f"http://localhost:{port}/{app_key}"

    # Start Panel server in a background daemon thread (show=False).
    server_thread = threading.Thread(
        target=lambda: pn.serve(
            {app_key: make_app},
            port=port,
            show=False,
            unused_session_lifetime_milliseconds=2_592_000_000,
            **pn_serve_kwargs,
        ),
        daemon=True,
        name="panel-server",
    )
    server_thread.start()

    logger.info("Waiting for Panel server on port %d...", port)
    _wait_for_server(port, server_timeout)
    logger.info("Panel server ready — opening desktop window at %s", url)

    # Open the app in a native window, maximised to fill the screen.
    _win = webview.create_window(title, url, maximized=True)
    # Resolve the bundled dvue icon (falls back gracefully if missing).
    _icon_path = Path(__file__).parent / "assets" / "icon.ico"
    _icon = str(_icon_path) if _icon_path.is_file() else None
    # Pass _bind_drop_events so pywebview calls it once the window is ready,
    # registering document-level drag-and-drop handlers.
    webview.start(_bind_drop_events, _win, icon=_icon)  # blocks until window is closed


def make_reset_session_button(
    cookie_name: str = "dvue_user_id",
    label: str = "Reset Session",
    button_type: str = "warning",
    on_reset=None,
    **kwargs,
) -> "mui.Button":
    """Create a button that resets the persistent user-session cookie.

    Clicking the button:

    1. Calls *on_reset* server-side (optional) — use this to remove stale
       registry or diskcache entries for the old user identity.
    2. Deletes the *cookie_name* cookie in the browser via JavaScript.
    3. Reloads the page so the server assigns a fresh UUID, starting a
       completely clean session with no saved state.

    Parameters
    ----------
    cookie_name : str
        Name of the cookie to clear.  Must match the *cookie_name* passed to
        :func:`install_session_handler` / :func:`serve_session_app`.
        Default ``"dvue_user_id"``.
    label : str
        Button label shown in the UI.  Default ``"Reset Session"``.
    button_type : str
        Panel button styling (``"default"``, ``"primary"``, ``"warning"``,
        ``"danger"``).  Default ``"warning"``.
    on_reset : callable or None
        Optional zero-argument callable invoked server-side when the button is
        clicked.  Use it to evict the current user's entry from an in-memory
        registry or a diskcache store before the browser reloads.

        .. note::
            The server-side callback and the browser-side reload run
            concurrently (Panel sends the Python event; JavaScript fires the
            cookie-deletion and ``window.location.reload()`` independently).
            The callback is best-effort: if the session closes before it
            completes the old entry will remain until the server restarts or
            the cache TTL expires.
    **kwargs
        Extra keyword arguments forwarded verbatim to :class:`dvue.mui.Button`.

    Returns
    -------
    dvue.mui.Button

    Examples
    --------
    Minimal usage — no server-side cleanup::

        reset_btn = make_reset_session_button()
        template.header.append(reset_btn)

    With registry cleanup::

        reset_btn = make_reset_session_button(
            on_reset=lambda: _APP_REGISTRY.pop(reg_key, None)
        )
    """
    btn = mui.Button(name=label, button_type=button_type, **kwargs)

    # Client-side: expire the cookie immediately then reload.
    btn.js_on_click(
        args={},
        code=(
            f"document.cookie = '{cookie_name}=; "
            f"expires=Thu, 01 Jan 1970 00:00:00 UTC; path=/;';"
            f"window.location.reload();"
        ),
    )

    # Server-side: optional cleanup before the browser reloads.
    if on_reset is not None:
        btn.on_click(lambda event: on_reset())

    return btn


class SessionManager:
    """Two-layer Panel session persistence manager.

    Encapsulates the in-memory registry (Layer 1) and optional diskcache
    persistence (Layer 2) used by dvue session-aware apps.  Create one
    instance per server process and share it across all app factories.

    Parameters
    ----------
    cookie_name : str
        Name of the persistent user-identity cookie.  Must match the value
        passed to :func:`install_session_handler`.  Default ``"dvue_user_id"``.
    cache_dir : str or Path or None
        Directory for the diskcache store.  Only used when *persist* is
        ``True``.  Defaults to ``~/.dvue_sessions``.
    ttl : int
        Diskcache entry lifetime in seconds.  Default 30 days.
    persist : bool
        Enable Layer 2 disk persistence (survive server restarts).
        Default ``False``.
    max_entries : int or None
        Upper bound on in-memory registry entries (least recently used is
        evicted first).  Default 64; ``None`` disables the cap.
    registry_ttl : float or None
        Seconds an unused registry entry is kept.  Default 6 hours; ``None``
        disables expiry.

    Notes
    -----
    Every cookie-less request is given a fresh user id, so platform pings and
    crawlers look like new users.  Do not store a full dashboard in the
    registry for each of them without the bounds above.  Apps that rebuild
    their page on every request (Panel >= 1.11 cannot safely re-serve a page
    built for another Document) should not use the registry at all and rely on
    Layer 2 (:meth:`save_state` / :meth:`load_state`) for continuity.

    Examples
    --------
    Typical setup in a server entry-point::

        from dvue.session_persistence import install_session_handler, SessionManager

        install_session_handler()
        _session_mgr = SessionManager(cache_dir=".session_cache", persist=True)

        def make_app():
            user_id = _session_mgr.current_user_id
            reg_key  = _session_mgr.make_reg_key(user_id, "myapp")
            entry    = _session_mgr.get_entry(reg_key)
            if entry:
                ...  # reuse
            else:
                mgr = build_manager()
                saved = _session_mgr.load_state(user_id)
                ...
                _session_mgr.set_entry(reg_key, {"mgr": mgr, ...})
                def _save(event=None):
                    _session_mgr.save_state(user_id, snapshot(mgr, ui))
    """

    def __init__(
        self,
        cookie_name: str = "dvue_user_id",
        cache_dir: "str | Path | None" = None,
        ttl: int = 30 * 24 * 3600,
        persist: bool = False,
        max_entries: "int | None" = 64,
        registry_ttl: "float | None" = 6 * 3600,
    ) -> None:
        self.cookie_name = cookie_name
        self._ttl = ttl
        self.max_entries = max_entries
        self.registry_ttl = registry_ttl
        self._registry: dict = {}
        self._registry_stamps: dict = {}

        if persist:
            self._session_cache = self._open_disk_cache(cache_dir)
        else:
            self._session_cache = None

    @staticmethod
    def _open_disk_cache(cache_dir, attempts: int = 3, delay: float = 2.0):
        """Open the Layer 2 diskcache, or return ``None`` if it cannot be opened.

        The cache directory can live on a network share (Azure Files) that
        several containers touch while they overlap during a restart, which
        makes SQLite fail with ``unable to open database file``.  That must
        degrade to "no persistence", never abort the whole app at import time,
        so transient errors are retried and anything else is logged.
        """
        try:
            import diskcache as _dc
        except ImportError:
            logger.warning(
                "dvue.session_persistence: diskcache not installed; "
                "Layer 2 persistence disabled."
            )
            return None

        path = Path(cache_dir) if cache_dir else Path.home() / ".dvue_sessions"
        last_error = None
        for attempt in range(1, attempts + 1):
            try:
                path.mkdir(parents=True, exist_ok=True)
                return _dc.Cache(str(path))
            except Exception as exc:  # sqlite3.OperationalError, OSError, ...
                last_error = exc
                logger.warning(
                    "dvue.session_persistence: could not open session cache %s "
                    "(attempt %d/%d): %s", path, attempt, attempts, exc,
                )
                if attempt < attempts:
                    time.sleep(delay)
        logger.warning(
            "dvue.session_persistence: Layer 2 persistence disabled for this "
            "process (%s); saved UI state will not be restored.", last_error,
        )
        return None

    # ── Cookie helpers ────────────────────────────────────────────────────────

    @property
    def current_user_id(self) -> str:
        """Return the current user's UUID from the Panel session cookie."""
        return pn.state.cookies.get(self.cookie_name, "")

    def make_reg_key(self, user_id: str, suffix: str) -> str:
        """Return ``"{user_id}:{suffix}"`` or ``""`` when *user_id* is empty."""
        return f"{user_id}:{suffix}" if user_id else ""

    # ── Registry ──────────────────────────────────────────────────────────────

    def get_entry(self, reg_key: str) -> "dict | None":
        """Return the registry entry for *reg_key*, or ``None``.

        Entries older than ``registry_ttl`` are dropped; a hit refreshes the
        entry's recency so active users are the last to be evicted.
        """
        if not reg_key:
            return None
        self._prune_registry()
        entry = self._registry.get(reg_key)
        if entry is not None:
            self._registry[reg_key] = self._registry.pop(reg_key)  # most recent
            self._registry_stamps[reg_key] = time.monotonic()
        return entry

    def set_entry(
        self, reg_key: str, entry: dict, evict_on_destroy: bool = True
    ) -> None:
        """Store *entry* in the registry under *reg_key*.

        The registry is bounded: entries expire after ``registry_ttl`` seconds
        and the least recently used one is dropped beyond ``max_entries``.
        With *evict_on_destroy* (default) the entry is also removed when the
        Bokeh session that stored it is destroyed — a page tied to a destroyed
        Document cannot be reused anyway.
        """
        if not reg_key:
            return
        self._registry.pop(reg_key, None)
        self._registry[reg_key] = entry
        self._registry_stamps[reg_key] = time.monotonic()
        self._prune_registry()
        if evict_on_destroy:
            try:
                pn.state.on_session_destroyed(
                    lambda session_context: self.evict(reg_key, entry)
                )
            except Exception:  # no active session (e.g. called outside serving)
                logger.debug("could not register session-destroyed eviction", exc_info=True)

    def evict(self, reg_key: str, entry: "dict | None" = None) -> None:
        """Remove *reg_key* from the registry (no-op if absent).

        When *entry* is given the key is only removed if it still holds that
        very entry, so a destroyed old session cannot evict the page a reload
        has since stored under the same key.
        """
        if entry is not None and self._registry.get(reg_key) is not entry:
            return
        self._registry.pop(reg_key, None)
        self._registry_stamps.pop(reg_key, None)

    @property
    def registry_size(self) -> int:
        """Number of live registry entries."""
        return len(self._registry)

    def _prune_registry(self) -> None:
        now = time.monotonic()
        if self.registry_ttl is not None:
            for key in [
                k for k, t in self._registry_stamps.items()
                if now - t > self.registry_ttl
            ]:
                self.evict(key)
        while self.max_entries is not None and len(self._registry) > self.max_entries:
            self.evict(next(iter(self._registry)))  # dicts keep insertion order

    # ── Diskcache ─────────────────────────────────────────────────────────────

    def load_state(self, user_id: str) -> dict:
        """Return the persisted state dict for *user_id*, or ``{}``."""
        if self._session_cache is not None and user_id:
            try:
                return self._session_cache.get(user_id, default={})
            except Exception as exc:
                logger.warning(
                    "dvue.session_persistence: could not load state for %s; "
                    "continuing without persisted state: %s",
                    user_id[:8],
                    exc,
                )
        return {}

    def save_state(self, user_id: str, state: dict) -> None:
        """Persist *state* for *user_id* with the configured TTL."""
        if self._session_cache is not None and user_id:
            try:
                self._session_cache.set(user_id, state, expire=self._ttl)
            except Exception as exc:
                logger.warning(
                    "dvue.session_persistence: could not save state for %s; "
                    "continuing in memory: %s",
                    user_id[:8],
                    exc,
                )

    # ── Reset button ──────────────────────────────────────────────────────────

    def make_reset_button(self, reg_key: str = "", **kwargs) -> "mui.Button":
        """Return a reset-session button bound to this manager.

        Clicking the button evicts *reg_key* from the in-memory registry,
        clears the user-identity cookie in the browser, and reloads the page.

        Parameters
        ----------
        reg_key : str
            Registry key to evict on click (e.g. ``"{user_id}:myapp"``).
            Pass ``""`` to skip server-side eviction.
        **kwargs
            Forwarded to :func:`make_reset_session_button`.
        """
        on_reset = (lambda: self.evict(reg_key)) if reg_key else None
        return make_reset_session_button(
            cookie_name=self.cookie_name,
            on_reset=on_reset,
            **kwargs,
        )
