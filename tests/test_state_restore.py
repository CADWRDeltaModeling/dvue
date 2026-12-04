"""A reload must bring back the user's UI state (selection, options, plots)."""
import asyncio
import pickle

import panel as pn
import pytest

from dvue import dataui
from dvue import session_persistence as sp

from test_dataui_page import _Manager


@pytest.fixture
def ui():
    return dataui.DataUI(_Manager(with_map=False))


@pytest.fixture
def built(ui):
    ui.create_view()
    return ui


@pytest.fixture(autouse=True)
def _no_render_delay_and_inline_execute(monkeypatch):
    monkeypatch.setattr(sp, "_RENDER_TIMEOUT", 0.01)  # no browser in unit tests
    monkeypatch.setattr(sp, "_run_async", lambda fn: asyncio.run(fn()))


def test_snapshot_is_picklable_and_covers_the_visible_state(built):
    mgr = built._dataui_manager
    mgr.scale_factor = 2.5
    mgr.resample_period = "1D"
    built.view_type = "table"
    built.display_table.selection = [1]
    built._sidebar_tabs.active = 1

    saved = pickle.loads(pickle.dumps(sp.snapshot(mgr, built)))

    assert saved["mgr_params"]["scale_factor"] == 2.5
    assert saved["mgr_params"]["resample_period"] == "1D"
    assert saved["ui_params"]["view_type"] == "table"
    assert saved["selection_keys"] == ["ref_1"]
    assert saved["sidebar_tab"] == 1
    assert "time_range" in saved


def test_restore_brings_back_manager_params_ui_params_selection_and_tab(built):
    mgr = built._dataui_manager
    mgr.scale_factor = 2.5
    built.view_type = "display"
    built.display_table.selection = [0, 1]
    built._sidebar_tabs.active = 2
    saved = pickle.loads(pickle.dumps(sp.snapshot(mgr, built)))

    fresh = dataui.DataUI(_Manager(with_map=False))
    sp.restore(fresh._dataui_manager, saved)
    assert fresh._dataui_manager.scale_factor == 2.5  # before the view is built
    fresh.create_view()
    sp.restore_ui(fresh, saved)

    assert fresh.view_type == "display"
    assert fresh._sidebar_tabs.active == 2
    assert sorted(fresh.display_table.selection) == [0, 1]


def test_values_that_no_longer_fit_are_skipped_not_fatal(built):
    saved = {"mgr_params": {"scale_factor": "not a number", "gone": 1}, "ui_params": {"view_type": "nope"}}
    sp.restore(built._dataui_manager, saved)
    sp.restore_ui(built, saved)
    assert built.view_type == "combined"


def test_plot_actions_are_recorded_and_replayed_in_order(built):
    assert "Plot" in built._replayable_actions  # only plot-like actions are replayable
    built.display_table.selection = [0]
    built.record_display_action("Plot")
    built.display_table.selection = [0, 1]
    built.record_display_action("Plot")

    saved = sp.snapshot(built._dataui_manager, built)
    assert [h["keys"] for h in saved["display_history"]] == [["ref_0"], ["ref_0", "ref_1"]]

    opened = []

    def fake_plot(event, ui):
        opened.append(sorted(ui.display_table.selection))

    fresh = dataui.DataUI(_Manager(with_map=False), replay_plots="all")
    fresh.create_view()
    fresh._replayable_actions["Plot"] = fake_plot
    sp.restore_ui(fresh, saved)

    assert opened == [[0], [0, 1]]
    assert sorted(fresh.display_table.selection) == [0, 1]
    assert len(fresh._display_history) == 2  # keeps being saved after the reload


def test_map_filter_round_trips_by_row_name_not_index_label(built):
    base = built._dfcat
    built._map_filter_station_ids = set(base.index[base["name"] == "ref_1"])
    built._refresh_table_with_map_filter()
    saved = sp.snapshot(built._dataui_manager, built)
    assert saved["map_filter_keys"] == ["ref_1"]

    fresh = dataui.DataUI(_Manager(with_map=False))
    fresh.create_view()
    sp.restore_ui_before_render(fresh, saved)

    assert fresh._map_filter_station_ids is not None
    assert len(fresh.display_table.value) == 1
    assert fresh._dfcat["name"].tolist() == ["ref_1"]


def test_history_is_capped(built):
    built.display_table.selection = [0]
    for _ in range(built._MAX_DISPLAY_HISTORY + 3):
        built.record_display_action("Plot")
    assert len(built._display_history) == built._MAX_DISPLAY_HISTORY


def test_autosave_fires_on_selection_option_and_plot_changes(built):
    saves = []
    sp.attach_autosave(built._dataui_manager, built, saves.append)

    built.display_table.selection = [1]
    built._dataui_manager.scale_factor = 3.0
    built.view_type = "table"
    built.record_display_action("Plot")

    assert len(saves) >= 4
    assert saves[-1]["mgr_params"]["scale_factor"] == 3.0
    assert saves[-1]["display_history"][0]["keys"] == ["ref_1"]


def test_selection_is_restored_before_the_view_is_attached(built_page):
    """Changing widgets the browser is already building raises client errors."""
    ui, page, shell_main = built_page
    seen = {}

    def before_attach():
        seen["main_is_still_the_shell"] = list(page.main) == shell_main
        seen["table_exists"] = getattr(ui, "display_table", None) is not None

    ui._before_attach = before_attach
    ui.populate_page(page)
    assert seen == {"main_is_still_the_shell": True, "table_exists": True}


@pytest.fixture
def built_page():
    from dvue import deferred

    page, _status = deferred.loading_shell("t")
    return dataui.DataUI(_Manager(with_map=False)), page, list(page.main)


def test_deferred_load_restores_and_saves_per_user(monkeypatch):
    from dvue import deferred

    store = {}
    session = type(
        "S",
        (),
        {
            "current_user_id": "u1",
            "load_state": staticmethod(lambda user: store.get(user, {})),
            "save_state": staticmethod(lambda user, state: store.__setitem__(user, state)),
        },
    )()
    page, status = deferred.loading_shell("t")
    pending = []
    monkeypatch.setattr(sp, "_run_async", pending.append)  # already inside a running loop

    async def load(pg, st):
        ui = await deferred.populate_when_ready(
            pg, st, lambda: _Manager(with_map=False),
            lambda m: dataui.DataUI(m), session=session, user_id="u1",
        )
        while pending:
            await pending.pop()()
        return ui

    first = asyncio.run(load(page, status))
    first.display_table.selection = [1]
    first._dataui_manager.scale_factor = 4.0
    assert store["u1"]["selection_keys"] == ["ref_1"]

    page2, status2 = deferred.loading_shell("t")
    second = asyncio.run(load(page2, status2))
    assert second._dataui_manager.scale_factor == 4.0
    assert second.display_table.selection == [1]

def test_deferred_load_restores_the_saved_time_range_into_the_manager(monkeypatch):
    import datetime as dt

    from dvue import deferred

    store = {"u1": {"time_range": ["2001-03-04T00:00:00", "2002-05-06T00:00:00"]}}
    session = type(
        "S",
        (),
        {
            "current_user_id": "u1",
            "load_state": staticmethod(lambda user: store.get(user, {})),
            "save_state": staticmethod(lambda user, state: store.__setitem__(user, state)),
        },
    )()
    monkeypatch.setattr(sp, "_run_async", lambda fn: None)
    page, status = deferred.loading_shell("t")

    ui = asyncio.run(
        deferred.populate_when_ready(
            page, status, lambda: _Manager(with_map=False),
            lambda m: dataui.DataUI(m), session=session, user_id="u1",
        )
    )

    assert ui._dataui_manager.time_range == (dt.datetime(2001, 3, 4), dt.datetime(2002, 5, 6))

# ── permalinks vs saved state ────────────────────────────────────────────────


def _session_with(saved):
    store = {"u1": dict(saved)}
    return type(
        "S",
        (),
        {
            "current_user_id": "u1",
            "load_state": staticmethod(lambda user: store.get(user, {})),
            "save_state": staticmethod(lambda user, state: store.__setitem__(user, state)),
        },
    )(), store


def _load(session, monkeypatch, query):
    from dvue import deferred

    pending = []
    monkeypatch.setattr(sp, "location_params", lambda: query)
    monkeypatch.setattr(sp, "_run_async", pending.append)

    async def go():
        page, status = deferred.loading_shell("t")
        ui = await deferred.populate_when_ready(
            page, status, lambda: _Manager(with_map=False),
            lambda m: dataui.DataUI(m), session=session, user_id="u1",
        )
        while pending:
            await pending.pop()()
        return ui

    return asyncio.run(go())


SAVED = {
    "mgr_params": {"scale_factor": 3.0},
    "selection_keys": ["ref_1"],
    "url": {"sf": "3.0"},
}


def test_plain_reload_without_params_restores_saved_state(monkeypatch):
    session, _ = _session_with(SAVED)

    ui = _load(session, monkeypatch, {})

    assert ui._dataui_manager.scale_factor == 3.0
    assert ui.display_table.selection == [1]


def test_users_own_reload_with_the_urls_they_saved_restores_state(monkeypatch):
    # The app writes changed options into the URL, so a reload has params too.
    session, _ = _session_with(SAVED)

    ui = _load(session, monkeypatch, {"sf": "3.0"})

    assert ui._dataui_manager.scale_factor == 3.0
    assert ui.display_table.selection == [1]


def test_a_link_with_params_beats_the_visitors_saved_state(monkeypatch):
    session, store = _session_with(SAVED)

    ui = _load(session, monkeypatch, {"sf": "2"})

    # Nothing of the visitor's own state leaks into the link's view...
    assert ui._dataui_manager.scale_factor == 1.0  # the default; the link sets sf itself
    assert ui.display_table.selection == []
    # ...and their saved state is untouched until they change something.
    assert store["u1"] == SAVED
    ui.display_table.selection = [0]
    assert store["u1"]["selection_keys"] == ["ref_0"]


def test_non_app_query_params_do_not_make_a_permalink(built):
    mgr = built._dataui_manager
    assert not sp.is_permalink(mgr, {"utm_source": "mail", "sf": ""}, SAVED)
    assert sp.is_permalink(mgr, {"vt": "table"}, SAVED)
    assert not sp.is_permalink(mgr, {"sf": "3.0"}, SAVED)


def test_snapshot_records_the_apps_url_params(built, monkeypatch):
    monkeypatch.setattr(sp, "location_params", lambda: {"sf": "2", "utm": "x", "vt": "table"})
    assert sp.snapshot(built._dataui_manager, built)["url"] == {"sf": "2", "vt": "table"}


class _FakeLocation:
    def __init__(self, query):
        self.query_params = query
        self.updates = []

    def update_query(self, **kw):
        self.updates.append(kw)


@pytest.fixture
def url_location(monkeypatch):
    holder = {}
    monkeypatch.setattr(type(pn.state), "location", property(lambda self: holder.get("loc")), raising=False)

    def make(query):
        holder["loc"] = _FakeLocation(query)
        return holder["loc"]

    return make


def test_invalid_selector_value_in_a_link_does_not_reset_the_current_value(built, url_location):
    built.view_type = "table"  # e.g. restored from saved state
    url_location({"vt": "bogus"})

    built.setup_url_sync()

    assert built.view_type == "table"


def test_valid_link_value_wins_even_when_it_equals_the_default(built, url_location):
    built.view_type = "table"
    url_location({"vt": "combined"})  # the default

    built.setup_url_sync()

    assert built.view_type == "combined"

# ── plot replay ──────────────────────────────────────────────────────────────


def _saved_with_two_plots(built):
    built.display_table.selection = [0]
    built.record_display_action("Plot")
    built.display_table.selection = [0, 1]
    built.record_display_action("Plot")
    return sp.snapshot(built._dataui_manager, built)


def _fresh_ui(**kw):
    ui = dataui.DataUI(_Manager(with_map=False), **kw)
    ui.create_view()
    opened = []
    ui._replayable_actions["Plot"] = lambda event, u: opened.append(sorted(u.display_table.selection))
    return ui, opened


def test_default_reload_reopens_only_the_most_recent_plot(built):
    saved = _saved_with_two_plots(built)
    fresh, opened = _fresh_ui()

    sp.restore_ui(fresh, saved)

    assert opened == [[0, 1]]
    assert len(fresh._display_history) == 1  # history reflects what is actually open


def test_replay_can_be_turned_off(built):
    saved = _saved_with_two_plots(built)
    fresh, opened = _fresh_ui(replay_plots="off")

    sp.restore_ui(fresh, saved)

    assert opened == [] and fresh._display_history == []
    assert sorted(fresh.display_table.selection) == [0, 1]  # the selection still comes back


def test_replay_stops_when_the_session_is_destroyed_midway(built):
    import threading

    saved = _saved_with_two_plots(built)
    closed = threading.Event()
    fresh, opened = _fresh_ui(replay_plots="all")

    def first_plot(event, ui):
        opened.append(sorted(ui.display_table.selection))
        closed.set()  # the visitor reloaded again while the first plot loads

    fresh._replayable_actions["Plot"] = first_plot
    saves = []
    sp.restore_ui_before_render(fresh, saved)
    sp.attach_autosave(fresh._dataui_manager, fresh, saves.append)  # as in the loader

    sp.restore_ui_after_render(fresh, saved, closed)

    assert opened == [[0]]  # the second plot is not opened
    assert saves == []  # nor was a half-restored state saved


def test_autosave_is_paused_during_replay_and_saves_the_final_state_after(built):
    saved = _saved_with_two_plots(built)
    fresh, opened = _fresh_ui(replay_plots="all")
    saves = []
    sp.restore_ui_before_render(fresh, saved)
    sp.attach_autosave(fresh._dataui_manager, fresh, saves.append)  # as in the loader

    sp.restore_ui_after_render(fresh, saved)

    assert opened == [[0], [0, 1]]
    assert saves and saves[-1]["selection_keys"] == ["ref_0", "ref_1"]  # not an intermediate selection
    assert len(saves) == 1  # one save when finished, none per intermediate step


def test_replay_waits_for_the_browsers_render_report(built, monkeypatch):
    saved = _saved_with_two_plots(built)
    fresh, opened = _fresh_ui()
    monkeypatch.setattr(sp, "_RENDER_TIMEOUT", 5.0)
    order = []

    async def rendered(timeout):
        order.append(("waited", timeout, list(opened)))
        return True

    fresh.wait_until_rendered = rendered
    sp.restore_ui(fresh, saved)

    assert order == [("waited", 5.0, [])]  # waited before opening anything
    assert opened == [[0, 1]]


def test_render_probe_resolves_when_the_browser_reports_and_times_out_otherwise():
    from dvue.render_probe import RenderProbe

    async def run():
        probe = RenderProbe()
        assert await probe.wait(0.01) is False  # no client
        asyncio.get_running_loop().call_later(0.01, lambda: setattr(probe, "rendered", True))
        assert await probe.wait(2.0) is True
        assert await probe.wait(0.0) is True  # already rendered

    asyncio.run(run())


def test_dataui_adds_the_probe_to_the_page_and_defaults_to_last_plot():
    ui = dataui.DataUI(_Manager(with_map=False))
    page = ui.create_view()

    assert ui.replay_plots == "last"
    assert any(m is ui._render_probe for m in page.main)
