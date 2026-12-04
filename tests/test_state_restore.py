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
    monkeypatch.setattr(sp, "_CLIENT_RENDER_DELAY", 0)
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

    fresh = dataui.DataUI(_Manager(with_map=False))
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
