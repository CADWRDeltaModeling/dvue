"""Tests for the shell-first loading helper (dvue.deferred)."""

import asyncio
import threading
from types import SimpleNamespace

import panel as pn
import panel_material_ui as pmui
import pytest

from dvue import deferred


class _FakeUI:
    def __init__(self, manager):
        self.manager = manager
        self.thread = threading.get_ident()
        self.populated = []
        self.created_views = 0

    def populate_page(self, page):
        self.populated.append(page)

    def create_view(self, **kwargs):  # would re-parent models between Pages
        self.created_views += 1


@pytest.fixture
def served(monkeypatch):
    state = SimpleNamespace(onload=[], manager_threads=[], uis=[], ready=[])
    monkeypatch.setattr(pn.state, "onload", state.onload.append)

    def build_manager():
        state.manager_threads.append(threading.get_ident())
        return object()

    def build_ui(manager):
        ui = _FakeUI(manager)
        state.uis.append(ui)
        return ui

    state.build_manager = build_manager
    state.build_ui = build_ui
    state.run_onload = lambda: [asyncio.run(cb()) for cb in state.onload]
    return state


def test_shell_is_served_before_anything_is_built(served):
    page = deferred.serve_shell_first("App", served.build_manager, served.build_ui)

    assert isinstance(page, pmui.Page)
    assert page.title == "App"
    assert served.manager_threads == [] and served.uis == []
    assert len(served.onload) == 1


def test_content_is_installed_fresh_in_the_served_shell(served):
    page = deferred.serve_shell_first("App", served.build_manager, served.build_ui)
    served.run_onload()

    (ui,) = served.uis
    assert ui.populated == [page]
    assert ui.created_views == 0  # no second Page whose parts get re-parented


def test_data_work_is_off_the_loop_and_models_stay_on_it(served):
    deferred.serve_shell_first("App", served.build_manager, served.build_ui)
    loop_thread = threading.get_ident()
    served.run_onload()

    assert served.manager_threads[0] != loop_thread
    assert served.uis[0].thread == loop_thread


def test_failure_is_reported_in_the_shell(served):
    def boom():
        raise RuntimeError("catalog unavailable")

    page, status = deferred.loading_shell("App")
    ui = asyncio.run(deferred.populate_when_ready(page, status, boom, served.build_ui))

    assert ui is None
    assert "could not be loaded" in status.object
    assert served.uis == []


def test_status_messages_and_ready_hook(served):
    page, status = deferred.loading_shell("App", "first")
    seen = []
    ui = asyncio.run(
        deferred.populate_when_ready(
            page,
            status,
            served.build_manager,
            served.build_ui,
            prepare_message="preparing",
            build_message="building",
            on_ready=lambda ui, manager: seen.append((ui, manager)),
        )
    )

    assert seen == [(ui, ui.manager)]
    assert status.object == "**building**"


def test_shell_uses_the_dataui_page_options():
    from dvue.dataui import DataUI

    page, _ = deferred.loading_shell("App", logo=None)

    assert page.sidebar_width == DataUI._PAGE_OPTIONS["sidebar_width"]
    assert page.sidebar_open is False
    assert any("max-width: 100vw" in str(s) for s in page.stylesheets)

def test_before_build_hook_runs_first_and_can_report_progress(served):
    order = []

    async def hold(status):
        status.object = "**waiting for the cache**"
        order.append(("hook", status.object, list(served.manager_threads)))

    page, status = deferred.loading_shell("App")
    asyncio.run(
        deferred.populate_when_ready(
            page, status, served.build_manager, served.build_ui, before_build=hold
        )
    )

    assert order == [("hook", "**waiting for the cache**", [])]  # nothing built yet
    assert len(served.uis) == 1


def test_serve_shell_first_builds_ui_class_with_kwargs(served):
    seen = []

    class MyUI(_FakeUI):
        def __init__(self, manager, **kwargs):
            super().__init__(manager)
            seen.append(kwargs)

    deferred.serve_shell_first(
        "App", served.build_manager, ui_class=MyUI, ui_kwargs={"crs": "EPSG:26910", "extent": (1, 2)}
    )
    served.run_onload()

    assert seen == [{"crs": "EPSG:26910", "extent": (1, 2)}]


def test_custom_error_message_and_logger(served):
    import logging

    records = []

    class Capture(logging.Handler):
        def emit(self, record):
            records.append(record.getMessage())

    log = logging.getLogger("test_deferred_custom")
    log.addHandler(Capture())

    def boom():
        raise RuntimeError("nope")

    page, status = deferred.loading_shell("App")
    asyncio.run(
        deferred.populate_when_ready(
            page, status, boom, served.build_ui, error_message="The app X could not be loaded.", log=log
        )
    )

    assert status.object == "**The app X could not be loaded.**"
    assert any("Loading the application failed" in r for r in records)

def test_no_models_are_created_when_the_session_dies_while_the_manager_builds(served):
    import threading

    closed = threading.Event()

    def slow_build():
        served.manager_threads.append(threading.get_ident())
        closed.set()  # the browser tab was closed / reloaded meanwhile
        return object()

    page, status = deferred.loading_shell("App")
    ui = asyncio.run(
        deferred.populate_when_ready(page, status, slow_build, served.build_ui, closed=closed)
    )

    assert ui is None
    assert served.uis == [] and page.main  # nothing built for the dead document
