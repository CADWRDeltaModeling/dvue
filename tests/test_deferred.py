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
