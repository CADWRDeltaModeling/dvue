"""Browser regression test for the shell-first (deferred) load pattern.

Panel 1.11 clients report stale Bokeh model references ("unknown model",
"n is not iterable", reference errors) as browser console errors, which the
Python tests cannot see.  This serves a tiny app that follows the pattern used
by ``repoui.py`` -- a lightweight shell first, the real content created fresh
inside it after the client connects, data work in a worker thread -- loads it
in Chromium and fails on any console/page error.

Needs ``pip install playwright`` and ``playwright install chromium`` (or set
``DVUE_TEST_CHROMIUM`` to a Chrome/Chromium executable); skipped otherwise.
"""

import asyncio
import os
import socket
import time

import panel as pn
import panel_material_ui as pmui
import pytest

from dvue import dataui

pytest.importorskip("playwright.sync_api")
from playwright.sync_api import sync_playwright  # noqa: E402

# Imported from the sibling test module (pytest puts tests/ on sys.path).
from test_dataui_page import _Manager  # noqa: E402

pytestmark = pytest.mark.browser

EXTENSIONS = ("gridstack", "tabulator", "codeeditor")
BUILT_UIS = []


def _free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _make_app():
    status = pn.pane.Markdown("**Loading...**", sizing_mode="stretch_width")
    page = pmui.Page(
        title="Deferred",
        sidebar=[pn.Column(pn.indicators.LoadingSpinner(value=True, size=40))],
        main=[
            pn.Column(
                pn.indicators.LoadingSpinner(value=True, size=40),
                status,
                sizing_mode="stretch_both",
            )
        ],
    )

    async def _load():
        await asyncio.sleep(0)
        # Data work off the event loop; models are created on the document thread.
        manager = await asyncio.to_thread(lambda: _Manager(with_map=True))
        ui = dataui.DataUI(
            manager,
            station_id_column="B",
            initial_map_extent=(-122.65, 37.55, -121.15, 38.75),
        )
        ui.populate_page(page)
        BUILT_UIS.append(ui)

    pn.state.onload(_load)
    page.servable()


@pytest.fixture
def served_app():
    pn.extension(*EXTENSIONS, notifications=True, design="material")
    port = _free_port()
    server = pn.serve(
        {"deferred": _make_app},
        port=port,
        address="127.0.0.1",
        show=False,
        threaded=True,
        allow_websocket_origin=[f"127.0.0.1:{port}", f"localhost:{port}"],
    )
    deadline = time.time() + 20
    while time.time() < deadline:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.5).close()
            break
        except OSError:
            time.sleep(0.2)
    yield f"http://127.0.0.1:{port}/deferred"
    server.stop()


def _walk_state(page):
    return page.evaluate(
        """() => {
          let canvases = 0, plot = false;
          const walk = (root) => { for (const e of root.querySelectorAll('*')) {
              if (e.tagName === 'CANVAS' && e.getBoundingClientRect().height > 50) canvases++;
              if (e.tagName === 'BUTTON' && /Plot/.test(e.textContent || '')) plot = true;
              if (e.shadowRoot) walk(e.shadowRoot); } };
          walk(document);
          return {canvases, plot};
        }"""
    )


def test_shell_then_content_loads_without_model_errors(served_app):
    with sync_playwright() as playwright:
        try:
            browser = playwright.chromium.launch(
                executable_path=os.environ.get("DVUE_TEST_CHROMIUM") or None
            )
        except Exception as exc:  # browser not installed
            pytest.skip(f"Chromium is not available: {exc}")
        page = browser.new_page(viewport={"width": 1400, "height": 900})
        problems = []
        page.on("pageerror", lambda error: problems.append(f"pageerror: {error}"))
        page.on(
            "console",
            lambda message: problems.append(f"console.error: {message.text}")
            if message.type == "error" and "favicon" not in message.text
            else None,
        )
        page.goto(served_app, wait_until="domcontentloaded")

        deadline = time.time() + 60
        state = {}
        while time.time() < deadline:
            state = _walk_state(page)
            if state["plot"] and state["canvases"] >= 1:
                break
            time.sleep(0.3)
        time.sleep(2)  # let any late patches arrive
        browser.close()

    assert state.get("plot") and state.get("canvases", 0) >= 1, "content never replaced the shell"
    assert problems == []
    # The browser itself reported that it rendered the page (the signal that
    # session restore waits for instead of a fixed delay).
    assert BUILT_UIS and BUILT_UIS[-1]._render_probe.rendered is True
