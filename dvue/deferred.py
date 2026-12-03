"""dvue.deferred — serve a lightweight loading shell first, build the app after connect.

Building a heavy :class:`~dvue.dataui.DataUI` inside the app factory leaves the
browser on a blank page until the whole build finishes.  The pattern here
instead:

1. Serves a small :class:`pmui.Page` (spinner and status text) immediately.
2. After the client connects (``pn.state.onload``) runs the *data* work -- the
   ``build_manager`` callable -- in a worker thread so it does not hold up other
   sessions.  It must not create Panel/Bokeh models.
3. Creates the :class:`DataUI` on the document's thread and installs it in the
   already served shell with :meth:`DataUI.populate_page`.  The components are
   built fresh for the shell; nothing is moved between pages or documents, and
   nothing is retained per request.

Example::

    def make_app():
        serve_shell_first(
            "My App",
            build_manager=build_my_manager,
            build_ui=lambda manager: DataUI(manager, crs=crs),
        )
"""

from __future__ import annotations

import asyncio
import logging
import time
import traceback

import panel as pn
import panel_material_ui as pmui

logger = logging.getLogger(__name__)

PREPARE_MESSAGE = "Loading saved metadata..."
BUILD_MESSAGE = "Building the station table, map, and plot controls..."
ERROR_MESSAGE = (
    "The application could not be loaded. Please reload the page; "
    "if the problem persists, check the server logs."
)


def loading_shell(title, message=PREPARE_MESSAGE, logo=None):
    """Return ``(page, status)``: a spinner page and its status text pane."""
    from .dataui import DataUI

    status = pn.pane.Markdown(
        f"**{message}**", sizing_mode="stretch_width", align="center"
    )
    main = pn.Column(
        pn.indicators.LoadingSpinner(
            value=True, color="primary", size=50, name="Loading..."
        ),
        status,
        sizing_mode="stretch_both",
        align="center",
    )
    sidebar = pn.Column(
        pn.indicators.LoadingSpinner(
            value=True, color="primary", size=50, name="Loading..."
        )
    )
    options = dict(DataUI._PAGE_OPTIONS)
    if logo:
        options["logo"] = logo
    page = pmui.Page(title=title, sidebar=[sidebar], main=[main], **options)
    return page, status


async def populate_when_ready(
    page,
    status,
    build_manager,
    build_ui,
    *,
    prepare_message=PREPARE_MESSAGE,
    build_message=BUILD_MESSAGE,
    on_ready=None,
    session=None,
    user_id=None,
):
    """Fill the served shell *page*; report failures in the shell.

    ``build_manager()`` runs in a worker thread; ``build_ui(manager)`` and the
    page population run on the calling (document) thread.  Returns the
    ``DataUI`` or ``None`` when loading failed.

    With a :class:`~dvue.session_persistence.SessionManager` as *session*, the
    state saved for *user_id* (the browser's cookie identity) is restored into
    the manager and the UI, and further changes are saved as they happen, so a
    reload -- or a server restart -- brings the same state back.
    """
    from . import session_persistence as sp

    try:
        await asyncio.sleep(0)  # let the shell reach the browser first
        status.object = f"**{prepare_message}**"
        await asyncio.sleep(0)
        started = time.perf_counter()
        saved = {}

        def _build():
            nonlocal saved
            if session is not None and user_id:
                saved = session.load_state(user_id) or {}
            manager = build_manager()
            if saved:
                sp.restore(manager, saved)
            return manager

        manager = await asyncio.to_thread(_build)
        built = time.perf_counter()

        status.object = f"**{build_message}**"
        await asyncio.sleep(0)
        ui = build_ui(manager)
        if session is not None and user_id:
            ui._before_attach = lambda: sp.restore_ui_before_render(ui, saved)
        ui.populate_page(page)
        logger.info(
            "Deferred load: manager %.2fs (worker thread), UI models %.2fs",
            built - started,
            time.perf_counter() - built,
        )
        if session is not None and user_id:
            sp.restore_ui_after_render(ui, saved)
            sp.attach_autosave(
                manager, ui, lambda state: session.save_state(user_id, state)
            )
        if on_ready is not None:
            on_ready(ui, manager)
        return ui
    except Exception:
        logger.error("Loading the application failed:\n%s", traceback.format_exc())
        status.object = f"**{ERROR_MESSAGE}**"
        return None


def serve_shell_first(
    title,
    build_manager,
    build_ui,
    *,
    logo=None,
    prepare_message=PREPARE_MESSAGE,
    build_message=BUILD_MESSAGE,
    on_ready=None,
    session=None,
):
    """App-factory body: serve the shell now and build the app after connect.

    Pass the app's ``SessionManager`` as *session* to restore the user's saved
    state on reload (see :func:`populate_when_ready`).
    """
    page, status = loading_shell(title, prepare_message, logo)
    user_id = session.current_user_id if session is not None else None

    async def _on_load():
        await populate_when_ready(
            page,
            status,
            build_manager,
            build_ui,
            prepare_message=prepare_message,
            build_message=build_message,
            on_ready=on_ready,
            session=session,
            user_id=user_id,
        )

    pn.state.onload(_on_load)
    page.servable(title=title)
    return page
