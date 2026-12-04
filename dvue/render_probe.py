"""A browser-side signal that the page has really been rendered.

Server code that changes widgets right after a page is populated can race the
browser still building them (Tabulator selection raised client errors).  A
:class:`RenderProbe` is a zero-size component whose ``rendered`` parameter is
set to ``True`` *by the browser* when it renders the component, and that value
syncs back to Python.  ``await probe.wait(timeout)`` resolves on that signal.
"""

import asyncio

import param
from panel.custom import JSComponent


class RenderProbe(JSComponent):
    rendered = param.Boolean(default=False, doc="Set to True by the browser once rendered.")

    _esm = """
    export function render({ model }) {
      model.rendered = true
      return document.createElement("span")
    }
    """

    def __init__(self, **params):
        params.setdefault("width", 0)
        params.setdefault("height", 0)
        params.setdefault("margin", 0)
        super().__init__(**params)

    async def wait(self, timeout=10.0):
        """True once the browser rendered the probe; False if *timeout* elapsed first."""
        if self.rendered:
            return True
        loop = asyncio.get_running_loop()
        future = loop.create_future()

        def _on_rendered(event):
            if event.new and not future.done():
                loop.call_soon_threadsafe(future.set_result, True)

        watcher = self.param.watch(_on_rendered, "rendered")
        try:
            return await asyncio.wait_for(future, timeout)
        except asyncio.TimeoutError:
            return False
        finally:
            self.param.unwatch(watcher)
