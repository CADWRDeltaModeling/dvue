"""dvue.hosting -- let a host (e.g. dms_datastore_portal) put a link home in every page.

An app hosted inside a portal should offer a way back to the portal's landing
page.  The host calls :func:`configure_home` once at startup; every
:class:`~dvue.dataui.DataUI` page and loading shell built afterwards then carries
an *All apps* button in its header.  Nothing changes for standalone apps: with no
host configured, :func:`home_header` is empty.

The button has the CSS class :data:`HOME_CSS_CLASS`, which the portal uses to
recognise an existing link, so a page never gets two of them.
"""

from __future__ import annotations

from typing import List, Optional

import panel_material_ui as pmui

# Shared contract with dms_datastore_portal: do not change without changing both.
HOME_CSS_CLASS = "portal-home"

_home = {"url": None, "label": "All apps"}


def configure_home(url: Optional[str], label: str = "All apps") -> None:
    """Set (or, with ``url=None``, clear) the host's landing page link."""
    _home["url"] = url
    _home["label"] = label


def home_button():
    """A new link-button to the host's landing page, or ``None`` when not hosted."""
    if not _home["url"]:
        return None
    return pmui.Button(
        label=_home["label"],
        icon="home",
        href=_home["url"],
        target="_self",
        variant="text",
        color="light",
        css_classes=[HOME_CSS_CLASS],
    )


def home_header() -> List:
    """Header items for the home link: ``[button]`` when hosted, else ``[]``."""
    button = home_button()
    return [button] if button is not None else []
