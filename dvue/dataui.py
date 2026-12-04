# organize imports by category
import warnings
import weakref

warnings.filterwarnings("ignore")
#
import numpy as np
import pandas as pd
import geopandas as gpd
from io import StringIO
from functools import lru_cache

# viz and ui
import hvplot.pandas  # noqa
import holoviews as hv
from holoviews import opts, dim, streams

hv.extension("bokeh")
import cartopy.crs as ccrs
import geoviews as gv

gv.extension("bokeh")
import param
import panel as pn
import panel_material_ui as pmui
from panel.io import location

pn.extension("tabulator", notifications=True, design="material")
pn.extension("gridstack")  # for GridStack layout
#
from . import fullscreen
from . import mui
from .actions import (
    PlotAction,
    TabulateAction,
    PermalinkAction,
    DownloadDataAction,
    DownloadDataCatalogAction,
)

from bokeh.models import CustomJS, HoverTool, Range1d
from bokeh.core.enums import MarkerType

import logging

import urllib.parse
from .utils import full_stack
from .render_probe import RenderProbe
from .catalog import DataCatalog, DataReference, CatalogView  # noqa: F401 – exposed for subclasses
from .views import ViewsManager, create_views_tab

# ---------------------------------------------------------------------------
# Standard DWR disclaimer — import and assign to disclaimer_text on any
# DataUIManager subclass to display it in the sidebar.
# ---------------------------------------------------------------------------
DWR_DISCLAIMER_TEXT = (
    "All information provided by the Department of Water Resources on its Web "
    "pages and Internet sites is made available to provide immediate access for "
    "the convenience of interested persons. While the Department believes the "
    "information to be reliable, human or mechanical error remains a "
    "possibility. Therefore, the Department does not guarantee the accuracy, "
    "completeness, timeliness, or correct sequencing of the information. "
    "Neither the Department of Water Resources nor any of the sources of the "
    "information shall be responsible for any errors or omissions, or for the "
    "use or results obtained from the use of this information. Other specific "
    "cautionary notices may be included on other Web pages maintained by the "
    "Department."
)

# setup logger
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

# ---------------------------------------------------------------------------
# Responsive CSS added to pn.config.raw_css (pmui.Page handles the responsive
# sidebar itself, so only the action-bar wrapping rule is needed)
# ---------------------------------------------------------------------------
_RESPONSIVE_CSS = """
/* Wrap action buttons on narrow screens */
.action-bar-row {
    display: flex;
    flex-wrap: wrap;
    gap: 4px;
}
"""

_MOBILE_CSS = """
/* Mobile: tighter spacing, larger touch targets */
.bk-btn {
    min-height: 40px;
    font-size: 14px;
}
.tabulator .tabulator-row {
    min-height: 44px;
}
/* Cards fill width */
.card {
    margin: 4px 0;
}
"""

if _RESPONSIVE_CSS not in pn.config.raw_css:
    pn.config.raw_css.append(_RESPONSIVE_CSS)

class DataProvider(param.Parameterized):
    """Data-access base class for DataUI.

    Separates the **data-oriented** contract from view-oriented concerns.
    Subclass this when you only need the data layer without the full
    :class:`DataUIManager` view-configuration API (e.g. scripts, notebooks,
    automated pipelines).

    Catalog integration
    -------------------
    The preferred approach is to override the :attr:`data_catalog` property to
    return a :class:`~dvue.catalog.DataCatalog`.  When set:

    * :meth:`get_data_catalog` automatically calls
      ``data_catalog.to_dataframe().reset_index()``.
    * :meth:`get_data_reference` automatically looks up
      :class:`~dvue.catalog.DataReference` objects by name.
    * :meth:`get_data` automatically yields ``ref.getData()`` for each
      selected row.

    Manual override
    ---------------
    Override :meth:`get_data_catalog` and :meth:`get_data` directly for
    full control without a DataCatalog.  This is the pattern used by
    existing subclasses such as ``TimeSeriesDataUIManager`` subclasses that
    store the catalog as a plain :class:`pandas.DataFrame` attribute and
    override ``get_data_catalog()`` to return it directly — that pattern
    continues to work unchanged.

    Example – catalog-based provider
    ---------------------------------
    ::

        class HydroProvider(DataProvider):
            def __init__(self, data_dir, **params):
                super().__init__(**params)
                self._catalog = (
                    DataCatalog()
                    .add_reader(PatternCSVDirectoryReader("{name}__{stationid}__{source}"))
                    .add_source(data_dir)
                )

            @property
            def data_catalog(self):
                return self._catalog

        provider = HydroProvider("/data/hydro")
        df = provider.get_data_catalog()   # pandas DataFrame from catalog metadata
        ref = provider.get_data_reference(df.iloc[0])
        data = ref.getData()               # actual time-series DataFrame
    """

    @property
    def data_catalog(self) -> DataCatalog | None:
        """Return the underlying :class:`~dvue.catalog.DataCatalog`, or ``None``.

        Override this property to expose a :class:`~dvue.catalog.DataCatalog`
        to the UI layer.  When ``None`` (the default), :meth:`get_data_catalog`
        and :meth:`get_data` must be overridden manually.

        .. note::
            This property is intentionally named ``data_catalog`` (not
            ``catalog``) so that subclasses remain free to use ``self.catalog``
            as a plain instance attribute — which is the established pattern
            for :class:`~dvue.tsdataui.TimeSeriesDataUIManager` subclasses
            that store the catalog as a :class:`pandas.DataFrame`.
        """
        return None

    def get_data_catalog(self) -> pd.DataFrame:
        """Return the data catalog as a :class:`pandas.DataFrame`.

        This DataFrame drives the UI table and optional map.  When
        :attr:`catalog` is set the default implementation calls
        ``catalog.to_dataframe().reset_index()`` so that the reference name
        appears as a regular ``'name'`` column that :meth:`get_data_reference`
        can use for lookup.

        Override to provide or transform the DataFrame directly.

        Raises
        ------
        NotImplementedError
            When neither :attr:`data_catalog` nor a subclass override are provided.
        """
        cat = self.data_catalog
        if cat is not None:
            return cat.to_dataframe().reset_index()
        raise NotImplementedError(
            "Override get_data_catalog() or implement the catalog property in your subclass."
        )

    def get_data_reference(self, row: pd.Series) -> DataReference:
        """Return the :class:`~dvue.catalog.DataReference` for *row*.

        Default: resolves the reference name from the ``'name'`` column of
        *row* (present when the catalog DataFrame was built with
        ``reset_index()``) or from the row's string index value, then returns
        ``catalog.get(name)``.

        Override for non-standard row → reference mappings.

        Parameters
        ----------
        row : pd.Series
            A row from the DataFrame returned by :meth:`get_data_catalog`.

        Returns
        -------
        DataReference

        Raises
        ------
        NotImplementedError
            When :attr:`data_catalog` is not set and this method is not overridden.
        KeyError
            When the resolved name is not in the catalog.
        ValueError
            When the reference name cannot be determined from *row*.
        """
        cat = self.data_catalog
        if cat is None:
            raise NotImplementedError(
                "Override get_data_reference() or implement the catalog property in your subclass."
            )
        # When built via catalog.to_dataframe().reset_index(), 'name' is a column.
        # When built without reset_index(), 'name' is the DataFrame index.
        if "name" in row.index:
            ref_name = row["name"]
        elif isinstance(row.name, str):
            ref_name = row.name
        else:
            raise ValueError(
                "Cannot determine reference name from catalog row. "
                "Ensure the catalog DataFrame has a 'name' column or a string index."
            )
        return cat.get(ref_name)

    def get_data(self, df: pd.DataFrame, time_range=None):
        """Yield data :class:`pandas.DataFrame` objects for each selected row.

        Default: calls :meth:`get_data_reference` then ``.getData()`` for
        each row.  Override for custom retrieval or transformation logic
        (e.g. time-range slicing, unit conversion).

        Parameters
        ----------
        df : pd.DataFrame
            A subset of the catalog DataFrame (selected rows from the UI
            table).
        time_range : tuple of (start, end), optional
            Forwarded to :meth:`~dvue.catalog.DataReference.getData` so that
            only the requested time window is loaded (and cached under the
            same key used by the plot action).

        Yields
        ------
        pd.DataFrame
        """
        for _, row in df.iterrows():
            yield self.get_data_reference(row).getData(time_range=time_range)

    def create_panel(self, df: pd.DataFrame):
        """Return a Panel object for displaying the selected data.

        Override to provide a custom visualisation.

        Parameters
        ----------
        df : pd.DataFrame
            The selected rows from the catalog table.

        Raises
        ------
        NotImplementedError
        """
        raise NotImplementedError("Override create_panel() in your subclass.")

    def get_station_ids(self, df: pd.DataFrame) -> list:
        """Return a list of unique station display names from the catalog."""
        return list((df.apply(self.build_station_name, axis=1).astype(str).unique()))

    def build_station_name(self, r: pd.Series) -> str:
        """Build a display name for a station row.  Override in your subclass."""
        raise NotImplementedError("Override build_station_name() in your subclass.")


class DataUIManager(DataProvider):
    """
    Full manager for DataUI: data layer + view layer.

    Combines :class:`DataProvider` (data access) with view-layer configuration
    for table display, map visualisation, and interactive widgets.
    Subclass :class:`DataProvider` alone when you only need the data layer.

    You **must** override all abstract methods in both layers that are relevant
    to your application.  Methods marked as optional may be left as-is or
    overridden for customisation.

    Data-layer methods (inherited from DataProvider)
    -------------------------------------------------
    Override **one** of the following strategies:

    * Set :attr:`~DataProvider.data_catalog` property → automatic DataFrame +
      data retrieval from a :class:`~dvue.catalog.DataCatalog`.
    * Override :meth:`~DataProvider.get_data_catalog` directly → supply your
      own DataFrame (the established pattern for
      :class:`~dvue.tsdataui.TimeSeriesDataUIManager` subclasses).

    Additional overrides available:

    * :meth:`~DataProvider.get_data_reference` – custom row → DataReference
      mapping.
    * :meth:`~DataProvider.get_data` – custom data loading / transformation.
    * :meth:`~DataProvider.create_panel` – custom visualisation panel.
    * :meth:`~DataProvider.build_station_name` – station display name from row.

    View-layer methods (must override)
    -----------------------------------
    * :meth:`get_table_column_width_map`
    * :meth:`get_table_filters`
    * :meth:`get_tooltips`
    * :meth:`get_map_color_columns`
    * :meth:`get_name_to_color`
    * :meth:`get_map_marker_columns`
    * :meth:`get_name_to_marker`

    Optional view-layer overrides
    ------------------------------
    * :meth:`get_widgets`
    * :meth:`get_data_actions`
    * :meth:`get_no_selection_message`
    * ``disclaimer_text`` param — set to any string to show a collapsible
      Disclaimer card at the bottom of the sidebar (use ``DWR_DISCLAIMER_TEXT``
      for the standard DWR disclaimer).
    """

    disclaimer_text = param.String(
        default=None,
        allow_None=True,
        doc=(
            "Text for a collapsible Disclaimer card shown at the bottom of the "
            "sidebar. Set to DWR_DISCLAIMER_TEXT for the standard DWR disclaimer, "
            "or any other string for a custom notice. Leave None to omit."
        ),
    )
    show_permalink = param.Boolean(
        default=False,
        doc="Show the 'Permalink' button in the action bar. Set to False to hide it.",
    )
    show_reset_session_button = param.Boolean(
        default=False,
        doc="Show a 'Reset Session' button at the right end of the action bar.",
    )
    session_cookie_name = param.String(
        default="dvue_user_id",
        doc=(
            "Name of the persistent user-identity cookie cleared by the "
            "'Reset Session' button.  Must match the cookie_name used by "
            "install_session_handler() / SessionManager."
        ),
    )

    # View-layer hint: cartopy CRS for the map panel.  Set as an instance
    # attribute in subclass ``__init__`` (e.g. ``self.crs = ccrs.UTM(10)``).
    # When ``None`` (default), ``serve_session_app`` / ``serve_desktop_app``
    # will try to read it from the manager before falling back to no map.
    crs = None

    @classmethod
    def help(cls):
        """
        Print a summary of required methods and their purpose.
        """
        print(cls.__doc__)
        for name, method in cls.__dict__.items():
            if getattr(method, "__isabstractmethod__", False):
                print(f"- {name}: {method.__doc__}")

    def get_widgets(self) -> dict:
        """
        Return a dict mapping tab label → Panel content Column for the sidebar.

        Override to provide custom widgets.  Return a ``dict`` with string keys
        (tab labels) and Panel layout values (one per sidebar tab).  The base
        implementation returns an empty dict; ``create_view()`` falls back to a
        plain "Options" tab when a non-dict value is returned (backward-compat
        for subclasses that have not yet been migrated).
        """
        return {}

    # ------------------------------------------------------------------
    # Table / view configuration
    # ------------------------------------------------------------------

    def get_table_columns(self) -> list:
        """
        Return the list of columns to display in the table. By default, uses keys from get_table_column_width_map().
        """
        return list(self.get_table_column_width_map().keys())

    def get_table_schema(self, df: pd.DataFrame | None = None) -> dict:
        """Return a formal table schema contract.

        Subclasses can override this to explicitly declare column ownership.
        Supported keys:
        - ``required_columns``: ordered columns always shown when present
        - ``optional_columns``: ordered candidate columns
        - ``hidden_by_default``: columns hidden at startup
        - ``drop_if_all_null``: whether optional all-null columns are dropped
        - ``column_widths``: explicit width map (``{"col": "10%"}``)
        - ``filters``: explicit filter config map

        The default returns an empty schema.  Subclasses should override this
        directly to declare column ownership.  Legacy subclasses that override
        ``get_table_column_width_map()`` and ``get_table_filters()`` still work
        because those public methods are called directly by the framework.
        """
        return {
            "required_columns": [],
            "optional_columns": [],
            "hidden_by_default": [],
            "drop_if_all_null": False,
            "column_widths": {},
            "filters": {},
        }

    def get_hidden_table_columns(self, df: pd.DataFrame | None = None) -> list[str]:
        """Return schema columns that should be hidden when the table first renders."""
        if df is None:
            return list(self.get_table_schema().get("hidden_by_default", []))
        return list(self.get_table_schema(df).get("hidden_by_default", []))

    def get_table_column_width_map(self) -> dict:
        """Return a dict mapping column names to width strings (e.g. ``'10%'``).

        The default proxies to ``get_table_schema()["column_widths"]``.
        Legacy subclasses that override this method directly still work
        because Python's MRO will call the override, not this base.
        """
        return dict(self.get_table_schema().get("column_widths", {}))

    def get_table_filters(self) -> dict:
        """Return a dict specifying filter widgets for each column.

        The default proxies to ``get_table_schema()["filters"]``.
        Legacy subclasses that override this method directly still work
        because Python's MRO will call the override, not this base.
        """
        return dict(self.get_table_schema().get("filters", {}))

    @lru_cache(maxsize=128)
    def get_no_selection_message(self) -> str:
        """
        Return the message to be displayed when no selection is made.
        Reads from dataui.noselection.html.
        """
        import os

        resource_path = os.path.join(os.path.dirname(__file__), "dataui.noselection.html")
        with open(resource_path, "r") as file:
            no_selection_message = file.read()
        return no_selection_message

    def get_tooltips(self) -> list:
        """
        Return a list of tooltips for map features.

        You must override this in your subclass.
        """
        raise NotImplementedError("You must implement get_tooltips() in your subclass.")

    def get_map_color_columns(self) -> list:
        """
        Return the columns that can be used to color the map.

        You must override this in your subclass.
        """
        raise NotImplementedError("You must implement get_map_color_columns() in your subclass.")

    def get_name_to_color(self) -> dict:
        """
        Return a dictionary mapping column names to color names.

        You must override this in your subclass.
        """
        raise NotImplementedError("You must implement get_name_to_color() in your subclass.")

    def get_map_marker_columns(self) -> list:
        """
        Return the columns that can be used to set map marker types.

        You must override this in your subclass.
        """
        raise NotImplementedError("You must implement get_map_marker_columns() in your subclass.")

    def get_name_to_marker(self) -> dict:
        """
        Return a dictionary mapping column names to marker names. Must be implemented by subclasses.
        """
        raise NotImplementedError("Subclasses must implement get_name_to_marker().")

    def get_map_option_widgets(self):
        """Return extra Panel widgets to append to the Map Options sidebar tab.

        Override in a subclass to add parameter-type filters, year-range
        sliders, or any other map-side controls.  Return ``None`` (default)
        to add nothing.
        """
        return None

    def get_background_map_layer(self):
        """Return an optional GeoViews element to display as a non-interactive
        background layer on the map, beneath the catalog-linked features.

        Override in a subclass to show a static backdrop (e.g. channel network,
        coastline) when the catalog has no geometry of its own.  Return ``None``
        (default) to add nothing.
        """
        return None

    def get_sidebar_disclaimer(self):
        """Return a Panel pane with disclaimer content for the modal dialog,
        or ``None`` (default) to add nothing.

        Set the ``disclaimer_text`` param to have it rendered automatically,
        or override this method to return a custom Panel component.
        """
        if not self.disclaimer_text:
            return None
        return pn.pane.Markdown(
            f"## Disclaimer\n\n{self.disclaimer_text}",
            sizing_mode="stretch_width",
        )

    def get_version(self) -> str:
        """Return a version string for the running application.

        Override in a subclass to return the app-specific package version.
        The default reads the dvue package version.
        """
        try:
            from dvue._version import version
            return version
        except Exception:
            return "unknown"

    def get_about_text(self) -> str:
        """Return a markdown string shown in the About modal.

        Override in a subclass to provide application-specific information.
        Return an empty string (the default) to show only the auto-generated
        version block.
        """
        return ""

    def get_data_actions(self) -> list:
        """Return a list of default data actions. Override to customize available actions."""
        plot_action = PlotAction()
        tabulate_action = TabulateAction()
        download_action = DownloadDataAction()
        permalink_action = PermalinkAction()
        download_catalog = DownloadDataCatalogAction()
        plot_button = dict(
            name="Plot",
            button_type="primary",
            icon="chart-line",
            action_type="display",
            callback=plot_action.callback,
            selection_required=True,
        )
        tabulate_button = dict(
            name="Tabulate",
            button_type="primary",
            icon="table",
            action_type="display",
            callback=tabulate_action.callback,
            selection_required=True,
        )
        # Combine Download Data + Download Catalog into a single MenuButton.
        download_menu_button = dict(
            name="Download",
            button_type="success",
            icon="download",
            action_type="download_menu",
            selection_required=True,
            items=[
                dict(label="Download Data",    filename="data.csv",    callback=download_action.callback),
                dict(label="Download Catalog", filename="catalog.csv", callback=download_catalog.callback),
            ],
        )
        permalink_button = dict(
            name="Permalink",
            button_type="primary",
            icon="link",
            action_type="link",
            callback=permalink_action.callback,
        )
        actions = [plot_button, tabulate_button, download_menu_button]
        if self.show_permalink:
            actions.append(permalink_button)
        return actions

    def get_mobile_table_columns(self) -> list:
        """Return column names to display in the condensed mobile table.

        Override in subclasses to customize. Defaults to the first 4 columns
        from :meth:`get_table_column_width_map`.
        """
        return list(self.get_table_column_width_map().keys())[:4]

    def get_mobile_actions(self) -> list:
        """Return actions for the mobile action bar.

        Override in subclasses to customize. Defaults to Plot only.
        """
        actions = self.get_data_actions()
        return [a for a in actions if a.get("name") == "Plot"][:1]

    def get_mobile_widgets(self):
        """Return a Panel component with mobile-friendly widget controls.

        Override in subclasses to provide a compact widget set.
        Defaults to None (no extra controls beyond the action bar).
        """
        return None


notifications = pn.state.notifications


class DataUI(param.Parameterized):
    """
    Show table (and map) of data from a catalog. If the catalog manager returns a catalog that is a GeoDataFrame it will display a map of the data.

    Selection on table rows or map will select the corresponding rows in the other view (map or table). It supports 1-to-many mapping of stations to rows in the catalog.

    Actions on the selections are supported via the buttons on the table. These are configurable by the catalog manager.
    """

    view_type = param.Selector(
        objects=["combined", "table", "display"],
        default="combined",
        doc="Type of view to display: combined, table only, or display panel only",
    )

    map_color_category = param.Selector(
        objects=[],
        doc="Options for the map color category selection",
    )
    show_map_colors = param.Boolean(default=True, doc="Show map colors for selected category")
    map_marker_category = param.Selector(
        objects=[],
        doc="Options for the map marker category selection",
    )
    show_map_markers = param.Boolean(default=False, doc="Show map markers for selected category")
    map_default_span = param.Number(default=15000, doc="Default span for map zoom in meters")
    map_non_selection_alpha = param.Number(default=0.2, doc="Non selection alpha")
    map_point_size = param.Number(default=10, doc="Point size for map")

    query = param.String(
        default="",
        doc='Query to filter stations. See <a href="https://pandas.pydata.org/docs/reference/api/pandas.DataFrame.query.html">Pandas Query</a> for details. E.g. max_year <= 2023',
    )
    use_regex_filter = param.Boolean(
        default=False,
        doc="Use regex for table filtering instead of 'like' functionality",
    )
    map_filters_table = param.Boolean(
        default=True,
        doc="When enabled, map clicks filter the table rows instead of highlighting them. The map is unaffected by table changes in this mode.",
    )
    _SIDEBAR_MAP_HEIGHT = 350
    _DISPLAY_MAP_RIGHT_GUTTER = 48
    # --- Proxy params: only updated when map_filters_table=False so the map
    # DynamicMap is decoupled from table events while filter mode is active. ---
    _map_sel_proxy = param.List(default=[], precedence=-1)
    _map_filter_proxy = param.Integer(default=0, precedence=-1)

    # Bumped whenever user-visible state changes that has no param of its own
    # (map filter, plots opened); session persistence watches it.
    _state_version = param.Integer(default=0, precedence=-1)

    # DataUI params saved by :func:`dvue.session_persistence.snapshot`.
    _PERSIST_PARAMS = (
        "view_type",
        "query",
        "use_regex_filter",
        "map_color_category",
        "show_map_colors",
        "map_marker_category",
        "show_map_markers",
        "map_non_selection_alpha",
        "map_point_size",
        "map_filters_table",
    )
    # Plots/tables opened from the action bar, replayed after a reload.
    _MAX_DISPLAY_HISTORY = 5
    replay_plots = param.Selector(
        default="last",
        objects=["last", "all", "off"],
        doc=(
            "What a reload re-opens from the plots the visitor had: only the most "
            "recent one (default), all that were saved, or none. Applications "
            "choose; it is not a saved user setting."
        ),
    )
    # Query-string keys DataUI itself reads/writes (see setup_url_sync and the
    # selection/filter sync); managers add theirs via ``_URL_PARAM_MAP``.
    _URL_QUERY_KEYS = ("vt", "rf", "q", "sel", "flt")

    def notify_state_changed(self):
        """Tell session persistence that something worth saving changed."""
        self._state_version += 1

    def selected_row_keys(self):
        """Stable keys (catalog ``name`` or index label) of the selected table rows."""
        table = getattr(self, "display_table", None)
        if table is None or not table.selection:
            return []
        labels = table.value.index[list(table.selection)]
        if "name" in self._dfcat.columns:
            return self._dfcat["name"].reindex(labels).tolist()
        return labels.tolist()

    def positions_for_row_keys(self, keys):
        """Table row positions for the :meth:`selected_row_keys` *keys* (missing ones dropped)."""
        table = getattr(self, "display_table", None)
        if table is None or not keys:
            return []
        labels = table.value.index
        if "name" in self._dfcat.columns:
            names = self._dfcat["name"].reindex(labels).tolist()
        else:
            names = labels.tolist()
        wanted = set(keys)
        return [i for i, name in enumerate(names) if name in wanted]

    def record_display_action(self, action_name):
        """Remember a plot/table action so a reload can open it again."""
        keys = self.selected_row_keys()
        if not keys:
            return
        history = self._display_history
        history.append({"action": action_name, "keys": keys})
        del history[: -self._MAX_DISPLAY_HISTORY]
        self.notify_state_changed()

    def __init__(
        self,
        dataui_manager,
        crs=ccrs.PlateCarree(),
        station_id_column=None,
        initial_map_extent=None,
        **kwargs,
    ):
        self._crs = crs
        self._station_id_column = station_id_column
        self._initial_map_extent = initial_map_extent
        self._extent_applied_figures = weakref.WeakSet()
        self._watched_map_sources = weakref.WeakSet()
        super().__init__(**kwargs)
        self._dataui_manager = dataui_manager
        self._dataui_manager._dataui = self  # insert a reference to self in the dataui_manager for progress bar updates for example
        self._dfcat_full = self._dataui_manager.get_data_catalog()
        self._dfcat = self._dfcat_full
        self._views_manager = ViewsManager()
        self.param.map_color_category.objects = self._dataui_manager.get_map_color_columns() or []
        if self.param.map_color_category.objects:
            self.map_color_category = self.param.map_color_category.objects[0]
        self.param.map_marker_category.objects = self._dataui_manager.get_map_marker_columns() or []
        if self.param.map_marker_category.objects:
            self.map_marker_category = self.param.map_marker_category.objects[0]
        self._dfmapcat = self._get_map_catalog()
        self._map_filter_station_ids = None
        self._dfcat_before_map_filter = None
        self._display_history = []
        self._replayable_actions = {}

        if isinstance(self._dfcat, gpd.GeoDataFrame):
            from .tile_sources import get_carto_tile_source

            self._tmap = get_carto_tile_source()
            _bg_layer = self._dataui_manager.get_background_map_layer()
            if _bg_layer is not None:
                self._tmap = self._tmap * _bg_layer
            self.build_map_of_features(self._dfmapcat, crs=self._crs)
            if hasattr(self, "_station_select"):
                self._station_select.source = self._map_features
            else:
                self._station_select = streams.Selection1D(source=self._map_features)
        else:
            warnings.warn("No geolocation data found in catalog. Not displaying map of stations.")

    def _project_initial_map_extent(self):
        """Return configured lat/lon bounds projected for the rendered basemap.

        Latitude defines the vertical extent. Longitude is centered at the
        requested midpoint and capped narrowly enough to focus on the Delta
        without changing the map projection's aspect ratio.
        """
        if self._initial_map_extent is None:
            return None
        west, south, east, north = self._initial_map_extent
        center_lon = (west + east) / 2
        longitude_half_span = min((east - west) / 2, 0.6)
        return gv.util.project_extents(
            (
                center_lon - longitude_half_span,
                south,
                center_lon + longitude_half_span,
                north,
            ),
            ccrs.PlateCarree(),
            ccrs.GOOGLE_MERCATOR,
        )

    def _apply_initial_map_extent(self, map_object):
        """Apply initial ranges to the complete tile-and-points overlay."""
        initial_extent = self._project_initial_map_extent()
        if initial_extent is None:
            return map_object
        xmin, ymin, xmax, ymax = initial_extent
        extent_opts = dict(
            xlim=(xmin, xmax),
            ylim=(ymin, ymax),
            apply_ranges=False,
            backend_opts={
                "plot.x_range": Range1d(start=xmin, end=xmax),
                "plot.y_range": Range1d(start=ymin, end=ymax),
            },
            hooks=[self._make_initial_extent_hook(initial_extent)],
        )
        if isinstance(map_object, (hv.Overlay, hv.DynamicMap)):
            extent_opts["framewise"] = False
        apply_opts = getattr(map_object, "apply", None)
        if apply_opts is not None:
            try:
                return apply_opts.opts(**extent_opts)
            except Exception:
                logger.debug("Dynamic map extent opts failed; using static opts")
        return map_object.opts(**extent_opts)

    def _make_initial_extent_hook(self, initial_extent):
        """Build a one-shot hook for a rendered Bokeh map figure."""
        xmin, ymin, xmax, ymax = initial_extent

        def _force_initial_extent(plot, element):
            figure = plot.handles.get("plot")
            if figure is None or figure in self._extent_applied_figures:
                return
            self._extent_applied_figures.add(figure)

            def _set_fixed_ranges():
                figure.x_range = Range1d(start=xmin, end=xmax)
                figure.y_range = Range1d(start=ymin, end=ymax)

            _set_fixed_ranges()
            if figure.document is not None:
                figure.document.add_next_tick_callback(_set_fixed_ranges)

        return _force_initial_extent

    def _get_map_catalog(self):
        if (
            isinstance(self._station_id_column, str)
            and self._station_id_column in self._dfcat.columns
        ):
            dfx = self._dfcat.groupby(self._station_id_column).first().reset_index()
            # groupby().first().reset_index() loses GeoDataFrame type — re-wrap.
            if not isinstance(dfx, gpd.GeoDataFrame) and isinstance(self._dfcat, gpd.GeoDataFrame):
                if "geometry" in dfx.columns:
                    dfx = gpd.GeoDataFrame(dfx, geometry="geometry", crs=self._dfcat.crs)
            if isinstance(dfx, gpd.GeoDataFrame):
                dfx = dfx.dropna(subset=["geometry"])
                dfx = dfx.set_crs(self._dfcat.crs)
        else:
            dfx = self._dfcat
        return dfx

    def build_map_of_features(
        self,
        dfmap,
        crs,
        show_color_by=None,
        color_by=None,
        non_selection_alpha=None,
        point_size=None,
    ):
        # Fall back to current param values when called without explicit arguments (e.g. from __init__)
        if show_color_by is None:
            show_color_by = self.show_map_colors
        if color_by is None:
            color_by = self.map_color_category
        if non_selection_alpha is None:
            non_selection_alpha = self.map_non_selection_alpha
        if point_size is None:
            point_size = self.map_point_size

        tooltips = self._dataui_manager.get_tooltips()
        # if station_id column is defined then consolidate the self._dfcat into a single row per station
        # this is useful when we have multiple rows per station
        hover = HoverTool(tooltips=tooltips)

        color_dict = None
        column_color = "Category10"  # default; re-resolved below if show_color_by
        color_column = None
        if show_color_by:
            name_to_color = self._dataui_manager.get_name_to_color()
            column_color = (
                name_to_color.get(color_by, "Category10")
                if isinstance(name_to_color, dict)
                else name_to_color
            )
            if isinstance(column_color, dict):
                color_dict = column_color
            elif isinstance(column_color, list):
                unique_vals = list(dfmap[color_by].unique()) if color_by in dfmap.columns else []
                color_dict = {v: column_color[i % len(column_color)] for i, v in enumerate(unique_vals)}
            elif isinstance(column_color, str) and color_by in dfmap.columns:
                from holoviews.plotting.util import process_cmap

                unique_vals = list(dfmap[color_by].dropna().unique())
                try:
                    ordered_vals = sorted(
                        unique_vals,
                        key=lambda value: (
                            0,
                            float(value),
                            "",
                        )
                        if isinstance(value, (int, float))
                        or str(value).replace(".", "", 1).isdigit()
                        else (1, 0, str(value)),
                    )
                except Exception:
                    ordered_vals = unique_vals
                palette = process_cmap(
                    column_color, max(1, len(ordered_vals))
                )
                color_dict = dict(zip(ordered_vals, palette))
            if color_dict is not None and color_by in dfmap.columns:
                color_column = "_dvue_color"
                dfmap = dfmap.copy()
                dfmap[color_column] = dfmap[color_by].map(
                    lambda value: color_dict.get(value, "#808080")
                )
        # check if the dfmap is a geodataframe
        try:
            if isinstance(dfmap, gpd.GeoDataFrame):
                if dfmap.empty:
                    # Keep an empty but valid Points element so map widgets still render.
                    self._map_source_df = pd.DataFrame(columns=["__x__", "__y__"])
                    self._map_features = gv.Points(
                        pd.DataFrame(columns=["__x__", "__y__"]),
                        kdims=["__x__", "__y__"],
                        crs=crs,
                    ).opts(active_tools=["wheel_zoom"], responsive=True)
                    return self._map_features
                geom_type = str.lower(str(dfmap.geometry.iloc[0].geom_type))
                if "point" in geom_type:
                    # Passing a GeoDataFrame directly to gv.Points fails in newer
                    # geoviews versions (GeomDictInterface "non-flat" error during
                    # projection).  Extract explicit x/y columns to work around it.
                    #
                    # Pre-project geographic (lat/lon, e.g. EPSG:4326) data to Web
                    # Mercator so GeoViews does not need to re-project at render time.
                    # This avoids two problems:
                    #   1. The ~28 km northing offset that arises when cartopy maps
                    #      PlateCarree (WGS84 ellipsoid) to spherical Web Mercator.
                    #   2. AttributeError: 'Geodetic' has no 'y_limits' in
                    #      geoviews.util.project_extents.
                    _dfmap_pts = dfmap
                    _pts_crs = crs
                    if (
                        isinstance(dfmap, gpd.GeoDataFrame)
                        and dfmap.crs is not None
                        and dfmap.crs.is_geographic
                    ):
                        _dfmap_pts = dfmap.to_crs("EPSG:3857")
                        _pts_crs = ccrs.GOOGLE_MERCATOR
                    dfpts = _dfmap_pts.copy()
                    dfpts["__x__"] = _dfmap_pts.geometry.x
                    dfpts["__y__"] = _dfmap_pts.geometry.y
                    dfpts = dfpts.drop(columns=["geometry"])
                    # Drop columns containing non-scalar objects (e.g. reader instances
                    # stored in the 'source' attribute) that pandas cannot sort/compare.
                    scalar_cols = [
                        c for c in dfpts.columns
                        if dfpts[c].dtype != object
                        or dfpts[c].map(lambda v: isinstance(v, (str, type(None)))).all()
                    ]

                    dfpts = dfpts[scalar_cols]
                    self._map_features = gv.Points(dfpts, kdims=["__x__", "__y__"], crs=_pts_crs)
                    self._map_source_df = dfpts  # one row per feature
                elif "linestring" in geom_type:
                    self._map_features = gv.Path(dfmap, crs=crs)
                    self._map_source_df = pd.DataFrame(dfmap.drop(columns=["geometry"]))  # one row per path
                elif "polygon" in geom_type:
                    self._map_features = gv.Polygons(dfmap, crs=crs)
                    self._map_source_df = pd.DataFrame(dfmap.drop(columns=["geometry"]))  # one row per polygon
                else:  # pragma: no cover
                    raise ValueError("Unknown geometry type " + geom_type)
        except Exception as e:
            logger.error(f"Error building map of features: {e}")
            self._map_source_df = pd.DataFrame(columns=["__x__", "__y__"])
            self._map_features = gv.Points(
                pd.DataFrame(columns=["__x__", "__y__"]),
                kdims=["__x__", "__y__"],
                crs=crs,
            )
        if show_color_by:
            has_color_column = color_column is not None and color_column in [
                d.name for d in self._map_features.dimensions()
            ]
            if color_column is not None and not has_color_column:
                # Empty fallback element without the color column.
                color_spec = "blue"
            elif has_color_column:
                # The column holds literal colors, so HoloViews emits a plain Bokeh
                # field spec (no color mapper) on every glyph variant, including the
                # selection/nonselection/hover copies.
                color_spec = dim(color_column)
            else:
                color_spec = None
            if color_spec is not None:
                if isinstance(self._map_features, gv.Points):
                    self._map_features = self._map_features.opts(color=color_spec)
                elif isinstance(self._map_features, gv.Path):
                    self._map_features = self._map_features.opts(line_color=color_spec)
                elif isinstance(self._map_features, gv.Polygons):
                    self._map_features = self._map_features.opts(fill_color=color_spec)
                else:
                    self._map_features = self._map_features.opts(color=color_spec)
            else:
                # Named colormap string (e.g. "Category10", "Viridis") — HoloViews
                # routes this through a proper Bokeh ColorMapper, which is accepted.
                if isinstance(self._map_features, gv.Points):
                    self._map_features = self._map_features.opts(
                        color=dim(color_by), cmap=column_color
                    )
                elif isinstance(self._map_features, gv.Path):
                    self._map_features = self._map_features.opts(
                        line_color=dim(color_by), cmap=column_color
                    )
                elif isinstance(self._map_features, gv.Polygons):
                    self._map_features = self._map_features.opts(
                        fill_color=dim(color_by), cmap=column_color
                    )
                else:
                    self._map_features = self._map_features.opts(
                        color=dim(color_by), cmap=column_color
                    )
        else:
            if isinstance(self._map_features, gv.Points):
                self._map_features = self._map_features.opts(color="blue")
            elif isinstance(self._map_features, gv.Path):
                self._map_features = self._map_features.opts(line_color="blue")
            elif isinstance(self._map_features, gv.Polygons):
                self._map_features = self._map_features.opts(fill_color="blue")
            else:
                self._map_features = self._map_features.opts(color="blue")
        if isinstance(self._map_features, gv.Points):
            self._map_features = self._map_features.opts(
                opts.Points(
                    tools=["tap", hover, "lasso_select", "box_select"],
                    nonselection_alpha=non_selection_alpha,
                    size=point_size,
                )
            )
        elif isinstance(self._map_features, gv.Path):
            self._map_features = self._map_features.opts(
                opts.Path(
                    tools=["tap", hover, "lasso_select", "box_select"],
                    nonselection_alpha=non_selection_alpha,
                    line_width=2,
                )
            )
        elif isinstance(self._map_features, gv.Polygons):
            self._map_features = self._map_features.opts(
                opts.Polygons(
                    tools=["tap", hover, "lasso_select", "box_select"],
                    nonselection_alpha=non_selection_alpha,
                )
            )
        else:
            raise "Unknown map feature type " + str(type(self._map_features))
        self._map_features = self._map_features.opts(active_tools=["wheel_zoom"], responsive=True)
        return self._map_features

    def update_map_features(
        self,
        show_color_by,
        color_by,
        show_marker_by,
        marker_by,
        query,
        selection,
        map_default_span,
        map_non_selection_alpha,
        map_point_size,
        filters=None,  # not read directly; kept for call-site compatibility
    ):
        """Update the map features based on the selection in the table or filters or query. Also updates if the color or marker by columns are changed"""
        query = query.strip()
        dfs = self._get_map_catalog()
        if self.map_filters_table:
            # In filter mode the map is restricted to stations visible in the
            # current table view (based on header filters / query) so that the
            # user can see which stations are available before clicking to select.
            # When nothing is selected on the map yet the full filtered set is
            # shown; once a map click fires, select_data_catalog filters the table.
            table_view = self._safe_current_view()
            if (
                self._station_id_column
                and self._station_id_column in table_view.columns
            ):
                current_view = dfs[
                    dfs[self._station_id_column].isin(
                        table_view[self._station_id_column]
                    )
                ]
            else:
                current_view = dfs.loc[
                    dfs.index.isin(table_view.index)
                ]
            if isinstance(current_view, gpd.GeoDataFrame):
                current_view = current_view.loc[current_view.is_valid]
            current_selection = []
        else:
            # select only those rows in dfs that have station_id_column in self.display_table.current_view
            if (
                self._station_id_column
                and self._station_id_column in self._safe_current_view().columns
            ):
                current_view = dfs[
                    dfs[self._station_id_column].isin(
                        self._safe_current_view()[self._station_id_column]
                    )
                ]
                # if current_view is a geodataframe, keep only valid geometries
                if isinstance(current_view, gpd.GeoDataFrame):
                    current_view = current_view.loc[current_view.is_valid]
                current_table_selected = self._dfcat.iloc[selection]
                current_selected = current_view[
                    current_view[self._station_id_column].isin(
                        current_table_selected[self._station_id_column]
                    )
                ]
            else:
                current_view = dfs.loc[self._safe_current_view().index]
                if isinstance(current_view, gpd.GeoDataFrame):
                    current_view = current_view.loc[current_view.is_valid]
                current_table_selected = self._dfcat.iloc[selection]
                current_selected = current_table_selected
            # Filter out -1 entries: math refs with NaN geometry are absent from
            # current_view (filtered by .is_valid above) so get_indexer returns -1
            # for them. Passing -1 to Bokeh's selected= is interpreted as "last row"
            # (Python-style negative index), selecting the wrong geo point on the map.
            current_selection = [
                i for i in current_view.index.get_indexer(current_selected.index).tolist()
                if i >= 0
            ]
        try:
            if len(query) > 0:
                current_view = current_view.query(query)
        except Exception as e:
            str_stack = full_stack()
            logger.error(str_stack)
            notifications.error(f"Error while fetching data for {str_stack}", duration=0)
        # Pass values directly to build_map_of_features instead of assigning to self params,
        # which would fire param events on the same params pn.bind is watching and create a
        # reactive cycle that Panel would suppress.
        self._map_features = self.build_map_of_features(
            current_view,
            self._crs,
            show_color_by=show_color_by,
            color_by=color_by,
            non_selection_alpha=map_non_selection_alpha,
            point_size=map_point_size,
        )
        if isinstance(self._map_features, gv.Points):
            if show_marker_by:
                name_to_marker = self._dataui_manager.get_name_to_marker()
                # get_name_to_marker() returns {column_name: {value: marker}} or a list.
                # Extract the per-column dict before passing to categorize().
                if isinstance(name_to_marker, dict):
                    column_marker = name_to_marker.get(marker_by, {})
                elif isinstance(name_to_marker, list):
                    unique_vals = list(current_view[marker_by].unique()) if marker_by in current_view.columns else []
                    column_marker = {v: name_to_marker[i % len(name_to_marker)] for i, v in enumerate(unique_vals)}
                else:
                    column_marker = {}
                self._map_features = self._map_features.opts(
                    marker=dim(marker_by).categorize(column_marker, default="circle")
                )
            else:
                self._map_features = self._map_features.opts(marker="circle")
        with param.discard_events(self._station_select):
            map_opts = dict(
                default_span=map_default_span,  # for max zoom this is the default span in meters
                selected=current_selection,
            )
            initial_extent = self._project_initial_map_extent()
            if initial_extent is not None:
                xmin, ymin, xmax, ymax = initial_extent
                map_opts.update(
                    xlim=(xmin, xmax),
                    ylim=(ymin, ymax),
                    apply_ranges=False,
                    backend_opts={
                        "plot.x_range": Range1d(start=xmin, end=xmax),
                        "plot.y_range": Range1d(start=ymin, end=ymax),
                    },
                    hooks=[self._make_initial_extent_hook(initial_extent)],
                )
            self._map_features = self._map_features.opts(**map_opts)
        self._station_select.source = self._map_features
        panes = [
            (pane, height)
            for pane, height in (
                (getattr(self, "_main_map_pane", None), None),
                (getattr(self, "_sidebar_map_pane", None), self._SIDEBAR_MAP_HEIGHT),
                (getattr(self, "_mobile_map_pane", None), self._SIDEBAR_MAP_HEIGHT),
            )
            if pane is not None
        ]
        if panes:
            # Render every map first and link their data sources so a selection
            # made on any of them is shown on all of them.
            figures = [
                self._render_main_map_figure(
                    self._tmap * self._map_features, height=height
                )
                for _, height in panes
            ]
            self._link_map_figures(*figures)
            for (pane, _), figure in zip(panes, figures):
                pane.object = figure
        return self._map_features

    # ------------------------------------------------------------------
    # Map-filter-table helpers
    # ------------------------------------------------------------------

    def _get_table_df_for_display(self, df):
        """Convert *df* (possibly a GeoDataFrame) to a plain DataFrame with the
        same columns as the current Tabulator widget, ready for assignment to
        ``display_table.value``."""
        try:
            tbl_df = pd.DataFrame(df) if isinstance(df, gpd.GeoDataFrame) else df
        except Exception:
            tbl_df = df
        tbl_cols = self.display_table.value.columns
        return tbl_df.reindex(columns=tbl_cols)

    def _refresh_table_with_map_filter(self):
        """Restrict the Tabulator to rows matching ``_map_filter_station_ids``."""
        ids = self._map_filter_station_ids
        if ids is None:
            return
        idcol = self._station_id_column
        if idcol and idcol in self._dfcat.columns:
            filtered = self._dfcat[self._dfcat[idcol].isin(ids)]
        else:
            # ids is a set of index labels when there is no station_id_column
            filtered = self._dfcat.loc[self._dfcat.index.isin(ids)]
        tbl_df = self._get_table_df_for_display(filtered)
        self.display_table.param.update(value=tbl_df, selection=[])

    def _clear_map_filter(self):
        """Remove the active map filter and restore the full catalog in the table."""
        if self._map_filter_station_ids is None:
            return
        self._map_filter_station_ids = None
        tbl_df = self._get_table_df_for_display(self._dfcat)
        self.display_table.param.update(value=tbl_df, selection=[])

    def _on_map_filter_mode_changed(self, event):
        """Restore normal table and re-sync map selection when filter mode is toggled off."""
        if not event.new:
            self._clear_map_filter()
            # Re-sync proxy param with current table selection so map highlights
            # immediately reflect any rows selected while filter mode was active.
            self._map_sel_proxy = list(self.display_table.selection)

    def _apply_map_filter(self, index):
        """Apply a filter to the table based on the *index* of selected map features.

        Called instead of the normal ``select_data_catalog`` path when
        ``map_filters_table`` is True.
        """
        # Empty selection — clear any active filter
        if not index:
            self._clear_map_filter()
            return
        map_df = self._map_features.dframe()
        n_map = len(map_df)
        index = [i for i in index if 0 <= i < n_map]
        if not index:
            self._clear_map_filter()
            return
        idcol = self._station_id_column
        if idcol and idcol in self._dfcat.columns:
            self._map_filter_station_ids = set(map_df.iloc[index][idcol].tolist())
        else:
            # Use the index labels of the matching rows in _dfcat
            dfs = map_df.iloc[index]
            merged_indices = self._dfcat.reset_index().merge(dfs)["index"].to_list()
            self._map_filter_station_ids = set(merged_indices)
        self._refresh_table_with_map_filter()

    def select_data_catalog(self, index=[]):
        """Select the rows in the table that correspond to the selected features in the map"""
        if index is None or (len(index) == 1 and index[0] == -1):
            return

        # In filter mode: filter the table to selected map features instead of
        # highlighting rows.  The map itself is not rebuilt.
        if self.map_filters_table:
            self._apply_map_filter(index)
            return

        idcol = self._station_id_column
        table = self.display_table

        # Guard against stale indices from Selection1D when the map has been redrawn
        # with fewer features (e.g. after a filter change or catalog rebuild).
        # Use the stored source DataFrame (one row per feature) rather than .dframe(),
        # which returns vertex-level rows for gv.Path (many rows per feature) and
        # would map Selection1D path-indices to the wrong catalog rows.
        map_df = getattr(self, "_map_source_df", None)
        if map_df is None:
            map_df = self._map_features.dframe()
        n_map = len(map_df)
        index = [i for i in index if 0 <= i < n_map]
        if not index:
            return

        if idcol and idcol in self._dfcat.columns:
            # get station ids from the _map_features being displayed
            stations_map_selected = map_df.iloc[index][idcol].unique()
            # get the stations selected in table already
            stations_table_selected = table.selected_dataframe[idcol].unique()
            # get stations in stations_map_selected that are not in stations_selected
            stations_to_be_selected = list(
                set(stations_map_selected) - set(stations_table_selected)
            )
            # get the indices of the stations that are not in the selected stations in the current view
            current_view_selected_indices = self._safe_current_view()[
                self._safe_current_view()[idcol].isin(stations_to_be_selected)
            ].index.to_list()
            # First get the indices of matching rows
            matching_indices = table.selected_dataframe[
                table.selected_dataframe[idcol].isin(stations_map_selected)
            ].index

            # Then convert to integer positions (iloc indices)
            keep_selected_from_map = [i for i in map(int, self._dfcat.index.get_indexer(matching_indices)) if i >= 0]
            i_selected_indices = [i for i in map(int, self._dfcat.index.get_indexer(current_view_selected_indices)) if i >= 0]
            selected_indices = i_selected_indices + list(keep_selected_from_map)
        else:
            dfs = map_df.iloc[index]
            merged_indices = (
                self._dfcat.reset_index().merge(dfs)["index"].to_list()
            )  # index matching
            geo_selected_indices = [
                i for i in self._dfcat.index.get_indexer(merged_indices).tolist()
                if i >= 0
            ]  # positional indices on table; get_indexer returns -1 for unresolved items
            # Preserve currently-selected rows that have no map representation
            # (e.g. math refs with NaN geometry excluded from _map_features).
            # Without this guard, every map click silently deselects them.
            non_geo_positions = []
            if isinstance(self._dfcat, gpd.GeoDataFrame) and table.selection:
                has_no_geo = self._dfcat.geometry.isna()
                non_geo_positions = [
                    i for i in table.selection
                    if i < len(self._dfcat) and has_no_geo.iloc[i]
                ]
            selected_indices = sorted(set(non_geo_positions + geo_selected_indices))
        # with param.discard_events(table.param.selection):
        table.param.update(selection=selected_indices)

    # ------------------------------------------------------------------
    # Map-filter-table helpers
    # ------------------------------------------------------------------

    def _get_table_df_for_display(self, df):
        """Return *df* as a plain DataFrame with the Tabulator's current column set."""
        try:
            tbl_df = pd.DataFrame(df) if isinstance(df, gpd.GeoDataFrame) else df
        except Exception:
            tbl_df = df
        return tbl_df.reindex(columns=self.display_table.value.columns)

    def _refresh_table_with_map_filter(self):
        """Restrict the catalog and table to rows matching ``_map_filter_station_ids``."""
        ids = self._map_filter_station_ids
        if ids is None:
            return
        # Save the pre-filter catalog once so we can restore it on clear.
        if self._dfcat_before_map_filter is None:
            self._dfcat_before_map_filter = self._dfcat
        full = self._dfcat_before_map_filter
        idcol = self._station_id_column
        if idcol and idcol in full.columns:
            filtered = full[full[idcol].isin(ids)]
        else:
            filtered = full.loc[full.index.isin(ids)]
        # Keep _dfcat in sync with display_table.value so _dfcat.iloc[selection]
        # in actions always refers to the correct rows.
        self._dfcat = filtered
        self.display_table.param.update(value=self._get_table_df_for_display(filtered), selection=[])
        self.notify_state_changed()

    def _clear_map_filter(self):
        """Restore the pre-filter catalog and table."""
        if self._map_filter_station_ids is None:
            return
        self._map_filter_station_ids = None
        if self._dfcat_before_map_filter is not None:
            self._dfcat = self._dfcat_before_map_filter
            self._dfcat_before_map_filter = None
        self.display_table.param.update(value=self._get_table_df_for_display(self._dfcat), selection=[])
        self.notify_state_changed()

    def _apply_map_filter(self, index):
        """Filter the table to map features at *index*; clear filter on empty click."""
        if not index:
            self._clear_map_filter()
            return
        map_df = self._map_features.dframe()
        n_map = len(map_df)
        index = [i for i in index if 0 <= i < n_map]
        if not index:
            self._clear_map_filter()
            return
        # Use the pre-filter catalog as the source of truth so successive clicks
        # always filter from the full (view-filtered) catalog, not a sub-filter.
        src = self._dfcat_before_map_filter if self._dfcat_before_map_filter is not None else self._dfcat
        idcol = self._station_id_column
        if idcol and idcol in src.columns:
            self._map_filter_station_ids = set(map_df.iloc[index][idcol].tolist())
        else:
            dfs = map_df.iloc[index]
            merged_indices = src.reset_index().merge(dfs)["index"].to_list()
            self._map_filter_station_ids = set(merged_indices)
        self._refresh_table_with_map_filter()

    def refresh_catalog_table(self, manager):
        """Refresh the table after the catalog has changed (e.g. a math ref was added).

        This is the single entry point for all catalog-update-driven table refreshes.
        It is map-filter-aware: if a map filter is currently active, ``_dfcat_before_map_filter``
        is updated to the new view-filtered catalog and the map filter is re-applied so
        the filtered view remains consistent.  Column-structure changes (e.g. the first
        math ref adding a ``name`` column) are applied before the filter is re-applied so
        new columns are never silently dropped.

        ``_dfcat_full`` is always updated first so that math refs (or any other catalog
        mutations) are never lost when the user subsequently switches views.  The active
        named view is then re-applied before the map filter so all three state layers
        (full catalog → named view → map click) compose correctly.
        """
        new_full_df = manager.get_data_catalog()
        new_cols = manager.get_table_columns()

        # Always update the full-catalog snapshot so that subsequent view switches
        # and the view editor see the live catalog (including newly added math refs).
        self._dfcat_full = new_full_df

        # Re-apply the currently active named view so the table stays view-consistent
        # even when a math ref is saved while a named view is open.
        view_filtered = self._views_manager.filter_dataframe(new_full_df)

        # Helper: fix pandas ExtensionDtype columns for Panel/Tabulator.
        def _fix_dtypes(df):
            ext = {c: object for c, dt in df.dtypes.items() if not isinstance(dt, np.dtype)}
            return df.astype(ext) if ext else df

        if self._map_filter_station_ids is not None:
            # Map filter active — store the view-filtered base (not new_full_df) so that
            # clearing the map filter restores the named view rather than "All".
            self._dfcat_before_map_filter = view_filtered
            idcol = self._station_id_column
            ids = self._map_filter_station_ids
            if idcol and idcol in view_filtered.columns:
                filtered = view_filtered[view_filtered[idcol].isin(ids)]
            else:
                filtered = view_filtered.loc[view_filtered.index.isin(ids)]
            self._dfcat = filtered
            display_df = _fix_dtypes(filtered.reindex(columns=new_cols))
            self.display_table.param.update(value=display_df, selection=[])
        else:
            self._dfcat = view_filtered
            sliced = _fix_dtypes(view_filtered.reindex(columns=new_cols))
            self.display_table.value = sliced

        self.display_table.widths = manager.get_table_column_width_map()
        self.display_table.header_filters = manager.get_table_filters()

    def _on_map_filter_mode_changed(self, event):
        """Restore normal table when filter mode is toggled off."""
        if not event.new:  # switched OFF
            self._clear_map_filter()
            # Re-sync proxy so map highlights reflect current table selection immediately.
            self._map_sel_proxy = list(self.display_table.selection)

    def create_data_actions(self, actions):
        self._selection_required_buttons = []
        action_buttons = []
        for action in actions:
            if action["action_type"] == "download_menu":
                # MenuButton dropdown — each item triggers the matching download
                # callback via a hidden FileDownload widget.  The FileDownload
                # is included in the Row so it is part of the Bokeh document;
                # incrementing _clicks from Python syncs to the browser and
                # triggers the server-side file endpoint.
                items_cfg = action["items"]
                _item_map = {it["label"]: it for it in items_cfg}
                _selected = [items_cfg[0]]  # mutable selection container

                def _dynamic_dl_callback():
                    import asyncio
                    sio = _selected[0]["callback"](None, self)
                    pn.state.curdoc.add_next_tick_callback(
                        lambda: asyncio.create_task(self._hide_progress_after_delay())
                    )
                    return sio

                _trigger_dl = pn.widgets.FileDownload(
                    label="",
                    callback=_dynamic_dl_callback,
                    filename=items_cfg[0]["filename"],
                    embed=False,
                    auto=True,
                    visible=False,
                    width=0,
                    height=0,
                    margin=(0, 0, 0, 0),
                )

                menu_btn = pn.widgets.MenuButton(
                    name=action["name"],
                    items=[it["label"] for it in items_cfg],
                    button_type=action.get("button_type", "success"),
                    icon=action.get("icon", "download"),
                    height=32,
                    margin=(0, 4, 0, 0),
                    disabled=action.get("selection_required", False),
                )
                if action.get("selection_required", False):
                    self._selection_required_buttons.append(menu_btn)

                def _on_dl_menu(event):
                    cfg = _item_map.get(event.new)
                    if cfg is None:
                        return
                    _selected[0] = cfg
                    _trigger_dl.filename = cfg["filename"]
                    _trigger_dl._clicks += 1

                menu_btn.on_click(_on_dl_menu)
                button = pn.Row(menu_btn, _trigger_dl, align="center", margin=(0, 2, 0, 0))
            elif action["action_type"] == "download":
                # Create a closure that captures the current action
                def create_download_callback(current_action):
                    def _download_callback():
                        sio = current_action["callback"](None, self)
                        # Hide progress when download is initiated
                        import asyncio

                        pn.state.curdoc.add_next_tick_callback(
                            lambda: asyncio.create_task(self._hide_progress_after_delay())
                        )
                        if sio:
                            return sio
                        else:
                            return None

                    return _download_callback

                # Pass the current action to create a specific callback function for this action
                button = pn.widgets.FileDownload(
                    label=action["name"],
                    callback=create_download_callback(action),
                    filename=action["filename"],
                    button_type=action["button_type"],
                    icon=action["icon"],
                    embed=False,
                )
            elif action["action_type"] == "menu":
                # MenuButton: each item maps to a named callback.
                # ``event.new`` contains the selected item label.
                button = pn.widgets.MenuButton(
                    name=action["name"],
                    items=action["items"],
                    button_type=action["button_type"],
                    icon=action.get("icon", ""),
                )

                def create_menu_handler(current_action):
                    def on_click(event):
                        cb = current_action["callbacks"].get(event.new)
                        if cb is not None:
                            cb(event, self)

                    return on_click

                button.on_click(create_menu_handler(action))
            else:
                button = mui.Button(
                    name=action["name"],
                    button_type=action["button_type"],
                    icon=action["icon"],
                    disabled=action.get("selection_required", False),
                )
                if action.get("selection_required", False):
                    self._selection_required_buttons.append(button)

                # For regular buttons, we can use a function factory to create a proper closure
                replayable = isinstance(
                    getattr(action["callback"], "__self__", None), PlotAction
                )
                if replayable:
                    self._replayable_actions[action["name"]] = action["callback"]

                def create_click_handler(current_action, replayable=replayable):
                    def on_click(event):
                        if replayable:
                            self.record_display_action(current_action["name"])
                        current_action["callback"](event, self)

                    return on_click

                button.on_click(create_click_handler(action))

            action_buttons.append(button)
        return action_buttons

    async def _hide_progress_after_delay(self):
        """Hide the progress bar after a short delay to show completion"""
        import asyncio

        await asyncio.sleep(0.5)
        self.hide_progress()

    def _setup_selection_btn_watcher(self):
        """Enable/disable selection-required buttons based on display_table.selection."""
        if not getattr(self, "_selection_required_buttons", None):
            return

        def _on_selection_change(event):
            has_selection = bool(event.new)
            for btn in self._selection_required_buttons:
                btn.disabled = not has_selection

        self.display_table.param.watch(_on_selection_change, "selection")

    def _safe_current_view(self):
        """Return ``display_table.current_view``, falling back to ``display_table.value``.

        Panel's server-side ``current_view`` computation raises
        ``ValueError('Regex filtering not supported.')`` when any header filter
        has ``func='regex'``, because Panel cannot apply regex filters in Python.
        When regex mode is active we therefore fall back to the unfiltered
        ``display_table.value`` so map interactions (which only need the
        station-ID column, not strict row-count accuracy) continue to work.
        """
        try:
            return self.display_table.current_view
        except ValueError:
            return self.display_table.value

    @param.depends("use_regex_filter", watch=True)
    def update_data_table_filters(self):
        """Recreate the Tabulator widget to apply changed header filter functions.

        Tabulator column definitions (including ``headerFilterFunc``) are fixed
        at JS initialisation time and cannot be changed reactively.  A new
        widget is built with the correct ``func``, current data/state is copied
        across, all registered watchers are re-wired, and the old widget is
        swapped out of its container.
        """
        if not hasattr(self, "_table_container"):
            return  # called before create_view(); nothing to do

        if pn.state.notifications:
            pn.state.notifications.warning(
                "Regex filter mode changed — rebuilding table. "
                "Active filters and current selection will be cleared.",
                duration=5000,
            )

        old = self.display_table
        self.display_table = pn.widgets.Tabulator(
            old.value,
            disabled=True,
            widths=old.widths,
            hidden_columns=list(old.hidden_columns or []),
            show_index=False,
            sizing_mode="stretch_width",
            header_filters=self._build_header_filters(self.use_regex_filter),
            sorters=list(old.sorters or []),
            pagination="local",
            page_size=100,
            configuration={
                "headerFilterLiveFilterDelay": 300,
                "columnDefaults": {"tooltip": True},
            },
        )
        # Re-wire watchers on the new widget.
        self._setup_selection_btn_watcher()
        for event_name, callback in getattr(self, "_tbl_watchers", []):
            self.display_table.param.watch(callback, event_name)
        # Swap the widget into the live container.
        self._table_container.clear()
        self._table_container.append(self.display_table)

    def _build_header_filters(self, use_regex: bool) -> dict:
        """Return header_filters dict with ``func`` set to ``'regex'`` or ``'like'``.

        Only overrides ``func`` for columns whose filter type is ``'input'``
        (the default text-search type); numeric/boolean filters are left unchanged.
        """
        func = "regex" if use_regex else "like"
        result = {}
        for col, spec in self._dataui_manager.get_table_filters().items():
            new_spec = dict(spec)
            if new_spec.get("type", "input") == "input":
                new_spec["func"] = func
            result[col] = new_spec
        return result

    def _register_table_watcher(self, event_name: str, callback) -> None:
        """Register *callback* on ``display_table`` and remember it for re-registration.

        When ``update_data_table_filters`` swaps the Tabulator widget, all
        callbacks registered through this method are automatically re-wired
        onto the new widget.
        """
        if not hasattr(self, "_tbl_watchers"):
            self._tbl_watchers = []
        self._tbl_watchers.append((event_name, callback))
        self.display_table.param.watch(callback, event_name)

    def create_data_table(self, dfs):
        column_width_map = self._dataui_manager.get_table_column_width_map()
        all_cols = self._dataui_manager.get_table_columns()
        # Always reindex to all expected columns (fill missing ones with NaN).
        # This guarantees that the Tabulator is created with correct column
        # definitions even for an empty startup catalog — Tabulator.js column
        # definitions are fixed at init time and are not updated when only
        # .value changes later.
        dfs = dfs.reindex(columns=all_cols)
        # GeoDataFrame column slices can still be GeoDataFrames; Tabulator
        # cannot JSON-serialize geometry objects, so force a plain DataFrame.
        try:
            import geopandas as gpd
            if isinstance(dfs, gpd.GeoDataFrame):
                dfs = pd.DataFrame(dfs)
        except ImportError:
            pass
        # Normalize dtypes for Panel/Bokeh compatibility.
        # An empty reindex produces all-NaN float64 columns; pandas 3.x with
        # infer_string=True produces StringDtype columns for populated catalogs.
        # Both must be converted to object so the Tabulator is initialised with
        # text-column definitions and subsequent data-only updates send
        # compatible numpy object arrays (not ExtensionArrays or float64).
        _dtype_convert = {
            c: object for c, dt in dfs.dtypes.items()
            if not isinstance(dt, np.dtype) or (dt.kind == "f" and dfs[c].isna().all())
        }
        if _dtype_convert:
            dfs = dfs.astype(_dtype_convert)
        # Determine which columns to hide initially.  ref_type is hidden when
        # all rows share the same type (homogeneous catalog).
        initial_hidden = list(self._dataui_manager.get_hidden_table_columns(dfs) or [])
        if "ref_type" in dfs.columns:
            from dvue.tsdataui import TimeSeriesDataUIManager
            if not TimeSeriesDataUIManager._has_mixed_ref_types(dfs):
                if "ref_type" not in initial_hidden:
                    initial_hidden.append("ref_type")
        self._tbl_watchers = []
        self.display_table = pn.widgets.Tabulator(
            dfs,
            disabled=True,
            widths=column_width_map,
            hidden_columns=initial_hidden,
            show_index=False,
            sizing_mode="stretch_width",
            header_filters=self._build_header_filters(self.use_regex_filter),
            pagination="local",
            page_size=100,
            configuration={
                "headerFilterLiveFilterDelay": 300,
                "columnDefaults": {"tooltip": True},
            },
        )

        self._display_panel = pn.Row(sizing_mode="stretch_both")
        self._action_panel = pn.Row(
            sizing_mode="stretch_width",
            css_classes=["action-bar-row"],
        )
        self._tab_count = 0
        actions = self._dataui_manager.get_data_actions()
        self._registered_actions = actions  # saved for _setup_action_sidebars

        if actions:
            action_buttons = self.create_data_actions(actions)
            self._setup_selection_btn_watcher()
            # Insert a thin vertical separator between the primary Plot button
            # and the secondary actions (Download, Math Ref, etc.).
            if len(action_buttons) > 1:
                _vsep = pn.pane.HTML(
                    "<div style='width:1px;background:#d8d8d8;margin:6px 4px;"
                    "align-self:stretch'></div>",
                    margin=(0, 0, 0, 0),
                )
                action_buttons = [action_buttons[0], _vsep] + action_buttons[1:]
            self._action_panel.extend(action_buttons)
        self._action_panel.append(pn.layout.HSpacer())
        if self._dataui_manager.show_reset_session_button:
            from dvue.session_persistence import make_reset_session_button
            self._action_panel.append(
                make_reset_session_button(
                    cookie_name=self._dataui_manager.session_cookie_name,
                    sizing_mode="fixed",
                )
            )
        self._display_panel.append(
            pn.pane.HTML(
                self._dataui_manager.get_no_selection_message(),
                sizing_mode="stretch_both",
            )
        )
        gspec = pn.GridStack(sizing_mode="stretch_both", allow_resize=True, allow_drag=False)
        self._table_container = pn.Row(self.display_table, scroll=True)
        gspec[0:4, 0:10] = fullscreen.FullScreen(self._table_container)
        gspec[5:14, 0:10] = fullscreen.FullScreen(self._display_panel)
        self._main_panel = gspec
        return gspec

    def setup_location_sync(self):
        def _do_sync():
            if pn.state.location:
                pn.state.location.param.watch(self.update_view_from_location, "hash")
                self.update_view_from_location()
        # Defer registration until a session is active so that
        # pn.state.location is guaranteed to be available (it is None
        # when create_view() is called at module level before serving).
        if pn.state.location:
            # Already in a session context (e.g. inside pn.state.onload).
            _do_sync()
        else:
            pn.state.onload(_do_sync)

    def setup_url_sync(self):
        """Sync DataUI view params and manager params with URL query string.

        Bi-directional: on load, URL params restore state; on change, URL is
        updated.  Also restores table selection and filters from URL.
        """
        if not pn.state.location:
            return
        loc = pn.state.location
        query_params = loc.query_params or {}

        # Param → (url_key, default_value) map.  We never write defaults to
        # the URL — they are omitted on first load and cleared (set to "") on
        # revert.  On restore an empty/absent key is treated as "use default".
        _URL_PARAMS = {
            "view_type":        ("vt", self.param["view_type"].default),
            "use_regex_filter": ("rf", self.param["use_regex_filter"].default),
            "query":            ("q",  self.param["query"].default),
        }

        # --- Restore from URL (load) ---
        for p_name, (url_key, default) in _URL_PARAMS.items():
            if p_name not in self.param:
                continue
            raw = query_params.get(url_key)
            if not raw:          # absent or empty string → keep default
                continue
            p_obj = self.param[p_name]
            try:
                if isinstance(p_obj, param.Boolean):
                    val = raw.lower() in ("true", "1", "yes")
                elif isinstance(p_obj, param.Selector):
                    if raw not in p_obj.objects:
                        continue  # an invalid link value must not reset the current one
                    val = raw
                else:
                    val = type(default)(raw) if default is not None else raw
                if val != getattr(self, p_name):
                    setattr(self, p_name, val)
            except Exception:
                pass

        # --- Write back on change (only when value differs from default) ---
        def _make_watcher(url_key, default):
            def _on_change(event):
                if event.new == default:
                    loc.update_query(**{url_key: ""})
                else:
                    loc.update_query(**{url_key: str(event.new)})
            return _on_change

        for p_name, (url_key, default) in _URL_PARAMS.items():
            if p_name in self.param:
                self.param.watch(_make_watcher(url_key, default), p_name)

        # Delegate to the manager's url sync for transform/display params
        mgr = self._dataui_manager
        if hasattr(mgr, "setup_url_sync"):
            mgr.setup_url_sync()
        # Restore table selection from URL query param "sel"
        self._setup_selection_url_sync()
        # Restore table filters from URL query param "flt"
        self._setup_filter_url_sync()
        # Note: we intentionally do NOT write bokeh-session-id to the URL.
        # Session continuity is handled by the dvue_user_id cookie + _APP_REGISTRY
        # in the server entry point.  Pinning the URL to a specific Bokeh session
        # ID would break navigation once that session expires.

    def _setup_selection_url_sync(self):
        """Sync table row selection with the URL ``sel`` query parameter.

        Selections are encoded as a pipe-separated list of row ``name``
        values (the catalog key), e.g. ``sel=STA1_flow_hourly|STA2_ec_daily``.
        """
        loc = pn.state.location
        if not loc:
            return

        # --- Restore on load (one-shot) ---
        # Apply any selection encoded in the URL, then immediately clear it
        # so that the next server startup begins with no stale selection.
        # The watcher below is registered *after* this block, so the clear
        # is not overwritten by the change event from the initial restore.
        query_params = loc.query_params or {}
        sel_str = query_params.get("sel", "")
        if sel_str:
            names_set = set(sel_str.split("|"))
            if hasattr(self, "_dfcat") and "name" in self._dfcat.columns:
                # Use enumerate to get 0-based positional indices — Tabulator's
                # `selection` param requires positions, not pandas label indices.
                # Label indices are correct only when _dfcat has a sequential
                # 0-based index, which is NOT guaranteed when a named view is
                # active (view-filtered slices have sparse label indices).
                positional = [
                    i for i, n in enumerate(self._dfcat["name"]) if n in names_set
                ]
                if positional and hasattr(self, "display_table"):
                    self.display_table.selection = positional
            # Clear from URL before the watcher is registered so the next
            # startup does not auto-select rows from a stale browser URL.
            loc.update_query(sel="")

        # --- Watch for changes and update URL ---
        def _on_selection_change(event):
            if not hasattr(self, "_dfcat") or "name" not in self._dfcat.columns:
                return
            sel = event.new or []
            if not sel:
                # Empty selection → omit the param (don't write sel= to URL)
                return
            # Cap at 30 to avoid URL length issues
            sel = sel[:30]
            selected_names = self._dfcat.iloc[sel]["name"].tolist()
            sel_encoded = "|".join(str(n) for n in selected_names if n)
            loc.update_query(sel=sel_encoded)

        if hasattr(self, "display_table"):
            self._register_table_watcher("selection", _on_selection_change)

    def _setup_filter_url_sync(self):
        """Sync table header filter values with the URL ``flt`` query parameter.

        Filters are encoded as ``col1:val1|col2:val2``.  Only restores on
        page load; write-back is not supported because Tabulator header-filter
        changes are client-side and not reflected as Python param events.
        """
        loc = pn.state.location
        if not loc:
            return

        # --- Restore on load ---
        query_params = loc.query_params or {}
        flt_str = query_params.get("flt", "")
        if flt_str and hasattr(self, "display_table"):
            try:
                for pair in flt_str.split("|"):
                    if ":" in pair:
                        col, val = pair.split(":", 1)
                        # Use a callable filter for partial text match.
                        # Capture col/val in default args to avoid late-binding.
                        self.display_table.add_filter(
                            lambda df, c=col, v=val: (
                                df[c].astype(str).str.lower().str.contains(v.lower(), na=False)
                                if c in df.columns
                                else df[c].notna()
                            )
                        )
            except Exception:
                logger.warning("Could not restore filters from URL: %s", flt_str)

    def get_version(self):
        try:
            return self._dataui_manager.get_version()
        except Exception:
            return "unknown"

    def get_about_text(self):
        import textwrap
        from datetime import datetime

        version = self.get_version()
        build_date = datetime.now().strftime("%Y-%m-%d")

        manager_text = ""
        try:
            manager_text = self._dataui_manager.get_about_text()
        except Exception:
            pass

        body = manager_text.strip() if manager_text.strip() else (
            "An application for exploring and visualising time-series data "
            "using HoloViews and Panel."
        )

        text = textwrap.dedent(f"""\
            ## About

            {body}

            ---

            | | |
            |---|---|
            | **Version** | `{version}` |
            | **Date** | {build_date} |
        """)
        return pn.pane.Markdown(text, sizing_mode="stretch_width")

    def _get_modal(self):
        """Return the shared :class:`pmui.Dialog` used for About / Disclaimer."""
        modal = getattr(self, "_modal", None)
        if modal is None:
            modal = pmui.Dialog(
                title="About",
                width_option="md",
                sizing_mode="stretch_width",
                show_close_button=True,
                close_on_click=True,
            )
            self._modal = modal
        return modal

    def _open_modal(self, template, content, title):
        """Show *content* in a modal.

        Classic Panel templates (``open_modal``) are still honoured so that
        downstream apps embedding DataUI in a ``VanillaTemplate`` keep working;
        everything else uses the shared :class:`pmui.Dialog`.
        """
        if template is not None and hasattr(template, "open_modal"):
            template.modal.clear()
            template.modal.append(content)
            template.open_modal()
            return
        modal = self._get_modal()
        modal.title = title
        modal.objects = [content]
        modal.open = True

    def create_about_button(self, template=None):
        about_btn = pmui.Button(
            label="About App", color="primary", variant="contained", icon="info"
        )
        about_btn.on_click(
            lambda event: self._open_modal(template, self.get_about_text(), "")
        )
        return about_btn

    def create_disclaimer_button(self, template, disclaimer_modal_content):
        """Return a button that shows the disclaimer text in the modal."""
        disclaimer_btn = pmui.Button(
            label="Disclaimer", color="light", variant="outlined", icon="warning"
        )
        disclaimer_btn.on_click(
            lambda event: self._open_modal(template, disclaimer_modal_content, "Disclaimer")
        )
        return disclaimer_btn

    def add_header_buttons(self, template):
        """Add About (and optionally Disclaimer) buttons to *template*'s header.

        Use this when DataUI is embedded inside an outer template that supplies
        its own header.  *template* may be a :class:`pmui.Page` (the shared
        dialog is added to its ``main``) or a classic Panel template (the modal
        content is placed in ``template.modal`` as before).
        """
        about_button = self.create_about_button(template)
        buttons = []
        disclaimer_content = self._dataui_manager.get_sidebar_disclaimer()
        if disclaimer_content is not None:
            buttons.append(self.create_disclaimer_button(template, disclaimer_content))
        buttons.append(about_button)
        if hasattr(template, "open_modal"):
            for button in buttons:
                template.header.append(button)
            template.modal.append(self.get_about_text())
        else:
            template.header = [*template.header, *buttons]
            modal = self._get_modal()
            if modal not in template.main:
                template.main = [*template.main, modal]

    def _create_main_view(self):
        """Create the main view content based on the current view_type"""
        if self.view_type == "table":
            gspec = pn.GridStack(sizing_mode="stretch_both", allow_resize=False, allow_drag=False)
            gspec[0:14, 0:10] = fullscreen.FullScreen(self._table_container)
            return pn.Column(self._action_panel, gspec, sizing_mode="stretch_both")
        elif self.view_type == "display":
            gspec = pn.GridStack(sizing_mode="stretch_both", allow_resize=False, allow_drag=False)
            gspec[0:14, 0:10] = fullscreen.FullScreen(self._display_panel)
            return pn.Column(self._action_panel, gspec, sizing_mode="stretch_both")
        else:  # combined — action panel above the resizable GridStack
            return pn.Column(self._action_panel, self._main_panel, sizing_mode="stretch_both")

    def set_progress(self, value, status=None):
        """
        Set the progress bar value and optional status message.

        Parameters:
        -----------
        value : int
            Value between 0-100 for progress percentage, or -1 for indeterminate progress
        status : str or None
            Short status message displayed below the progress bar.  Pass
            ``None`` to leave the current message unchanged.
        """
        self.progress_bar.visible = True
        if value == -1:
            # Set to indeterminate mode
            self.progress_bar.indeterminate = True
        else:
            self.progress_bar.indeterminate = False
            self.progress_bar.value = max(0, min(100, value))  # Ensure value is between 0-100
        if status is not None:
            self._status_label.object = (
                f'<span style="font-size:11px;color:#666;white-space:nowrap;">'
                f"{status}</span>"
            )
            self._status_label.visible = True

    def hide_progress(self):
        """Hide the progress bar and clear the status message."""
        self.progress_bar.visible = False
        self.progress_bar.value = 0
        self.progress_bar.indeterminate = False
        self._status_label.object = ""
        self._status_label.visible = False

    def _setup_action_sidebars(self) -> None:
        """Let registered actions inject sidebar tabs at startup.

        Iterates over ``_registered_actions`` (set in :meth:`create_data_table`)
        and, for any action whose callback object exposes a ``setup_sidebar``
        method, calls that method so the tab appears without requiring a button
        click first.
        """
        for action in getattr(self, "_registered_actions", []):
            cb = action.get("callback")
            action_obj = getattr(cb, "__self__", None) if callable(cb) else None
            if action_obj is not None and hasattr(action_obj, "setup_sidebar"):
                try:
                    action_obj.setup_sidebar(self)
                except Exception as exc:
                    logger.warning(
                        "Action sidebar setup failed for %r: %s", action.get("name"), exc
                    )

    def _refresh_table_from_view(self, event=None) -> None:
        """Update the Tabulator to show only rows matching the active view.

        Called when :attr:`ViewsManager.active_view` changes or when a view
        definition is modified (Apply button in the Views tab).  Resets the
        table selection so stale positional indices don't carry over.
        """
        if not hasattr(self, "display_table"):
            return
        # Discard any active map filter — the view is being replaced.
        self._map_filter_station_ids = None
        self._dfcat_before_map_filter = None
        filtered = self._views_manager.filter_dataframe(self._dfcat_full)
        self._dfcat = filtered
        # Normalise to plain DataFrame (Tabulator can't JSON-serialise geometry)
        try:
            import geopandas as gpd
            tbl_df = pd.DataFrame(filtered) if isinstance(filtered, gpd.GeoDataFrame) else filtered
        except ImportError:
            tbl_df = filtered
        # Reindex to exactly the columns the Tabulator was initialised with
        tbl_cols = self.display_table.value.columns
        tbl_df = tbl_df.reindex(columns=tbl_cols)
        self.display_table.param.update(value=tbl_df, selection=[])

    def show_in_display_panel(self, title, content):
        """Add *content* as a closable tab in the display panel.

        Content is wrapped in a scrollable Column so that tall panels (e.g.
        the Math Ref editor) scroll within the fixed display area instead of
        inflating the display panel height and disrupting other tabs.
        """
        scrollable = pn.Column(content, scroll=True, sizing_mode="stretch_both")
        if len(self._display_panel.objects) > 0 and isinstance(
            self._display_panel.objects[0], pn.Tabs
        ):
            tabs = self._display_panel.objects[0]
            tabs.append((title, scrollable))
            tabs.active = len(tabs) - 1
        else:
            self._display_panel.objects = [
                pn.Tabs((title, scrollable), closable=True,
                        sizing_mode="stretch_both", dynamic=True)
            ]

    def _wire_station_select(self):
        """Route map selection events to the table filter logic (once)."""
        if getattr(self, "_station_select_wired", False):
            return
        self._station_select.param.watch_values(self.select_data_catalog, "index")
        self._station_select_wired = True

    def _render_main_map_figure(self, map_object, height=None):
        """Render a map figure and install fixed initial Bokeh ranges.

        *height* sizes a compact (sidebar) map; ``None`` gives the display map.
        """
        station_select = self._station_select
        station_select.source = self._map_features
        # Kept as an alias for callers that predate the single shared stream.
        self._main_station_select = station_select
        self._wire_station_select()
        # HoloViews pushes an empty index into the selection stream while it
        # initialises a plot.  That is not a user deselect, so it must not clear
        # the map filter (and the table selection) when a map is re-rendered.
        with param.discard_events(station_select):
            self._main_map_plot = hv.renderer("bokeh").get_plot(map_object)
        self._main_map_plot.apply_ranges = False
        for subplot in getattr(self._main_map_plot, "subplots", {}).values():
            subplot.apply_ranges = False
        figure = self._main_map_plot.state
        initial_extent = self._project_initial_map_extent()
        if initial_extent is not None:
            xmin, ymin, xmax, ymax = initial_extent
            x_range = Range1d(start=xmin, end=xmax)
            y_range = Range1d(start=ymin, end=ymax)
            figure.x_range = x_range
            figure.y_range = y_range
            settle_code = CustomJS(
                args=dict(
                    x_range=x_range,
                    y_range=y_range,
                    xmin=xmin,
                    xmax=xmax,
                    ymin=ymin,
                    ymax=ymax,
                ),
                code="""
                    const key = "dvue_map_settle_" + x_range.id;
                    const now = performance.now();
                    if (!window[key]) window[key] = now + 8000;
                    if (now > window[key]) return;
                    if ((y_range.end - y_range.start) > 300000) {
                        x_range.start = xmin;
                        x_range.end = xmax;
                        y_range.start = ymin;
                        y_range.end = ymax;
                    }
                """,
            )
            x_range.js_on_change("start", settle_code)
            x_range.js_on_change("end", settle_code)
            y_range.js_on_change("start", settle_code)
            y_range.js_on_change("end", settle_code)
            if height is None:
                figure.sizing_mode = "stretch_both"
            else:
                figure.sizing_mode = "stretch_width"
                figure.height = height
            fit_code = CustomJS(
                args=dict(
                    figure=figure,
                    x_range=x_range,
                    y_range=y_range,
                    xmin=xmin,
                    xmax=xmax,
                ),
                code="""
                    const width = figure.inner_width;
                    const height = figure.inner_height;
                    if (!(width > 0) || !(height > 0)) return;
                    const center = (xmin + xmax) / 2;
                    const half_width = (y_range.end - y_range.start) *
                        width / height / 2;
                    x_range.start = center - half_width;
                    x_range.end = center + half_width;
                """,
            )
            figure.js_on_change("inner_width", fit_code)
            figure.js_on_change("inner_height", fit_code)
        self._attach_main_map_selection(figure)
        return figure

    @staticmethod
    def _glyph_renderers(figure):
        """Return the renderers of *figure* that carry station data."""
        return [
            renderer
            for renderer in figure.renderers
            if getattr(renderer, "data_source", None) is not None
            and getattr(renderer, "glyph", None) is not None
        ]

    def _link_map_figures(self, primary, *others):
        """Make *others* share the station data sources of *primary*.

        A Bokeh ``ColumnDataSource`` owns the selection state, so figures that
        share one stay in sync in the browser (the sidebar and display maps
        select the same stations) and the selection is reported once.
        """
        primary_renderers = self._glyph_renderers(primary)
        for other in others:
            if other is primary:
                continue
            other_renderers = self._glyph_renderers(other)
            if len(other_renderers) != len(primary_renderers):
                continue
            for source_renderer, target_renderer in zip(primary_renderers, other_renderers):
                source = source_renderer.data_source
                target = target_renderer.data_source
                if set(source.data) == set(target.data) and all(
                    len(source.data[name]) == len(target.data[name])
                    for name in source.data
                ):
                    target_renderer.data_source = source

    def _attach_main_map_selection(self, figure):
        """Forward direct Bokeh glyph selections to the table filter logic."""
        self._main_bokeh_selection_callbacks = []
        id_col = self._station_id_column
        if not id_col:
            return
        watched = self._watched_map_sources
        for renderer in self._glyph_renderers(figure):
            source = renderer.data_source
            if id_col not in getattr(source, "data", {}) or source in watched:
                continue
            watched.add(source)

            def _selected(attr, old, new):
                indices = list(new or [])
                if indices:
                    self.select_data_catalog(indices)
                elif old and self.map_filters_table:
                    # The user deselected on the map: drop the map filter.
                    self._clear_map_filter()

            self._main_bokeh_selection_callbacks.append(_selected)
            source.selected.on_change("indices", _selected)

    def _ensure_map_display_tab(self) -> None:
        """Ensure the station map is present as the active display tab."""
        tabs = self._display_panel.objects[0] if self._display_panel.objects else None
        if isinstance(tabs, pn.Tabs):
            for index, tab_name in enumerate(tabs._names):
                if tab_name == "Interactive Map":
                    tabs.active = index
                    return

        map_figure = self._render_main_map_figure(
            self._tmap * self._map_features
        )
        sidebar_pane = getattr(self, "_sidebar_map_pane", None)
        if sidebar_pane is not None:
            self._link_map_figures(sidebar_pane.object, map_figure)
        map_display = pn.pane.Bokeh(
            map_figure,
            sizing_mode="stretch_both",
            min_height=300,
            margin=(0, 0, 12, 0),
        )
        self._main_map_pane = map_display
        self._main_map_layout = pn.Row(
            map_display,
            pn.layout.Spacer(
                width=self._DISPLAY_MAP_RIGHT_GUTTER,
                sizing_mode="fixed",
            ),
            sizing_mode="stretch_both",
            margin=0,
        )
        if isinstance(tabs, pn.Tabs):
            tabs.insert(0, ("Interactive Map", self._main_map_layout))
            tabs.active = 0
        else:
            self._tab_count = 0
            self._display_panel.objects = [
                pn.Tabs(
                    ("Interactive Map", self._main_map_layout),
                    closable=True,
                    sizing_mode="stretch_both",
                    dynamic=True,
                )
            ]

    def show_map_in_display_panel(self, event):
        """Display or focus the map in the main display panel."""
        try:
            # Set progress indicator while loading the map
            self._display_panel.loading = True
            self.set_progress(-1)  # Start indeterminate progress

            self.set_progress(90)
            self._ensure_map_display_tab()
            self.set_progress(100)
        except Exception as e:
            stack_str = full_stack()
            logger.error(stack_str)
            if pn.state.notifications is not None:
                pn.state.notifications.error("Error displaying map: " + str(stack_str), duration=0)
        finally:
            self._display_panel.loading = False
            # Hide progress after a short delay to show completion
            import asyncio

            pn.state.curdoc.add_next_tick_callback(
                lambda: asyncio.create_task(self._hide_progress_after_delay())
            )

    def create_view_navigation(self):
        """Create a compact Select dropdown for switching between views."""
        nav = pn.widgets.Select(
            name="",
            options=["Combined", "Table", "Display"],
            value="Combined",
            width=120,
            margin=(2, 4, 2, 0),
        )

        def _on_nav_change(event):
            view_name = event.new.lower()
            self._apply_view_type(view_name)
            if pn.state.location:
                pn.state.location.hash = f"#{view_name}"

        nav.param.watch(_on_nav_change, "value")
        self._nav_radio = nav
        return nav

    def _apply_view_type(self, view_name):
        """Switch the main content area to *view_name* ('combined', 'table', or 'display').

        This is the single authoritative place that mutates ``_main_content``.
        Called both from button clicks (direct) and from the hash watcher
        (browser back/forward).  Guards against no-op updates so the layout is
        not recreated unnecessarily.
        """
        if view_name not in ("table", "display"):
            view_name = "combined"
        if self.view_type == view_name and hasattr(self, "_main_content"):
            return  # Already showing this view — nothing to do
        self.view_type = view_name
        if hasattr(self, "_main_content"):
            self._main_content.objects = [self._create_main_view()]
        elif hasattr(self, "_main_view"):
            self._main_view.objects = [self._create_main_view()]

    def update_view_from_location(self, event=None):
        """Update the view based on the URL hash value (browser back/forward)."""
        if not pn.state.location:
            return
        # If view_type is already governed by the URL query param (vt=...),
        # don't let the hash override it.  The hash watcher fires on every
        # reconnect (even with the same value), so without this guard a
        # fresh page load with ?vt=display would be reset to 'combined' by
        # an empty hash before the URL sync could apply.
        query_params = pn.state.location.query_params or {}
        if "vt" in query_params:
            return
        hash_value = pn.state.location.hash.lstrip("#")
        self._apply_view_type(hash_value)
        # Keep the nav Select in sync when navigating via browser back/forward.
        if hasattr(self, "_nav_radio"):
            cap = hash_value.capitalize() if hash_value in ("combined", "table", "display") else "Combined"
            if self._nav_radio.value != cap:
                self._nav_radio.value = cap

    def create_view_parts(self):
        """Build the sidebar, main area and header without wrapping them in a Page.

        Returns ``{"sidebar": [...], "main": [...], "header": [...]}``.
        """
        main_panel = self.create_data_table(self._dfcat)

        # Create progress bar
        self.progress_bar = pn.indicators.Progress(
            name="Progress",
            value=0,
            min_width=250,
            sizing_mode="stretch_width",
            margin=(10, 5, 0, 5),
            bar_color="primary",
            visible=False,
        )
        self._status_label = pn.pane.HTML(
            "",
            height=18,
            margin=(0, 5, 6, 5),
            visible=False,
        )

        table_options = pn.Column(
            self.param.use_regex_filter,
            sizing_mode="stretch_width",
            margin=(4, 8, 4, 4),
        )
        # Column visibility picker — MultiChoice showing all table columns.
        # Checked = visible; unchecked = hidden (but still filterable).
        _all_cols = list(self.display_table.value.columns)
        _initially_hidden = list(self.display_table.hidden_columns or [])
        self._column_picker = pn.widgets.MultiChoice(
            name="Show columns",
            options=_all_cols,
            value=[c for c in _all_cols if c not in _initially_hidden],
            sizing_mode="stretch_width",
        )

        def _on_column_picker_change(event):
            visible = event.new
            self.display_table.hidden_columns = [c for c in list(self.display_table.value.columns) if c not in visible]

        self._column_picker.param.watch(_on_column_picker_change, "value")
        table_options.append(self._column_picker)
        # Build map options panel inside the Map sidebar tab
        if hasattr(self, "_map_features"):
            _extra_map_widgets = self._dataui_manager.get_map_option_widgets()
            _map_option_items = [
                self.param.show_map_colors,
                self.param.map_color_category,
                self.param.show_map_markers,
                self.param.map_marker_category,
                self.param.map_default_span,
                self.param.map_non_selection_alpha,
                self.param.map_point_size,
                self.param.query,
                self.param.map_filters_table,
            ]
            if _extra_map_widgets is not None:
                _map_option_items.append(_extra_map_widgets)
            # Plain column — no collapsible wrapper needed since the options
            # live in their own scrollable area below the map.
            map_options_card = pn.Column(
                *_map_option_items,
                sizing_mode="stretch_width",
                margin=(4, 4, 4, 4),
            )
            def _map_callback(
                show_map_colors,
                map_color_category,
                show_map_markers,
                map_marker_category,
                query,
                map_default_span,
                map_non_selection_alpha,
                map_point_size,
                _map_sel_proxy,
                _map_filter_proxy,
            ):
                return self.update_map_features(
                    show_color_by=show_map_colors,
                    color_by=map_color_category,
                    show_marker_by=show_map_markers,
                    marker_by=map_marker_category,
                    query=query,
                    selection=_map_sel_proxy,
                    map_default_span=map_default_span,
                    map_non_selection_alpha=map_non_selection_alpha,
                    map_point_size=map_point_size,
                )

            self._station_select.source = self._map_features
            self._wire_station_select()
            map_parameter_names = [
                "show_map_colors",
                "map_color_category",
                "show_map_markers",
                "map_marker_category",
                "query",
                "map_default_span",
                "map_non_selection_alpha",
                "map_point_size",
                "_map_sel_proxy",
                "_map_filter_proxy",
            ]

            def _on_map_parameter_change(event):
                _map_callback(
                    self.show_map_colors,
                    self.map_color_category,
                    self.show_map_markers,
                    self.map_marker_category,
                    self.query,
                    self.map_default_span,
                    self.map_non_selection_alpha,
                    self.map_point_size,
                    self._map_sel_proxy,
                    self._map_filter_proxy,
                )

            for parameter_name in map_parameter_names:
                self.param.watch(_on_map_parameter_change, parameter_name)
            self._ensure_map_display_tab()

            # Wire table events → proxies (gated by map_filters_table mode)
            def _on_tbl_selection(event):
                if not self.map_filters_table:
                    self._map_sel_proxy = list(event.new)

            def _on_tbl_filters(event):
                # Always refresh the map when table filters change:
                # - map_filters_table=False: map highlights the filtered subset
                # - map_filters_table=True:  map restricts to filtered stations
                self._map_filter_proxy += 1

            self._register_table_watcher("selection", _on_tbl_selection)
            self._register_table_watcher("filters", _on_tbl_filters)
            self.param.watch(self._on_map_filter_mode_changed, "map_filters_table")
            map_tooltip = pn.widgets.TooltipIcon(
                value="""Map of geographical features. Click on a feature to see data available in the table. <br/>
                See <a href="https://docs.bokeh.org/en/latest/docs/user_guide/interaction/tools.html">Bokeh Tools</a> for toolbar operation"""
            )

            # Create a button to show map in display panel
            map_display_btn = mui.Button(
                name="Show Map in Display", button_type="primary", icon="map", width=150
            )
            map_display_btn.on_click(self.show_map_in_display_panel)

            base_map = self._apply_initial_map_extent(self._tmap)
            sidebar_map_figure = self._render_main_map_figure(
                base_map * self._map_features, height=self._SIDEBAR_MAP_HEIGHT
            )
            main_map_pane = getattr(self, "_main_map_pane", None)
            if main_map_pane is not None:
                self._link_map_figures(main_map_pane.object, sidebar_map_figure)
            self._sidebar_map_pane = pn.pane.Bokeh(
                sidebar_map_figure,
                sizing_mode="stretch_width",
                height=self._SIDEBAR_MAP_HEIGHT,
            )
            map_view = pn.Column(
                pn.Row(map_display_btn, pn.layout.HSpacer(), map_tooltip),
                self._sidebar_map_pane,
                # Options live in their own scrollable area below the map.
                pn.Column(
                    map_options_card,
                    sizing_mode="stretch_width",
                    styles={"overflow-y": "auto", "flex-shrink": "0"},
                ),
                min_width=300,
                sizing_mode="stretch_width",
            )

            # Build a flat tab list: Time / Transform / Plot / Map / Table / Views
            _ctrl = self._dataui_manager.get_widgets()
            if isinstance(_ctrl, dict) and _ctrl:
                _ctrl_tabs = list(_ctrl.items())
            elif _ctrl:
                _ctrl_tabs = [("Options", _ctrl)]
            else:
                _ctrl_tabs = []
            _ctrl_tabs.append(("Map", map_view))
            _ctrl_tabs.append(("Table", table_options))
            _ctrl_tabs.append(("Views", create_views_tab(self)))
            initial_tab = next(
                (index for index, (label, _) in enumerate(_ctrl_tabs) if label == "Map"),
                0,
            )
            self._sidebar_tabs = pn.Tabs(*_ctrl_tabs, active=initial_tab)
            sidebar_view = pn.Column(
                self._sidebar_tabs,
                self.progress_bar,
                self._status_label,
                sizing_mode="stretch_both",
            )
        else:
            _ctrl = self._dataui_manager.get_widgets()
            if isinstance(_ctrl, dict) and _ctrl:
                _ctrl_tabs = list(_ctrl.items())
            elif _ctrl:
                _ctrl_tabs = [("Options", _ctrl)]
            else:
                _ctrl_tabs = []
            _ctrl_tabs.append(("Table", table_options))
            _ctrl_tabs.append(("Views", create_views_tab(self)))
            initial_tab = next(
                (index for index, (label, _) in enumerate(_ctrl_tabs) if label == "Table"),
                0,
            )
            self._sidebar_tabs = pn.Tabs(*_ctrl_tabs, active=initial_tab)
            sidebar_view = pn.Column(
                self._sidebar_tabs,
                self.progress_bar,
                self._status_label,
                sizing_mode="stretch_both",
            )
        # Wire view switching → table refresh.
        self._views_manager.param.watch(self._refresh_table_from_view, "active_view")
        # Clear map filter when filter mode is toggled off.
        self.param.watch(self._on_map_filter_mode_changed, "map_filters_table")
        # Let actions inject their sidebar tabs now that _sidebar_tabs exists.
        self._setup_action_sidebars()
        # Append the view-navigation widget to the right end of the action
        # panel (after the HSpacer) so it lives on the same row as Plot /
        # Download instead of occupying a dedicated row above them.
        self._action_panel.append(self.create_view_navigation())

        # _main_content is swapped by update_view_from_location on view-type
        # changes; the action panel (which now includes the nav widget) stays
        # pinned inside each _create_main_view() call.
        # Progress bar lives in the sidebar (above the tabs) so it is always
        # visible without causing resize/jitter in the main content area.
        self._main_content = pn.Column(self._create_main_view(), sizing_mode="stretch_both")
        self._main_view = pn.Column(
            self._main_content,
            sizing_mode="stretch_both",
        )

        # About / Disclaimer buttons live in the header (visible in standalone
        # use); both open the shared dialog, which is rendered inside ``main``.
        header = []
        disclaimer_text = self._dataui_manager.get_sidebar_disclaimer()
        if disclaimer_text is not None:
            header.append(self.create_disclaimer_button(None, disclaimer_text))
        header.append(self.create_about_button())

        # Zero-size: the browser sets ``rendered`` once the page is on screen
        # (see ``wait_until_rendered``).
        self._render_probe = RenderProbe()
        return {
            "sidebar": [sidebar_view],
            "main": [self._main_view, self._render_probe, self._get_modal()],
            "header": header,
        }

    async def wait_until_rendered(self, timeout=10.0):
        """Wait for the browser to report the populated page as rendered.

        Returns ``False`` when no report arrives within *timeout* (a slow client,
        or no client at all in tests); callers carry on rather than drop work.
        """
        probe = getattr(self, "_render_probe", None)
        return True if probe is None else await probe.wait(timeout)

    # Layout options of the page built by ``create_view``/``populate_page``.
    # The drawer is 400 px wide but never wider than the screen, so on a phone
    # its right edge (and the sidebar map's toolbar) is not clipped.  The
    # temporary drawer is rendered through a portal, which ``Page.sx`` cannot
    # reach, hence a stylesheet.
    _PAGE_OPTIONS = {
        "sidebar_width": 400,
        "sidebar_open": False,
        "sidebar_variant": "auto",
        "stylesheets": [".MuiDrawer-paper { max-width: 100vw !important; }"],
    }

    def create_view(self, title="Data User Interface"):
        """Build the full view and wrap it in a new :class:`pmui.Page`."""
        parts = self.create_view_parts()
        template = pmui.Page(title=title, **self._PAGE_OPTIONS, **parts)
        self._template = template
        self._start_view_sync()
        return template

    def populate_page(self, page):
        """Build the view and install it in an *already created* ``page``.

        For apps that serve a lightweight shell first and build the heavy
        content after the client connects.  The components are created fresh
        here and never belong to another Page, so no Bokeh model is moved
        between templates or documents.
        """
        parts = self.create_view_parts()
        before_attach = getattr(self, "_before_attach", None)
        if before_attach is not None:
            before_attach()  # e.g. restore saved state before the client renders
        with pn.io.hold():
            page.param.update(**self._PAGE_OPTIONS, **parts)
        self._template = page
        self._start_view_sync()
        return page

    def _start_view_sync(self):
        # finally sync location views
        self.setup_location_sync()
        # Sync all params (manager transforms + DataUI view) with URL query string
        # so state survives page reload / bookmark / share.
        # Deferred to onload so pn.state.location is available.
        def _deferred_url_sync():
            self.setup_url_sync()
        if pn.state.location:
            _deferred_url_sync()
        else:
            pn.state.onload(_deferred_url_sync)

    def create_mobile_view(self, title="Data User Interface"):
        """Create a mobile-optimized view with stacked vertical layout.

        Returns a :class:`pmui.Page` with a condensed
        table, compact action bar, and vertically stacked plot display.
        The sidebar (accessible via hamburger menu) contains the map toggle
        and advanced options.
        """
        # --- Data table (condensed) ---
        mobile_cols = self._dataui_manager.get_mobile_table_columns()
        all_cols = self._dataui_manager.get_table_columns()
        # Ensure requested columns exist in catalog
        mobile_cols = [c for c in mobile_cols if c in all_cols]
        dfs_mobile = self._dfcat[mobile_cols] if mobile_cols else self._dfcat[list(all_cols)[:4]]

        self.display_table = pn.widgets.Tabulator(
            dfs_mobile,
            disabled=True,
            show_index=False,
            sizing_mode="stretch_width",
            pagination="local",
            page_size=100,
            configuration={
                "headerFilterLiveFilterDelay": 300,
                "columnDefaults": {"tooltip": True},
            },
        )

        # --- Display panel ---
        self._display_panel = pn.Column(sizing_mode="stretch_both", min_height=350)
        self._display_panel.append(
            pn.pane.HTML(
                self._dataui_manager.get_no_selection_message(),
                sizing_mode="stretch_both",
            )
        )

        # --- Action bar (compact) ---
        self._action_panel = pn.Row(styles={"flex-wrap": "wrap", "gap": "4px"})
        actions = self._dataui_manager.get_mobile_actions()
        if actions:
            action_buttons = self.create_data_actions(actions)
            self._setup_selection_btn_watcher()
            self._action_panel.extend(action_buttons)

        # Advanced options toggle
        mobile_widgets = self._dataui_manager.get_mobile_widgets()
        advanced_panel = None
        if mobile_widgets is not None:
            advanced_panel = pn.Card(
                mobile_widgets,
                title="Options",
                collapsed=True,
                sizing_mode="stretch_width",
            )

        # --- Progress bar ---
        self.progress_bar = pn.indicators.Progress(
            name="Progress",
            value=0,
            sizing_mode="stretch_width",
            margin=(5, 5, 0, 5),
            bar_color="primary",
            visible=False,
        )
        self._status_label = pn.pane.HTML(
            "",
            height=18,
            margin=(0, 5, 6, 5),
            visible=False,
        )

        # --- Main area (stacked cards) ---
        main_items = [
            pn.Card(
                self.display_table,
                title="Catalog",
                sizing_mode="stretch_width",
                max_height=350,
                styles={"overflow-y": "auto"},
            ),
            self._action_panel,
            self.progress_bar,
            self._status_label,
        ]
        if advanced_panel is not None:
            main_items.append(advanced_panel)
        main_items.append(
            pn.Card(
                self._display_panel,
                title="Display",
                sizing_mode="stretch_both",
                min_height=350,
            ),
        )

        # --- Sidebar (hamburger on mobile) ---
        sidebar_items = []
        if hasattr(self, "_map_features"):
            def _map_callback(
                show_map_colors, map_color_category,
                show_map_markers, map_marker_category,
                query, map_default_span,
                map_non_selection_alpha, map_point_size,
                _map_sel_proxy, _map_filter_proxy,
            ):
                return self.update_map_features(
                    show_color_by=show_map_colors, color_by=map_color_category,
                    show_marker_by=show_map_markers, marker_by=map_marker_category,
                    query=query, selection=_map_sel_proxy,
                    map_default_span=map_default_span,
                    map_non_selection_alpha=map_non_selection_alpha,
                    map_point_size=map_point_size,
                )

            self._station_select.source = self._map_features
            self._wire_station_select()
            map_parameter_names = [
                "show_map_colors",
                "map_color_category",
                "show_map_markers",
                "map_marker_category",
                "query",
                "map_default_span",
                "map_non_selection_alpha",
                "map_point_size",
                "_map_sel_proxy",
                "_map_filter_proxy",
            ]

            def _on_map_parameter_change(event):
                _map_callback(
                    self.show_map_colors,
                    self.map_color_category,
                    self.show_map_markers,
                    self.map_marker_category,
                    self.query,
                    self.map_default_span,
                    self.map_non_selection_alpha,
                    self.map_point_size,
                    self._map_sel_proxy,
                    self._map_filter_proxy,
                )

            for parameter_name in map_parameter_names:
                self.param.watch(_on_map_parameter_change, parameter_name)

            # Wire table events → proxies (gated by map_filters_table mode)
            def _on_tbl_selection(event):
                if not self.map_filters_table:
                    self._map_sel_proxy = list(event.new)

            def _on_tbl_filters(event):
                # Always refresh the map when table filters change.
                self._map_filter_proxy += 1

            self._register_table_watcher("selection", _on_tbl_selection)
            self._register_table_watcher("filters", _on_tbl_filters)
            self.param.watch(self._on_map_filter_mode_changed, "map_filters_table")

            self._mobile_map_pane = pn.pane.Bokeh(
                self._render_main_map_figure(
                    self._apply_initial_map_extent(
                        self._tmap * self._map_features
                    ),
                    height=self._SIDEBAR_MAP_HEIGHT,
                ),
                sizing_mode="stretch_width",
                height=self._SIDEBAR_MAP_HEIGHT,
            )
            # Touch-friendly map — tap only, no lasso/box
            map_card = pn.Card(
                pn.Column(
                    self._mobile_map_pane,
                    sizing_mode="stretch_width",
                    height=350,
                ),
                title="Map",
                collapsed=True,
                sizing_mode="stretch_width",
            )
            sidebar_items.append(map_card)

            sidebar_items.append(
                pn.Card(
                    pn.Column(
                        self.param.show_map_colors,
                        self.param.map_color_category,
                        self.param.map_point_size,
                        self.param.query,
                        self.param.map_filters_table,
                    ),
                    title="Map Options",
                    collapsed=True,
                    sizing_mode="stretch_width",
                )
            )

        control_widgets = self._dataui_manager.get_widgets()
        sidebar_items.append(
            pn.Card(
                control_widgets,
                title="All Options",
                collapsed=True,
                sizing_mode="stretch_width",
            )
        )

        if _MOBILE_CSS not in pn.config.raw_css:
            pn.config.raw_css.append(_MOBILE_CSS)
        self._modal = None
        template = pmui.Page(
            title=title,
            sidebar=sidebar_items,
            sidebar_width=300,
            sidebar_open=False,
            main=[*main_items, self._get_modal()],
            header=[self.create_about_button()],
        )
        self._template = template
        return template

    def create_responsive_view(self, title="Data User Interface"):
        """Auto-detect desktop vs mobile and return the appropriate view.

        Uses URL hash routing:

        * ``#mobile`` → :meth:`create_mobile_view`
        * ``#desktop`` or any other hash → :meth:`create_view`
        * No hash → auto-detect based on client viewport width via a
          small JavaScript snippet that redirects narrow screens to
          ``#mobile``.

        This is the recommended entry-point for apps that want to serve
        both desktop and mobile users from a single URL.
        """
        # We need to build both views lazily inside onload so that
        # pn.state.location is available.
        container = pn.Column(
            pn.indicators.LoadingSpinner(value=True, size=50, name="Loading..."),
            sizing_mode="stretch_both",
        )

        # Placeholder page — its contents are replaced in _on_load
        template = pmui.Page(title=title, main=[container])

        dataui = self

        def _on_load():
            loc = pn.state.location
            hash_val = (loc.hash or "").lstrip("#").lower() if loc else ""

            if hash_val == "mobile":
                t = dataui.create_mobile_view(title=title)
            elif hash_val:
                # Any explicit hash (desktop, combined, table, display)
                t = dataui.create_view(title=title)
            else:
                # No hash — inject JS auto-detect that redirects narrow
                # viewports to #mobile on next load.  For this first load,
                # default to desktop.
                t = dataui.create_view(title=title)

                # Client-side redirect for narrow screens on future loads
                _detect_js = (
                    "<script>"
                    "if(window.innerWidth<768 && !window.location.hash){"
                    "window.location.hash='#mobile';"
                    "window.location.reload();}"
                    "</script>"
                )
                t.header = [*t.header, pn.pane.HTML(_detect_js, width=0, height=0)]

            # Re-parent the built page's contents (including the shared dialog
            # inside ``main``) into the outer page.
            container.objects = list(t.main)
            template.sidebar = list(t.sidebar)
            template.header = list(t.header)
            template.sidebar_width = t.sidebar_width
            template.sidebar_open = t.sidebar_open

        pn.state.onload(_on_load)
        self._template = template
        return template
