"""Tests for the pmui.Page based DataUI views and the shared modal dialog."""

import pandas as pd
import geopandas as gpd
import holoviews as hv
import panel as pn
import panel_material_ui as pmui
import pytest
from bokeh.core.property.vectorization import Field
from bokeh.models import ColorMapper, Range1d
from bokeh.plotting import figure
from shapely.geometry import Point

from dvue import dataui
from dvue.catalog import DataCatalog, DataReference, InMemoryDataReferenceReader
from dvue.tsdataui import TimeSeriesDataUIManager


class _Manager(TimeSeriesDataUIManager):
    def __init__(self, disclaimer=None, with_map=False, c_values=("EC", "EC"), **kwargs):
        reader = InMemoryDataReferenceReader(pd.DataFrame({"value": [1.0, 2.0]}))
        cat = DataCatalog(
            primary_key=["name"],
            crs="EPSG:4326" if with_map else None,
        )
        for i in range(2):
            attrs = {}
            if with_map:
                attrs["geometry"] = Point(-121.0 + i * 0.1, 38.0)
            cat.add(
                DataReference(
                    reader=reader,
                    name=f"ref_{i}",
                    B=f"STA{i}",
                    C=c_values[i],
                    **attrs,
                )
            )
        self._test_catalog = cat
        self._disclaimer = disclaimer
        super().__init__(**kwargs)

    @property
    def data_catalog(self):
        return self._test_catalog

    def _get_table_column_width_map(self):
        return {"B": "50%", "C": "50%"}

    def get_table_filters(self):
        return {}

    def get_tooltips(self):
        return []

    def get_map_color_columns(self):
        return ["C"]

    def get_map_marker_columns(self):
        return ["C"]

    def get_name_to_color(self):
        return {}

    def get_name_to_marker(self):
        return {}

    def get_time_range(self, dfcat):
        return (pd.Timestamp("2020-01-01"), pd.Timestamp("2020-12-31"))

    def build_station_name(self, r):
        return str(r.get("B", "unknown"))

    def get_sidebar_disclaimer(self):
        return self._disclaimer


def _button(items, label):
    return next(b for b in items if getattr(b, "label", None) == label)


class TestCreateView:
    def test_returns_page_with_dialog_and_about_button(self):
        ui = dataui.DataUI(_Manager())
        page = ui.create_view(title="My App")
        assert isinstance(page, pmui.Page)
        assert page.title == "My App"
        assert any(isinstance(m, pmui.Dialog) for m in page.main)
        _button(page.header, "About App")
        assert all(getattr(h, "label", None) != "Disclaimer" for h in page.header)
        assert page.sidebar_variant == "auto"
        assert page.sidebar_open is False
        assert page.sidebar_width == 400
        assert any("max-width: 100vw" in str(sheet) for sheet in page.stylesheets)
        assert ui._sidebar_tabs.active == 3

    def test_disclaimer_button_only_when_manager_provides_text(self):
        ui = dataui.DataUI(_Manager(disclaimer="Be careful"))
        page = ui.create_view()
        _button(page.header, "Disclaimer")

    def test_header_buttons_open_dialog_with_matching_content(self):
        ui = dataui.DataUI(_Manager(disclaimer="Be careful"))
        page = ui.create_view()
        modal = next(m for m in page.main if isinstance(m, pmui.Dialog))

        _button(page.header, "Disclaimer").clicks += 1
        assert modal.open
        assert modal.title == "Disclaimer"
        assert modal.objects[0].object == "Be careful"

        modal.open = False
        _button(page.header, "About App").clicks += 1
        assert modal.open
        assert "About" in modal.objects[0].object

    def test_dialog_can_be_dismissed(self):
        modal = dataui.DataUI(_Manager()).create_view().main[-1]
        assert isinstance(modal, pmui.Dialog)
        assert modal.show_close_button
        assert modal.close_on_click

    def test_mobile_view_is_page_with_collapsed_sidebar(self):
        ui = dataui.DataUI(_Manager())
        page = ui.create_mobile_view()
        assert isinstance(page, pmui.Page)
        assert page.sidebar_open is False
        assert any(isinstance(m, pmui.Dialog) for m in page.main)

    def test_sidebar_content_has_no_desktop_sized_minimum_width(self):
        """A sidebar child with min_width >= 375 clips the sidebar map toolbar
        in a phone-width drawer (the drawer itself is capped at the viewport)."""
        ui = dataui.DataUI(
            _Manager(with_map=True),
            initial_map_extent=(-122.65, 37.55, -121.15, 38.75),
        )
        page = ui.create_view()

        assert ui.progress_bar.min_width < 375
        assert any("max-width: 100vw" in str(sheet) for sheet in page.stylesheets)

    def test_empty_state_contains_guided_steps(self):
        message = _Manager().get_no_selection_message()
        assert "Start here" in message
        assert "Find a station" in message
        assert "Select one or more rows" in message
        assert "Click Plot" in message

    def test_map_is_default_display_tab_when_geometry_exists(self):
        ui = dataui.DataUI(
            _Manager(with_map=True),
            initial_map_extent=(-122.65, 37.55, -121.15, 38.75),
        )
        ui.create_view()

        tabs = ui._display_panel.objects[0]
        assert isinstance(tabs, pn.Tabs)
        assert tabs._names == ["Interactive Map"]
        assert tabs.active == 0
        assert len(ui._dfmapcat) == 2
        assert len(ui._map_source_df) == 2
        assert isinstance(ui._main_map_pane, pn.pane.Bokeh)
        assert ui._main_map_pane.sizing_mode == "stretch_both"
        assert ui._main_map_pane.object.sizing_mode == "stretch_both"
        assert ui._main_map_pane.object.match_aspect is False
        assert ui._main_map_pane.object.aspect_ratio is None
        assert isinstance(ui._main_map_layout, pn.Row)
        assert ui._main_map_layout.objects[-1].width == dataui.DataUI._DISPLAY_MAP_RIGHT_GUTTER
        assert tabs.objects[0] is ui._main_map_layout
        assert ui._main_map_plot.apply_ranges is False
        assert all(not subplot.apply_ranges for subplot in ui._main_map_plot.subplots.values())
        x_span = ui._main_map_pane.object.x_range.end - ui._main_map_pane.object.x_range.start
        y_span = ui._main_map_pane.object.y_range.end - ui._main_map_pane.object.y_range.start
        assert x_span / y_span < 1.1
        assert not any(
            isinstance(obj, pn.pane.HTML)
            and "Start here" in obj.object
            for obj in ui._display_panel.objects
        )
        projected = ui._project_initial_map_extent()
        assert projected[0] < projected[2]
        assert projected[1] < projected[3]
        assert projected[3] - projected[1] > 150_000
        assert (projected[2] - projected[0]) / (projected[3] - projected[1]) < 1.1
        rendered_figure = figure()
        hook = ui._make_initial_extent_hook(projected)
        fake_plot = type("Plot", (), {"handles": {"plot": rendered_figure}})()
        hook(fake_plot, None)
        assert ui._extent_applied_figures
        assert rendered_figure.x_range.start == pytest.approx(projected[0])
        assert rendered_figure.y_range.end == pytest.approx(projected[3])
        assert isinstance(rendered_figure.x_range, Range1d)
        rendered_figure.x_range.start = 123
        hook(fake_plot, None)
        assert rendered_figure.x_range.start == 123

    def test_map_uses_bokeh_panes_with_latest_holoviz_stack(self):
        class ConcreteColorManager(_Manager):
            def get_name_to_color(self):
                return {"C": {"EC": "#1f77b4", "FLOW": "#ff7f0e"}}

        ui = dataui.DataUI(
            ConcreteColorManager(with_map=True, c_values=("EC", "FLOW")),
            initial_map_extent=(-122.65, 37.55, -121.15, 38.75),
        )
        page = ui.create_view()

        assert isinstance(ui._main_map_pane, pn.pane.Bokeh)
        assert isinstance(ui._sidebar_map_pane, pn.pane.Bokeh)
        assert not any(
            isinstance(pane, pn.pane.HoloViews)
            for pane in page.select(pn.pane.HoloViews)
        )
        scatter_renderer = next(
            renderer
            for renderer in ui._main_map_pane.object.renderers
            if hasattr(getattr(renderer, "glyph", None), "fill_color")
        )
        # Literal colors are plain Bokeh fields (no color mapper) on every glyph
        # variant, so selection and hover states keep the station colors.
        for glyph in (
            scatter_renderer.glyph,
            scatter_renderer.selection_glyph,
            scatter_renderer.nonselection_glyph,
        ):
            assert isinstance(glyph.fill_color, Field)
            assert not isinstance(glyph.fill_color.transform, ColorMapper)
            assert "#1f77b4" in list(
                scatter_renderer.data_source.data[glyph.fill_color.field]
            )

    def test_sidebar_map_updates_without_holoviews_dynamic_map(
        self,
    ):
        ui = dataui.DataUI(
            _Manager(with_map=True),
            initial_map_extent=(-122.65, 37.55, -121.15, 38.75),
        )
        ui.create_view()
        before = ui._sidebar_map_pane.object

        ui.show_map_colors = False

        assert ui._sidebar_map_pane.object is not before

    def test_sidebar_map_has_compact_fixed_height(self):
        ui = dataui.DataUI(
            _Manager(with_map=True),
            initial_map_extent=(-122.65, 37.55, -121.15, 38.75),
        )
        ui.create_view()

        figure_ = ui._sidebar_map_pane.object
        assert figure_.sizing_mode == "stretch_width"
        assert figure_.height == dataui.DataUI._SIDEBAR_MAP_HEIGHT
        assert figure_.aspect_ratio is None

    def test_display_and_sidebar_maps_share_selection(self):
        ui = dataui.DataUI(
            _Manager(with_map=True),
            initial_map_extent=(-122.65, 37.55, -121.15, 38.75),
        )
        ui.create_view()

        def station_source(pane):
            return next(
                renderer.data_source
                for renderer in pane.object.renderers
                if "__x__" in getattr(getattr(renderer, "data_source", None), "data", {})
            )

        assert station_source(ui._main_map_pane) is station_source(ui._sidebar_map_pane)

        # Re-rendering (here via a color change) keeps the maps linked.
        ui.show_map_colors = False
        assert station_source(ui._main_map_pane) is station_source(ui._sidebar_map_pane)

    def test_main_map_selection_filters_table(self):
        ui = dataui.DataUI(
            _Manager(with_map=True),
            station_id_column="B",
            initial_map_extent=(-122.65, 37.55, -121.15, 38.75),
        )
        ui.create_view()

        ui._main_station_select.event(index=[0])

        assert ui._map_filter_station_ids == {"STA0"}
        assert ui.display_table.value["B"].tolist() == ["STA0"]

        ui._clear_map_filter()
        ui._main_bokeh_selection_callbacks[-1]("indices", [], [1])
        assert ui._map_filter_station_ids == {"STA1"}
        assert ui.display_table.value["B"].tolist() == ["STA1"]

        # Deselecting on the map drops the map filter again.
        ui._main_bokeh_selection_callbacks[-1]("indices", [1], [])
        assert ui._map_filter_station_ids is None
        assert ui.display_table.value["B"].tolist() == ["STA0", "STA1"]

    def test_rerendering_maps_keeps_map_filter_and_row_selection(self):
        ui = dataui.DataUI(
            _Manager(with_map=True),
            station_id_column="B",
            initial_map_extent=(-122.65, 37.55, -121.15, 38.75),
        )
        ui.create_view()
        ui._station_select.event(index=[0])
        ui.display_table.selection = [0]
        assert not any(b.disabled for b in ui._selection_required_buttons)

        # A table filter change re-renders both maps; HoloViews reports an empty
        # selection while initialising the new plots, which must be ignored.
        ui._map_filter_proxy += 1

        assert ui._map_filter_station_ids == {"STA0"}
        assert list(ui.display_table.selection) == [0]
        assert not any(b.disabled for b in ui._selection_required_buttons)


class TestAddHeaderButtons:
    def test_page_gets_header_buttons_and_dialog(self):
        ui = dataui.DataUI(_Manager(disclaimer="Be careful"))
        outer = pmui.Page(title="outer", main=["x"])
        ui.add_header_buttons(outer)
        _button(outer.header, "About App")
        _button(outer.header, "Disclaimer")
        assert sum(isinstance(m, pmui.Dialog) for m in outer.main) == 1
        ui.add_header_buttons(outer)
        assert sum(isinstance(m, pmui.Dialog) for m in outer.main) == 1

    def test_classic_template_keeps_modal_workflow(self):
        ui = dataui.DataUI(_Manager())
        tmpl = pn.template.VanillaTemplate(title="legacy")
        opened = []
        tmpl.open_modal = lambda: opened.append(True)
        ui.add_header_buttons(tmpl)
        assert len(tmpl.modal) == 1
        _button(tmpl.header, "About App").clicks += 1
        assert opened


class TestHostHomeLink:
    """A host (the portal) configures a link back to its landing page."""

    @pytest.fixture(autouse=True)
    def _clean(self):
        from dvue import hosting

        hosting.configure_home(None)
        yield
        hosting.configure_home(None)

    @staticmethod
    def _home_buttons(page):
        from dvue import hosting

        return [h for h in page.header if hosting.HOME_CSS_CLASS in (getattr(h, "css_classes", None) or [])]

    def test_standalone_apps_have_no_home_link(self):
        assert self._home_buttons(dataui.DataUI(_Manager()).create_view()) == []

    def test_create_view_and_mobile_view_link_home(self):
        from dvue import hosting

        hosting.configure_home("/portal/", "All apps")
        ui = dataui.DataUI(_Manager())
        (button,) = self._home_buttons(ui.create_view())
        assert (button.href, button.label) == ("/portal/", "All apps")
        assert len(self._home_buttons(ui.create_mobile_view())) == 1

    def test_populated_shell_keeps_the_home_link_exactly_once(self):
        from dvue import deferred, hosting

        hosting.configure_home("/")
        shell, _ = deferred.loading_shell("App")
        assert len(self._home_buttons(shell)) == 1
        dataui.DataUI(_Manager()).populate_page(shell)  # replaces the header with the real one
        assert len(self._home_buttons(shell)) == 1
        _button(shell.header, "About App")

def test_dataui_defines_no_method_twice():
    """A second definition silently replaces the first, leaving dead code behind."""
    import ast
    import collections
    import inspect

    tree = ast.parse(inspect.getsource(dataui))
    for cls in (n for n in tree.body if isinstance(n, ast.ClassDef)):
        names = collections.Counter(
            n.name for n in cls.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
        )
        assert {k: v for k, v in names.items() if v > 1} == {}, cls.name
