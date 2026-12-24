# -*- coding: utf-8 -*-
"""Desktop Catalog tab rows:
the date column shows the copy span over a manuscript's records ('944–1100'),
an undated manuscript an empty cell, and a row from before the span
existed its start year."""
import pytest

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

from PyQt6.QtWidgets import QApplication, QMainWindow  # noqa: E402

import genizah_app  # noqa: E402

_APP = QApplication.instance() or QApplication([])
GUI = genizah_app.GenizahGUI


def _host():
    """The tab, on a window made without __init__."""
    host = GUI.__new__(GUI)
    QMainWindow.__init__(host)
    host.meta_mgr = None
    host._catalog_panel = host.create_catalog_browse_tab()      # kept: it owns the widgets
    return host


def test_the_date_column_shows_the_copy_span():
    host = _host()
    rows = [
        {'sys_id': '990000000010205171', 'copy_date': '944', 'copy_span': '944–1100'},
        {'sys_id': '990000000020205171', 'copy_date': '-99', 'copy_span': ''},
        {'sys_id': '990000000030205171', 'copy_date': '1200'},
    ]
    GUI._catalog_on_async_refresh_done(host, {'data': {'results': rows, 'total': 3}})
    table = host.catalog_results_table
    assert [table.item(i, host._CAT_COL_DATE).text() for i in range(3)] == ['944–1100', '', '1200']
