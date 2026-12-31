# -*- coding: utf-8 -*-
"""The Manuscript Viewer's arrows along the shelf (desktop/viewer_shelf.py), in the real dialog over the shelf
tree tests' small shelf: the neighbour opens, the results and the clicked result's row stay as they were, and
"Back to ..." opens the result at its hit."""
from __future__ import annotations

import copy
import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

from unittest.mock import MagicMock  # noqa: E402

import pytest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QMessageBox  # noqa: E402

from desktop import result_dialog as rd  # noqa: E402
from desktop import viewer_shelf  # noqa: E402
from shared.shelfmark_tree_service import ShelfmarkTreeService  # noqa: E402
from tests.shelfmark_tree_fixture import SYS, build_fixture  # noqa: E402

pytestmark = pytest.mark.gui
_APP = QApplication.instance() or QApplication([])
_FIRST, SECOND, THIRD = SYS["as2"][:3]
FOURTH = SYS["two_places"]        # stands after THIRD, and in another volume too
OTHER = SYS["ns5"][0]


def _header(sid, page):
    return f"{sid}_IE1_P{page:06d}_FL{page}"


class _Meta:
    nli_cache: dict = {}

    def parse_full_id_components(self, header):
        parts = (header or "").split("_")
        if len(parts) < 4:
            return {"sys_id": None, "fl_id": None, "p_num": None, "ie_id": None}
        return {"sys_id": parts[0], "ie_id": parts[1], "p_num": int(parts[2][1:]), "fl_id": parts[3][2:]}

    def get_meta_for_id(self, sid):
        return f"Shelf {sid[:9]}", ""

    def get_library_for_id(self, _sid):
        return "CUL"


class _Searcher:
    """Two images a manuscript; past the last one, the next in the file: OTHER."""

    def get_browse_page(self, sys_id, p_num=None, next_prev=0, absolute_index=None, allow_cross=False, volume_ie=None):
        page = (absolute_index + 1 if absolute_index is not None else p_num or 1) + next_prev
        if page > 2 and allow_cross:
            sys_id, page = OTHER, 1
        elif page < 1 and sys_id == OTHER:
            sys_id, page = SECOND, 2
        if sys_id == "missing" or not 1 <= page <= 2:
            return None
        return {"uid": f"{sys_id}_{page}", "p_num": page, "full_header": _header(sys_id, page), "text": f"text {page}",
                "total_pages": 2, "sys_id": sys_id, "internal_index": page - 1}


def _row(sid, page, shelfmark):
    return {"uid": f"{sid}_{page}", "raw_header": _header(sid, page), "full_text": f"text {page}",
            "text": f"text {page}", "snippet": "", "display": {"id": sid, "shelfmark": shelfmark, "title": "", "img": str(page)}}


@pytest.fixture
def svc(tmp_path, monkeypatch):
    db, _libraries, _meta = build_fixture(tmp_path)
    service = ShelfmarkTreeService(str(db))
    monkeypatch.setattr(viewer_shelf.shelf, "shelf_tree_service", lambda: service)
    yield service
    service.close()


@pytest.fixture
def viewer(svc, monkeypatch):
    """The real viewer on a result at its manuscript's image 2; nothing is fetched."""
    for name in ("_rd_load_versions", "_rd_update_joins_menu", "_rd_start_metadata", "_preload_next_result",
                 "sync_external_view"):
        monkeypatch.setattr(rd.ResultDialog, name, lambda self, *_a, **_k: None)
    monkeypatch.setattr(rd, "PGPSourceWorker", lambda *_a, **_k: MagicMock())
    app = MagicMock()
    app._normalize_fl_id = lambda fl: fl
    rows = [_row(SECOND, 2, "T-S AS 2.2"), _row(OTHER, 1, "T-S NS 5.1")]
    dialog = rd.ResultDialog(app, rows, 0, _Meta(), _Searcher())
    dialog.rows_before = copy.deepcopy(rows)
    yield dialog
    dialog._teardown_workers = lambda: None
    dialog.deleteLater()


def _arrows(dialog):
    """(previous, next)."""
    return dialog.shelf_steps.pair


def _at(dialog):
    return dialog.current_sys_id, dialog.current_p_num


def test_the_arrows_go_along_the_shelf_and_the_results_stay(viewer, svc):
    back = viewer.shelf_steps.back
    assert _at(viewer) == (SECOND, 2) and back.isHidden()
    previous, following = _arrows(viewer)
    following.click()
    assert _at(viewer) == (THIRD, 1) and not back.isHidden() and "T-S AS 2.2" in back.text()
    following.click()
    assert _at(viewer) == (FOURTH, 1)
    assert viewer.data["display"]["id"] == FOURTH and viewer.data["raw_header"] == _header(FOURTH, 1)   # what List, Cite read
    assert viewer.all_results == viewer.rows_before and viewer.current_result_idx == 0
    assert viewer._app.lists_mgr.add_to_recent.call_args.args == (FOURTH,)
    viewer.navigate_results(1)                      # Next Result: from the result's place
    assert _at(viewer) == (OTHER, 1) and back.isHidden()
    viewer.navigate_results(-1)
    assert _at(viewer) == (SECOND, 2)


def test_the_way_back_and_an_arrow_back_open_the_result_at_its_hit(viewer):
    previous, following = _arrows(viewer)
    for way in (viewer.shelf_steps.back, previous):
        following.click()
        assert _at(viewer) == (THIRD, 1)
        way.click()
        assert _at(viewer) == (SECOND, 2) and viewer.shelf_steps.back.isHidden()


def test_paging_out_of_the_manuscript_keeps_the_result_s_row_and_offers_the_way_back(viewer):
    viewer.load_page(offset=1)
    assert _at(viewer) == (OTHER, 1) and not viewer.shelf_steps.back.isHidden()
    assert viewer.all_results == viewer.rows_before
    viewer.load_page(offset=-1)                     # and back in by the images: its own name again
    assert _at(viewer) == (SECOND, 2) and viewer.shelf_steps.back.isHidden()
    assert viewer.data["display"]["shelfmark"] == "T-S AS 2.2"


def test_each_arrow_names_where_it_goes_and_stops_at_the_end(viewer, svc, monkeypatch):
    before, after = svc.neighbours(svc.path_of(SECOND)[0].leaf.id)
    previous, following = _arrows(viewer)
    assert previous.toolTip().endswith(before.shelfmark) and following.toolTip().endswith(after.shelfmark)
    monkeypatch.setattr(svc, "neighbours", lambda _id: (None, None))
    viewer.shelf_steps.sync()
    assert not previous.isEnabled() and following.toolTip() == "At the end of the shelf"


def test_a_file_of_my_library_or_no_shelf_tree_has_no_arrows(viewer, monkeypatch):
    box = viewer.shelf_steps.box
    assert not box.isHidden()
    viewer.current_sys_id = "970000000000000001"
    viewer.shelf_steps.sync()
    assert box.isHidden()
    viewer._toggle_compact_mode(True)
    assert box.isHidden()                           # moved, and still nothing to show
    viewer.current_sys_id = SECOND
    viewer.shelf_steps.sync()
    assert not box.isHidden()
    monkeypatch.setattr(viewer_shelf.shelf, "shelf_tree_service", lambda: None)
    viewer.shelf_steps.sync()
    assert box.isHidden()


def test_with_the_toolbars_hidden_the_arrows_stand_beside_the_name_there(viewer):
    viewer.show()
    box, following = viewer.shelf_steps.box, _arrows(viewer)[1]
    for small, name in ((True, "lbl_small_shelf"), (False, "lbl_shelf"), (True, "lbl_small_shelf")):
        viewer._toggle_compact_mode(small)
        assert box.isVisible() and box.parent() is getattr(viewer, name).parent()
    following.click()
    assert _at(viewer) == (THIRD, 1)


def test_a_manuscript_that_cannot_be_read_says_so_and_nothing_moves(viewer, monkeypatch):
    said = []
    monkeypatch.setattr(QMessageBox, "warning", lambda *args: said.append(args[2]))
    monkeypatch.setattr(viewer.searcher, "get_browse_page", lambda *_a, **_k: None)
    _arrows(viewer)[1].click()
    assert said and _at(viewer) == (SECOND, 2) and viewer.shelf_steps.back.isHidden()
