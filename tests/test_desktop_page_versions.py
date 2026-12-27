# -*- coding: utf-8 -*-
"""The "Version" list beside a page's text in the desktop Joins Lab (desktop/page_versions.py, as
desktop/joins_page_pane.py shows it): the versions, names, order and default of Browse and the Manuscript Viewer,
filled by the main window's own functions; and the lines of the version on show, for the form of the missing words."""
from __future__ import annotations

import inspect
import sys
from types import MethodType, SimpleNamespace
from unittest.mock import MagicMock

import pytest

pytest.importorskip("PyQt6.QtWidgets")
from PyQt6.QtCore import Qt  # noqa: E402
from PyQt6.QtWidgets import QApplication  # noqa: E402

from joins_lab_desktop import candidate, english, make_lab, opened, picture, show, sid, stub_readers  # noqa: E402

_app = QApplication.instance() or QApplication(sys.argv)
pytestmark = pytest.mark.gui   # imports PyQt6: gui bucket only

OWN = "אבגד הוזח\nטיכל מנסע"
READING = "אבגד הוזח\nטיכל מנסע פצקר"
UID = "990000000010205171_IE1_P001_FL1"
EDITION = {"id": 3, "doc_relation": "Digital Edition", "source_scholar": "A. Scholar (2001).", "language": "Hebrew",
           "content": "אבגד הוזח טיכל מנסע פצקר שתאב"}
TRANSLATION = {"id": 4, "doc_relation": "Digital Translation", "source_scholar": "B. Scholar", "language": "English",
               "content": "In the name of the Merciful"}


@pytest.fixture
def reading(monkeypatch):
    """The page has a MiDRASH-Dicta text."""
    from desktop import readings_view
    monkeypatch.setattr(readings_view, "reading_for", lambda uid: {"text": READING, "added": "2026-11"} if uid == UID else None)


@pytest.fixture
def made(monkeypatch):
    english(monkeypatch)
    return stub_readers(monkeypatch)


def _program():
    from genizah_app import GenizahGUI
    app = SimpleNamespace(corrections_client=None, _browse_full_htr_text=lambda _sid: OWN)
    for name in ("_populate_pgp_combo", "_auto_select_pgp_edition"):
        setattr(app, name, MethodType(getattr(GenizahGUI, name), app))
    return app


def _pane(find=None):
    from desktop.joins_page_pane import PagePane
    out = PagePane(SimpleNamespace(searcher=None, meta_mgr=None, _app=_program()), find)
    out.read = []
    out.text_shown.connect(lambda *what: out.read.append(what))
    return out


def _open(pane, made, text=OWN, page=1, uid=UID):
    pane.open(sid(1), page)
    made["PageReader"][-1].text_ready.emit({"text": text, "uid": uid, "total_pages": 2, "full_header": "h"})
    return made["PageSources"][-1]


def _rows(pane):
    combo = pane.versions.combo
    return [combo.itemText(i).strip() for i in range(combo.count()) if combo.model().item(i).isEnabled() and combo.itemText(i)]


def _take(pane, name):
    """The reader chooses a version by its name."""
    combo = pane.versions.combo
    at = next(i for i in range(combo.count()) if name in combo.itemText(i))
    combo.setCurrentIndex(at)
    combo.activated.emit(at)


def test_a_page_with_one_text_says_whose_it_is(made):
    pane = _pane()
    _open(pane, made)
    assert _rows(pane) == ["MiDRASH-v0.8"] and not pane.versions.combo.isEnabled()
    assert pane.text == OWN and pane.versions.combo.accessibleName() == "Version"


def test_a_page_opens_on_midrash_dicta_and_the_form_has_the_lines_on_show(made, reading):
    pane = _pane()
    _open(pane, made)
    assert _rows(pane) == ["MiDRASH-Dicta", "MiDRASH-v0.8"] and pane.versions.combo.currentText() == "MiDRASH-Dicta"
    assert pane.text == pane.browser.toPlainText() == READING
    assert pane.read == [(1, 2, READING, "MiDRASH-Dicta")]  # what the form of the missing words reads
    _take(pane, "v0.8")
    assert pane.browser.toPlainText() == OWN and pane.read[1:] == [(1, 2, OWN, "MiDRASH-v0.8")]


def test_an_edition_leads_when_it_comes_in_browses_order(made, reading):
    pane = _pane()
    sources = _open(pane, made)
    assert sources.args == (sid(1), 1, 2, OWN) and sources.started
    sources.finished_signal.emit(sid(1), [EDITION, TRANSLATION], {})
    assert _rows(pane) == ["A. Scholar (2001).", "English - B. Scholar", "MiDRASH-Dicta", "MiDRASH-v0.8"]
    assert pane.text == EDITION["content"] and pane.read[-1] == (1, 2, EDITION["content"], "A. Scholar (2001).")
    assert pane.versions.combo.isEnabled()


def test_what_the_reader_chose_stays_when_the_editions_come(made, reading):
    pane = _pane()
    sources = _open(pane, made)
    _take(pane, "v0.8")
    sources.finished_signal.emit(sid(1), [EDITION], {})
    assert pane.text == OWN and pane.versions.combo.currentText() == "MiDRASH-v0.8" and "A. Scholar (2001)." in _rows(pane)


def test_an_english_translation_runs_from_the_left_and_has_no_places_on_the_image(made, monkeypatch):
    pane = _pane()
    sources = _open(pane, made)
    sources.finished_signal.emit(sid(1), [EDITION, TRANSLATION], {})
    placed = []
    monkeypatch.setattr(pane.places, "show_texts", lambda texts, *_rest: placed.append(texts))
    _take(pane, "B. Scholar")
    assert pane.browser.toPlainText() == TRANSLATION["content"] and placed == [[]]
    assert pane.browser.layoutDirection() == Qt.LayoutDirection.LeftToRight
    assert pane.read[-1] == (1, 2, EDITION["content"], "A. Scholar (2001).")    # a translation's lines are not the page's
    pane.redraw_text()                                      # light or dark: the same way
    assert pane.browser.layoutDirection() == Qt.LayoutDirection.LeftToRight
    _take(pane, "A. Scholar")
    assert pane.browser.layoutDirection() == Qt.LayoutDirection.RightToLeft and len(placed[-1]) == 1


def test_editions_of_an_earlier_page_change_nothing(made, reading):
    pane = _pane()
    first = _open(pane, made)
    late = first.finished_signal.slots[0]
    pane.step(1)
    assert first.cancelled
    made["PageReader"][-1].text_ready.emit({"text": "שני", "uid": "x", "total_pages": 2})
    late(sid(1), [EDITION], {})
    assert pane.text == "שני" and _rows(pane) == ["MiDRASH-v0.8"]


def test_a_page_with_no_transcription_shows_its_edition(made):
    pane = _pane()
    sources = _open(pane, made, text="", uid=None)
    assert pane.text == ""
    sources.finished_signal.emit(sid(1), [EDITION], {})
    assert pane.text == pane.lines == EDITION["content"]


@pytest.mark.parametrize("found", [[], [EDITION], None])
def test_the_page_says_when_its_versions_are_known(made, found):
    """A kept search waits for it: with editions, with none, and when they could not be read."""
    pane, settled = _pane(), []
    pane.versions.settled.connect(lambda: settled.append(pane.lines))
    sources = _open(pane, made)
    assert settled == []
    sources.error_signal.emit(sid(1), "x") if found is None else sources.finished_signal.emit(sid(1), found, {})
    assert settled == [EDITION["content"] if found else OWN]


def _editions_of(monkeypatch, rows):
    """The editions of any page asked for are *rows*, or cannot be read (None)."""
    from desktop import page_versions
    from desktop.gui_threads import PGPSourceWorker

    class Sources(PGPSourceWorker):
        def __init__(self, sys_id, page, _pages, text):
            super().__init__(sys_id, page, page_text=text)

        def run(self):
            self.error_signal.emit("", "x") if rows is None else self.finished_signal.emit("", rows, {})
    monkeypatch.setattr(page_versions, "PageSources", Sources)


def test_the_other_side_of_the_leaf_is_in_the_same_version(monkeypatch, reading):
    from desktop.page_versions import same_version
    there = {"text": OWN, "uid": UID, "total_pages": 2}
    other = {"id": 8, "doc_relation": "Digital Edition", "source_scholar": "Another", "content": "אחר"}
    back = {**EDITION, "content": "עבר שני"}
    fgp = {**back, "id": 71, "source": "fgp", "source_scholar": "FGP", "content": "של פרידברג"}
    _editions_of(monkeypatch, [{**TRANSLATION, "id": 3}, other, fgp, back])
    first = {"source": "pgp_edition", "source_id": 3, "scholar": "A. Scholar (2001).", "content": EDITION["content"], "name": "A. Scholar"}
    assert same_version(first, sid(1), 2, there) == ("עבר שני", "A. Scholar")
    # FGP numbers each image's row by itself
    assert same_version({"source": "fgp_edition", "source_id": 70, "scholar": "FGP", "name": "FGP"}, sid(1), 2, there) == (
        "של פרידברג", "FGP")
    assert same_version({"source": "MiDRASH-Dicta", "name": "MiDRASH-Dicta"}, sid(1), 2, there) == (READING, "MiDRASH-Dicta")
    v08 = (OWN, "MiDRASH-v0.8")
    assert same_version({"source": "original", "name": "MiDRASH-v0.8"}, sid(1), 2, there) == v08
    # where that page has no such version
    assert same_version({"source": "MiDRASH-Dicta", "name": "MiDRASH-Dicta"}, sid(1), 2, {**there, "uid": "x"}) == v08
    assert same_version({"source": "correction", "correction_id": 1, "name": "by dana"}, sid(1), 2, there) == v08
    of_two_pages = [{**back, "id": 91}, {**back, "id": 92, "content": "עבר אחר"}]
    for rows in ([other], [EDITION], of_two_pages, [], None):        # EDITION: not divided by pages
        _editions_of(monkeypatch, rows)
        assert same_version(first, sid(1), 2, there) == v08


# -- readers' corrections -------------------------------------------------------------------------------------------

def _correction(n, author, status, page=1, at="2026-01-01T00:00:00", text="תיקון"):
    return SimpleNamespace(id=n, author_id=author, author_username=author, status=status, page_number=page, created_at=at,
                           corrected_text=text)


def _client(rows, user=None):
    return SimpleNamespace(is_server_available=lambda: True, current_user=user,
                           get_corrections_for_document=lambda *_a, **_k: rows)


def test_the_corrections_of_a_page_are_the_latest_of_each_that_the_account_may_read():
    from desktop.page_versions import page_corrections
    rows = [_correction(1, "a", "approved"), _correction(2, "a", "approved", at="2026-02-01T00:00:00"),
            _correction(3, "b", "pending"), _correction(4, "c", "approved", page=2), _correction(5, "d", "rejected"),
            _correction(6, "e", "approved", page=None)]

    def read(user=None):
        return [one.id for one in page_corrections(_client(rows, user), sid(1), 1, None)]
    assert read() == [2, 6]
    assert read(SimpleNamespace(id="b", role="user")) == [2, 3, 6]
    assert read(SimpleNamespace(id="z", role="editor")) == [2, 3, 5, 6]
    assert page_corrections(None, sid(1), 1, None) == []


def test_corrections_stand_after_v08_and_never_lead(made, reading):
    pane = _pane()
    sources = _open(pane, made)
    made["CorrectionsReader"][-1].done.emit([_correction(2, "dana", "approved")])
    assert _rows(pane) == ["MiDRASH-Dicta", "MiDRASH-v0.8", "Approved - dana (2026-01-01)"] and pane.text == READING
    sources.finished_signal.emit(sid(1), [EDITION], {})
    assert _rows(pane)[-1] == "Approved - dana (2026-01-01)" and pane.text == EDITION["content"]
    _take(pane, "dana")
    assert pane.browser.toPlainText() == "תיקון"


def test_a_draft_goes_when_its_reader_signs_out(monkeypatch, reading):
    """The next one at the computer finds the window as it was left, and neither the draft nor its name in the list."""
    english(monkeypatch)
    lab = make_lab(monkeypatch)
    lab.set_anchor(opened(1))
    show(lab.pane, [candidate(2)])
    lab.pane.open_compare(0)
    compare = lab.pane._compare
    panes = (lab._panel.pages, compare.found.pages)
    for pages, reader, corrections in zip(panes, (0, -1), (0, -1)):
        lab.made["PageReader"][reader].text_ready.emit({"text": OWN, "uid": "u", "total_pages": 2, "full_header": "h"})
        lab.made["CorrectionsReader"][corrections].done.emit([_correction(1, "dana", "approved"), _correction(2, "avi", "draft")])
        _take(pages, "Draft")
        assert pages.browser.toPlainText() == "תיקון"
    late = lab.made["CorrectionsReader"][0]
    lab.signed_out()
    for pages in panes:
        assert _rows(pages) == ["MiDRASH-v0.8", "Approved - dana (2026-01-01)"] and pages.browser.toPlainText() == OWN
        assert pages.versions.combo.currentText().strip() == "MiDRASH-v0.8"
    assert lab.pane.find.fill_form.whose == "MiDRASH-v0.8" and late.cancelled
    _take(panes[0], "dana")
    lab.signed_out()                                                # what everyone may read stays on show
    assert panes[0].versions.combo.currentText().strip() == "Approved - dana (2026-01-01)"
    lab.pane.close_compare()
    lab.signed_out()
    lab.close()


def test_no_rule_is_left_under_the_editions_when_the_drafts_go(made, reading):
    pane = _pane()
    sources = _open(pane, made)
    sources.finished_signal.emit(sid(1), [EDITION], {})
    rows = [pane.versions.combo.itemText(i) for i in range(pane.versions.combo.count())]
    made["CorrectionsReader"][-1].done.emit([_correction(2, "avi", "draft")])
    pane.versions.signed_out()
    assert [pane.versions.combo.itemText(i) for i in range(pane.versions.combo.count())] == rows


def test_signing_out_tells_the_lab():
    """The program's own sign-out reaches the window, which is hidden and not made again."""
    from genizah_app import GenizahGUI
    told = []
    host = MagicMock(_logout_pending=True, _logout_generation=1, _lists_sync=None, lists_mgr=None)
    host._join_workbench.signed_out = lambda: told.append(host.corrections_client.logout.called)
    GenizahGUI._finish_logout(host, silent=True)
    assert told == [True]                                           # after the account is forgotten
    host = MagicMock(_logout_pending=True, _join_workbench=None, _lists_sync=None, lists_mgr=None)
    GenizahGUI._finish_logout(host, silent=True)


# -- where words are looked for ---------------------------------------------------------------------------------------

def _finds(words):
    def find(text, _page):
        at = text.find(words)
        return [(at, at + len(words))] if at >= 0 else []
    return find


def test_compare_opens_on_the_version_that_has_the_words_found(made, reading):
    pane = _pane(_finds("אבגד הוזח\nטיכל מנסע"))            # over a line's end: the edition breaks its lines elsewhere
    sources = _open(pane, made)
    assert pane.versions.combo.currentText() == "MiDRASH-Dicta"
    sources.finished_signal.emit(sid(1), [EDITION], {})
    assert pane.versions.combo.currentText() == "MiDRASH-Dicta" and "background-color" in pane.browser.toHtml()
    pane = _pane(_finds("שתאב"))                             # these only the edition has
    sources = _open(pane, made)
    sources.finished_signal.emit(sid(1), [EDITION], {})
    assert pane.text == EDITION["content"]


def test_words_with_points_are_marked_too():
    from desktop.joins_marks import found_spans
    found = SimpleNamespace(highlight_pattern="ויאמר משה", snippet="ראשון *ויאמר משה* אל העם")
    for words in ("וַיֹּאמֶר מֹשֶׁה", "ויא?מר משה"):
        text = f"ראשון\n{words} אל העם"
        assert [text[a:b] for a, b in found_spans(text, found)] == [words]
    assert found_spans("ראשון\nאחר לגמרי", found) == []


# -- in the lab ---------------------------------------------------------------------------------------------------------

def test_the_forms_lines_are_those_of_the_version_chosen_and_say_whose(monkeypatch, reading):
    from PyQt6.QtWidgets import QLabel
    english(monkeypatch)
    program = _program()
    lab = make_lab(monkeypatch, _populate_pgp_combo=program._populate_pgp_combo,
                   _auto_select_pgp_edition=program._auto_select_pgp_edition)
    lab.set_anchor(opened(1))
    lab.made["PageReader"][-1].text_ready.emit({"text": OWN, "uid": UID, "total_pages": 2})
    pages, form = lab._panel.pages, lab._candidate_pane.find.fill_form

    def whose():
        [said] = [label.full_text for label in form.findChildren(QLabel) if "On this fragment" in getattr(label, "full_text", "")]
        return said
    assert form.text == READING and "MiDRASH-Dicta" in whose()
    lab.made["PageSources"][-1].finished_signal.emit(sid(1), [EDITION], {})
    assert form.text == EDITION["content"] and "A. Scholar (2001)." in whose()
    asked = []
    monkeypatch.setattr(lab._texts, "read", lambda *what: asked.append(what))
    _take(pages, "v0.8")
    assert form.text == OWN and "MiDRASH-v0.8" in whose()
    form.other_tick.setChecked(True)
    [(sys_id, page, done, version, _volume)] = asked
    assert (sys_id, page, version["source"]) == (sid(1), 2, "original")
    done("עבר שני", "MiDRASH-v0.8")
    assert form._other_text == "עבר שני"
    lab.close()


def test_the_size_buttons_stay_beside_the_list_in_a_narrow_pane(made):
    """They stood on a second line of their own."""
    pane = _pane()
    _open(pane, made)
    pane.show()
    pane.places.button.show()
    pane.resize(363, 700)
    QApplication.processEvents()
    assert pane.width() == 363

    def top(widget):
        return widget.mapTo(pane.head, widget.rect().center()).y()
    assert top(pane.smaller) == top(pane.larger) and abs(top(pane.smaller) - top(pane.versions.combo)) <= 3
    pane.hide()


def test_both_sides_of_compare_have_the_list(monkeypatch, reading):
    from desktop.joins_compare import CompareDialog
    english(monkeypatch)
    lab = make_lab(monkeypatch)
    lab.set_anchor(opened(1))
    show(lab.pane, [candidate(2)])
    window = CompareDialog(lab, 0)
    window.show()
    for side in (window.anchor, window.found):
        combo = side.pages.versions.combo
        assert combo.isVisibleTo(window) and combo.width() >= combo.minimumSizeHint().width()
    window.close()
    lab.close()


def test_both_clients_take_the_volume_when_asked_for_corrections():
    from desktop.corrections_client import CorrectionsClient
    from desktop.supabase_corrections_client import SupabaseCorrectionsClient
    asked = [list(inspect.signature(client.get_corrections_for_document).parameters)
             for client in (CorrectionsClient, SupabaseCorrectionsClient)]
    assert asked[0] == asked[1]


assert picture      # joins_lab_desktop's stand-ins need the application made above
