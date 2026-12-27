# -*- coding: utf-8 -*-
"""Desktop Joins Lab: the Library and Domain filters (several values each, shown only or hidden; Domain the
FJMS tree; each counting what the other filters keep), their lists to tick beside the filters' names, the chips
of the filters that are on, the Sort control, and the library, domain and size on each result.

The real results pane under a QApplication, on a stand-in window (joins_lab_desktop.py): no thread starts.
"""
from __future__ import annotations

import sys
from unittest.mock import MagicMock

import pytest

pytest.importorskip("PyQt6.QtWidgets")
from PyQt6.QtCore import Qt  # noqa: E402
from PyQt6.QtWidgets import QApplication, QLabel  # noqa: E402

from joins_lab_desktop import candidate, chips, english, make_pane, show, shown, sid  # noqa: E402

_app = QApplication.instance() or QApplication(sys.argv)
pytestmark = pytest.mark.gui   # imports PyQt6: gui bucket only

# (library, domain, domain_heb) in the search's order
ROWS = [("JTS", "Liturgy", "ליטורגיה"), ("CUL", "Bible", "מקרא"), ("JTS", "Bible", "מקרא"), ("CUL", None, None)]


@pytest.fixture(autouse=True)
def in_english(monkeypatch):
    english(monkeypatch)


@pytest.fixture
def pane(monkeypatch):
    out = make_pane(monkeypatch)
    found = [candidate(n, library=library) for n, (library, _d, _h) in enumerate(ROWS, 1)]
    show(out, found, {c.key: {"domain": domain, "domain_heb": hebrew} if domain else {}
                      for c, (_l, domain, hebrew) in zip(found, ROWS)})
    return out


@pytest.fixture
def nested(monkeypatch):
    """Two Rabbinic Literature fragments (CUL: Aggadic Midrashim, JTS: Midrash) and a Piyyut one (JTS), with
    their places in the domain tree."""
    from shared.joins_lab import primary_domain
    out = make_pane(monkeypatch)
    found = [candidate(n, library=library) for n, library in ((1, "CUL"), (2, "JTS"), (3, "JTS"))]
    show(out, found, {c.key: primary_domain([{"domain": name}])
                      for c, name in zip(found, ("Aggadic Midrashim", "Midrash", "Piyyut"))})
    return out


def _choose(pane, key, *values, mode="show_only"):
    pane.facet_chosen[key] = set(values)
    pane.facet_mode[key] = mode
    pane.apply_filters()


def _rows(pane):
    """The Library and Domain values as their lists would have them."""
    return pane._facet_rows(pane._filter_spec())


def _list(drop):
    """A filter's list as (text, value, check state, depth), each before its branch."""
    from desktop.joins_filters import tree_items
    out = []
    for item in tree_items(drop.checklist):
        depth, above = 0, item.parent()
        while above is not None:
            depth, above = depth + 1, above.parent()
        out.append((item.text(0), item.data(0, Qt.ItemDataRole.UserRole), item.checkState(0).name, depth))
    return out


def _tick(drop, value, state="Checked"):
    from desktop.joins_filters import tree_items
    [item] = [i for i in tree_items(drop.checklist) if i.data(0, Qt.ItemDataRole.UserRole) == value]
    item.setCheckState(0, getattr(Qt.CheckState, state))


def _open(drop):
    drop.menu().aboutToShow.emit()
    return drop


# -- values, counts and filters -------------------------------------------------------------------------

def test_values_carry_counts_and_the_search_order_stays(pane, monkeypatch):
    libraries, domains = _rows(pane)
    assert libraries == [("CUL", "CUL", 2, 0), ("JTS", "JTS", 2, 0)]
    assert domains == [("Bible", "Bible", 2, 0), ("Liturgy", "Liturgy", 1, 0)]
    assert shown(pane) == [1, 2, 3, 4]
    # In Hebrew the names are Hebrew; the value stays English
    english(monkeypatch, "he")
    _libraries, domains = _rows(pane)
    assert [(value, label) for value, label, _n, _d in domains] == [("Bible", "מקרא"), ("Liturgy", "ליטורגיה")]


def test_library_and_domain_filters(pane):
    _choose(pane, "libraries", "JTS")
    assert shown(pane) == [1, 3]
    _choose(pane, "domains", "Bible")
    assert shown(pane) == [3]


def test_several_libraries_or_domains_are_shown_only(pane):
    _choose(pane, "libraries", "CUL", "JTS")
    assert shown(pane) == [1, 2, 3, 4]
    _choose(pane, "libraries")
    _choose(pane, "domains", "Bible", "Liturgy")
    assert shown(pane) == [1, 2, 3]                         # 4 has no domain


def test_hidden_libraries_and_domains_are_left_out(pane):
    _choose(pane, "libraries", "JTS", mode="hide")
    assert shown(pane) == [2, 4]
    _choose(pane, "domains", "Bible", mode="hide")          # both filters at once
    assert shown(pane) == [4]                               # no domain: not hidden
    _choose(pane, "libraries", mode="hide")                 # nothing chosen: all
    assert shown(pane) == [1, 4]


def test_each_filter_counts_what_the_other_filters_keep(pane):
    _choose(pane, "domains", "Bible")
    libraries, domains = _rows(pane)
    assert [(v, n) for v, _l, n, _d in libraries] == [("CUL", 1), ("JTS", 1)]
    assert [(v, n) for v, _l, n, _d in domains] == [("Bible", 2), ("Liturgy", 1)]       # its own
    _choose(pane, "libraries", "JTS", mode="hide")
    assert [(v, n) for v, _l, n, _d in _rows(pane)[1]] == [("Bible", 1), ("Liturgy", 0)]
    pane.wb.triage[sid(2)] = "yes"
    pane.view.marks.choose(1)                               # the other filters count too
    assert [(v, n) for v, _l, n, _d in _rows(pane)[0]] == [("CUL", 1), ("JTS", 0)]


def test_domains_are_the_fjms_tree_and_a_parent_takes_its_branch(nested):
    assert _rows(nested)[1] == [
        ("Rabbinic Literature", "Rabbinic Literature", 2, 0), ("Midrash", "Midrash", 2, 1),
        ("Aggadic Midrashim", "Aggadic Midrashim", 1, 2),
        ("Piyut and its Interpretation", "Piyut and its Interpretation", 1, 0), ("Piyyut", "Piyyut", 1, 1)]
    _choose(nested, "domains", "Rabbinic Literature")
    assert shown(nested) == [1, 2]
    _choose(nested, "domains", "Midrash", mode="hide")
    assert shown(nested) == [3]


def test_a_choice_no_longer_among_the_results_is_dropped(pane):
    _choose(pane, "libraries", "CUL", "JTS", mode="hide")
    _choose(pane, "domains", "Bible", "Liturgy", mode="hide")
    pane.results = pane.results[1:]                         # Liturgy gone
    pane._on_enriched({})
    assert pane.facet_chosen["domains"] == {"Bible"} and pane.facet_mode["domains"] == "hide"
    pane.results = [c for c in pane.results if c.library_code == "CUL"]
    pane._on_enriched({})
    assert pane.facet_chosen["libraries"] == {"CUL"}
    assert shown(pane) == []


# -- the lists beside the names ----------------------------------------------------------------------------

def test_a_list_has_the_values_and_the_domain_tree(nested):
    nested.facet_chosen["domains"] = {"Rabbinic Literature"}
    library, domain = _open(nested.view.library), _open(nested.view.domain)
    assert _list(library) == [("CUL (1)", "CUL", "Unchecked", 0), ("JTS (1)", "JTS", "Unchecked", 0)]
    assert _list(domain) == [                               # a chosen parent comes with its branch
        ("Rabbinic Literature (2)", "Rabbinic Literature", "Checked", 0), ("Midrash (2)", "Midrash", "Checked", 1),
        ("Aggadic Midrashim (1)", "Aggadic Midrashim", "Checked", 2),
        ("Piyut and its Interpretation (1)", "Piyut and its Interpretation", "Unchecked", 0),
        ("Piyyut (1)", "Piyyut", "Unchecked", 1)]
    # Library is a plain list
    assert (library.checklist.rootIsDecorated(), domain.checklist.rootIsDecorated()) == (False, True)


def test_a_tick_filters_at_once_and_the_name_says_how_many(nested):
    library, domain = nested.view.library, _open(nested.view.domain)
    _tick(domain, "Piyut and its Interpretation")
    assert _list(domain)[-1][2] == "Checked"                # the branch came along
    domain.take()                                           # what the timer calls
    assert shown(nested) == [3]
    assert nested.facet_chosen["domains"] == {"Piyut and its Interpretation", "Piyyut"}
    assert domain.text().startswith("Domain (1)")           # a parent stands for its branch
    assert [text for text, *_ in _list(_open(library))] == ["CUL (0)", "JTS (1)"]

    _tick(library, "JTS")
    library.mode.setCurrentIndex(library.mode.findData("hide"))
    library.take()
    assert nested.facet_mode == {"libraries": "hide", "domains": "show_only"} and shown(nested) == []


def test_a_branch_ticked_is_one_change_to_the_results(nested, monkeypatch):
    """A parent ticked changes its branch an item at a time; the results follow once."""
    calls = []
    monkeypatch.setattr(nested, "apply_filters", lambda: calls.append(1))
    domain = _open(nested.view.domain)
    assert calls == []                                      # opening the list changes nothing
    _tick(domain, "Rabbinic Literature")
    for _ in range(20):
        QApplication.processEvents()
    assert calls == [1]


def test_select_all_and_none(nested):
    domain = _open(nested.view.domain)
    domain.all.click()
    assert {state for _t, _v, state, _d in _list(domain)} == {"Checked"}
    domain.none.click()
    assert {state for _t, _v, state, _d in _list(domain)} == {"Unchecked"}
    # Named for their list, for screen readers
    assert (domain.all.accessibleName(), domain.none.accessibleName()) == ("Domain: Select All", "Domain: Select None")


# -- the chips of the filters that are on ----------------------------------------------------------------------

def test_the_chips_name_every_filter_and_each_clears_its_own(nested):
    view = nested.view
    assert view.chips.isHidden() and view.more.text() == "More filters…"
    nested.facet_chosen["domains"] = {"Rabbinic Literature", "Midrash", "Piyyut"}
    nested.facet_mode["domains"] = "hide"
    nested.facet_chosen["libraries"] = {"JTS"}
    view.marks.set_value(1)
    nested.filter_in.setText("T-S")
    nested.apply_filters()
    assert not view.chips.isHidden()
    assert [chip.text() for chip in chips(nested)] == [
        "Text: T-S  ×", "Library: JTS  ×",
        "Domain · Hiding: Piyyut, Rabbinic Literature  ×",      # Midrash: under its parent
        "Your marks: Fits  ×", "Clear all"]
    assert view.more.text() == "More filters… (1)"              # the others say theirs beside their names
    assert view.library.text().startswith("Library (1)")

    chips(nested)[1].click()                                    # the Library chip
    assert nested.facet_chosen["libraries"] == set()
    assert [chip.text().split(":")[0] for chip in chips(nested)] == ["Text", "Domain · Hiding", "Your marks", "Clear all"]

    chips(nested)[-1].click()
    assert nested.facet_chosen == {"libraries": set(), "domains": set()}
    assert nested.facet_mode["domains"] == "show_only" and view.marks.value() == 0 and nested.filter_in.text() == ""
    assert view.chips.isHidden() and shown(nested) == [1, 2, 3]


def test_a_long_choice_is_shortened_on_its_chip_and_whole_in_its_tooltip(pane):
    _choose(pane, "domains", "Bible", "Liturgy", "Law")         # Law is not in the results
    [chip] = chips(pane)                                        # one filter: no "Clear all" beside it
    assert chip.text() == "Domain: Bible, Law +1  ×"
    assert chip.toolTip() == "Domain: Bible, Law, Liturgy"


# -- the order, and what a result says ------------------------------------------------------------------------------

def test_sort_groups_and_keeps_the_search_order_within_a_group(pane):
    order = pane.view.order
    order.setCurrentIndex(order.findData("library"))
    assert shown(pane) == [2, 4, 1, 3]                          # CUL then JTS
    order.setCurrentIndex(order.findData("domain"))
    assert shown(pane)[-1] == 4                                 # no domain: last
    assert shown(pane).index(2) < shown(pane).index(3)          # one domain keeps its order
    order.setCurrentIndex(order.findData("rank"))
    assert shown(pane) == [1, 2, 3, 4]


def test_a_result_shows_its_library_domain_and_size(pane):
    pane._enrich[pane.results[0].key].update(width_cm=13.192, height_cm=18.4)
    pane.render_results()
    said = [getattr(label, "full_text", label.text()) for label in pane.cards[0].findChildren(QLabel)]
    assert any("JTS" in text and "Liturgy" in text and "13.2×18.4" in text for text in said), said
    said = [getattr(label, "full_text", label.text()) for label in pane.cards[3].findChildren(QLabel)]
    assert any("CUL" in text and "·" not in text for text in said), said          # no domain: the library alone


def test_the_worker_reads_the_first_domain_its_place_in_the_tree_and_the_size():
    from desktop.joins_workers import EnrichWorker
    found = [candidate(1), candidate(2)]
    service = MagicMock()
    service.get_measurement_summaries_batch.return_value = {sid(2): {"width_cm": 9.5, "material": "Paper"}}
    service.get_domains_for_sys_ids.return_value = {
        sid(1): [{"domain": "Midrash", "domain_heb": "מדרש"}, {"domain": "Law"}]}
    service.get_domain_hierarchy.return_value = {"Rabbinic Literature": {"parent_domain_heb": "ספרות חז\"ל", "children": []}}
    worker = EnrichWorker(service, found)
    got = []
    worker.enriched.connect(got.append)
    worker.run()                                                # on this thread
    first, second = got[0][found[0].key], got[0][found[1].key]
    assert (first["domain"], first["domain_heb"], first["width_cm"]) == ("Midrash", "מדרש", None)
    assert first["domain_path"] == [["Rabbinic Literature", "Rabbinic Literature", "ספרות חז\"ל"],
                                    ["Midrash", "Midrash", "מדרש"]]
    assert "domain" not in second and (second["width_cm"], second["material"]) == (9.5, "Paper")


def test_the_worker_gives_what_it_could_read_when_the_catalogue_fails():
    from desktop.joins_workers import EnrichWorker
    service = MagicMock()
    service.get_measurement_summaries_batch.side_effect = RuntimeError("broken")
    service.get_domains_for_sys_ids.return_value = {sid(1): [{"domain": "Law"}]}
    service.get_domain_hierarchy.return_value = {}
    worker = EnrichWorker(service, [candidate(1)])
    got = []
    worker.enriched.connect(got.append)
    worker.run()
    assert got[0][candidate(1).key]["domain"] == "Law"
