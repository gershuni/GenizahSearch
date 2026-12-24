# -*- coding: utf-8 -*-
"""The Search tab's Domains filter: "Select None" excludes every domain the results carry.

A result tagged only with a third-level domain ("Talmud Bavli", under "Talmud Bavli: Texts and
Anthologies", under "Rabbinic Literature") had no box in the dialog when no result carried its
second-level domain: neither its own box nor "Select None" could exclude it, so after Select
None such results still showed. "Uncategorized" was counted over the loaded rows only, so the
results below them that have no domain were never offered for exclusion either. And the label
beside the button read "[119 excluded]" in English in a Hebrew window.
"""
import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QDialog  # noqa: E402

import genizah_app  # noqa: E402
import genizah_core  # noqa: E402
from desktop import dialogs_filter  # noqa: E402
from desktop.result_view import ResultRules, passes  # noqa: E402
from genizah_core import tr  # noqa: E402
from tests.test_exclusion_surfaces import (  # noqa: E402,F401  (fixtures)
    _personal_state_in_tmp, search_tab, slot_errors, window,
)

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])

RABBINIC = 'Rabbinic Literature'
BAVLI_TEXTS = 'Talmud Bavli: Texts and Anthologies'
BAVLI = 'Talmud Bavli'
HIERARCHY = {
    RABBINIC: {'parent_domain_heb': 'ספרות חז"ל', 'count': 10, 'children': [
        {'domain': BAVLI_TEXTS, 'domain_heb': 'תלמוד בבלי: נוסח ולקטים', 'count': 10, 'children': [
            {'domain': BAVLI, 'domain_heb': 'תלמוד בבלי', 'count': 9},
        ]},
        {'domain': 'Midrash', 'domain_heb': 'מדרש', 'count': 4},
    ]},
    'Liturgy': {'parent_domain_heb': 'ליטורגיה', 'count': 3, 'children': []},
}


class _Fjms:
    def is_available(self):
        return True

    def get_domain_hierarchy(self):
        return HIERARCHY


@pytest.fixture
def fjms(monkeypatch):
    import shared.fjms_service as fs
    monkeypatch.setattr(fs, 'get_fjms_service', lambda: _Fjms())


def _keys(dlg):
    out, stack = [], [dlg.tree.invisibleRootItem()]
    while stack:
        item = stack.pop()
        for i in range(item.childCount()):
            out.append(item.child(i).data(0, 256))   # Qt.ItemDataRole.UserRole
            stack.append(item.child(i))
    return set(out)


@pytest.mark.parametrize('result_domains', [
    {BAVLI: 7},                                  # the third level alone
    {BAVLI: 7, 'Midrash': 2},                    # beside another child of the same parent
    {BAVLI: 7, BAVLI_TEXTS: 1, 'Liturgy': 3},    # with its own parent: listed before too
    {'A domain newer than the hierarchy': 2},    # a key the hierarchy does not place
])
def test_select_none_excludes_every_domain_of_the_results(fjms, result_domains):
    dlg = dialogs_filter.DomainFilterDialog(None, result_domains=result_domains)
    assert set(result_domains) <= _keys(dlg), "a domain of the results has no box"
    dlg._uncheck_all()
    excluded = dlg.get_excluded_domains()
    assert set(result_domains) <= excluded
    # ... and the Search table's rule then hides every one of those results
    rules = ResultRules(domain_exclusions=excluded, domain_map={str(i): [k] for i, k in
                                                                 enumerate(result_domains)})
    assert not any(passes({}, sid, rules, lambda *_: '') for sid in rules.domain_map)


def test_a_third_level_domain_sits_under_its_parents_with_their_counts(fjms):
    dlg = dialogs_filter.DomainFilterDialog(None, result_domains={BAVLI: 7})
    top = dlg.tree.topLevelItem(0)
    assert top.data(0, 256) == RABBINIC and top.text(1) == '7'
    mid = top.child(0)
    assert mid.data(0, 256) == BAVLI_TEXTS and mid.text(1) == '7'
    assert mid.child(0).data(0, 256) == BAVLI and mid.child(0).text(1) == '7'
    assert dlg.tree.topLevelItemCount() == 1        # Liturgy is not among the results


def test_unchecking_the_parent_excludes_the_third_level_too(fjms):
    from PyQt6.QtCore import Qt
    dlg = dialogs_filter.DomainFilterDialog(None, result_domains={BAVLI: 7})
    dlg.tree.topLevelItem(0).setCheckState(0, Qt.CheckState.Unchecked)
    assert BAVLI in dlg.get_excluded_domains()


def test_a_restored_third_level_exclusion_shows_unchecked(fjms):
    from PyQt6.QtCore import Qt
    dlg = dialogs_filter.DomainFilterDialog(None, result_domains={BAVLI: 7, 'Midrash': 2},
                                            excluded_domains={BAVLI})
    bavli = dlg.tree.topLevelItem(0).child(0).child(0)
    assert bavli.data(0, 256) == BAVLI and bavli.checkState(0) == Qt.CheckState.Unchecked
    assert dlg.get_excluded_domains() == {BAVLI}


def test_uncategorized_counts_the_whole_result_list_not_the_loaded_rows(search_tab, monkeypatch):  # noqa: F811
    w, _panel = search_tab
    w.last_results = [{'display': {'id': f'99000000000000{i}'}} for i in range(5)]
    w._result_domain_map = {'990000000000000': [BAVLI]}
    w._result_domain_counts = {BAVLI: 1}
    w.result_row_by_sys_id = {'990000000000000': 0}          # one row loaded so far
    seen = {}

    class _Dialog:
        def __init__(self, parent, **kw):
            seen.update(kw)

        def exec(self):
            return QDialog.DialogCode.Rejected

    monkeypatch.setattr(genizah_app, 'DomainFilterDialog', _Dialog)
    w._open_domain_filter_dialog()
    assert seen['uncategorized_count'] == 4


@pytest.mark.parametrize('lang', ['he', 'en'])
def test_the_button_says_how_many_are_hidden_in_the_window_language(search_tab, monkeypatch, lang):  # noqa: F811
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', lang)
    w, _panel = search_tab
    w.last_results = [{}]                   # a list to filter: the button shows over results only
    w._domain_exclusions = {BAVLI, 'Midrash', 'Liturgy'}
    w._update_domain_filter_label()
    assert w.btn_domain_filter.text() == tr("Domains ({} hidden)").format(3)
    if lang == 'he':
        assert 'hidden' not in w.btn_domain_filter.text()
