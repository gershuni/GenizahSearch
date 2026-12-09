# -*- coding: utf-8 -*-
"""The Advanced search mode (formerly Responsa) in the desktop app's Search tab.

The mode list names it with its sign, & (Hebrew: מתקדם (&)); its row's tooltip (the "?" popup's
line, shared/option_help.py) opens with its old name; and the query box's shortcut tooltip lists & for it, never R, which is
still read (shared/search_mode_signs.py::LEGACY_SIGNS).
"""
from __future__ import annotations

import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtCore import Qt  # noqa: E402

import desktop.catalog_search as cs  # noqa: E402
from shared.genizah_translations import TRANSLATIONS  # noqa: E402
from tests.test_exclusion_surfaces import (  # noqa: E402,F401  (fixtures)
    _personal_state_in_tmp, search_tab, slot_errors, window,
)

pytestmark = pytest.mark.gui


def test_the_mode_list_names_advanced_and_its_tooltip_the_old_name(search_tab):  # noqa: F811
    w, _panel = search_tab
    row = w.MODE_RESPONSA
    assert w.mode_combo.itemText(row) == app_tr("Advanced (&)")
    tooltip = w.mode_combo.itemData(row, Qt.ItemDataRole.ToolTipRole)
    assert tooltip.startswith(app_tr("Formerly Responsa Project") + "."), tooltip


@pytest.mark.parametrize("translate", [lambda s: s, lambda s: TRANSLATIONS.get(s, s)], ids=["en", "he"])
def test_the_shortcut_tooltip_offers_the_new_sign_only(translate):
    tooltip = cs.signs_tooltip(translate, True)
    assert f"{translate('Advanced')}: &" in tooltip.split("\n")
    assert "R" not in tooltip.replace(translate("Regex"), "")
    assert tooltip.endswith("?שלום, & שלום")


def app_tr(text):
    import genizah_app
    return genizah_app.tr(text)
