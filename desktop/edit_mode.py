# -*- coding: utf-8 -*-
"""Editing a page's text in Browse and in the Manuscript Viewer: when edit mode ends, what Exit Edit
gives back, and which page's versions the "Version" chooser holds.

- Edit mode belongs to the text on screen. Whatever is drawn over it (another page, version or
  result, a message) ends edit mode first: ``apply_line_numbered_text`` calls the pane's
  ``before_draw``, which ``begin`` sets and ``end`` clears. Exit Edit, the reader's own ways to another
  page or version, and closing the window ask first when something typed is not saved, and can save it
  as a draft (``leave_browse``, ``leave_viewer``); what is drawn by an answer that arrives late does not.
- Exit Edit repeats the draw that was on screen when Edit was pressed (``give_back``), so an edition
  or a translation comes back as itself. After a draft is saved, the draft is given back (``saved``).
- The chooser holds the shown page's versions only. Browse fetches a page's corrections when a
  manuscript opens, not on a page turn, so what was fetched for a page is kept for its return
  (``page_drawn``). After a save they are fetched again, and the page's editions stay (``refreshed``).
"""
from __future__ import annotations

from PyQt6.QtCore import Qt
from PyQt6.QtGui import QTextDocument
from PyQt6.QtWidgets import QMessageBox
from PyQt6 import sip

from desktop.widgets.icons import describe_version
from desktop.widgets.line_ends import LineEnds
from desktop.widgets.line_number_text_edit import apply_line_numbered_text
from genizah_core import tr
from desktop import readings_view
from shared.new_readings import SOURCE as READING_SOURCE

V08 = {"source": "original"}
#: Not a correction or a reader's version: rebuilt for each page from its sources.
_NOT_OWN = ("original", "header", "pgp_edition", "pgp_translation", "fgp_edition", "fgp_translation",
            READING_SOURCE, None)


# ── Edit mode ────────────────────────────────────────────────────────────────────────────────────

def _reads(draw):
    document = QTextDocument()
    document.setHtml(draw["text"]) if draw["is_html"] else document.setPlainText(draw["text"])
    return document.toPlainText()


def begin(pane, ended, version=None):
    """Edit was pressed on *pane*: keep its draw and the *version* the chooser names; *ended* is
    called before anything else is drawn there."""
    text, draw = pane.toPlainText(), getattr(pane, "last_draw", None)
    if draw is None or _reads(draw) != text:           # a message, not a page's draw
        draw = {"text": text, "source_text": text, "pages": None, "is_html": False}
    pane.edited_draw, pane.edited_version, pane.before_draw = draw, version, ended
    pane.line_ends = LineEnds(pane)


def end(pane):
    pane.before_draw = None
    ends = getattr(pane, "line_ends", None)
    if ends is not None:
        pane.line_ends = None
        ends.stop()


def saved(pane, version):
    """A draft was saved: it is what Exit Edit gives back now, under its own *version*."""
    pane.edited_draw, pane.edited_version = None, version


def give_back(pane):
    """End edit mode's hold on *pane* and draw again what Edit was pressed on, where it was
    scrolled. False when a draft was saved since: its text is the window's to draw."""
    end(pane)
    draw = getattr(pane, "edited_draw", None)
    if draw is None:
        return False
    bar = pane.verticalScrollBar()
    at = bar.value()
    apply_line_numbered_text(pane, draw["text"], source_text=draw["source_text"], pages=draw["pages"],
                             is_html=draw["is_html"])
    bar.setValue(at)
    return True


def ask_to_leave(window):
    """The question before unsaved changes are left: "save", "drop", or None to keep editing."""
    box = QMessageBox(QMessageBox.Icon.Question, tr("Unsaved changes"),
                      tr("The changes to the text are not saved. Save them as a draft?"), parent=window)
    save = box.addButton(tr("Save"), QMessageBox.ButtonRole.AcceptRole)
    drop = box.addButton(tr("Exit without saving"), QMessageBox.ButtonRole.DestructiveRole)
    stay = box.addButton(tr("Keep editing"), QMessageBox.ButtonRole.RejectRole)
    box.setDefaultButton(save)
    box.setEscapeButton(stay)
    box.exec()
    return {save: "save", drop: "drop"}.get(box.clickedButton())


def _may_leave(window, unsaved, save):
    """Nothing typed is *unsaved*, or the reader drops it, or *save* saved it (it says why when it did
    not, and the reader keeps editing)."""
    if not unsaved():
        return True
    answer = ask_to_leave(window)
    if answer == "save":
        save()
        return not unsaved()
    return answer == "drop"


def leave_browse(win):
    """Before Exit Edit, and before Browse shows another page or version: out of edit mode, asking
    first when something is not saved. False: the reader keeps editing, and the lists above the text
    say so again."""
    if not getattr(win, "browse_edit_mode", False):
        return True

    def unsaved():
        return win.browse_edit_mode and win.browse_text.toPlainText() != win.browse_original_edit_text
    if not _may_leave(win, unsaved, lambda: win._browse_save_correction(submit=False)):
        put_back(win.combo_browse_page, win.combo_browse_page.setCurrentIndex, win.browse_edit_lists[0])
        put_back(win.combo_browse_volume, win.combo_browse_volume.setCurrentIndex, win.browse_edit_lists[1])
        put_back(win.btn_b_all, win.btn_b_all.setChecked, win.browse_edit_lists[2])
        choose(win.browse_version_combo, win.browse_text.edited_version)
        return False
    if win.browse_edit_mode:
        win._browse_cancel_edit()
    return True


def browse_lists(win):
    """The page, the volume and View All as they are when Edit is pressed (``leave_browse``)."""
    if not hasattr(win, "combo_browse_page"):
        return None
    return win.combo_browse_page.currentIndex(), win.combo_browse_volume.currentIndex(), win.btn_b_all.isChecked()


def leave_viewer(dlg):
    """``leave_browse`` for the Manuscript Viewer."""
    if not getattr(dlg, "_rd_edit_mode", False):
        return True

    def unsaved():
        return dlg._rd_edit_mode and dlg.text_ms.toPlainText() != dlg._rd_original_edit_text
    if not _may_leave(dlg, unsaved, lambda: dlg._rd_save_correction(submit=False)):
        put_back(dlg.spin_page, dlg.spin_page.setValue, dlg.current_p_num or 1)
        choose(dlg.rd_version_combo, dlg.text_ms.edited_version)
        return False
    if dlg._rd_edit_mode:
        dlg._rd_cancel_edit()
    return True


def leave_windows(win):
    """Before the program quits: ``leave_browse``, and ``leave_viewer`` for the open Viewer."""
    viewer = getattr(win, "_result_dialog", None)
    return leave_browse(win) and (viewer is None or sip.isdeleted(viewer) or leave_viewer(viewer))


def put_back(control, setter, value):
    was = control.blockSignals(True)
    setter(value)
    control.blockSignals(was)


# ── The "Version" chooser ────────────────────────────────────────────────────────────────────────

def only_v08(combo):
    """*combo* with the page's automatic transcriptions alone, until the page's versions arrive."""
    was = combo.blockSignals(True)
    combo.clear()
    readings_view.add_automatic(combo)
    choose(combo)
    combo.setToolTip("")
    combo.setEnabled(combo.count() > 1)
    combo.blockSignals(was)


def choose(combo, version=None, correction_id=None):
    """Name *version* (its item's data), or the correction with *correction_id*, else V0.8: the
    chooser alone, nothing is drawn."""
    rows = [combo.itemData(i) or {} for i in range(combo.count())]
    at = next((i for i, row in enumerate(rows) if row and (
        row == version if correction_id is None else row.get("correction_id") == correction_id)), None)
    if at is None:
        at = next((i for i, row in enumerate(rows) if row.get("source") == "original"), 0)
    put_back(combo, combo.setCurrentIndex, at)


def own_versions(combo):
    """The page's corrections and readers' versions in *combo*: (icon, label, data), a correction's
    status being its icon."""
    return [(combo.itemIcon(i), combo.itemText(i), combo.itemData(i)) for i in range(combo.count())
            if combo.itemData(i) and combo.itemData(i).get("source") not in _NOT_OWN]


def add_own(combo, versions, rule=True):
    """*versions* (``own_versions``) at the end of *combo*, under a *rule* after its editions."""
    if not versions:
        return
    was = combo.blockSignals(True)
    if rule:
        combo.insertSeparator(combo.count())
    for icon, label, data in versions:
        combo.addItem(icon, label, data)
        describe_version(combo, combo.count() - 1)
    combo.blockSignals(was)


def refreshed(combo, fetch):
    """*fetch* fills *combo* again from the corrections server, which knows none of the page's editions
    and translations: they are put back above V0.8, where they stood."""
    model, tip = combo.model(), Qt.ItemDataRole.ToolTipRole
    rows = [(combo.itemText(i), combo.itemData(i), combo.itemData(i, tip), model.item(i).isEnabled())
            for i in range(combo.count())]
    v08 = next((i for i, row in enumerate(rows) if row[1] and row[1].get("source") == "original"), 0)
    fetch()
    if not v08:                                                  # the page has no editions
        return
    own, named = own_versions(combo), combo.currentData()
    was = combo.blockSignals(True)
    combo.clear()
    for i, (text, data, tooltip, enabled) in enumerate(rows[:v08 + 1]):
        combo.addItem(text, data)
        combo.setItemData(i, tooltip, tip)
        model.item(i).setEnabled(enabled)
    combo.blockSignals(was)
    add_own(combo, own)
    choose(combo, named)
    combo.setEnabled(True)


# ── Browse: the page the chooser is for ──────────────────────────────────────────────────────────

def _is_page(held, page):
    """*held* is *page*: (manuscript, page number, the page's own id). The id is None where the
    versions were fetched before the page was drawn."""
    return bool(held and page) and held[:2] == page[:2] and held[2] in (None, page[2])


def page_drawn(win, page, **reading):
    """Browse is about to draw *page* (None: a message that there is none) as V0.8. The chooser is
    emptied for another page and names V0.8. True when *page* is the one being edited: it is on
    screen, with what the reader typed, and neither it nor the chooser is touched. *reading*: the page
    and the search for its second automatic transcription (readings_view.set_page)."""
    held = getattr(win, "_browse_versions_page", None)
    same = _is_page(held, page)
    if same and getattr(win, "browse_edit_mode", False):
        return True
    combo = getattr(win, "browse_version_combo", None)
    if combo is None or getattr(win, "browse_reading_desk_active", False):       # the desk's chooser
        return False
    win._browse_versions_page = page
    readings_view.set_page(combo, **(reading or {"uid": None}))
    if same:
        readings_view.offer(combo)
        choose(combo, V08)
        return False
    kept = win.__dict__.setdefault("_browse_own_versions", {})
    if held:
        kept[held] = own_versions(combo)
    only_v08(combo)
    add_own(combo, kept.get(page), rule=False)
    combo.setEnabled(combo.count() > 1)
    win._browse_versions_cache = {}
    return False


def versions_fetched_for(win, sys_id, page_num):
    """Browse is about to fetch the versions of a page: what was kept for others is let go. The
    page's own text when it is the page drawn, else None."""
    held = getattr(win, "_browse_versions_page", None)
    win._browse_own_versions = {}
    if held and held[:2] == (sys_id, page_num):
        return win.browse_original_page_text
    win._browse_versions_page = (sys_id, page_num, None)
    readings_view.set_page(win.browse_version_combo, None)
    return None


def correction_kept(win, correction_id):
    """Browse, after a save or a submit: the page's corrections are fetched again, its editions and
    its catalogue record stay, and the chooser names the correction whose text is on screen."""
    text = win.browse_text.toPlainText()
    record = win._browse_pgp_sources, win._browse_pgp_doc, win._browse_enriched_html
    refreshed(win.browse_version_combo, win._check_document_community_status)
    win._browse_pgp_sources, win._browse_pgp_doc, win._browse_enriched_html = record
    win._update_browse_pgp_button(win._browse_pgp_doc)
    if win.browse_text.toPlainText() == text:
        choose(win.browse_version_combo, correction_id=correction_id)
