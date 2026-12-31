"""Every widget shows its whole text at every text size, and lies inside what holds it (design review D5).

Settings > Text size reaches the whole program, and a fixed width or height does not grow with it
by itself: at the largest level and the largest system font a Windows user can set, the Search tab's
XLSX and DOCX (50 and 60 px) cut their labels, and so did Browse's arrows and Go, the image
toolbar's symbols, My Lists' and Community's small buttons and the Manuscript Viewer's Go to Ktiv;
Search's position list (capped at 120 px) showed only the common beginning of two of its rows,
Settings' Text size and Menu lists (fixed at 140 px) cut their own rows, My Lists' collapsed
preview (32 px) cut the button that opens it again, and Stop no longer fitted beside Pause in
Search's fixed slot. Pinned here for every tab that can be built on a bare window, the Manuscript
Viewer, every tab of Settings and Help's window, in each state that shows other widgets (a search
running, each search mode, Lab Mode, Parallels Search's letter-level options, the preview
collapsed, Browse editing, View All, its lists and its Info, the Viewer compact and editing, its
Exit Edit with its icon, a finished Advanced search with its counts, manuscripts excluded from a
file with a long name, My Lists with the shelf tree installed and with one long tag, a record with
volumes): in English and in Hebrew, at that size,

* every visible button with a label, whatever its size (a crowded row squeezes one with a small
  least width under its label), and every label, spin box and line edit whose width or height is
  fixed or capped, has room for its whole text (a push button with a menu, for its arrow too);
* every visible list (combo box) that cannot be typed in is as wide as its longest row;
* every drawn icon (desktop/widgets/icons.py) is sized to its button's text now, also where the
  button was made at the first level: what measures a label counts the icon at its size;
* every visible widget lies inside the widget that holds it (a scroll area's content may run
  past its viewport: it is reached by scrolling; an overflow row puts what does not fit outside
  itself, in its menu);
* Search's first row, Advanced's row and the Variants row, Parallels Search's method and paragraph
  rows and My Lists' bars wrap, and My Lists' preview and Search's exclusion summary wrap or shorten
  what they show (a library's whole name; a list's name in the heading; a file's name): from the
  main window's least width (800 px) up, each place is as wide as asked and every control lies
  inside it, and Search's query box keeps its least width (in Windows' own font, where it is
  installed); at the usual size each row is still one line; with the side menu shown, PGP Tags and
  Variants fit the room it leaves; Browse's line under its toolbar wraps a long title, and
  its place on the shelf a long path;
* the Search and Browse toolbars' small print and fixed widths are offsets from the program's
  size and grow with it at every level (they kept 10 to 16 px and their widths in pixels);
* in a short window (the main window's least, 800 x 520, and 800 x 600) Search's top, Parallels
  Search's pane above its results and My Lists' preview and action bar scroll in their place: the
  place is as tall as asked and every control can be reached.

What must stay narrow shortens its text with an ellipsis instead (desktop/widgets: ElidingButton,
FittedLabel) or wraps; ``theme.follow_text_size`` grows a fixed size with the text and never gives
less than the label needs (``theme.label_room``). About is a tab of Settings and is built there.

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
import os
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtCore import QEvent, QPoint, QRect, QSize, Qt  # noqa: E402
from PyQt6.QtWidgets import (  # noqa: E402
    QAbstractButton, QAbstractScrollArea, QAbstractSpinBox, QApplication, QComboBox, QLabel, QLineEdit,
    QMainWindow, QPushButton, QScrollArea, QStyle, QStyleOptionButton, QStyleOptionComboBox, QStyleOptionFrame,
    QWidget, QWidgetItem,
)

from desktop import theme  # noqa: E402
from desktop.widgets.flow_layout import ScrollPane  # noqa: E402
from desktop.catalog_search import MODE_VALUES  # noqa: E402

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
#: Windows' Settings > Accessibility > Text size at its greatest, 225 %: the system's 9 pt font is
#: 20.25 pt, and the program takes the system's size as its own (GenizahGUI._base_point_size).
_LARGEST_SYSTEM_PT = 9.0 * 2.25
_UNCAPPED = 16777215          # QWIDGETSIZE_MAX


@pytest.fixture(autouse=True)
def _largest(monkeypatch):
    import genizah_app
    # The window's own event filter reads widgets of tabs this test builds one at a time.
    monkeypatch.setattr(genizah_app.GenizahGUI, "eventFilter", lambda self, watched, event: False)
    theme.set_text_level(_APP, len(theme.TEXT_STEPS) - 1, _LARGEST_SYSTEM_PT)
    yield
    theme.set_text_level(_APP, 0, 9.0)


def _turns():
    # Ten: a list shown in Browse's row over the text changes the row's least width, then the
    # splitter's, which sizes the row again; after other cases five turns did not always reach it.
    for _ in range(10):
        QApplication.sendPostedEvents(None, QEvent.Type.DeferredDelete.value)
        QApplication.processEvents()


def _bare():
    import genizah_app
    w = genizah_app.GenizahGUI.__new__(genizah_app.GenizahGUI)
    QMainWindow.__init__(w)
    w.open_help_center = lambda anchor=None: None
    return w


def _catalog(_mp):
    w = _bare()
    return w, w.create_catalog_browse_tab()


def _browse_start(_mp):
    """Browse with nothing open: how to start (desktop/browse_idle.py)."""
    w = _bare()
    w._local_filter_state_parallels = "all"
    w.lists_mgr = MagicMock(get_item=lambda i: {"sys_id": f"99000000000000000{i}"})
    w._go_to_recent_items = lambda limit: [(f"T-S AS 190.28{i} \u2014 Letters", i) for i in range(1, 7)]
    return w, w.create_browse_tab()


def _browse(_mp):
    from desktop import browse_bars
    w = _bare()
    w._local_filter_state_parallels = "all"
    panel = w.create_browse_tab()
    browse_bars.show_record(w, "", "")                # a manuscript's bars and panes
    return w, panel


def _composition(_mp):
    import genizah_app
    w = _bare()
    w.comp_main, w.comp_filtered_main, w.comp_known = [], [], []
    w.comp_appendix, w.comp_filtered_appendix = {}, {}
    w.is_comp_running = False
    w._pause_comp, w._pause_search = genizah_app._PauseCtx(), genizah_app._PauseCtx()
    for i, name in enumerate(("library", "shelfmark", "title", "sysid", "context", "ms_context",
                              "printed", "src", "witnesses"), 1):
        setattr(w, "comp_col_" + name, i)
    w.comp_filters, w._comp_view_groups = {}, []
    w._local_filter_state_composition = "all"
    return w, w.create_composition_tab()


class _InertWorker:
    """Stands in for the tag loader thread: connectable, never runs."""

    def __init__(self, *a, **k):
        self.finished = MagicMock()

    def start(self):
        pass


def _search(mp):
    import genizah_app
    mp.setattr(genizah_app, "PGPTagsWorker", _InertWorker)
    w = _bare()
    w._pause_search = genizah_app._PauseCtx()
    for i, name in enumerate(("CHECKBOX", "ACTIONS", "SYS_ID", "LIBRARY", "SHELF", "IMG", "TITLE",
                              "SNIPPET", "SRC", "PGP", "DOMAIN", "PRINTED", "TRANSCRIPTION")):
        setattr(w, "COL_" + name, i)
    for name, value in dict(
            last_results=[], results_loaded=0, shelfmark_items_by_sid={}, title_items_by_sid={},
            result_row_by_sys_id={}, _res_map_by_sid={}, refinement_chain=[], refinement_restrict_sys_ids=None,
            _refine_mode=False, _all_terms_filter=False, _restoring_session=False, is_searching=False,
            _responsa_expanded_count=0, _search_was_cancelled=False, last_search_query="",
            search_thread=None, searcher=None, meta_loader=None, pre_search_filters={},
            pre_search_restrict_sys_ids=None, list_filter_state={"active": False, "mode": "in", "lists": "all"},
            _domain_exclusions=set(), _has_result_domains=False, _result_domain_map={}, _result_domain_counts={},
            _domain_name_map={}, _post_criteria={}, _post_criteria_ids=None, _local_filter_state_search="all",
            _local_filter_inactive_chip_visible=False, _local_file_optouts=set(), results_filters={},
            _printed_filter_state="all", _printed_sys_ids=set(), _manual_transcription_sys_ids=set(),
            _pgp_pages_by_sys_id={}, _measurement_fetch_complete=True, _matched_in_state_search="all",
            word_excluded_sys_ids=set(), excluded_sys_ids=set(), excluded_shelfmarks=set(),
            excluded_raw_entries=[], exclusion_sources=[], meta_mgr=MagicMock(), _zero_result_refine=False,
            _save_session=lambda: None, _schedule_session_save=lambda: None).items():
        setattr(w, name, value)
    return w, w.create_search_tab()


def _lists(_mp):
    w = _bare()
    return w, w.create_lists_tab()


def _community(_mp):
    w = _bare()
    return w, w.create_community_tab()


def _viewer(mp):
    from desktop import result_dialog
    mp.setattr(result_dialog.ResultDialog, "load_result_by_index", lambda self, i: None)
    dlg = result_dialog.ResultDialog(MagicMock(), [{}], 0, MagicMock(), MagicMock())
    return dlg, dlg


class _SettingsMain(QMainWindow):
    """The main window's side of Settings: what its buttons and lists call."""

    def __getattr__(self, name):
        if name.startswith('__'):
            raise AttributeError(name)
        return lambda *a, **k: None


def _settings(mp):
    import genizah_core
    from desktop import image_cache_settings, settings_dialogs
    for module in (settings_dialogs, image_cache_settings):
        mp.setattr(module, 'CURRENT_LANG', genizah_core.CURRENT_LANG)
    mp.setattr(settings_dialogs, 'load_app_config', lambda: {})
    mp.setattr(settings_dialogs, 'save_app_config', lambda data: None)
    main = _SettingsMain()
    dlg = settings_dialogs.SettingsDialog(main)
    return main, dlg


def _help(mp):
    """Help's window with the program's Help file, as F1 opens it (its Contents shows only then)."""
    import genizah_core
    from desktop import help_window
    mp.setattr(help_window, 'load_app_config', lambda: {})
    dlg = help_window.HelpDialog(None, "Help", source_path=genizah_core.Config.HELP_FILE,
                                 lang=genizah_core.CURRENT_LANG)
    return dlg, dlg


_BUILDERS = {"catalog": _catalog, "browse": _browse, "browse start": _browse_start, "composition": _composition, "search": _search,
             "lists": _lists, "community": _community, "viewer": _viewer, "settings": _settings,
             "help": _help}


def _running(owner, _panel):
    """A search running, as ``toggle_search`` shows it, without starting one: Stop in Search's
    place (its label and role, as both places that start a search set them), Pause beside it
    (``_apply_pause_state``, the one owner of Pause's faces), the progress bar shown."""
    from genizah_core import tr
    owner.btn_search.setText(tr("Stop"))
    theme.set_role(owner.btn_search, theme.DANGER_ROLE)
    owner._apply_pause_state(owner._pause_search, 'pause')
    owner.search_progress.setVisible(True)


def _mode(index):
    """The Search tab in another search mode, chosen as a person chooses it: each shows its own
    controls (the Variants and Advanced rows, PGP Tags' list)."""
    return lambda owner, _panel: owner.mode_combo.setCurrentIndex(index)


def _editing(owner, _panel):
    """Browse editing a page, entered by its own Edit (signed in, a manuscript shown)."""
    owner.corrections_client = MagicMock(is_logged_in=lambda: True)
    owner.current_browse_sid, owner.browse_edit_mode = "990000000000000001", False
    owner._browse_toggle_edit_mode()


def _view_all(owner, _panel):
    """Browse's View All, without loading a manuscript's pages."""
    owner._is_browsing_local = lambda: False
    owner.browse_load_all = lambda: None
    owner.btn_b_all.setChecked(True)
    owner.toggle_browse_view_all(True)


def _info(pane_of):
    """The Info pane with a long bibliography: every page's button, the filter and Copy."""
    def show(owner, _panel):
        from shared.manuscript_bibliography import Publication
        from shared.manuscript_info import Info, Measured, Record, Source, Text
        pane = pane_of(owner)
        pane._ask = lambda: None                    # nothing is read
        pane.show_manuscript("990000000000205171")
        pane._take(pane._asked, Info("990000000000205171", sources=[Source("x", "Danzig Catalog", [Record(Text("Tosefta"))] * 136)],
                                     publications=[Publication(title_en=f"Book {n}") for n in range(120)], measured=[Measured("C1", "recto")]), None)
        pane.show_tab("bibliography")
        pane.setVisible(True)
    return show


def _browse_lists(owner, _panel):
    owner.lists_mgr, owner.browse_refresh_lists_panel = MagicMock(), lambda: None
    owner.browse_set_lists_panel_visible(True)


def _letter_level(owner, _panel):
    """Parallels Search's letter-level method: its three option lists."""
    owner.comp_method_combo.blockSignals(True)
    owner.comp_method_combo.setCurrentIndex(owner.comp_method_combo.findData("passage"))
    owner.comp_method_combo.blockSignals(False)
    owner._apply_passage_mode_ui(True)


def _settings_tab(index):
    return lambda _owner, panel: panel._tabs.setCurrentIndex(index)


def _item_shown(owner, _panel, tags=("piyyut", "to check")):
    """My Lists showing an item, picked as a person picks one (``lists_show_item_details``): a long
    list's name as the heading, the JTS library's whole name (the longest of the libraries' names), a
    system ID, two lists and *tags*; then the preview closed and opened again, which holds its width
    from what it holds."""
    owner.lists_mgr, owner.searcher = MagicMock(), None
    owner.lists_mgr.data = {"lists": {"default": {"id": "default", "name": "General", "is_default": True},
                                      "l2": {"id": "l2", "name": "Liturgical poetry to check against the printed editions"}}}
    owner.lists_mgr.get_all_lists.return_value = list(owner.lists_mgr.data["lists"].values())
    owner.lists_mgr.get_projects.return_value = owner.lists_mgr.get_items_sorted.return_value = []
    owner.lists_mgr.get_item.return_value = {
        "sys_id": "990001234560205171", "img": "3", "lists": ["default", "l2"], "tags": list(tags),
        "note": "", "source": "Search", "added": 1766300000}
    owner.meta_mgr = MagicMock(get_meta_for_id=lambda sid: ("ENA 2711.3-4", "A title"),
                               get_library_for_id=lambda sid: "JTS")
    owner.lists_current_list_id = "l2"
    owner.lists_refresh_items()
    owner.lists_show_item_details("item")
    owner.lists_toggle_preview()
    owner.lists_toggle_preview()


def _shelf_open(owner, panel):
    """My Lists showing an item where the shelf tree is installed: "Add from the shelf" in the action
    bar, as ``ShelfPickButton.refresh`` shows it once the tree is opened and checked."""
    _item_shown(owner, panel)
    owner.btn_lists_shelf.setVisible(True)


def _long_tag(owner, panel):
    """My Lists showing an item with one long tag: a tag is what a person typed, of any length."""
    _item_shown(owner, panel, tags=("Manuscripts to check against the first printed edition",))


def _advanced_done(owner, _panel):
    """An Advanced search finished: the status line with the counts its composer adds
    (``_search_status_summary``: the shelfmarks the results are in, the expanded terms), its
    results' actions enabled."""
    from desktop import search_results_line
    from genizah_core import tr
    from shared.results_count import in_shelfmarks_text
    owner.mode_combo.setCurrentIndex(owner.MODE_RESPONSA)
    owner.status_label.setText(tr("Showing {} of {} results").format(133, 133) + ", "
                               + in_shelfmarks_text(113, tr) + " "
                               + tr("(searching {} expanded terms)").format(42))
    owner.last_results = [{}]
    for button in owner.export_buttons + [owner.btn_add_to_list]:
        button.setEnabled(True)
    search_results_line.refresh(owner)


def _record(owner, sid, library, shelf, title, volumes=(), part=None):
    """Browse showing the third of a record's 253 pages, each with its folio, drawn as Browse draws a
    page (``browse_render_page``: the line under its toolbar, the page list, the folio, the count of
    pages, the volume list) from a catalogue that gives the record's *library*, *shelf* and *title*,
    an Oxford *part*'s title, and its *volumes* (rows of ``get_volumes_for_sys_id``)."""
    import genizah_core
    from desktop import browse_hit
    owner.current_browse_sid, owner.current_browse_part_id, owner.current_browse_volume_ie = sid, None, None
    owner._browse_printed_cache, owner.lists_mgr = {sid: False}, None
    owner.fetch_browse_thumbnail = lambda _sid: None          # the catalogue's image of the record
    browse_hit.init_state(owner)
    browse_hit.drop_search(owner)
    owner.meta_mgr = MagicMock(
        nli_cache={sid: {}}, parse_header_smart=lambda _header: (sid, 3),
        parse_full_id_components=lambda _header: {"sys_id": sid, "fl_id": "1405613"},
        get_meta_for_id=lambda _sid: (shelf, title), get_library_for_id=lambda _sid: library,
        get_part_for_folio=lambda _sid: part and f"{shelf}/43",
        get_part_metadata=lambda _part: {"folio_range": ["79", "82"], "title": part})
    owner._browse_folio_images = [{"folio_label": f"{n}r"} for n in range(1, 254)]
    with patch.object(genizah_core, "get_volumes_for_sys_id", lambda _sid: list(volumes)):
        owner.browse_render_page({"sys_id": sid, "p_num": 3, "current_idx": 3, "total_pages": 253,
                                  "text": "line one\nline two", "full_header": "", "uid": f"{sid}_3"})


def _volumes(owner, _panel):
    """A record with volumes, as Browse draws its page: RNL Ms. EVR II B 39 (990000571680205171) has
    two, of 253 transcription pages each; the folio shows beside the page list, and the count of
    pages after it."""
    owner.searcher = MagicMock(volume_page_counts=lambda _sid: {"IE1": 253, "IE2": 253})
    _record(owner, "990000571680205171", "RNL", "Ms. EVR II B 39", "", volumes=[
        {"suffix": str(n), "transcription_pages": 253, "page_count": 253, "ie_id": f"IE{n}"} for n in (1, 2)])


def _long_exclusion(owner, _panel):
    """Manuscripts excluded from a file with a long name, the summary written as the search writes it
    (``_update_exclusion_display``)."""
    from shared.exclusion_service import ExclusionSource
    owner.exclusion_sources = [ExclusionSource(
        label="Manuscripts to check against the first printed edition.txt", source_type="file",
        source_id="file:1", sys_ids={f"99000{n:04d}0205171" for n in range(113)})]
    owner._update_exclusion_display("search")


#: The longest catalogue title Browse shows whole (desktop/title_helpers.py cuts it above 100
#: letters): JTS Ms. ENA NS 50.8 (990053020330205171), 100 letters.
_LONG_TITLE = ("\u05EA\u05E2\u05D5\u05D3\u05D5\u05EA \u05D0\u05D9\u05E9\u05D9\u05D5\u05EA "
               "\u05D5\u05E9\u05D8\u05E8\u05D5\u05EA. ; \u05E9\u05D8\u05E8 \u05D4\u05D5\u05E6\u05D0\u05D4 "
               "\u05DE\u05DF \u05E9\u05DC\u05D9\u05E9\u05D9 \u05E8\u05D0\u05E9\u05D5\u05DF "
               "\u05DC\u05D7\u05D5\u05D3\u05E9 \u05D7\u05E9\u05D5\u05DF \u05D4\u05EA\u05E7\u05E1\u05D1 "
               "\u05DC\u05D9\u05E6\u05D9\u05E8\u05D4 = 1802 \u05DE\u05DE\u05E6\u05E8\u05D9\u05DD "
               "\u05D4\u05D2\u05D4\u05D5\u05EA \u05D1\u05E9\u05D5\u05DC\u05D9\u05D9\u05DD")


#: The states of each panel that show other widgets than it shows at rest: whatever a button, a
#: list or a mode shows or hides in it.
_STATES = {
    "search": {"running": _running, "lab": lambda owner, _panel: owner.on_lab_mode_toggled_search(True),
               "advanced, finished": _advanced_done, "a long exclusion": _long_exclusion,
               **{f"mode {MODE_VALUES[i]}": _mode(i) for i in range(1, 8)}},
    "composition": {"letter-level": _letter_level,
                    "lab": lambda owner, _panel: owner.on_lab_mode_toggled_comp(True)},
    "lists": {"preview collapsed": lambda owner, _panel: owner.lists_toggle_preview(), "an item shown": _item_shown,
              "shelf tree open": _shelf_open, "a long tag": _long_tag},
    "browse": {"editing": _editing, "view all": _view_all, "lists panel": _browse_lists,
               "info": _info(lambda owner: owner.browse_info.pane), "volumes": _volumes},
    "viewer": {"compact": lambda owner, _panel: owner._toggle_compact_mode(True),
               "info": _info(lambda owner: owner.info_pane),
               "editing": lambda owner, _panel: owner._rd_toggle_edit_mode()},   # Exit Edit, its icon
    "settings": {f"tab {i}": _settings_tab(i) for i in range(1, 6)},
}
_CASES = [(tab, None) for tab in sorted(_BUILDERS)] + [
    (tab, state) for tab in sorted(_STATES) for state in _STATES[tab]]


def _exempt(widget) -> bool:
    """What shortens or wraps its own text, or draws no text: not measured here."""
    from desktop.browse_toolbar import VolumeList
    from desktop.option_help import HelpButton
    from desktop.widgets import ElidingButton, FittedLabel
    if isinstance(widget, (ElidingButton, FittedLabel, VolumeList)):
        return True
    # A parameter's "?" paints its own circled mark at a fixed pixel size: "?" is its name for a
    # screen reader, not text it draws (desktop/option_help.py).
    if isinstance(widget, HelpButton):
        return True
    if isinstance(widget, QLabel) and widget.maximumWidth() == 0:           # put away for the line's buttons (bar_lines.Room)
        return True
    if isinstance(widget, QLabel):
        pixmap = widget.pixmap()
        return widget.wordWrap() or not widget.text() or (pixmap is not None and not pixmap.isNull())
    return False


def _shown_size(widget) -> QSize:
    """The widget's size; for one an overflow row has put out of its way, the size it is laid out
    at when it comes back (its size hint within its least and greatest sizes): parked, it keeps
    the size it had when it was put away, also in an earlier font."""
    if widget.property("_overflow_hidden"):
        return QWidgetItem(widget).sizeHint()
    return widget.size()


def _need_and_room(widget):
    """(what its text needs, the room it has), width and height: a push button's label (and its
    menu's arrow) against its style's contents rectangle (the least width Fusion gives any button
    with a label is not the label's need), a line edit's text against its width, anything else's
    size hint against its size."""
    shown = _shown_size(widget)
    if isinstance(widget, QPushButton):
        opt = QStyleOptionButton()
        widget.initStyleOption(opt)
        opt.rect = QRect(QPoint(0, 0), shown)
        room = widget.style().subElementRect(QStyle.SubElement.SE_PushButtonContents, opt, widget)
        text = widget.text()
        size = widget.fontMetrics().size(Qt.TextFlag.TextShowMnemonic, text) if text else None
        w, h = (size.width(), size.height()) if size else (0, 0)
        if not widget.icon().isNull():
            w += widget.iconSize().width() + (4 if text else 0)
            h = max(h, widget.iconSize().height())
        if widget.menu() is not None:
            w += widget.style().pixelMetric(QStyle.PixelMetric.PM_MenuButtonIndicator, opt, widget)
        return (w, h), (room.width(), room.height())
    if isinstance(widget, QLineEdit):
        opt = QStyleOptionFrame()
        widget.initStyleOption(opt)
        fm, tm, cm = widget.fontMetrics(), widget.textMargins(), widget.contentsMargins()
        inner = fm.horizontalAdvance(widget.text()) + 4 + tm.left() + tm.right() + cm.left() + cm.right()
        need = widget.style().sizeFromContents(QStyle.ContentsType.CT_LineEdit, opt,
                                               QSize(inner, fm.height()), widget)
        return (need.width(), 0), (shown.width(), shown.height())
    hint = widget.sizeHint()
    return (hint.width(), hint.height()), (shown.width(), shown.height())


def _combo_need(combo) -> int:
    """The width a list needs to show its longest row whole, as ``QComboBox`` reckons its size hint
    from its rows (whatever its size policy)."""
    fm = combo.fontMetrics()
    widest = 0
    for i in range(combo.count()):
        extra = combo.iconSize().width() + 4 if not combo.itemIcon(i).isNull() else 0
        widest = max(widest, fm.boundingRect(combo.itemText(i)).width() + extra)
    opt = QStyleOptionComboBox()
    combo.initStyleOption(opt)
    return combo.style().sizeFromContents(QStyle.ContentsType.CT_ComboBox, opt,
                                          QSize(widest, max(fm.height(), 14) + 2), combo).width()


def _fixed_or_capped(widget) -> bool:
    return widget.maximumWidth() < _UNCAPPED or widget.maximumHeight() < _UNCAPPED


def _cut(root):
    """Every visible widget in *root* that cuts its text, and how many were measured: every button
    with a label, labels, spin boxes and line edits (with text) of a fixed or capped size, and
    every list that cannot be typed in."""
    cut, measured = [], 0
    for widget in root.findChildren(QWidget):
        if not widget.isVisibleTo(root) or _exempt(widget):
            continue
        if isinstance(widget, QComboBox):
            if widget.isEditable() or not widget.count():
                continue
            measured += 1
            need, has = _combo_need(widget), _shown_size(widget).width()
            if need > has:
                cut.append(f"QComboBox {widget.currentText()!r}: needs {need} wide, has {has}")
            continue
        if isinstance(widget, QLineEdit) and (not widget.text() or isinstance(widget.parentWidget(), QAbstractSpinBox)):
            continue
        if not isinstance(widget, (QAbstractButton, QLabel, QAbstractSpinBox, QLineEdit)):
            continue
        if not _fixed_or_capped(widget) and not (isinstance(widget, QAbstractButton) and widget.text()):
            continue
        measured += 1
        (nw, nh), (rw, rh) = _need_and_room(widget)
        if nw > rw or nh > rh:
            text = widget.text() if hasattr(widget, "text") else ""
            cut.append(f"{type(widget).__name__} {text!r}: needs {nw}x{nh}, has {rw}x{rh}")
    return cut, measured


def _stale_icons(root):
    """Every visible button in *root* whose drawn icon is sized for another text size: an icon is
    its text's height (``icons.set_icon``; a side given grows as a fixed size does)."""
    from desktop.widgets import icons
    stale = []
    for button in root.findChildren(QAbstractButton):
        if not button.isVisibleTo(root) or button.property("_icons_labelled") is None:
            continue
        given = button.property("_icons_side") or 0
        offset = button.property(theme.TEXT_OFFSET_PROPERTY) or 0.0
        side = round(given * theme.text_grown(offset)) if given else icons.icon_side(button)
        if button.iconSize().height() != side:
            stale.append(f"{type(button).__name__} {button.text() or button.toolTip()!r}: "
                         f"icon {button.iconSize().height()}, its text's {side}")
    return stale


def _viewport(widget) -> bool:
    holder = widget.parentWidget()
    return isinstance(holder, QAbstractScrollArea) and holder.viewport() is widget


def _outside(root):
    """Every visible widget in *root* that runs past the widget holding it (by more than a pixel),
    but for a scroll area's content in its viewport and what an overflow row put out of its way
    (``desktop/widgets/overflow_row.py``: parked outside it, offered in its menu)."""
    out = []
    for widget in root.findChildren(QWidget):
        if widget.isWindow() or not widget.isVisibleTo(root) or widget.property("_overflow_hidden"):
            continue
        holder = widget.parentWidget()
        if holder is None or _viewport(holder):
            continue
        g = widget.geometry()
        if g.left() < -1 or g.top() < -1 or g.right() > holder.width() or g.bottom() > holder.height():
            text = widget.text() if hasattr(widget, "text") and callable(widget.text) else ""
            out.append(f"{type(widget).__name__} {widget.objectName() or text!r} at {g.x()},{g.y()} "
                       f"{g.width()}x{g.height()} in {type(holder).__name__} {holder.width()}x{holder.height()}")
    return out


#: Tabs with buttons or labels of a fixed or capped size, at the time of writing: at least these
#: many are measured, so a builder that stops showing them fails here rather than passes empty.
_AT_LEAST = {"browse": 10, "browse start": 3, "search": 4, "lists": 4, "community": 5, "viewer": 3, "settings": 4}


@pytest.mark.parametrize("lang", ["en", "he"])
@pytest.mark.parametrize("built", ["at the size", "then grown"])
@pytest.mark.parametrize("tab,state", _CASES, ids=lambda v: str(v))
def test_every_widget_shows_its_whole_text_and_lies_inside_its_holder_at_the_largest_size(
        monkeypatch, tab, state, lang, built):
    """Built at the largest size (the size kept from the last session, at start), and built at the
    first level, then grown to the largest (Settings > Text size): what measures itself once, when
    it is made, fails the second."""
    import genizah_app
    import genizah_core
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", lang)
    monkeypatch.setattr(genizah_app, "CURRENT_LANG", lang)
    if built == "then grown":
        theme.set_text_level(_APP, 0, 9.0)
    owner, panel = _BUILDERS[tab](monkeypatch)
    if lang == "he":
        panel.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    panel.resize(1400, 900)
    panel.show()
    _turns()
    if built == "then grown":
        theme.set_text_level(_APP, len(theme.TEXT_STEPS) - 1, _LARGEST_SYSTEM_PT)
        _turns()
    try:
        if state is not None:
            _STATES[tab][state](owner, panel)
            _turns()
        cut, measured = _cut(panel)
        assert not cut, (tab, state, lang, cut)
        assert not _stale_icons(panel), (tab, state, lang, _stale_icons(panel))
        if state is None:
            assert measured >= _AT_LEAST.get(tab, 0), (tab, lang, measured)
        out = _outside(panel)
        assert not out, (tab, state, lang, out)
    finally:
        panel.close()
        if owner is not panel:
            owner.close()
        _turns()


#: The Search and Browse toolbars' widgets whose size differs from the program's: each one's offset
#: from it, in points, and the fixed width (``width``) or greatest width (``greatest``) it had at the
#: first level of the 9 pt base, in pixels. They kept 10 to 16 px and those widths at every level.
_TOOLBARS = {
    "search": {"refine_badge": (-0.75, None, None),
               "variant_slider_label": (-0.75, 28, None), "variant_count_label": (0, None, None),
               "search_within_btn": (0, None, None), "local_filter_inactive_lbl_search": (-0.75, None, None),
               "results_placeholder": (3, None, None),
               "_zero_result_back_btn": (0, None, None), "gap_input": (0, 34, None),
               "exclude_input": (None, None, 100)},
    "browse": {"browse_go_box": (0, 160, None), "browse_find_input": (0, 120, None),
               "browse_name_lbl": (4, None, None), "browse_info_lbl": (0, None, None),
               "browse_shelf_place": (0, None, None), "local_filter_inactive_lbl_parallels": (-0.75, None, None),
               "lbl_browse_folio": (0, None, None), "lbl_browse_page_count": (-0.75, None, None),
               "combo_browse_page": (0, None, None), "combo_browse_volume": (0, None, None),
               "browse_rd_shelf_input": (0, 160, None), "browse_rd_count_label": (0, None, None)},
}


@pytest.mark.parametrize("tab", sorted(_TOOLBARS))
def test_the_search_and_browse_toolbars_follow_the_text_size(monkeypatch, tab):
    """Built at the first level of the 9 pt base, then at each level up to the largest system font:
    each widget's text is its offset from the program's size, and each fixed or greatest width grows
    with the text from the width it was drawn for (a list's never under its longest row). Browse's
    record line writes its note under the record's name at the quiet size of the level it is drawn
    at (``browse_toolbar.note_span``)."""
    from desktop import browse_toolbar
    theme.set_text_level(_APP, 0, 9.0)
    owner, panel = _BUILDERS[tab](monkeypatch)
    if tab == "browse":
        owner.browse_find_input.setText("a")        # the find box, not its icon
    panel.resize(1400, 900)            # the room a box's greatest width asks for
    panel.show()
    _turns()
    try:
        for level, base in [(level, 9.0) for level in range(len(theme.TEXT_STEPS))] + [(3, _LARGEST_SYSTEM_PT)]:
            theme.set_text_level(_APP, level, base)
            _turns()
            for name, (offset, width, greatest) in _TOOLBARS[tab].items():
                widget = getattr(owner, name)
                grown = theme.text_grown(offset or 0)
                if offset is not None:
                    assert widget.font().pointSizeF() == theme.text_pt(offset), (name, level, base)
                if width is not None:
                    assert widget.width() >= round(width * grown), (name, level, base, widget.width())
                    if level == 0 and base == 9.0:
                        assert widget.width() == width, (name, widget.width())
                if greatest is not None:        # a greatest width only: the field may be narrower
                    assert widget.maximumWidth() == round(greatest * grown), (name, level, base)
                    assert widget.minimumWidth() < widget.maximumWidth(), (name, level, base)
            note = browse_toolbar.note_span("x")
            assert f"font-size: {theme.text_pt(browse_toolbar.NOTE_OFFSET):g}pt" in note and "px" not in note
    finally:
        _closed(owner, panel)


def test_the_filter_count_follows_the_text_size_as_the_filters_change(monkeypatch):
    """Focus Search's line of filters is drawn again at each change of its filters
    (``_update_filter_chip_bar``): its count of the shelfmarks they leave, and the note that they
    could not be counted, are at the quiet size of the level shown, and of each level chosen after.
    (They were drawn again at 11 px, whatever the level.)"""
    from PyQt6.QtWidgets import QHBoxLayout
    from desktop.search_scope import SEARCH, scope_of
    from genizah_core import tr
    owner, panel = _BUILDERS["search"](monkeypatch)
    owner.comp_filter_chip_bar = QWidget()        # Parallels Search's line, which the same call draws
    owner.comp_filter_chip_bar_layout = QHBoxLayout(owner.comp_filter_chip_bar)
    owner.comp_filter_chip_count_label = QLabel()
    panel.show()
    _turns()
    scope = scope_of(owner, SEARCH)
    try:
        for restrict, error, text in (({"990000000010205171", "990000000020205171"}, None, f"2 {tr('shelfmarks')}"),
                                      (None, "query_failed", tr("Could not update filter count"))):
            scope.filters, scope.restrict_sys_ids, scope.error = {"text_any": ["piyyut"]}, restrict, error
            theme.set_text_level(_APP, len(theme.TEXT_STEPS) - 1, _LARGEST_SYSTEM_PT)
            owner._update_filter_chip_bar()
            _turns()
            for level, base in ((len(theme.TEXT_STEPS) - 1, _LARGEST_SYSTEM_PT), (0, 9.0), (2, 9.0)):
                theme.set_text_level(_APP, level, base)
                _turns()
                shown = [label for label in owner.filter_chip_bar.findChildren(QLabel) if label.text()]
                assert [label.text() for label in shown] == [text], [label.text() for label in shown]
                assert shown[0].font().pointSizeF() == theme.text_pt(-0.75), (text, level, shown[0].font().pointSizeF())
    finally:
        _closed(owner, panel)


@pytest.mark.parametrize("panel_name", ["search", "composition"])
def test_many_filter_chips_wrap_and_none_is_cut(monkeypatch, panel_name):
    """Eight filters at the largest text: the chips take more lines, each whole, and the window no
    more width than without them. (On one line they needed a wider window, or were cut.)"""
    from desktop.search_scope import COMPOSITION, SEARCH, scope_of
    from desktop.widgets.flow_layout import FlowWidget
    owner, panel = _BUILDERS[panel_name](monkeypatch)
    mine, other = ("", "comp_") if panel_name == "search" else ("comp_", "")
    spare = FlowWidget()                              # the other tab's chips, which the same call draws
    setattr(owner, other + "filter_chip_bar", spare)
    setattr(owner, other + "filter_chip_bar_layout", spare.flow)
    panel.resize(1280, 800)
    panel.show()
    _turns()
    try:
        least = panel.minimumSizeHint().width()
        scope = scope_of(owner, SEARCH if panel_name == "search" else COMPOSITION)
        scope.filters = {"text_any": ["Babylonian Talmud", "Palestinian Talmud", "Mishnah", "Tosefta",
                                      "Halakhic Midrash", "Aggadic Midrash", "Rabbinic Literature", "Responsa"]}
        scope.restrict_sys_ids, scope.error = None, "query_failed"
        owner._update_filter_chip_bar()
        _turns()
        bar = getattr(owner, mine + "filter_chip_bar")
        chips = [w for w in bar.findChildren(QWidget) if w.parentWidget() is bar and not w.isHidden()]
        assert len(chips) >= 8 and len({w.y() for w in chips}) > 1
        for chip in chips:
            assert chip.width() >= chip.sizeHint().width(), (chip.width(), chip.sizeHint().width())
            assert bar.rect().contains(chip.geometry()), (chip.geometry(), bar.rect())
        assert panel.minimumSizeHint().width() == least
    finally:
        spare.deleteLater()
        _closed(owner, panel)


def test_browse_record_line_redraws_its_note_at_a_new_text_size(monkeypatch):
    """An Oxford part's title under the record's name (``browse_toolbar.note_span``) is written at the
    quiet size of the level the line is drawn at; a level chosen while the record is shown draws it
    again at the new level's size, as the rest of the line. (It kept the size it was drawn at until
    the next record.)"""
    from desktop import browse_toolbar
    owner, panel = _BUILDERS["browse"](monkeypatch)
    panel.show()
    _turns()
    try:
        _record(owner, "990000000030205171", "Oxford", "MS. Heb. b. 10", "A title", part="Piyyutim for Hanukkah")
        _turns()
        line = owner.browse_info_lbl
        assert "Piyyutim for Hanukkah" in line.text() and "A title" in line.text(), line.text()
        for level, base in ((0, 9.0), (len(theme.TEXT_STEPS) - 1, _LARGEST_SYSTEM_PT), (2, 9.0)):
            theme.set_text_level(_APP, level, base)
            _turns()
            size = f"font-size: {theme.text_pt(browse_toolbar.NOTE_OFFSET):g}pt;"
            assert line.text().count("font-size") == 1 and size in line.text(), (level, base, line.text())
            assert line.font().pointSizeF() == theme.text_pt(0), (level, base)
    finally:
        _closed(owner, panel)


@pytest.mark.parametrize("lang", ["en", "he"])
def test_browse_record_line_wraps_a_long_title_inside_the_window_at_the_largest_size(
        monkeypatch, _windows_font, lang):
    """The card's line under the record's name holds its title, up to 100 letters
    (desktop/title_helpers.py): JTS Ms. ENA NS 50.8's, on one line, is some 1,460 px at this size,
    and made the tab some 1,500 px wide. The line wraps at its words: the title adds
    nothing to the tab's least width, and at 1,024 and 1,400 px, with the image and without it, the
    tab is as wide as asked, nothing runs past it, and the whole title is on the line, every line of
    it shown."""
    owner, panel = _built(monkeypatch, "browse", lang)
    try:
        _record(owner, "990053020330205171", "JTS", "ENA NS 50.8", "Letters")
        _turns()
        least = panel.minimumSizeHint().width()
        _record(owner, "990053020330205171", "JTS", "ENA NS 50.8", _LONG_TITLE)
        _turns()
        line = owner.browse_info_lbl
        assert _LONG_TITLE in line.text(), line.text()
        assert panel.minimumSizeHint().width() == least, (lang, panel.minimumSizeHint().width(), least)
        for image, width in ((True, 1400), (True, 1024), (False, 1024), (False, 1400)):
            owner.btn_b_toggle_img.setChecked(image)
            owner.toggle_browse_image()
            _turns()                   # the tab's least width follows the image before it is resized
            panel.resize(width, 900)
            _turns()
            assert panel.width() == width, (lang, image, width, panel.minimumSizeHint().width())
            off = _off_the_window(panel)
            assert not off, (lang, image, width, off)
            at = line.mapTo(panel, QPoint(0, 0)).x()
            assert 0 <= at and at + line.width() <= width, (lang, image, width, at, line.width())
            assert line.height() >= line.heightForWidth(line.width()) > 1.5 * line.fontMetrics().height(), (
                lang, image, width, line.height(), line.heightForWidth(line.width()))
    finally:
        _closed(owner, panel)


#: The longest place on the shelf in the shelf tree (library, collection, volume), as each language
#: names it: Lewis-Gibson's Talmudica II, 140 manuscripts.
_LONG_PLACE = {
    "en": ("Cambridge, University Library", "Lewis-Gibson (formerly Westminster College)", "Talmudica II"),
    "he": ("\u05E7\u05D9\u05D9\u05DE\u05D1\u05E8\u05D9\u05D3\u05D2', "
           "\u05E1\u05E4\u05E8\u05D9\u05D9\u05EA \u05D4\u05D0\u05D5\u05E0\u05D9\u05D1\u05E8\u05E1\u05D9\u05D8\u05D4",
           "\u05DC\u05D5\u05D0\u05D9\u05E1-\u05D2\u05D9\u05D1\u05E1\u05D5\u05DF "
           "(\u05DC\u05E9\u05E2\u05D1\u05E8 \u05D5\u05D5\u05E1\u05D8\u05DE\u05D9\u05E0\u05E1\u05D8\u05E8)",
           "Talmudica II")}


@pytest.mark.parametrize("lang", ["en", "he"])
def test_browse_place_on_the_shelf_wraps_inside_the_window_at_the_largest_size(
        monkeypatch, _windows_font, lang):
    """The place on the shelf (library, collection, volume, and the position there) is one line of
    links under the record's: at this size the longest made the tab 1,398 px wide in English and
    1,307 px in Hebrew. It wraps at its words, as the record's line: a longer place adds nothing to
    the tab's least width, and with the image shown at 1,280 px, and hidden at 1,024 px, the tab is
    as wide as asked, nothing runs past it, and every line of the place is shown. At the usual size
    it is still one line."""
    from shared.shelfmark_tree_view import Position
    owner, panel = _built(monkeypatch, "browse", lang)

    def draw(names):
        owner._draw_browse_shelf_place({
            "crumbs": [(f"n{i}", name) for i, name in enumerate(names)], "position": Position(100, 140),
            "leaf": SimpleNamespace(label="L-G Talm. II 100", shelfmark="L-G Talm. II 100")})
        _turns()

    try:
        _record(owner, "990053020330205171", "CUL", "L-G Talm. II 100", "Letters")
        draw(_LONG_PLACE[lang][-1:])
        least = panel.minimumSizeHint().width()
        draw(_LONG_PLACE[lang])
        place = owner.browse_shelf_place
        assert place.isVisibleTo(panel) and place.text().count("href=") == 3, place.text()
        assert panel.minimumSizeHint().width() == least, (lang, panel.minimumSizeHint().width(), least)
        for image, width in ((True, 1280), (False, 1024)):
            owner.btn_b_toggle_img.setChecked(image)
            owner.toggle_browse_image()
            _turns()                   # the tab's least width follows the image before it is resized
            panel.resize(width, 900)
            _turns()
            assert panel.width() == width, (lang, image, width, panel.minimumSizeHint().width())
            off = _off_the_window(panel)
            assert not off, (lang, image, width, off)
            assert place.height() >= place.heightForWidth(place.width()) > 0, (
                lang, image, width, place.height(), place.heightForWidth(place.width()))
        assert place.height() > 1.5 * place.fontMetrics().height(), (lang, place.height())  # at 1,024 px: two lines
        theme.set_text_level(_APP, 0, 9.0)                     # at the usual size, in a usual window: one line
        panel.resize(1280, 900)
        _turns()
        assert place.height() < 1.5 * place.fontMetrics().height(), (lang, place.height())
    finally:
        _closed(owner, panel)


@pytest.mark.parametrize("lang", ["en", "he"])
def test_browse_lists_fit_the_text_pane_at_the_largest_size(monkeypatch, _windows_font, lang):
    """The page and volume lists stay in Browse's page bar at any width. The page list is as wide as
    its rows; where the bar is narrower than the volume list's rows, the list shows the volume's name
    without its page count ("כרך 1"), the whole row in its tooltip, and where it has room the whole
    row. Both lie inside the bar. (Only this test measures the volume list's text: the test above
    leaves alone what shortens its own.)"""
    from desktop import browse_toolbar
    from genizah_core import tr
    owner, panel = _built(monkeypatch, "browse", lang)
    try:
        _volumes(owner, panel)
        _turns()
        pages, volumes, row = owner.combo_browse_page, owner.combo_browse_volume, owner.browse_nav_row
        assert owner.lbl_browse_folio.text() == tr("Folio") and owner.lbl_browse_folio.isVisibleTo(row)
        assert pages.currentText() == "3r"
        assert owner.lbl_browse_page_count.text() == f"{tr('of')} 253 {tr('pages')}"
        assert volumes.isVisibleTo(row) and volumes.count() == 2 and pages.count() == 253
        assert pages.width() == max(browse_toolbar.PAGE_WIDTH, theme.label_room(pages)[0])
        assert row.minimumSizeHint().width() <= 800, row.minimumSizeHint().width()
        for widget in (pages, volumes):
            at = widget.mapTo(row, QPoint(0, 0)).x()
            assert 0 <= at and at + widget.width() <= row.width(), (at, widget.width(), row.width())
        assert volumes.shown_text() == volumes.currentText() or volumes.toolTip() == volumes.currentText()
        assert volumes.sizeHint().width() >= _combo_need(volumes) > volumes.minimumSizeHint().width()
        volumes.resize(volumes.minimumSizeHint().width(), volumes.height())     # the least a layout gives
        assert volumes.shown_text() == "\u05DB\u05E8\u05DA 1" and volumes.toolTip() == volumes.currentText()
        volumes.resize(volumes.minimumSizeHint().width() // 2, volumes.height())
        assert volumes.shown_text().endswith("\u2026") and volumes.toolTip() == volumes.currentText()
        volumes.resize(volumes.sizeHint().width(), volumes.height())
        assert volumes.shown_text() == volumes.currentText() and not volumes.toolTip()
    finally:
        _closed(owner, panel)


def test_a_fixed_size_is_never_less_than_its_label_at_any_level():
    """``theme.follow_text_size`` grows a fixed width from the size it was drawn for and gives no
    less than the label needs: "Go to Ktiv" in a 100 px button whose letters are wider than the
    100 px was drawn for has its whole label, at the first level and at the largest; a symbol's
    button keeps its 30 px where the symbol fits it, and an empty one keeps its size."""
    for level, base in ((0, 9.0), (len(theme.TEXT_STEPS) - 1, _LARGEST_SYSTEM_PT)):
        theme.set_text_level(_APP, level, base)
        wide = QPushButton("Go to Ktiv " * 3)
        theme.follow_text_size(wide, 0, width=100)
        (need, _), (room, _) = _need_and_room(wide)
        assert room >= need > 100, (level, need, room)
        symbol, empty = QPushButton("+"), QPushButton()
        theme.follow_text_size(symbol, 0, width=30)
        theme.follow_text_size(empty, 0, width=30, height=24)
        grown = max(1.0, theme.text_pt(0) / theme.DEFAULT_BASE_PT)
        assert empty.width() == round(30 * grown) and empty.height() == round(24 * grown)
        assert symbol.width() >= round(30 * grown)
        (need, _), (room, _) = _need_and_room(symbol)
        assert room >= need


# -- The rows that wrap: Search's first row, Parallels Search's method and paragraph rows, My
# Lists' bars and open preview. At the largest size their controls together were wider than the
# window: 1,265 px in Search's first row and 1,392 in Parallels Search, where the main window
# takes 800; My Lists needed 2,037. A layout without a scroll area then pushed the window wider
# than the screen, or cut the controls at its edge. Each row now wraps onto further lines.

#: Windows' own font, which the program uses there; the offscreen platform draws a "Sans Serif"
#: some twice as wide, so widths are measured in it where it is installed (Windows).
_SEGOE = ("C:/Windows/Fonts/segoeui.ttf", "C:/Windows/Fonts/segoeuib.ttf")
_WIDTHS = (800, 900, 1024, 1400)      # the main window's least width (_main_window_floor), and more
_NARROW = [("search", None), ("search", "running"), ("search", "mode responsa"), ("search", "mode Regex"),
           ("search", "mode variants"), ("search", "advanced, finished"), ("search", "a long exclusion"),
           ("composition", None), ("composition", "letter-level"),
           ("lists", None), ("lists", "an item shown"), ("lists", "shelf tree open"), ("lists", "a long tag"),
           ("browse", None)]
#: Short windows: the main window's least size (_main_window_floor, 800 x 520) and a small laptop's.
_SHORT = ((800, 520), (800, 600))
_TALL = [("search", None), ("search", "running"), ("search", "mode responsa"), ("composition", None),
         ("composition", "letter-level"), ("lists", "an item shown")]


@pytest.fixture
def _windows_font():
    from PyQt6.QtGui import QFontDatabase
    if not all(os.path.exists(path) for path in _SEGOE):
        pytest.skip("Segoe UI, Windows' font, is not installed here")
    for path in _SEGOE:
        QFontDatabase.addApplicationFont(path)
    font = QApplication.font()
    family = font.family()
    font.setFamily("Segoe UI")
    QApplication.setFont(font)
    yield
    font = QApplication.font()
    font.setFamily(family)
    QApplication.setFont(font)


def _in_scroll_area(widget, root) -> bool:
    holder = widget.parentWidget()
    while holder is not None and holder is not root:
        if _viewport(holder):
            return True
        holder = holder.parentWidget()
    return False


def _off_the_window(root):
    """Every visible control in *root* that runs past *root*'s own edges (by more than a pixel):
    one inside its holder is still cut where its holder runs past the window. A scroll area's
    content is reached by scrolling, and an overflow row's parked controls are in its menu."""
    off = []
    for widget in root.findChildren(QWidget):
        if (widget.isWindow() or not widget.isVisibleTo(root) or widget.property("_overflow_hidden")
                or _in_scroll_area(widget, root)):
            continue
        at = widget.mapTo(root, QPoint(0, 0))
        if at.x() < -1 or at.x() + widget.width() > root.width() + 1:
            text = widget.text() if hasattr(widget, "text") and callable(widget.text) else ""
            off.append(f"{type(widget).__name__} {widget.objectName() or text!r} at x {at.x()}, "
                       f"{widget.width()} wide, in {root.width()}")
    return off


def _built(monkeypatch, tab, lang):
    import genizah_app
    import genizah_core
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", lang)
    monkeypatch.setattr(genizah_app, "CURRENT_LANG", lang)
    owner, panel = _BUILDERS[tab](monkeypatch)
    if lang == "he":
        panel.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    panel.resize(1400, 900)
    panel.show()
    _turns()
    return owner, panel


def _closed(owner, panel):
    panel.close()
    if owner is not panel:
        owner.close()
    _turns()


def _beside(one, other) -> bool:
    """On the same line: their heights overlap, whatever holds each of them."""
    window = one.window()
    a, b = (widget.mapTo(window, QPoint(0, 0)).y() for widget in (one, other))
    return a < b + other.height() - 1 and b < a + one.height() - 1


@pytest.mark.parametrize("lang", ["en", "he"])
@pytest.mark.parametrize("tab,state", _NARROW, ids=lambda v: str(v))
def test_the_wrapping_rows_keep_every_control_inside_a_narrow_window_at_the_largest_size(
        monkeypatch, _windows_font, tab, state, lang):
    """At each width from the main window's least, the place is as wide as asked (no layout pushes
    it wider), every control is inside it and inside what holds it (a row with more lines is not
    squeezed under them: ``flow_layout.ScrollPane``), Search's query box keeps its least
    width (``search_row1.QUERY_LEAST`` grown with the text), and Parallels Search's hidden Pause takes
    no room between Search and New."""
    from desktop import search_row1
    owner, panel = _built(monkeypatch, tab, lang)
    try:
        if state is not None:
            _STATES[tab][state](owner, panel)
            _turns()
        for width in _WIDTHS:
            panel.resize(width, 900)
            _turns()
            assert panel.width() == width, (tab, state, lang, width, panel.minimumSizeHint().width())
            off = _off_the_window(panel)
            assert not off, (tab, state, lang, width, off)
            out = _outside(panel)
            assert not out, (tab, state, lang, width, out)
            if tab == "search":
                least = round(search_row1.QUERY_LEAST * theme.text_grown())
                assert owner.query_input.width() >= least, (lang, width, owner.query_input.width(), least)
                pane = _scroller(owner.search_row1_container, panel)     # the tab has room: the top whole
                assert pane.verticalScrollBar().maximum() == 0, (state, lang, width, pane.height(), pane.need(width))
            if state == "advanced, finished":            # wrapped where narrow, never cut, the formats in sight
                line = owner.status_label
                assert line.height() >= line.heightForWidth(line.width()), (lang, width)
                assert owner.search_export_row.isVisibleTo(panel), (lang, width)
            if state == "a long exclusion":              # cut where narrow, whole in its tooltip
                (note,) = owner.lbl_main_exclude_status.findChildren(QAbstractButton)
                label = note.text().removesuffix(note.SUFFIX)
                assert label.endswith("edition.txt (113)") and (
                    note.shown_label() == label or note.toolTip().startswith(label)), (lang, width, note.shown_label())
            if state == "a long tag":
                tag = owner.lists_detail_tags_container.itemAt(0).widget()
                assert tag.shown_text() == tag.text() or tag.toolTip() == tag.text(), (lang, width)
            if state == "an item shown" and width == 1400:     # the library's name wrapped whole
                label = owner.lists_detail_library
                assert label.shown_text() == label.text() and label.height() > 1.5 * label.fontMetrics().height(), (
                    lang, label.shown_text(), label.size())
            if tab == "composition" and state is None and _beside(owner.btn_comp_run, owner.btn_reset_comp):
                run, new = owner.btn_comp_run.geometry(), owner.btn_reset_comp.geometry()
                gap = new.left() - run.right() if lang == "en" else run.left() - new.right()
                assert gap < owner.btn_comp_pause.width(), (lang, width, gap)
    finally:
        _closed(owner, panel)


def _controls(root):
    return [w for w in root.findChildren(QWidget) if not w.isWindow() and w.isVisibleTo(root)
            and not w.property("_overflow_hidden") and w.width() > 1 and w.height() > 1
            and isinstance(w, (QAbstractButton, QLabel, QComboBox, QLineEdit, QAbstractSpinBox, QAbstractScrollArea))]


def _scroller(widget, root):
    """The scroll area whose content holds *widget*, the nearest; None for none."""
    holder = widget.parentWidget()
    while holder is not None and holder is not root:
        if _viewport(holder):
            return holder.parentWidget()
        holder = holder.parentWidget()
    return None


def _unreachable(root):
    """Every visible control of *root* that cannot be seen: outside *root* (above, below or beside it),
    or outside the content of the scroll area that holds it; and every scroll area whose content runs
    sideways past it or further down than its scroll bar goes."""
    bad = []
    for widget in _controls(root):
        area = _scroller(widget, root)
        if area is not None and not isinstance(area, QScrollArea):
            continue                    # an item view's own cell: its rows scroll it
        box = root if area is None else area.widget()
        at = QRect(widget.mapTo(box, QPoint(0, 0)), widget.size())
        if not box.rect().adjusted(-1, -1, 1, 1).contains(at):
            text = widget.text() if hasattr(widget, "text") and callable(widget.text) else ""
            bad.append(f"{type(widget).__name__} {widget.objectName() or text!r} at {at.x()},{at.y()} "
                       f"{at.width()}x{at.height()} in {type(box).__name__} {box.width()}x{box.height()}")
    for area in root.findChildren(QScrollArea):
        content = area.widget()
        if content is None or not area.isVisibleTo(root):
            continue
        port, bar = area.viewport(), area.verticalScrollBar()
        if content.width() > port.width() + 1 or bar.maximum() < content.height() - port.height():
            bad.append(f"{type(area).__name__}: content {content.width()}x{content.height()}, shown "
                       f"{port.width()}x{port.height()}, scrolls {bar.maximum()}")
    return bad


def _overlapping(root):
    """Every two visible controls that cover each other (more than a pixel each way), in one place (the
    window, or one scroll area's content): a row given less height than its lines ran over what
    follows it."""
    places = {}
    for widget in _controls(root):
        area = _scroller(widget, root)
        box = root if area is None else area.widget()
        places.setdefault(id(box), (box, []))[1].append(widget)
    found = []
    for box, widgets in places.values():
        rects = [(w, QRect(w.mapTo(box, QPoint(0, 0)), w.size())) for w in widgets]
        for i, (one, a) in enumerate(rects):
            for other, b in rects[i + 1:]:
                if one.isAncestorOf(other) or other.isAncestorOf(one):
                    continue
                both = a.intersected(b)
                if both.width() > 1 and both.height() > 1:
                    found.append(f"{type(one).__name__} {one.objectName()} {a.getRect()} and "
                                 f"{type(other).__name__} {other.objectName()} {b.getRect()}")
    return found


@pytest.mark.parametrize("lang", ["en", "he"])
@pytest.mark.parametrize("tab,state", _TALL, ids=lambda v: str(v))
def test_a_short_window_keeps_its_height_and_every_control_can_be_reached_at_the_largest_size(
        monkeypatch, _windows_font, tab, state, lang):
    """Parallels Search's pane above the results, its rows wrapped, needs some 850 px at 800 px wide:
    held at that height it made the window taller than the main window's least height allows, and
    so, by a few pixels, did Search's top while a search runs; My Lists, showing an item at 800 px
    wide, ran its action bar off the bottom. Each now scrolls in its place (``flow_layout.ScrollPane``):
    at the main window's least size, and at 800 x 600, the place is as tall as asked, every control
    lies inside it or inside the scrolled content (which scrolls down to its end and never
    sideways), and no two controls cover each other."""
    owner, panel = _built(monkeypatch, tab, lang)
    try:
        if state is not None:
            _STATES[tab][state](owner, panel)
            _turns()
        for width, height in _SHORT:
            panel.resize(width, height)
            _turns()
            assert (panel.width(), panel.height()) == (width, height), (
                tab, state, lang, panel.minimumSizeHint())
            bad = _unreachable(panel)
            assert not bad, (tab, state, lang, height, bad)
            over = _overlapping(panel)
            assert not over, (tab, state, lang, height, over)
    finally:
        _closed(owner, panel)


@pytest.mark.parametrize("lang", ["en", "he"])
@pytest.mark.parametrize("mode", ["pgp", "variants"])
def test_beside_the_side_menu_the_search_modes_fit_at_the_largest_size(monkeypatch, _windows_font, mode, lang):
    """With the side menu shown (compact) in a window 800 px wide the Search tab has some 750 px.
    PGP Tags' list of tags takes the query box's place and width, and the Variants row wraps its
    controls: at that room, 800 px and 1,400 px the tab is as wide as asked and each lies inside it."""
    from desktop.widgets.side_nav import SideNav
    nav = SideNav(expanded=False)
    nav.show()
    _turns()
    room = 800 - nav.width()
    nav.close()
    owner, panel = _built(monkeypatch, "search", lang)
    try:
        combo = owner.tag_search_combo
        combo.addItems(["", "illness: where there is no doctor", "literary with documentary value"])
        owner.mode_combo.setCurrentIndex(owner.MODE_PGP_TAGS if mode == "pgp" else 1)
        _turns()
        shown = combo if mode == "pgp" else owner.variant_controls_container
        assert shown.isVisibleTo(panel)
        for width in (room, 800, 1400):
            panel.resize(width, 900)
            _turns()
            assert panel.width() == width, (mode, lang, width, panel.minimumSizeHint().width())
            at = shown.mapTo(panel, QPoint(0, 0)).x()
            assert 0 <= at and at + shown.width() <= width, (mode, lang, width, at, shown.width())
            assert not _off_the_window(panel) and not _outside(panel), (mode, lang, width)
    finally:
        _closed(owner, panel)


@pytest.mark.parametrize("lang", ["en", "he"])
def test_where_row_one_wraps_pgp_tags_keeps_the_mode_list_where_it_was(monkeypatch, _windows_font, lang):
    """PGP Tags hides row 1's other controls and they keep their room, so the list stays on its
    line and in its place (as on one line: tests/test_desktop_mode_list_place_qt.py)."""
    owner, panel = _built(monkeypatch, "search", lang)
    try:
        for width in _WIDTHS:
            panel.resize(width, 900)
            owner.mode_combo.setCurrentIndex(0)
            _turns()
            before = owner.mode_combo.mapTo(panel, QPoint(0, 0))
            owner.mode_combo.setCurrentIndex(owner.MODE_PGP_TAGS)
            _turns()
            assert owner.mode_combo.mapTo(panel, QPoint(0, 0)) == before, (lang, width)
    finally:
        _closed(owner, panel)


def method_box(owner):
    """Parallels Search's method row, a FlowWidget in the pane above the results."""
    return owner._comp_method_row.parentWidget()


def _rows(owner, tab):
    """Each wrapping row of *tab*, as the controls it shows."""
    if tab == "search":
        return {"row 1": [owner.query_label, owner.query_input, owner.mode_combo, owner.corpus_scope_combo,
                          owner.search_btn_box, owner.btn_reset_search],
                "row 2": [owner.sources_combo, owner.gap_input, owner.text_position_combo,
                          owner.btn_pre_search_filters, owner.exclude_input, owner.btn_main_exclude,
                          owner.btn_query_builder, owner.btn_lab_mode_toggle]}
    if tab == "composition":
        return {"method": [owner.lbl_comp_method_caption.parentWidget(), owner.comp_corpus_scope_combo,
                           owner.btn_comp_run, owner.btn_reset_comp],
                "paragraph": [owner.boundary_mode_combo.parentWidget().parentWidget(),
                              owner.boundary_delimiter_combo.parentWidget()]}
    bars = {}
    for name, first in (("filter", owner.lists_filter_input), ("actions", owner.chk_lists_select_all)):
        flow = first.parentWidget().flow
        bars[name] = [flow.itemAt(i).widget() for i in range(flow.count())
                      if flow.itemAt(i).widget() is not None and flow.itemAt(i).widget().isVisibleTo(first.window())]
    return bars


@pytest.mark.parametrize("lang", ["en", "he"])
@pytest.mark.parametrize("tab", ["search", "composition", "lists"])
def test_at_the_usual_size_each_wrapping_row_is_one_line_as_before(monkeypatch, _windows_font, tab, lang):
    """The first level of the 9 pt base, in a window 1,280 px wide and more (the program opens
    maximized): each row is the one line it was, Search's query box takes what its line has left and
    My Lists' filter fills its. (Narrower, My Lists' action bar takes two lines where the list of lists
    used to be squeezed for it, and below some 930 px the tab pushed the window wider.)"""
    from desktop import search_row1
    theme.set_text_level(_APP, 0, 9.0)
    owner, panel = _built(monkeypatch, tab, lang)
    try:
        for width in (1280, 1400):
            panel.resize(width, 900)
            _turns()
            for name, row in _rows(owner, tab).items():
                assert len(row) > 1, (tab, name)
                for widget in row[1:]:
                    assert _beside(row[0], widget), (tab, name, lang, width, widget)
            if tab == "search":
                assert owner.query_input.width() > round(search_row1.QUERY_LEAST * 1.5), owner.query_input.width()
            if tab == "lists":
                assert owner.lists_filter_input.width() > owner.lists_sort_combo.width()
            panes = [pane for pane in panel.findChildren(ScrollPane) if pane.isVisibleTo(panel)]
            assert len(panes) == {"search": 1, "composition": 1, "lists": 2}[tab], (tab, panes)
            for pane in panes:          # each shown whole, as before: no scroll bar, nothing to scroll
                bar = pane.verticalScrollBar()
                assert not bar.isVisibleTo(panel) and bar.maximum() == 0, (tab, lang, width, pane.widget())
                if tab == "search":     # and as tall as its rows, no taller
                    assert pane.height() == pane.need(pane.width()), (lang, width, pane.height())
    finally:
        _closed(owner, panel)
