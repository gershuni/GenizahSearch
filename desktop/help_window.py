# -*- coding: utf-8 -*-
"""The desktop Help window: Help.html beside the program.

``show_help`` keeps one window, not modal, on the main window and brings it to the front at the
asked section; asked for while a modal dialog runs (Settings, Lab scoring) it opens modal over
that dialog, since a window outside it could take no input. The window has a table of contents
beside the text (hidden or shown with its button), Home, Back and Forward along the links
followed, A- / A+ for the text size, and Find in Help, whose match is marked in a colour that
shows in light and dark mode and brought to the top of the text. The text size and whether the
contents are shown are kept between windows (the app config).

Moved here from desktop/settings_dialogs.py, where the modal HelpDialog lived, on 2026-12-09.
"""
from __future__ import annotations

import math
import os
import re

from PyQt6 import sip
from PyQt6.QtCore import Qt, QTimer, QEvent, QUrl, QPoint
from PyQt6.QtGui import (QDesktopServices, QIcon, QColor, QKeySequence, QShortcut, QTextCursor, QTextDocument,
                         QTextCharFormat)
from PyQt6.QtWidgets import (QApplication, QDialog, QHBoxLayout, QLabel, QLineEdit, QPushButton,
                             QSplitter, QTextBrowser, QTextEdit, QTreeWidget, QTreeWidgetItem,
                             QVBoxLayout)

from genizah_core import Config, tr, load_app_config, save_app_config, get_logger
from shared.gap_tool import gap_tool_enabled
from shared.image_scale import image_scale_enabled
from shared.reading_differences import reading_differences_enabled

logger = get_logger(__name__)

#: The found place: dark text on amber, in light and dark mode alike. (The text's own selection
#: was drawn in the inactive palette while the cursor stayed in the Find box, which in dark mode
#: is nearly the background.)
MATCH_BACKGROUND = QColor("#ffd54f")
MATCH_FOREGROUND = QColor("#000000")

#: App config keys: the text size (points above or below the default) and the contents shown.
ZOOM_KEY = "help_text_zoom"
CONTENTS_KEY = "help_contents_shown"

#: The text size A- and A+ (and Ctrl+wheel) keep within, in points.
MIN_POINTS, MAX_POINTS = 6.0, 40.0
#: The farthest a saved zoom is taken from the default size: past it the text is at a limit at
#: any program size (a config written by hand, or damaged, cannot carry a runaway number on).
ZOOM_SPAN = MAX_POINTS - MIN_POINTS

#: What Help says of measuring, of gaps and of the marks between readings: only with what it tells of (``IMAGE_SCALE_ENABLED``,
#: ``GAP_TOOL_ENABLED``, ``READING_DIFFERENCES_ENABLED``).
_SCALE_PARTS = re.compile(r"<!-- START_IMAGE_SCALE -->.*?<!-- END_IMAGE_SCALE -->", re.DOTALL)
_DIFFERENCES_PARTS = re.compile(r"<!-- START_READING_DIFFERENCES -->.*?<!-- END_READING_DIFFERENCES -->", re.DOTALL)
_GAP_PARTS = re.compile(r"<!-- START_GAP_TOOL -->.*?<!-- END_GAP_TOOL -->", re.DOTALL)

_ENTRY = Qt.ItemDataRole.UserRole          # a contents entry's (anchor, position in the text)


def help_contents(doc):
    """The sections of ``doc`` as [(level, title, anchor, position)]: each h2, and each h3 after
    an h2 (the box titled Table of Contents comes before the first). ``anchor`` is the heading's
    id ("" when it has none), ``position`` where it starts in the text."""
    out = []
    block = doc.begin()
    seen_section = False
    while block.isValid():
        level = block.blockFormat().headingLevel()
        title = " ".join(block.text().split())
        if title and (level == 2 or (level == 3 and seen_section)):
            seen_section = True
            out.append((level, title, _anchor_of(block), block.position()))
        block = block.next()
    return out


def _anchor_of(block):
    it = block.begin()
    while not it.atEnd():
        names = it.fragment().charFormat().anchorNames()
        if names:
            return names[0]
        it += 1
    return ""


class _HelpBrowser(QTextBrowser):
    """A QTextBrowser that shows Help.html under the file's own address, from the text it is given
    (one language kept), not from the file.

    A document set with setHtml has no place in QTextBrowser's history, so Back had nowhere to go
    after the first link. Loaded with setSource it does: Back, Forward, Alt+Left and Alt+Right
    work from the first link followed, and a link to another section only scrolls. The address is
    a file: one because QTextBrowser hands a link of any other scheme to the system's browser.
    """

    def __init__(self, parent=None):
        super().__init__(parent)
        self.html = ""
        self.page = ""                # the absolute path of Help.html

    def page_url(self, anchor=""):
        url = QUrl.fromLocalFile(self.page)
        if anchor:
            url.setFragment(anchor)
        return url

    def doSetSource(self, name, rtype=QTextDocument.ResourceType.UnknownResource):  # noqa: N802 - Qt API
        """A picture pressed opens by itself, in the computer's own viewer, as large as it is."""
        if name.path().endswith(".jpg"):
            QDesktopServices.openUrl(name)
            return
        super().doSetSource(name, rtype)

    def loadResource(self, rtype, name):
        if (self.page and name.isLocalFile()
                and os.path.normcase(os.path.abspath(name.toLocalFile())) == os.path.normcase(self.page)):
            return self.html
        return super().loadResource(rtype, name)


class HelpDialog(QDialog):
    """The bundled Help.html, and a short translated notice with the website's Help link when the
    file cannot be loaded. The program opens one, not modal, through show_help."""

    def __init__(self, parent, title, source_path=None, anchor=None, fallback_html="", lang="en"):
        super().__init__(parent)
        self.setWindowTitle(title)
        self.setWindowIcon(QIcon(os.path.join(Config.BASE_DIR, "icon.ico")))
        self.setWindowFlag(Qt.WindowType.WindowMaximizeButtonHint, True)
        self.resize(1100, 750)
        self.source_path, self.lang = source_path, lang
        self._loaded = False          # Help.html shown (not the notice): its sections have addresses
        self.match = None             # the place Find found last (a QTextCursor), or None
        # The window Help was opened from (show_help): it has the keyboard again when Help closes,
        # so Esc closes a dialog again (Help's owner, the main window, would take it otherwise).
        self.came_from = None
        self._was_active = False
        self.finished.connect(self._give_focus_back)
        config = load_app_config() or {}
        layout = QVBoxLayout()

        bar = QHBoxLayout()
        self.btn_contents = QPushButton(tr("Contents"))
        self.btn_contents.setCheckable(True)
        self.btn_contents.setToolTip(tr("Table of contents"))
        self.btn_home = QPushButton(tr("Home"))
        self.btn_home.setToolTip(tr("The start of Help"))
        self.btn_back = QPushButton(tr("Back"))
        self.btn_forward = QPushButton(tr("Forward"))
        # Left to right marks: in Hebrew the labels would read "-A" and "+A".
        self.btn_smaller = QPushButton("\u200eA\u2212\u200e")
        self.btn_smaller.setToolTip(tr("Smaller text") + " (Ctrl+-)")
        self.btn_larger = QPushButton("\u200eA+\u200e")
        self.btn_larger.setToolTip(tr("Larger text") + " (Ctrl++)")
        self.find_edit = QLineEdit()
        self.find_edit.setPlaceholderText(tr("Find in Help"))
        self.find_edit.setClearButtonEnabled(True)
        self.find_edit.installEventFilter(self)
        self.find_edit.textEdited.connect(lambda _text: self._forget_match())
        self.find_note = QLabel(tr("Not found"))
        self.find_note.hide()
        for widget in (self.btn_contents, self.btn_home, self.btn_back, self.btn_forward):
            bar.addWidget(widget)
        bar.addSpacing(12)
        bar.addWidget(self.btn_smaller)
        bar.addWidget(self.btn_larger)
        bar.addStretch(1)
        bar.addWidget(self.find_note)
        bar.addWidget(self.find_edit, 1)
        layout.addLayout(bar)

        self.contents = QTreeWidget()
        self.contents.setHeaderHidden(True)
        self.contents.setMinimumWidth(160)
        self.contents.itemClicked.connect(self._open_entry)
        self.contents.itemActivated.connect(self._open_entry)
        self.text = _HelpBrowser()
        self.text.setOpenExternalLinks(True)
        self.splitter = QSplitter(Qt.Orientation.Horizontal)
        self.splitter.addWidget(self.contents)
        self.splitter.addWidget(self.text)
        self.splitter.setStretchFactor(0, 0)
        self.splitter.setStretchFactor(1, 1)
        self.splitter.setSizes([260, 840])
        self.splitter.setCollapsible(1, False)
        layout.addWidget(self.splitter, 1)

        self.btn_back.setEnabled(False)
        self.btn_forward.setEnabled(False)
        self.btn_home.clicked.connect(self.go_home)
        self.btn_back.clicked.connect(self.text.backward)
        self.btn_forward.clicked.connect(self.text.forward)
        self.text.backwardAvailable.connect(self.btn_back.setEnabled)
        self.text.forwardAvailable.connect(self.btn_forward.setEnabled)
        # A link followed, Back or Forward: the next Find starts from the section now shown, not
        # from the match in the one left.
        self.text.sourceChanged.connect(lambda _url: self._forget_match(keep_mark=True))
        self.btn_smaller.clicked.connect(lambda: self.zoom_text(-1))
        self.btn_larger.clicked.connect(lambda: self.zoom_text(1))
        self.btn_contents.toggled.connect(self.contents.setVisible)

        # The default size is the program's text size (Settings > Text size) plus what the text
        # had beside it when the window was made (nothing, as a rule): the program's size may
        # change while Help is open, and that change is not Help's own zoom.
        self._base_offset = self.text.font().pointSizeF() - QApplication.font().pointSizeF()
        self._program_points = QApplication.font().pointSizeF()   # followed by _follow_program_size
        # Help's own zoom, in points from the default size, and the size it last drew (_own_zoom)
        self._zoom, self._drawn = 0.0, None
        self._load_content(source_path, anchor, fallback_html, lang)
        self._fill_contents()
        self.btn_contents.setChecked(bool(config.get(CONTENTS_KEY, True)) and self._loaded)
        self.contents.setVisible(self.btn_contents.isChecked())
        self.btn_contents.setVisible(self._loaded)
        try:
            zoom = float(config.get(ZOOM_KEY, 0) or 0)
        except (TypeError, ValueError):
            zoom = 0.0
        if zoom and math.isfinite(zoom):          # as given, even where a limit holds it
            self._show_zoom(max(-ZOOM_SPAN, min(ZOOM_SPAN, zoom)), self._default_points())

        btn = QPushButton(tr("Close"))
        btn.clicked.connect(self.close)
        layout.addWidget(btn)
        self.setLayout(layout)
        # Enter in the Find box finds; it must never press a button (a QDialog presses its
        # default one on Enter).
        for button in (self.btn_contents, self.btn_home, self.btn_back, self.btn_forward,
                       self.btn_smaller, self.btn_larger, btn):
            button.setAutoDefault(False)
            button.setDefault(False)
        for keys, slot in ((QKeySequence(QKeySequence.StandardKey.Find), self.focus_find),
                           (QKeySequence(QKeySequence.StandardKey.FindNext), lambda: self.find_text()),
                           (QKeySequence(QKeySequence.StandardKey.FindPrevious),
                            lambda: self.find_text(backward=True)),
                           (QKeySequence(QKeySequence.StandardKey.ZoomIn), lambda: self.zoom_text(1)),
                           (QKeySequence("Ctrl+="), lambda: self.zoom_text(1)),
                           (QKeySequence(QKeySequence.StandardKey.ZoomOut), lambda: self.zoom_text(-1))):
            QShortcut(keys, self).activated.connect(slot)

    # ------------------------------------------------------------------ moving about

    def go_to(self, anchor):
        """Show the section or heading ``anchor`` (an id in Help.html) at the top. Back returns to
        where the reader was."""
        if not anchor:
            return
        self._forget_match(keep_mark=True)
        if self._loaded:
            self.text.setSource(self.text.page_url(anchor))
        else:
            self.text.scrollToAnchor(anchor)

    def go_home(self):
        """The start of Help, its table of contents. Back returns to where the reader was."""
        self._forget_match(keep_mark=True)
        if self._loaded:
            self.text.setSource(self.text.page_url())
        self.text.verticalScrollBar().setValue(0)

    def _fill_contents(self):
        self.contents.clear()
        if not self._loaded:
            return
        section = None
        for level, title, anchor, position in help_contents(self.text.document()):
            if level == 2:
                section = QTreeWidgetItem(self.contents, [title])
                item = section
            else:
                item = QTreeWidgetItem(section, [title])
            item.setData(0, _ENTRY, (anchor, position))
            item.setToolTip(0, title)

    def _open_entry(self, item, _column=0):
        anchor, position = item.data(0, _ENTRY)
        if anchor:
            if self.text.source().fragment() != anchor:
                self.go_to(anchor)
            else:
                # Its section is the one opened last: back to its start, after scrolling or Find
                # took the text elsewhere (no second history entry).
                self._forget_match(keep_mark=True)
                self.text.scrollToAnchor(anchor)
            return
        # A heading without an id: brought to the top, as a section is (no history entry).
        self._forget_match(keep_mark=True)
        block = self.text.document().findBlock(position)
        top = self.text.document().documentLayout().blockBoundingRect(block).top()
        self.text.verticalScrollBar().setValue(int(top))

    # ------------------------------------------------------------------ text size

    def zoom_text(self, points):
        """Make the text ``points`` larger (or smaller) than it is shown, within
        MIN_POINTS..MAX_POINTS: at a limit it stays there (the size is set as a fraction too; the
        program's sizes go in 0.75 points, and a whole-point zoomOut went past the limit)."""
        default = self._default_points()
        self._own_zoom(default)                    # a Ctrl+wheel since: taken in first
        now = self.text.font().pointSizeF()
        target = min(MAX_POINTS, max(MIN_POINTS, now + points))
        if target != now:
            self._show_zoom(target - default, default)

    def text_zoom(self):
        """Points above (or below) the default text size, as A- / A+ and Ctrl+wheel left it: Help's
        own zoom (_own_zoom), what is saved, and what a window kept open goes on drawing. A limit
        may hold the text short of it (6 pt at a smaller program size); the zoom given is saved all
        the same, so Help opened again draws what the window kept open draws (the size shown was
        saved, and Help came back a step larger after a restart)."""
        return round(self._own_zoom(self._default_points()), 2)

    def _default_points(self, program=None):
        """The text's size with no zoom of Help's own: the program's text size (Settings > Text
        size; *program* when given) plus what the text had beside it when the window was made."""
        return (QApplication.font().pointSizeF() if program is None else program) + self._base_offset

    def _own_zoom(self, default):
        """Help's own zoom, in points from *default*. Its text shows it within MIN_POINTS..
        MAX_POINTS, so at a limit the size shown says less than the zoom given (taken from the
        size, a program-size change and its Cancel moved Help's text); a size this window did not
        set (QTextBrowser's own Ctrl+wheel) is the zoom given now."""
        if not self.text.testAttribute(Qt.WidgetAttribute.WA_SetFont):
            return 0.0                 # never zoomed: the text follows the program's size by itself
        size = self.text.font().pointSizeF()
        if size != self._drawn:
            self._zoom, self._drawn = size - default, size
        return self._zoom

    def _show_zoom(self, zoom, default):
        """Keep *zoom* as Help's own and draw it from *default*, within the limits."""
        self._zoom = zoom
        font = self.text.font()
        font.setPointSizeF(min(MAX_POINTS, max(MIN_POINTS, default + zoom)))
        self.text.setFont(font)
        self._drawn = self.text.font().pointSizeF()

    def changeEvent(self, event):  # noqa: N802 - Qt API
        super().changeEvent(event)
        if event.type() in (QEvent.Type.ApplicationFontChange, QEvent.Type.FontChange):
            self._follow_program_size()

    def _follow_program_size(self):
        """The program's text size changed (Settings > Text size) while Help is open. Text that was
        never zoomed follows it by itself; zoomed text has a font of its own (A- / A+ and Ctrl+wheel
        set one), which the program's change does not reach: it is drawn again from the new size
        with Help's own zoom, so Help keeps its own step from the program's size (left where it
        was, the zoom was taken as smaller by the program's step and saved so). The zoom is kept,
        not the size shown: a limit that held the text on the way down does not cost it a step
        when the size comes back (Settings' Cancel)."""
        before = getattr(self, '_program_points', None)
        if before is None:              # a font change while the window is still being built
            return
        now = QApplication.font().pointSizeF()
        if now == before:
            return
        self._program_points = now
        if not self.text.testAttribute(Qt.WidgetAttribute.WA_SetFont):
            return
        zoom = self._own_zoom(self._default_points(before))    # a Ctrl+wheel was at the old size
        self._show_zoom(zoom, self._default_points(now))

    def done(self, result):
        # Esc, the X or accept: before the window hides (by its hideEvent the activation has moved)
        self._was_active = self.isActiveWindow()
        super().done(result)

    def hideEvent(self, event):
        try:
            save_app_config({ZOOM_KEY: self.text_zoom(), CONTENTS_KEY: self.btn_contents.isChecked()})
        except Exception as exc:          # the window still closes
            logger.warning("Could not keep the Help window's text size: %s", exc)
        super().hideEvent(event)

    def _give_focus_back(self, *_):
        """Help closed: the window it was opened from is active again, with its own focus. Once the
        close is over (Help modal over a dialog ends its own event loop first)."""
        window, self.came_from = self.came_from, None
        if not self._was_active or window is None or window is self:
            return

        def activate():
            if not sip.isdeleted(window) and window.isVisible():
                window.raise_()
                window.activateWindow()

        QTimer.singleShot(0, activate)

    # ------------------------------------------------------------------ find

    def focus_find(self):
        self.find_edit.setFocus()
        self.find_edit.selectAll()

    def _forget_match(self, keep_mark=False):
        """The next Find starts again from the top of what is shown."""
        self.match = None
        self.find_note.hide()
        if not keep_mark:
            self.text.setExtraSelections([])

    def find_text(self, backward=False):
        """The next (or previous) place the Find box's text appears, from the end again (or the
        start) when there is no further one; marked and brought to the top of the text. False,
        with "Not found" shown, when there is none.

        The first Find after the text changed, or after moving to another section, starts from
        the top of what is shown."""
        needle = self.find_edit.text()
        if not needle:
            self._forget_match()
            return False
        doc = self.text.document()
        start = (QTextCursor(self.match) if self.match is not None
                 else self.text.cursorForPosition(QPoint(0, 0)))
        found = self._find(doc, needle, start, backward)
        if found.isNull():
            edge = QTextCursor(doc)
            edge.movePosition(QTextCursor.MoveOperation.End if backward
                              else QTextCursor.MoveOperation.Start)
            found = self._find(doc, needle, edge, backward)
        if found.isNull():
            self.text.setExtraSelections([])
            self.match = None
            self.find_note.show()
            return False
        self.find_note.hide()
        self._show_match(found)
        return True

    @staticmethod
    def _find(doc, needle, cursor, backward):
        if backward:
            return doc.find(needle, cursor, QTextDocument.FindFlag.FindBackward)
        return doc.find(needle, cursor)

    def _show_match(self, found):
        self.match = found
        mark = QTextEdit.ExtraSelection()
        mark.cursor = QTextCursor(found)
        fmt = QTextCharFormat()
        fmt.setBackground(MATCH_BACKGROUND)
        fmt.setForeground(MATCH_FOREGROUND)
        mark.format = fmt
        self.text.setExtraSelections([mark])
        # The browser's own cursor without a selection: the inactive palette would draw it over
        # the mark.
        plain = QTextCursor(found)
        plain.setPosition(found.selectionStart())
        self.text.setTextCursor(plain)
        line = self.text.cursorRect(plain)
        bar = self.text.verticalScrollBar()
        bar.setValue(bar.value() + line.top() - line.height() // 2)

    def eventFilter(self, obj, event):
        if obj is self.find_edit and event.type() == QEvent.Type.KeyPress:
            if event.key() in (Qt.Key.Key_Return, Qt.Key.Key_Enter):
                self.find_text(backward=bool(event.modifiers() & Qt.KeyboardModifier.ShiftModifier))
                return True
            if event.key() == Qt.Key.Key_Escape and self.find_edit.text():
                self.find_edit.clear()      # the first Esc empties the box; the next one closes Help
                self._forget_match()
                return True
        return super().eventFilter(obj, event)

    # ------------------------------------------------------------------ loading

    def _load_content(self, source_path, anchor, fallback_html, lang):
        if source_path and os.path.exists(source_path):
            try:
                with open(source_path, "r", encoding="utf-8") as f:
                    content = f.read()

                # QTextBrowser ignores "display: none": the other language's block is cut out,
                # between the markers in Help.html.
                if lang == 'he':
                    start_marker, end_marker = "<!-- START_LANG_EN -->", "<!-- END_LANG_EN -->"
                else:
                    start_marker, end_marker = "<!-- START_LANG_HE -->", "<!-- END_LANG_HE -->"
                s_idx = content.find(start_marker)
                e_idx = content.find(end_marker)
                if s_idx != -1 and e_idx != -1:
                    content = content[:s_idx] + content[e_idx + len(end_marker):]
                if not image_scale_enabled():
                    content = _SCALE_PARTS.sub("", content)
                if not reading_differences_enabled():
                    content = _DIFFERENCES_PARTS.sub("", content)
                if not gap_tool_enabled():
                    content = _GAP_PARTS.sub("", content)

                # No colours of its own: the text follows the palette, light or dark.
                self.text.html = content
                self.text.page = os.path.normcase(os.path.abspath(source_path))
                self.text.setSource(self.text.page_url(), QTextDocument.ResourceType.HtmlResource)
                self._loaded = True
                if anchor:
                    QTimer.singleShot(0, lambda: self.go_to(anchor))
                return
            except Exception as e:
                logger.warning("Failed to load help file %s: %s", source_path, e)
        if fallback_html:
            self.text.setHtml(fallback_html)
        else:
            notice = "<p style='color:#c0392b;'><b>{}</b></p><p>{}</p>".format(
                tr("The Help file could not be loaded."),
                tr("Reinstall the application, or read the Help at "
                   "<a href='https://genizahsearch.com/help'>genizahsearch.com/help</a>."))
            self.text.setHtml(notice)
        if anchor:
            QTimer.singleShot(0, lambda: self.text.scrollToAnchor(anchor))


def show_help(owner, title, source_path, anchor=None, lang="en"):
    """Help beside the program (2026-12-08): one window, not modal, kept on ``owner`` (the main
    window) and brought to the front, at ``anchor``, when it is already open.

    Asked for while a modal dialog runs (Settings, Lab scoring), Help opens modal over that dialog
    as before: a window outside it could take no input until it closed.

    When Help closes, the window it was opened from is active again (a dialog's Esc works).
    """
    came_from = QApplication.activeWindow()
    modal = QApplication.activeModalWidget()
    if modal is not None:
        dlg = HelpDialog(modal, title, source_path=source_path, anchor=anchor, lang=lang)
        dlg.came_from = came_from
        dlg.exec()
        dlg.deleteLater()
        return dlg
    dlg = getattr(owner, "_help_window", None)
    if dlg is not None and sip.isdeleted(dlg):
        dlg = None
    if dlg is not None and (dlg.lang, dlg.source_path) != (lang, source_path):
        dlg.close()                   # the language changed since: Help is built again in it
        dlg.deleteLater()
        dlg = None
    if dlg is None:
        dlg = HelpDialog(owner, title, source_path=source_path, anchor=anchor, lang=lang)
        dlg.setModal(False)
        owner._help_window = dlg
    elif anchor:
        dlg.go_to(anchor)
    if came_from is not dlg:          # F1 in Help itself keeps the window it was opened from
        dlg.came_from = came_from
    if dlg.isMinimized():
        dlg.showNormal()
    dlg.show()
    dlg.raise_()
    dlg.activateWindow()
    return dlg
