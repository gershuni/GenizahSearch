# -*- coding: utf-8 -*-
"""Take the pictures of Help from the desktop program itself, in English and in Hebrew.

The same scenes as the website's (``scripts/build_help_pictures.py``, whose rule about photographs holds
here too), of the program's own windows. A picture is what a window paints of itself, so no window comes
up on the screen and nothing else on it can stand in the picture:

    python scripts/build_help_pictures_desktop.py --index C:/path/to/index            # all of them
    python scripts/build_help_pictures_desktop.py --index C:/path/to/index gap tools  # these

*--index* is the folder with the search index (``tantivy_db`` and ``browse_map.pkl``), only read. The
settings, the lists, the session and the sign-in of the program are a new empty folder's: the program
must not sign in with the account saved on this computer, whose lists it would offer to synchronize with
none, so it stops when it finds itself signed in. The switches of what is shown (measuring, the gap tool, places of words) are set here; the data
files are found as the program finds them. Look at each picture before you keep it.
"""
from __future__ import annotations

import argparse
import ctypes
import os
import pickle
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / 'scripts')]

import build_help_pictures as web  # noqa: E402 - the manuscripts, the names over a picture, the sizes

LANGS = web.LANGS
SWITCHES = ('IMAGE_SCALE_ENABLED', 'GAP_TOOL_ENABLED', 'WORD_POSITIONS_ENABLED')

#: The program's copies of the National Library's lists of images, of which the pictures' program has its own copies.
LISTS = ('nli_cache.pkl', 'nli_metadata.db', 'nli_fl_ids.db')
#: What the program asks or fetches as it starts, left out here.
QUIET = ('_catalog_start_async_refresh', '_maybe_show_first_run_prompt', '_show_citation_reminder',
         '_offer_index_rebuild', '_run_startup_telemetry_coordinator', '_start_restored_lists_sync')


def unseen() -> Any:
    """Keeps every window of the program off the screen, its questions among them."""
    from PyQt6.QtCore import QEvent, QObject, Qt
    from PyQt6.QtWidgets import QWidget

    class Unseen(QObject):
        def eventFilter(self, watched: Any, event: Any) -> bool:  # noqa: N802 - Qt API
            if event.type() == QEvent.Type.Polish and isinstance(watched, QWidget) and watched.isWindow():
                watched.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen, True)
            return False
    return Unseen()


class Shot:
    """The program in one language, with what the scenes need of it."""

    def __init__(self, lang: str, index: Path, folder: str, readings: Path | None):
        from shared.whats_new_stops import DESKTOP
        self.lang, self.index = lang, index
        settings = {'telemetry_never_ask': True, 'tips_off': True, 'telemetry_enabled': False,
                    'used_new_controls': sorted({name for stop in DESKTOP for name in stop.mark})}
        for name, value in (('config.pkl', settings), ('lang.pkl', lang)):
            with open(os.path.join(folder, name), 'wb') as file:
                pickle.dump(value, file)
        # HOME: where the sign-in is kept (desktop/supabase_corrections_client.py). Before anything of the program.
        for name in LISTS:                  # which image is of which page, when the National Library does not answer
            if (index / name).is_file():
                shutil.copy2(index / name, folder)
        os.environ.update({'GENIZAH_INDEX_DIR': folder, 'USERPROFILE': folder, 'HOME': folder, **dict.fromkeys(SWITCHES, '1')})
        from shared.config import Config
        assert os.path.samefile(Config.INDEX_DIR, folder)
        Config.BROWSE_MAP = str(index / 'browse_map.pkl')

        from PyQt6.QtCore import Qt
        from PyQt6.QtWidgets import QApplication, QDialog, QMessageBox
        import genizah_app
        from desktop import first_run_data, theme
        from desktop.editions_index import EditionsIndex
        from desktop.qt_translations import install_qt_translations
        from desktop.readings_index import ReadingsIndex
        from shared import new_readings, readings_data
        from genizah_core import JoinsManager, MetadataManager, SearchEngine, VariantManager
        self.app = QApplication([])
        self.app.styleHints().setColorScheme(Qt.ColorScheme.Light)
        self.app.setStyle(theme.fusion())
        theme.apply(self.app)
        if lang == 'he':
            self.app.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
        self._names = install_qt_translations(self.app, lang)
        self._unseen = unseen()
        self.app.installEventFilter(self._unseen)
        genizah_app.GenizahGUI.start_background_init = lambda _self: None
        for name in QUIET:
            setattr(genizah_app.GenizahGUI, name, lambda _self, *_a, **_kw: None)
        for index_of in (EditionsIndex, ReadingsIndex):          # they would be built in the new folder
            index_of.check = lambda _self, *_a, **_kw: None
        for kind in (QDialog, QMessageBox):         # nobody is there to answer what is asked: it is as if it was closed
            kind.exec = lambda asked, *_a: print('not asked:', asked.windowTitle()) or 0
        first_run_data.offer_setup = lambda *_a, **_kw: None
        JoinsManager.start_background_sync = lambda *_a, **_kw: None
        self.window = genizah_app.GenizahGUI()
        if getattr(self.window.corrections_client, 'current_user', None):
            raise SystemExit('the program is signed in: no pictures are taken with an account')
        self.show(self.window, 1360, 860)
        meta, variants = MetadataManager(), VariantManager()
        engine = SearchEngine(meta, variants, index_path=str(index / 'tantivy_db'), build_fl_index=False)
        if (index / 'Editions').is_dir():
            engine.attach_editions(str(index / 'Editions'))
        if readings is not None:            # MiDRASH-Dicta's texts, whose lines have their places on the image
            read, leaf = readings_data.open_generation(new_readings.readings_dir(), str(readings), meta, variants)
            engine.install_readings(leaf)
            new_readings.install(read)
        self.window.on_startup_finished(meta, variants, engine, None)
        self.wait(1)
        self.window._startup_work.open_gate()
        self.until(lambda: self.window._startup_work.done, 120)          # shelfmarks and titles are read by then

    def show(self, window: Any, wide: int, tall: int) -> None:
        """Show *window* to the program alone: it is laid out and painted, and nothing comes up on the screen."""
        window.resize(wide, tall)
        window.show()
        self.wait(.2)

    def wait(self, seconds: float) -> None:
        from PyQt6.QtTest import QTest
        QTest.qWait(int(seconds * 1000))

    def until(self, true: Callable[[], Any], most: float = 60) -> None:
        end = time.time() + most
        while not true():
            if time.time() > end:
                raise TimeoutError('what the picture waits for did not come')
            self.wait(.05)


    def says(self, text: str) -> str:
        """*text* as the program has it on the screen."""
        from shared.genizah_translations import TRANSLATIONS
        return TRANSLATIONS.get(text, text) if self.lang == 'he' else text

    def browse(self, sys_id: str, page: int) -> Any:
        """Browse at an image of a manuscript, once it is there. Its viewer."""
        from desktop.browse_hit import opening_at
        window = self.window
        self.show(window, 1790, 830)            # the image has 42% of it, enough for its tools' rows
        found = window.searcher.get_browse_page(sys_id, p_num=page) or {}
        with opening_at(window, page):
            window.open_result_in_browse({'sys_id': sys_id, 'raw_header': found.get('full_header'), 'full_header': found.get('full_header')})
        viewer = window.browse_viewer
        self.until(lambda: self.has_photograph(viewer.scroll_area, sys_id))
        self.wait(3)
        return viewer

    @staticmethod
    def has_photograph(view: Any, sys_id: str) -> bool:
        if sys_id not in web.penn():
            raise SystemExit(f'not a manuscript of Penn: {sys_id}')
        return view._pixmap is not None and view._pixmap.width() > 400

    def drag(self, scale: Any, start: tuple[float, float], end: tuple[float, float]) -> None:
        """Drag on the photograph; the points are parts of its width and height."""
        from PyQt6.QtCore import Qt
        from PyQt6.QtTest import QTest
        port, left = scale.view.viewport(), Qt.MouseButton.LeftButton
        a, b = (scale.to_view((x, y / scale.aspect)).toPoint() for x, y in (start, end))
        QTest.mousePress(port, left, pos=a)
        for part in (.3, .7, 1):
            QTest.mouseMove(port, a + (b - a) * part)
            self.wait(.05)
        QTest.mouseRelease(port, left, pos=b)
        self.wait(.4)

    def press(self, scale: Any, at: tuple[float, float]) -> None:
        self.drag(scale, at, at)

    @staticmethod
    def grab(widget: Any, down: int = 0) -> Any:
        """*widget* as it is drawn; *down*: only so much of it from the top."""
        shown = widget.rect()
        return widget.grab(shown.adjusted(0, 0, 0, down - shown.height()) if down else shown)


# ------------------------------------------------------------------ the scenes

def measure(shot: Shot) -> Any:
    """A line of writing measured, after the scale was set on the ruler in the photograph."""
    viewer = shot.browse(web.RULER, 2)
    scale = viewer.image_scale
    tool = next(tool for tool in scale.tools if tool.name == 'measure')
    tool.ask_scale()
    shot.drag(scale, (.728, .163), (.967, .163))
    tool.row.typed.setText('6')
    tool.set_by_hand()
    tool.turn_on()
    shot.until(lambda: tool.lines.lines, 40)
    shot.press(scale, (.80, .535))
    return shot.grab(viewer)


def gap(shot: Shot) -> Any:
    """Words tried in a hole, over the photograph."""
    viewer = shot.browse(web.GENESIS, 3)
    scale = viewer.image_scale
    tool = next(tool for tool in scale.tools if tool.name == 'gap')
    tool.turn_on()
    shot.wait(1)
    shot.drag(scale, (.615, .425), (.70, .425))
    tool.row.typed.setText('בלל')
    shot.wait(1)
    return shot.grab(viewer)


def tools(shot: Shot) -> Any:
    """The tools over an image in Browse, each with its name."""
    from PyQt6.QtWidgets import QAbstractButton
    viewer = shot.browse(web.GENESIS, 3)
    for tool in viewer.image_scale.tools:
        tool.turn_off()
    viewer.scroll_area.fit_zoom()
    shot.wait(.5)
    view = viewer.scroll_area
    top = view.mapTo(viewer, view.rect().topLeft()).y()
    row = [button for button in viewer.findChildren(QAbstractButton) if button.isVisible() and not button.text()
           and button.mapTo(viewer, button.rect().center()).y() < top]
    rtl = shot.lang == 'he'
    places = sorted(((button.mapTo(viewer, button.rect().center()), button.accessibleName() or button.toolTip()) for button in row),
                    key=lambda one: one[0].x(), reverse=not rtl)
    middle = view.mapTo(viewer, view.rect().center()).x()
    return named(shot.grab(viewer), [(at.x(), at.y() + 9, top + 26 + 27 * n, name.split('\n')[0], 'end' if at.x() > middle else 'start')
                                     for n, (at, name) in enumerate(places)])


def _scale_by_hand(shot: Shot, sys_id: str, top: float, bottom: float, millimetres: float) -> None:
    """The scale of a leaf's photograph, by the leaf's height as the catalogue has it: it holds in the lab too."""
    scale = shot.browse(sys_id, 1).image_scale
    scale.set_by_hand(millimetres / ((bottom - top) / scale.aspect))


def _kept_images(shot: Shot, sys_ids: list) -> None:
    """Small images that a copy of the website on this computer has kept, for when the National Library does not
    answer: put where the program keeps its own."""
    from desktop.image_loader import cache_path_for
    from desktop.joins_workers import page_picture_url
    for sys_id in sys_ids:
        kept = next((shot.index / 'nli_thumbs').glob(f'w300/*/{sys_id}_s1_p0.jpg'), None)
        mine = cache_path_for(page_picture_url(shot.window.searcher, shot.window.meta_mgr, sys_id, 1))
        if kept and mine and not Path(mine).exists():
            Path(mine).parent.mkdir(exist_ok=True)
            shutil.copy2(kept, mine)


def _lab(shot: Shot) -> Any:
    """The lab on the prayer book's leaf, with the results of Penn alone."""
    shot.window.open_joins_workbench({'sys_id': web.PRAYERS, 'display': {'id': web.PRAYERS, 'shelfmark': 'Ms. Genizah 226'}})
    lab = shot.window._join_workbench
    shot.show(lab, 1360, 860)
    pane = lab._candidate_pane
    shot.until(lambda: pane.results, 60)
    shot.wait(2)
    _kept_images(shot, [c.sys_id for c in pane.results if c.sys_id in web.penn()][:20])
    pane.facet_chosen['libraries'] = {c.library_code for c in pane.results if c.sys_id in web.penn()}
    pane.apply_filters()
    shot.wait(8)
    return lab


def results(shot: Shot) -> Any:
    """The lab: the fragment, the ways to look for its other piece, and what one of them found."""
    return shot.grab(_lab(shot))


def compare(shot: Shot) -> Any:
    """Two leaves side by side at one scale."""
    _scale_by_hand(shot, web.PRAYERS, .043, .968, 203)
    _scale_by_hand(shot, web.PRAYERS_MATE, .021, .954, 204)
    lab = _lab(shot)
    lab._candidate_pane.open_compare(0)
    window = next(w for w in shot.app.topLevelWidgets() if type(w).__name__ == 'CompareDialog')
    shot.show(window, 1360, 900)
    shot.until(lambda: all(shot.has_photograph(side.pages.scroll_area, side.pages.sys_id) for side in (window.anchor, window.found)))
    shot.wait(4)
    return shot.grab(window)


def puzzle(shot: Shot) -> Any:
    """Two leaves of one book on the Puzzle, a line of each drawn on to where the other's lies."""
    from PyQt6.QtCore import QPointF, Qt
    from PyQt6.QtTest import QTest
    shot.window._open_puzzle_window()
    window = shot.window._puzzle_window
    shot.show(window, 1200, 800)
    leaves = []
    for sys_id, name in ((web.PRAYERS, 'Ms. Genizah 226'), (web.PRAYERS_MATE, 'Ms. Genizah 225')):
        assert sys_id in web.penn()
        window._add_resolved_shelfmark(sys_id, name)
        shot.until(lambda sys_id=sys_id: any(key[0] == sys_id for key in window._fragment_items), 40)
        leaves.append(next(item for key, item in window._fragment_items.items() if key[0] == sys_id))
    shot.wait(1)
    window.true_size.close_line()
    for item in leaves:
        window.true_size.close_mark(item)
    # As they lay open in the book, the first at the right; each is as high as the catalogue has it.
    right, left = leaves
    left.setPos(QPointF(right.pos().x() - left.sceneBoundingRect().width() - 40, right.pos().y()))
    window._fit_all_fragments()
    window.line_guides.switch.click()
    shot.wait(1)
    view = window.canvas_view
    for item, start, end in ((right, (.86, .45), (.2, .45)), (left, (.82, .452), (.22, .452))):
        window.line_guides.draw_button.click()
        box = item.sceneBoundingRect()
        a, b = (view.mapFromScene(box.left() + box.width() * x, box.top() + box.height() * y) for x, y in (start, end))
        QTest.mousePress(view.viewport(), Qt.MouseButton.LeftButton, pos=a)
        QTest.mouseMove(view.viewport(), b)
        QTest.mouseRelease(view.viewport(), Qt.MouseButton.LeftButton, pos=b)
        shot.wait(.5)
    for item in leaves:
        item.setSelected(False)
    shot.wait(.5)
    right_part = window.canvas_view.parentWidget()          # without the list of saved joins, empty here
    return shot.grab(right_part)


def result(shot: Shot) -> Any:
    """The first results of a search, and what the buttons of a row are called."""
    window = shot.window
    shot.show(window, 1080, 640)
    window.tabs.setCurrentWidget(window.search_tab)
    window.query_input.setText(web.SOUGHT)
    window.toggle_search()
    table = window.results_table
    shot.until(lambda: table.rowCount() and not window.is_searching, 60)
    shot.wait(4)
    row = table.cellWidget(0, window.COL_ACTIONS)
    row.set_buttons_visible(True)
    shot.wait(.5)
    port = table.viewport()                 # down to the eighth row, without the program's version under the table
    down = port.mapTo(window, port.rect().topLeft()).y() + table.rowViewportPosition(8)
    picture, rtl = shot.grab(window, down), shot.lang == 'he'
    buttons = sorted((b for b in row.buttons if b.isVisible()), key=lambda b: b.mapTo(window, b.rect().center()).x(), reverse=rtl)
    first = table.mapTo(window, table.viewport().rect().topLeft()).y() + table.rowHeight(0) + 60
    names = [(b.mapTo(window, b.rect().center()).x(), b.mapTo(window, b.rect().center()).y() + 6, first + 27 * n,
              (b.accessibleName() or b.toolTip()).split('\n')[0], 'end' if rtl else 'start') for n, b in enumerate(reversed(buttons))]
    return named(picture, names)


def parallel(shot: Shot) -> Any:
    """A result of Parallels Search: the text it was asked for beside the manuscript's."""
    window = shot.window
    window.tabs.setCurrentWidget(window.composition_tab)
    window.comp_text_area.setPlainText(web.SOURCE)
    shot.wait(1)
    window.btn_comp_run.click()
    shot.wait(1)
    shot.until(lambda: window.comp_tree.topLevelItemCount() and not window.is_comp_running, 60)
    shot.wait(1)
    row = window.comp_tree.topLevelItem(0)
    while row.childCount():                 # its group, the manuscript, the page
        row.setExpanded(True)
        shot.wait(.3)
        row = row.child(0)
    window.on_comp_item_double_clicked(row, 0)
    shot.until(lambda: window._result_dialog is not None, 20)
    viewer = window._result_dialog
    shot.wait(3)
    if viewer.btn_toggle_image.isChecked():     # without the photograph, which is Cambridge's
        viewer.btn_toggle_image.click()
    shot.show(viewer, 820, 640)
    texts = viewer.ms_text_splitter
    texts.setSizes([330, 110])
    shot.wait(.5)
    return shot.grab(texts)


SCENES: dict[str, Callable[[Shot], Any]] = {'tools': tools, 'measure': measure, 'gap': gap, 'results': results,
                                             'compare': compare, 'puzzle': puzzle, 'result': result, 'parallel': parallel}


def named(picture: Any, names: list) -> Any:
    """Names beside what they name, as on the website's pictures: (x, y) of the thing, how low its name stands,
    the name, and whether the name begins ('start') or ends ('end') there. In the window's own pixels."""
    from PyQt6.QtCore import QPointF, QRectF, Qt
    from PyQt6.QtGui import QColor, QFont, QFontMetricsF, QPainter, QPen
    painter = QPainter(picture)
    painter.setRenderHint(QPainter.RenderHint.Antialiasing)
    font = QFont('Segoe UI')
    font.setPixelSize(13)
    font.setWeight(QFont.Weight.DemiBold)
    painter.setFont(font)
    for x, y, low, _text, _side in names:
        for colour, wide in (('#1f2937', 3.4), ('#fbbf24', 1.8)):
            painter.setPen(QPen(QColor(colour), wide))
            painter.drawLine(QPointF(x, y), QPointF(x, low))
        painter.setPen(QPen(QColor('#1f2937'), 1))
        painter.setBrush(QColor('#fbbf24'))
        painter.drawEllipse(QPointF(x, y), 3.2, 3.2)
    for x, _y, low, text, side in names:
        wide = QFontMetricsF(font).horizontalAdvance(text) + 18
        box = QRectF(x - 8 if side == 'start' else x + 8 - wide, low - 11, wide, 22)
        painter.setPen(QPen(QColor('#b45309'), 1.5))
        painter.setBrush(QColor('#ffffff'))
        painter.drawRoundedRect(box, 5, 5)
        painter.setPen(QColor('#1f2937'))
        painter.drawText(box, Qt.AlignmentFlag.AlignCenter, text)
    painter.end()
    return picture


def as_image(picture: Any) -> Any:
    """A picture of Qt's as Pillow's."""
    import io

    from PIL import Image
    from PyQt6.QtCore import QBuffer, QIODevice
    kept = QBuffer()
    kept.open(QIODevice.OpenModeFlag.WriteOnly)
    picture.save(kept, 'PNG')
    return Image.open(io.BytesIO(bytes(kept.data())))


def take(lang: str, names: list[str], index: Path, readings: Path | None, out: Path, folder: str) -> None:
    """The pictures of one language: the program is opened once for them all."""
    shot = Shot(lang, index, folder, readings)
    for name in names:
        try:
            file = out / f'desktop-{name}-{lang}.jpg'
            web.keep(as_image(SCENES[name](shot)), file)
            print(f'{file.name}: {file.stat().st_size // 1024} KB', flush=True)
        except Exception as wrong:  # noqa: BLE001 - one picture that failed must not stop the others
            print(f'{lang} {name}: {type(wrong).__name__}: {wrong}', flush=True)
    # Ended from outside: as it leaves by itself, the program waits for the threads that still read the index.
    ctypes.windll.kernel32.TerminateProcess(ctypes.c_void_p(-1), 0)


def main() -> int:
    given = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    given.add_argument('scenes', nargs='*')
    given.add_argument('--index', type=Path, required=True)
    given.add_argument('--readings', type=Path, help="MiDRASH-Dicta's readings.db; its index is where GENIZAH_READINGS_DIR says")
    given.add_argument('--lang', choices=LANGS)
    given.add_argument('--folder', help=argparse.SUPPRESS)
    given.add_argument('--out', type=Path, default=web.PICTURES)
    asked = given.parse_args()
    asked.out.mkdir(parents=True, exist_ok=True)
    if asked.folder:
        take(asked.lang, asked.scenes or list(SCENES), asked.index, asked.readings, asked.out, asked.folder)
    again = [sys.executable, __file__, *asked.scenes, '--index', str(asked.index), '--out', str(asked.out),
             *(['--readings', str(asked.readings)] if asked.readings else [])]
    failed = 0
    for lang in [asked.lang] if asked.lang else LANGS:      # each a program of its own, with a folder of its own
        with tempfile.TemporaryDirectory(prefix='help-pictures-', ignore_cleanup_errors=True) as folder:
            failed |= subprocess.run([*again, '--lang', lang, '--folder', folder], check=False).returncode
    return failed


if __name__ == '__main__':
    raise SystemExit(main())
