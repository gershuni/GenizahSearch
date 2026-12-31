# -*- coding: utf-8 -*-
"""The manuscript beside an item of the desktop's Community tab: its text, what is known about it, or its image
(desktop/community_manuscript.py), over the stand-ins of tests/community_window.py."""
import sys
import threading
from types import SimpleNamespace

import pytest
from PyQt6.QtCore import QObject, QPoint, QRect, Qt, pyqtSignal
from PyQt6.QtGui import QPalette

import genizah_core
from desktop import community_manuscript, dialogs_scholarly, page_versions
from desktop.community_manuscript import IMAGE, INFO, TEXT, Manuscript
from desktop.community_parts import Title
from desktop.community_pictures import PANE, Pictures
from desktop.info_pane import InfoPane
from desktop.widgets.icons import icon
from shared.manuscript_info import Info
from tests.community_fakes import ME, MS_A, MS_B, MS_C, MS_D, NAMES, Db, correction, note, post, refuse_real_clients
from tests.community_window import APP, UI, Window, close, make_client, pump, read, settle, without_pictures

pytestmark = pytest.mark.gui
LOCAL = '970000000000000123'
SWITCH = {TEXT: 'Text', INFO: 'Info', IMAGE: 'Image'}


class Reader(QObject):
    """In the place of the threads that read a page's editions and corrections; the test answers for them."""
    finished_signal = pyqtSignal(str, list, dict)
    error_signal = pyqtSignal(str, str)
    done = pyqtSignal(object)
    made: list = []

    def __init__(self, *what):
        super().__init__()
        self.what, self.dropped = what, False
        self.made.append(self)

    def start(self):
        pass


class Pages:
    """The index: every manuscript has three pages, page 3 of MS_A no text."""
    def __init__(self):
        self.asked, self.held = [], {}

    def get_browse_page(self, sys_id, p_num=1, volume_ie=None, absolute_index=None):
        self.asked.append((sys_id, p_num, volume_ie, threading.current_thread() is UI))
        if p_num in self.held:
            assert self.held[p_num].wait(5)
        if (sys_id, p_num) == (MS_A, 3):
            return {'p_num': 2, 'total_pages': 3, 'text': 'the page before it', 'full_header': ''}
        return {'p_num': p_num, 'total_pages': 3, 'text': f'{NAMES.get(sys_id)} עמוד {p_num}', 'uid': f'{sys_id}_{p_num}',
                'full_header': f'{sys_id}_IE1_P{p_num}_FL{p_num}'}


@pytest.fixture(autouse=True)
def no_exception_in_a_qt_callback(monkeypatch):
    raised = []
    monkeypatch.setattr(sys, 'excepthook', lambda *exc: raised.append(exc))
    yield
    assert raised == [], [str(e[1]) for e in raised]


@pytest.fixture
def images(monkeypatch):
    images = {(MS_A, 2): (2, 3), (MS_A, 3): (3, 3), (MS_A, 1): (1, 3), (MS_B, None): (1, 1), (MS_C, 1): (1, 1), (MS_D, 1): (1, 2)}
    without_pictures(monkeypatch, images)
    return images


@pytest.fixture
def make(tmp_path, monkeypatch, images):
    refuse_real_clients(monkeypatch)
    Reader.made = []
    monkeypatch.setattr(page_versions, 'PageSources', Reader)
    monkeypatch.setattr(page_versions, 'CorrectionsReader', Reader)
    monkeypatch.setattr(page_versions, '_retire_worker', lambda worker, *_signals: setattr(worker, 'dropped', True))
    told = []

    def known(sys_id, **more):
        told.append((sys_id, sorted(name for name in more if more[name]), threading.current_thread() is UI))
        return Info(sys_id)
    monkeypatch.setattr(community_manuscript, 'InfoPane', lambda **kw: InfoPane(read=known, **kw))
    db = Db(discoveries=[
                post(1, title='A question', type='question', shelfmarks=[{'document_id': MS_A, 'shelfmark': NAMES[MS_A], 'page_number': 2},
                                                                         {'document_id': MS_B}]),
                post(2, title='No such manuscript here', user_id=ME, shelfmarks=[{'shelfmark': 'X 1'}])],
            corrections=[correction(5, MS_C, 1)],
            comments=[note(9, MS_D, content='Bound upside down'), note(10, LOCAL, content='In my own file')])
    made = []

    def build(size=(1300, 800)):
        window = Window(make_client(tmp_path, monkeypatch, db))
        window.searcher, window.told = Pages(), told
        window.enriched = []

        def enrich(sys_id):
            window.enriched.append((sys_id, threading.current_thread() is UI))
            return {'title': 'חיבור', 'marc': {}}
        for name, answer in dict(enrich_metadata=enrich, get_part_for_folio=lambda _sid: 'part', get_part_metadata=lambda _part: {'title': 'A part'},
                                 codico_mgr=SimpleNamespace(get_part_display_name=lambda part: f'the {part}')).items():
            setattr(window.meta_mgr, name, answer)
        window.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen)
        window.resize(*size)
        window.tabs.setCurrentWidget(window.community_tab)
        window.show()
        read(window)
        made.append(window)
        return window
    yield build
    for window in made:
        close(window)
    db.release()


def choose(window, key):
    tab = window.community_tab
    assert tab.list.choose(key), f'{key} is not in {[row.key for row in tab.list.rows()]}'
    settle()
    return tab._pane.findChild(Manuscript)


def turn(manuscript, side):
    manuscript.sides[side].click()
    settle()


def seen(manuscript):
    """Which of the three has the place, and which button is on."""
    panes = {TEXT: manuscript.words, INFO: manuscript.info, IMAGE: manuscript.view}
    [on] = [side for side, made in manuscript.sides.items() if made.isChecked()]
    return [side for side, pane in panes.items() if pane is not None and pane.isVisible()], on


def said(manuscript):
    return manuscript.words.text.toPlainText()


def top_of(widget, window):
    return widget.mapTo(window, QPoint(0, 0)).y()


# -- its place in the pane, and its arrows ---------------------------------------------------------------

@pytest.mark.parametrize('key', [('post', 1), ('correction', 5), ('note', 9)])
def test_the_manuscript_begins_at_the_top_beside_the_title(make, key):
    window = make()
    manuscript = choose(window, key)
    pane = window.community_tab._pane
    title = pane.findChild(Title)
    assert top_of(manuscript, window) - top_of(pane, window) <= 8, 'there is room over the manuscript'
    assert top_of(manuscript.view, window) <= top_of(title, window) + title.height() + 20
    across = [QRect(w.mapTo(window, QPoint(0, 0)), w.size()) for w in (title, manuscript)]
    assert across[0].right() <= across[1].left(), 'the title runs over the manuscript'


@pytest.mark.parametrize('lang', ['en', 'he'])
def test_the_arrows_point_the_way_the_pages_go(make, monkeypatch, lang):
    """Drawn, and not the letters "‹" and "›", which a line that runs from the right turns round."""
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', lang)
    APP.setLayoutDirection(Qt.LayoutDirection.RightToLeft if lang == 'he' else Qt.LayoutDirection.LeftToRight)
    try:
        manuscript = choose(make(), ('post', 1))
        names = {side: icon(f'chevron_{side}', manuscript._prev, manuscript.palette().color(QPalette.ColorRole.ButtonText).name())
                 .pixmap(24, 24).toImage().createAlphaMask() for side in ('left', 'right')}
        assert names['left'] != names['right']

        def way(button):
            assert button.text() == ''
            return [side for side, drawn in names.items() if button.icon().pixmap(24, 24).toImage().createAlphaMask() == drawn]
        back, on = (['right'], ['left']) if lang == 'he' else (['left'], ['right'])
        assert (way(manuscript._prev), way(manuscript._next)) == (back, on)
        first, second = (manuscript._prev, manuscript._next)[::-1 if lang == 'he' else 1]
        assert first.mapTo(manuscript, QPoint(0, 0)).x() < second.mapTo(manuscript, QPoint(0, 0)).x()
    finally:
        APP.setLayoutDirection(Qt.LayoutDirection.LeftToRight)


# -- which of the three ----------------------------------------------------------------------------------

def test_the_image_comes_first_and_the_choice_stays_for_the_next_item(make):
    window = make()
    manuscript = choose(window, ('post', 1))
    assert [made.text() or made.accessibleName() for made in manuscript.sides.values()] == list(SWITCH.values())
    assert seen(manuscript) == ([IMAGE], IMAGE)
    assert not window.searcher.asked and not window.told, 'read before it was asked for'
    for side in (TEXT, INFO, IMAGE, TEXT):
        turn(manuscript, side)
        assert seen(manuscript) == ([side], side)
    other = choose(window, ('correction', 5))
    assert other is not manuscript and seen(other) == ([TEXT], TEXT) and said(other).endswith('עמוד 1')


def test_what_is_not_a_manuscript_of_the_genizah_has_its_image_alone(make):
    """A shelfmark that nothing was found for, and a file of the reader's own library."""
    window = make()
    turn(choose(window, ('post', 1)), TEXT)
    for key in (('post', 2), ('note', 10)):
        manuscript = choose(window, key)
        assert not manuscript._switch.isVisible() and seen(manuscript) == ([IMAGE], IMAGE)
    assert seen(choose(window, ('note', 9))) == ([TEXT], TEXT), 'the choice was lost on the way'


# -- the text --------------------------------------------------------------------------------------------

def test_the_text_is_the_pages_own_and_goes_with_the_arrows(make):
    window = make()
    manuscript = choose(window, ('post', 1))
    turn(manuscript, TEXT)
    assert said(manuscript) == f'{NAMES[MS_A]} עמוד 2'
    assert window.searcher.asked == [(MS_A, 2, None, False)], 'read again, or on the window\'s thread'
    assert manuscript.words.versions.combo.isVisible() and 'MiDRASH-v0.8' in manuscript.words.versions.combo.currentText()
    manuscript._prev.click()
    settle()
    assert said(manuscript) == f'{NAMES[MS_A]} עמוד 1' and 'image 1 of 3' in manuscript._count.full_text


def test_a_page_with_no_text_says_so_and_never_shows_another_pages(make, monkeypatch):
    window = make()
    manuscript = choose(window, ('post', 1))
    turn(manuscript, TEXT)
    manuscript._next.click()
    settle()
    assert said(manuscript) == 'Loading...', 'its editions have not been read yet'
    assert not manuscript.words.versions.combo.isVisible(), 'a version is named where there is no text'
    sources = [one for one in Reader.made if not one.dropped and len(one.what) == 4 and one.what[1] == 3][0]
    sources.finished_signal.emit(MS_A, [], {})
    assert said(manuscript) == 'This page has no transcription here.' and not manuscript.words.versions.combo.isVisible()
    manuscript.words.versions.chosen.emit('an edition', True)
    assert said(manuscript) == 'an edition' and manuscript.words.versions.combo.isVisible()


def test_a_late_answer_is_not_shown_under_another_page(make):
    window = make()
    manuscript = choose(window, ('post', 1))
    window.searcher.held = {2: threading.Event()}
    manuscript.sides[TEXT].click()
    manuscript._prev.click()                            # page 1, before page 2 was read
    assert said(manuscript) == 'Loading...'
    assert pump(lambda: said(manuscript).endswith('עמוד 1')), 'page 1 waited for page 2'
    window.searcher.held[2].set()
    settle()
    assert said(manuscript) == f'{NAMES[MS_A]} עמוד 1'


def test_until_it_is_known_which_image_opens_the_last_text_does_not_stay(make, images, monkeypatch):
    """Another manuscript of the post, of which no image is named: the library is asked which is its first."""
    window = make()
    manuscript = choose(window, ('post', 1))
    turn(manuscript, TEXT)
    there = Pictures.get
    monkeypatch.setattr(Pictures, 'get', lambda self, what, width=0: None if getattr(what, 'sys_id', '') == MS_B else there(self, what, width))
    manuscript.chips[1].click()
    settle()
    assert said(manuscript) == 'Loading...' and window.searcher.asked[-1][0] == MS_A
    monkeypatch.setattr(Pictures, 'get', there)
    manuscript._came(Pictures.key(manuscript.place, PANE))
    settle()
    assert said(manuscript) == f'{NAMES[MS_B]} עמוד 1'


def test_where_the_library_does_not_answer_the_pages_can_still_be_turned(make, images):
    images.clear()
    manuscript = choose(make(), ('post', 1))
    assert not manuscript._arrows.isVisible()
    turn(manuscript, TEXT)
    assert manuscript._arrows.isVisible() and 'image 2 of 3' in manuscript._count.full_text
    manuscript._prev.click()
    settle()
    assert said(manuscript) == f'{NAMES[MS_A]} עמוד 1'


def test_another_item_lets_go_of_what_is_still_read(make):
    window = make()
    turn(choose(window, ('post', 1)), TEXT)
    before = list(Reader.made)
    assert before and not any(one.dropped for one in before)
    choose(window, ('note', 9))
    assert all(one.dropped for one in before)


# -- what is known ---------------------------------------------------------------------------------------

def test_info_is_told_what_browse_tells_it(make):
    window = make()
    manuscript = choose(window, ('post', 1))
    pages = []
    turn(manuscript, INFO)
    assert window.enriched == [(MS_A, False)], 'the record was asked for on the window\'s thread'
    assert (MS_A, ['meta', 'part', 'part_name', 'title'], False) in window.told
    assert manuscript.info._page == (2, 3)
    manuscript.info.show_page = lambda *at: pages.append(at)
    manuscript._prev.click()
    settle()
    assert pages[-1] == (1, 3, None) and len(window.enriched) == 1, 'asked again for the same manuscript'
    manuscript.chips[1].click()
    settle()
    assert window.enriched[-1] == (MS_B, False) and manuscript.info._known['sys_id'] == MS_B


def test_what_is_pressed_in_info_leads_where_it_does_in_browse(make, monkeypatch):
    window, went = make(), []
    window._search_by_pgp_tag = lambda tag: went.append(tag)
    window._navigate_to_catalog_browse = lambda **kw: went.append(kw)
    window._emit_feature_opened = lambda **kw: went.append(kw)
    monkeypatch.setattr(dialogs_scholarly, 'FjmsCatalogDialog', lambda detail, **kw: SimpleNamespace(
        exec=lambda: went.append((detail, kw['sys_id'], kw['shelfmark']))))
    manuscript = choose(window, ('post', 1))
    turn(manuscript, INFO)
    manuscript.info._follow('tag', 'wine')
    manuscript.info._follow('domain', 'Tosefta')
    manuscript.info._compare({'records': []})
    assert went == ['wine', {'domain': 'Tosefta'}, {'dialog_name': 'fjms_catalog'}, ({'records': []}, MS_A, NAMES[MS_A])]
