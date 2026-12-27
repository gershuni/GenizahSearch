# -*- coding: utf-8 -*-
"""The "Comment or ask" window and the form of a post (desktop/community_share.py), and every way in to them:
Browse, the Manuscript Viewer, the search results' menu, the comments window and the Community tab.

The client is the real one over a stand-in database (tests/community_fakes.py): no test reaches the live one.
"""
import dataclasses
import re
import sys
import threading
import types

import pytest
from PyQt6.QtCore import QEvent, QObject, Qt
from PyQt6.QtWidgets import QCheckBox, QComboBox, QDialog, QLabel, QMainWindow, QMessageBox, QWidget

import genizah_app
import genizah_core
from desktop import community_actions as actions
from desktop import community_share as share_module
from desktop import corrections_ui, result_dialog
from shared import shelfmark_tree_details
from shared.community import FINDING, IDENTIFICATION, QUESTION, Place, places_of
from shared.community_words import COMMENT
from tests.community_fakes import ME, MS_A, MS_B, NAMES, OTHER, Db, note, post, refuse_real_clients
from tests.community_window import APP, UI, Catalogue, Window, answered, close, make_client, read, settle, without_pictures

pytestmark = pytest.mark.gui


@pytest.fixture(autouse=True)
def no_exception_in_a_qt_callback(monkeypatch):
    raised = []
    monkeypatch.setattr(sys, 'excepthook', lambda *exc: raised.append(exc))
    yield
    assert raised == [], [str(e[1]) for e in raised]


@pytest.fixture
def db(monkeypatch):
    refuse_real_clients(monkeypatch)
    without_pictures(monkeypatch, {})
    db = Db(discoveries=[post(1, title='Mine', user_id=ME, type='question', is_anonymous=True,
                              shelfmarks=[{'document_id': MS_A, 'shelfmark': NAMES[MS_A], 'page_number': 2, 'ie_id': 'IE20'}])],
            comments=[])
    yield db
    db.release()


@pytest.fixture
def client(tmp_path, monkeypatch, db):
    return make_client(tmp_path, monkeypatch, db)


@pytest.fixture
def said(monkeypatch):
    said = []
    monkeypatch.setattr(actions, 'say', lambda _asker, text: said.append(text))
    return said


@pytest.fixture
def window(client):
    window = Window(client)
    yield window
    for dialog in dialogs(window):
        dialog.done(0)
    close(window)


def dialogs(window):
    return [d for d in window.findChildren(QDialog) if d.isVisible()]


def opened(window):
    [dialog] = dialogs(window)
    settle()
    return dialog


def comment(window, page=2, **more):
    share_module.comment_or_ask(window, Place(MS_A, NAMES[MS_A], page, **more))
    return opened(window)


def form(window, kind=FINDING, **more):
    share_module.share(window, kind, **more)
    return opened(window)


# --- "Comment or ask" ------------------------------------------------------------------------------

def test_a_comment_is_saved_on_its_page_and_its_volume(window, db):
    dialog = comment(window, volume='IE20')
    assert dialog.this_page.isChecked() and dialog.scope.isVisibleTo(dialog)
    # The table has no column for a comment without a name, so none is offered
    assert [box.text() for box in dialog.findChildren(QCheckBox)] == ['Private comment (only visible to me)']
    dialog.text.setPlainText('  שׁלום\n')
    dialog.send.click()
    settle()
    [(act, table, values, _ids)] = db.writes
    assert (act, table) == ('insert', 'comments')
    assert values == {'author_id': ME, 'sys_id': MS_A, 'shelfmark': NAMES[MS_A], 'page_number': 2, 'content': 'שׁלום',
                      'scope': 'page', 'is_public': True, 'parent_id': None, 'ie_id': 'IE20'}
    assert dialogs(window) == [] and window.said() == 'Comment submitted successfully'
    assert db.on(UI) == []


def test_a_private_comment_on_the_whole_manuscript_names_no_page_nor_volume(window, db):
    dialog = comment(window, volume='IE20')
    dialog.whole.click()
    dialog.private.click()
    dialog.text.setPlainText('Bound with others')
    dialog.send.click()
    settle()
    values = db.writes[0][2]
    assert (values['scope'], values['page_number'], values['is_public']) == ('manuscript', None, False) and 'ie_id' not in values


def test_a_comment_from_a_result_without_a_page_is_on_the_manuscript(window, db):
    dialog = comment(window, page=None)
    assert dialog.whole.isChecked() and not dialog.scope.isVisibleTo(dialog)
    dialog.text.setPlainText('x')
    dialog.send.click()
    settle()
    assert db.writes[0][2]['scope'] == 'manuscript'


def test_an_empty_comment_is_not_sent_and_one_that_failed_stays(window, db, said):
    dialog = comment(window)
    dialog.send.click()
    assert said == ['Write something first.']
    dialog.text.setPlainText('x')
    db.broken = {'comments'}
    dialog.send.click()
    settle()
    assert said[-1] == 'It could not be saved. Try again later.' and dialogs(window) == [dialog] and dialog.send.isEnabled()


@pytest.mark.parametrize('open_one', [comment, lambda window: form(window, places=(Place(MS_A, NAMES[MS_A]),))])
def test_what_is_being_sent_cannot_be_written_in_meanwhile(window, db, said, open_one):
    """The window goes away once it is sent, and what was typed since went with it."""
    dialog = open_one(window)
    fields = [field for field in (dialog.text, getattr(dialog, 'title', None), getattr(dialog, 'private', None),
                                  getattr(dialog, 'anonymous', None), dialog.choices.buttons[QUESTION]) if field is not None]
    dialog.text.setPlainText('x')
    if hasattr(dialog, 'title'):
        dialog.title.setText('A title')
    db.broken = {'comments', 'discoveries'}
    db.hold()
    dialog.send.click()
    assert not any(field.isEnabled() for field in fields)
    db.release()
    settle()
    assert said and all(field.isEnabled() for field in fields) and dialog.text.toPlainText() == 'x'


def test_a_saved_comment_shows_on_a_tab_that_was_read_and_a_tab_that_was_not_asks_nothing(window, db):
    def write():
        dialog = comment(window)
        dialog.text.setPlainText('New here')
        dialog.send.click()
        settle()
    write()
    assert db.asked('select comments') == []
    read(window)
    write()
    answered(window)
    assert sum('New here' in row.lead for row in window.community_tab.list.rows()) == 2


@pytest.mark.parametrize('kind', [QUESTION, FINDING])
def test_a_question_or_a_finding_goes_on_to_the_form_with_the_manuscript_and_the_words(window, db, kind):
    dialog = comment(window, volume='IE20')
    dialog.text.setPlainText('What is this?')
    dialog.choices.buttons[kind].click()
    assert not dialog.send.isVisibleTo(dialog) and not dialog.private.isVisibleTo(dialog) and dialog.goes_on.isVisibleTo(dialog)
    dialog.go_on.click()
    next_ = opened(window)
    assert isinstance(next_, share_module.ShareWindow) and next_.choices.chosen() == kind
    assert next_.places == [Place(MS_A, NAMES[MS_A], 2, 'IE20')] and next_.text.toPlainText() == 'What is this?'
    assert db.writes == []


def test_a_library_of_ones_own_has_only_comments(window):
    share_module.comment_or_ask(window, Place('970000000000000001', 'My file', 1))
    dialog = opened(window)
    assert not dialog.choices.isVisibleTo(dialog) and dialog.kind == COMMENT


def test_what_was_written_is_not_lost_by_a_slip(window, monkeypatch):
    asked = []
    monkeypatch.setattr(actions, 'ask', lambda _asker, *what: asked.append(what[0]) or len(asked) > 1)
    dialog = comment(window)
    dialog.text.setPlainText('x')
    dialog.reject()
    assert dialogs(window) == [dialog]
    dialog.reject()
    assert dialogs(window) == [] and asked == ['Close without sending?'] * 2
    empty = comment(window)
    empty.reject()
    assert len(asked) == 2


def test_signed_out_neither_window_opens_before_the_way_in(window, client, monkeypatch):
    client.current_user = None
    offered = []
    monkeypatch.setattr(corrections_ui, 'signed_in', lambda _w, _c, text: offered.append(text) and False)
    share_module.comment_or_ask(window, Place(MS_A, '', 1))
    window.community_tab.ask.click()
    assert dialogs(window) == [] and offered == ['Please login to add a comment.', 'Please login to share a discovery.']


# --- the form --------------------------------------------------------------------------------------

def test_a_post_is_sent_with_its_manuscripts_and_shown_on_the_tab(window, db):
    window.community_tab.offer.click()
    dialog = opened(window)
    dialog.choices.buttons[IDENTIFICATION].click()
    dialog.take(MS_A)
    dialog.take(MS_B)
    dialog._set_page(dialog.places[1], 3)
    dialog.title.setText('  A leaf  of the Mishnah ')
    dialog.text.setPlainText('By its text')
    dialog.send.click()
    settle()
    answered(window)
    [(act, table, values, [made])] = db.writes
    assert (act, table) == ('insert', 'discoveries')
    assert values == {'user_id': ME, 'title': f'{NAMES[MS_A]}: A leaf of the Mishnah', 'content': 'By its text',
                      'type': 'identification', 'is_anonymous': False, 'shelfmarks': [
                          {'document_id': MS_A, 'shelfmark': NAMES[MS_A]},
                          {'document_id': MS_B, 'shelfmark': NAMES[MS_B], 'page_number': 3}]}
    assert places_of(values['shelfmarks'], '') == (Place(MS_A, NAMES[MS_A]), Place(MS_B, NAMES[MS_B], 3))
    tab = window.community_tab
    assert tab._row.key == ('post', made) and ('_set_active_tab', tab) in window.did and window.said() == 'Posted'
    assert db.on(UI) == []


def test_without_a_title_or_a_text_nothing_is_sent(window, db, said):
    dialog = form(window, places=(Place(MS_A, NAMES[MS_A]),))
    dialog.title.setText('Only a title')
    dialog.send.click()
    assert said == ['Please fill in title and description'] and db.writes == []


def test_an_author_edits_what_was_posted_and_its_volume_stays(window, db, monkeypatch):
    monkeypatch.setattr(genizah_core, 'get_volumes_for_sys_id', lambda _sys_id: [
        {'ie_id': 'IE10', 'suffix': 1}, {'ie_id': 'IE20', 'suffix': 2}])
    read(window)
    window.community_tab.edit_post(window.community_tab.shown.community.post(1))
    dialog = opened(window)
    assert dialog.title.text() == 'Mine' and dialog.anonymous.isChecked() and dialog.choices.chosen() == QUESTION
    assert dialog.places == [Place(MS_A, NAMES[MS_A], 2, 'IE20')] and not dialog.written()
    dialog.title.setText('Mine, but better')
    dialog._set_page(dialog.places[0], 3)
    assert dialog.written()
    dialog.send.click()
    settle()
    [(act, table, values, ids)] = db.writes
    assert (act, table, ids) == ('update', 'discoveries', [1])
    assert values == {'title': 'Mine, but better', 'is_anonymous': True, 'shelfmarks': [
        {'document_id': MS_A, 'shelfmark': NAMES[MS_A], 'page_number': 3, 'ie_id': 'IE20'}]}


def test_an_edit_writes_only_what_was_changed(window, db):
    """A post holds more than the form shows: two images of a manuscript, notes, a kind there is no more, a long title."""
    db.rows['discoveries'] = [post(1, title='Long ' * 80 + 'end', user_id=ME, type='note', shelfmarks=[
        {'document_id': MS_A, 'shelfmark': NAMES[MS_A], 'page_number': 1, 'notes': 'the colophon'},
        {'document_id': MS_A, 'shelfmark': NAMES[MS_A], 'page_number': 2}])]
    before = dict(db.rows['discoveries'][0])
    read(window)
    window.community_tab.edit_post(window.community_tab.shown.community.post(1))
    dialog = opened(window)
    dialog.text.setPlainText('Said better')
    dialog.send.click()
    settle()
    assert db.rows['discoveries'][0] == {**before, 'content': 'Said better'}


@pytest.mark.parametrize('change', [
    lambda dialog: dialog.choices.buttons[FINDING].click(), lambda dialog: dialog._set_page(dialog.places[0], None),
    lambda dialog: dialog._remove(dialog.places[0]), lambda dialog: dialog.anonymous.click()])
def test_any_change_to_a_post_is_asked_about_before_it_is_lost(window, monkeypatch, change):
    asked = []
    monkeypatch.setattr(actions, 'ask', lambda _asker, *what: asked.append(what[0]) or True)
    read(window)
    edited = window.community_tab.shown.community.post(1)
    window.community_tab.edit_post(edited)
    opened(window).reject()
    assert asked == []
    window.community_tab.edit_post(edited)
    dialog = opened(window)
    change(dialog)
    dialog.reject()
    assert asked == ['Close without sending?']


@pytest.mark.parametrize('open_one', [comment, lambda window: form(window, places=(Place(MS_A, NAMES[MS_A]),))])
def test_a_window_stays_until_what_it_sends_is_answered(window, db, monkeypatch, open_one):
    """Closed meanwhile, it said that what was written would be lost; it was posted, and nothing told of it."""
    monkeypatch.setattr(actions, 'ask', lambda _asker, *what: pytest.fail(f'asked {what}'))
    dialog = open_one(window)
    dialog.text.setPlainText('x')
    if hasattr(dialog, 'title'):
        dialog.title.setText('A title')
    db.hold()
    dialog.send.click()
    for leave in (dialog.reject, dialog.close, dialog.cancel.click):
        leave()
        assert dialogs(window) == [dialog] and not dialog.cancel.isEnabled()
    db.release()
    settle()
    assert dialogs(window) == [] and len(db.writes) == 1 and window.said()


@pytest.mark.parametrize('goes_on', [False, True])
def test_what_is_sent_after_another_account_signed_in_is_asked_about(window, client, db, monkeypatch, goes_on):
    """The viewer's window leaves the main one free, and an account can be changed there."""
    asked = []
    monkeypatch.setattr(actions, 'ask', lambda _asker, *what: asked.append(what) or goes_on)
    dialog = comment(window)
    dialog.text.setPlainText('x')
    client.current_user = dataclasses.replace(client.current_user, _uuid=OTHER, full_name='Dan Example')
    dialog.send.click()
    settle()
    assert len(asked) == 1 and 'Dan Example' in asked[0][2]
    assert [values['author_id'] for _act, _table, values, _ids in db.writes] == ([OTHER] if goes_on else [])
    if not goes_on:
        assert dialogs(window) == [dialog] and dialog.text.toPlainText() == 'x'


@pytest.mark.parametrize('open_one', [
    comment, lambda window: form(window, places=(Place(MS_A, NAMES[MS_A], 3),)),
    lambda window: form(window, places=(Place(MS_A, NAMES[MS_A], 3),))._set_page(Place(MS_A, NAMES[MS_A], 3), 2)])
def test_no_part_of_a_window_is_a_window_of_its_own_for_a_moment(window, open_one):
    """A widget made visible before it has its place is shown on the screen by itself."""
    shown = []

    class Eye(QObject):
        def eventFilter(self, what, event):  # noqa: N802 - Qt API
            if event.type() == QEvent.Type.Show and isinstance(what, QWidget) and what.isWindow() and not isinstance(what, QDialog):
                shown.append(type(what).__name__)
            return False
    eye = Eye()
    APP.installEventFilter(eye)
    try:
        open_one(window)
    finally:
        APP.removeEventFilter(eye)
    assert shown == []


def test_a_typed_shelfmark_is_looked_up_off_the_ui_thread_and_added_once(window, said, monkeypatch):
    import threading
    where = []
    found = {'T-S B2.2': {'sys_id': MS_B, 'selected_shelfmark': NAMES[MS_B]}, 'nothing': {}, 'broken': ValueError('x'),
             'two': {'options': [{'sys_id': MS_A, 'shelfmark': 'one'}, {'sys_id': MS_B, 'shelfmark': 'two'}]}}
    monkeypatch.setattr(Catalogue, 'found', found)
    look = Catalogue.resolve_system_by_shelfmark
    monkeypatch.setattr(Catalogue, 'resolve_system_by_shelfmark',
                        lambda self, typed: (where.append(threading.current_thread() is UI), look(self, typed))[1])
    monkeypatch.setattr(share_module, 'pick_shelfmark_option', lambda _parent, options: options[0])
    dialog = form(window)
    for typed in ('T-S B2.2', 'T-S B2.2', 'nothing', 'broken', 'two'):
        dialog.typed.setText(typed)
        dialog.add.click()
        settle()
    assert [place.sys_id for place in dialog.places] == [MS_B, MS_A]
    assert said == ['It is already here.', 'No manuscript with this shelfmark was found.', 'Could not look it up. Try again.']
    assert where == [False] * 5


def test_a_post_waits_for_the_shelfmark_that_is_looked_up_and_keeps_the_next_one_typed(window, db, monkeypatch):
    go = threading.Event()
    monkeypatch.setattr(Catalogue, 'resolve_system_by_shelfmark',
                        lambda _self, _typed: (go.wait(5), {'sys_id': MS_B, 'selected_shelfmark': NAMES[MS_B]})[1])
    dialog = form(window, places=(Place(MS_A, NAMES[MS_A]),))
    dialog.title.setText('Two leaves')
    dialog.text.setPlainText('of one codex')
    dialog.typed.setText('T-S B2.2')
    dialog.add.click()
    dialog.typed.setText('ENA 3')                       # the next one, while the first is looked up
    dialog.send.click()
    assert not dialog.send.isEnabled()
    go.set()
    settle()
    assert db.writes == [] and [place.sys_id for place in dialog.places] == [MS_A, MS_B] and dialog.typed.text() == 'ENA 3'
    dialog.send.click()
    settle()
    assert [entry['document_id'] for entry in db.writes[0][2]['shelfmarks']] == [MS_A, MS_B]


@pytest.mark.parametrize('side, near', [(Qt.LayoutDirection.LeftToRight, Qt.AlignmentFlag.AlignLeft),
                                        (Qt.LayoutDirection.RightToLeft, Qt.AlignmentFlag.AlignRight)])
def test_a_manuscripts_name_stands_beside_its_picture_in_a_window_of_either_direction(window, side, near):
    """A label goes by its text: in the Hebrew window the shelfmark stood at the far end of its row."""
    APP.setLayoutDirection(side)
    try:
        dialog = form(window, places=(Place(MS_A, 'T-S A1.1'),))
        [name] = [label for label in dialog.findChildren(QLabel) if 'T-S A1.1' in label.text()]
        assert name.alignment() & Qt.AlignmentFlag.AlignAbsolute and name.alignment() & near
        far = 1 if near == Qt.AlignmentFlag.AlignLeft else -1
        ends = [w.mapTo(dialog, w.rect().center()).x() + far * w.width() // 2 for w in (dialog.title, dialog.send)]
        assert abs(ends[0] - ends[1]) <= 2, ends                # the last button ends where the form does
    finally:
        APP.setLayoutDirection(Qt.LayoutDirection.LeftToRight)


def test_a_choice_in_less_room_than_its_line_says_the_whole_of_it_on_two(window):
    """The three choices, each on one line, made the form wider than its window, which cut its right side."""
    dialog = form(window, places=(Place(MS_A, 'T-S A1.1'),))
    holder = dialog.choices.parentWidget()
    assert holder.width() <= holder.parentWidget().width()
    choice = max(dialog.choices.buttons.values(), key=lambda one: one.sizeHint().width())
    line = choice.sizeHint()
    least = dialog.choices.minimumSizeHint().width()
    assert least < 3 * line.width() and choice.heightForWidth(line.width()) == line.height()
    alone = type(dialog.choices)([(key, 'Name', 'some words, and then some more') for key in dialog.choices.buttons], FINDING,
                                 lambda _key: None)
    alone.resize(alone.minimumSizeHint().width(), alone.heightForWidth(alone.minimumSizeHint().width()))
    alone.show()
    settle()
    for one in alone.buttons.values():
        assert one.height() > one.sizeHint().height() + one.fontMetrics().height() // 2
    alone.close()
    alone.deleteLater()


def test_two_records_that_share_a_shelfmark_are_both_kept(window, monkeypatch):
    options = [{'sys_id': MS_A, 'shelfmark': 'Ms. 1358'}, {'sys_id': MS_B, 'shelfmark': 'Ms. 1358'}]
    monkeypatch.setattr(Catalogue, 'found', {'1358': {'options': options}})
    picks = iter(options)
    monkeypatch.setattr(share_module, 'pick_shelfmark_option', lambda _parent, _options: next(picks))
    dialog = form(window)
    for _ in options:
        dialog.typed.setText('1358')
        dialog.add.click()
        settle()
    assert dialog.places == [Place(MS_A, 'Ms. 1358'), Place(MS_B, 'Ms. 1358')]


def test_only_the_genizahs_manuscripts_are_taken(window):
    dialog = form(window)
    dialog.take('970000000000000001', 'My file')
    assert dialog.places == []


def test_the_images_of_a_volume_are_that_volumes(window):
    dialog = form(window, places=(Place(MS_A, NAMES[MS_A], 2, 'IE20'),))
    settle()
    assert window.searcher.asked == [(MS_A, 1, 'IE20', False), (MS_A, 3, 'IE20', False)]        # its first page, and its last
    assert dialog.totals == {(MS_A, 'IE20'): 3}
    images = _images(dialog)
    assert [images.itemText(n) for n in range(images.count())] == ['The whole manuscript', 'Image 1', 'Image 2', 'Image 3']
    assert images.currentIndex() == 2


def _images(dialog):
    [images] = [box for box in dialog.findChildren(QComboBox) if box.isVisibleTo(dialog)]
    return images


@pytest.mark.parametrize('page', [None, 3])
def test_a_manuscript_without_a_transcription_offers_its_images_too(window, monkeypatch, page):
    """The index has no page of it: no image could be chosen, or none past the one Browse was on."""
    window.searcher.numbers = {MS_A: ()}
    asked = []
    monkeypatch.setattr(shelfmark_tree_details, 'page_image_urls', lambda sys_id, _meta, volume: (
        asked.append((sys_id, volume, threading.current_thread() is UI)), [f'https://example.org/{n}' for n in range(5)])[1])
    images = _images(form(window, places=(Place(MS_A, NAMES[MS_A], page),)))
    assert images.count() == 6 and images.currentIndex() == (page or 0) and asked == [(MS_A, 1, False)]


def test_without_a_volume_named_the_images_are_the_first_ones_and_the_post_says_so(window, db, monkeypatch):
    """The pages of all the volumes were counted as one run, and an image past the first volume's was in none."""
    monkeypatch.setattr(genizah_core, 'get_volumes_for_sys_id', lambda sys_id: [
        {'ie_id': 'IE20', 'suffix': 2}, {'ie_id': 'IE10', 'suffix': 1}] if sys_id == MS_A else [])
    dialog = form(window)
    dialog.take(MS_A)
    settle()
    assert {volume for _ms, _n, volume, _all in window.searcher.asked} == {'IE10'}
    dialog.take(MS_B)
    dialog._set_page(dialog.places[0], 3)
    dialog._set_page(dialog.places[1], 2)
    dialog.title.setText('A title')
    dialog.text.setPlainText('By its text')
    dialog.send.click()
    settle()
    first, second = db.writes[0][2]['shelfmarks']
    assert (first['page_number'], first['ie_id']) == (3, 'IE10') and 'ie_id' not in second


def test_an_edit_leaves_an_image_that_names_no_volume_as_it_was(window, db, monkeypatch):
    """Only its writer knew which volume was meant."""
    monkeypatch.setattr(genizah_core, 'get_volumes_for_sys_id', lambda _sys_id: [
        {'ie_id': 'IE10', 'suffix': 1}, {'ie_id': 'IE20', 'suffix': 2}])
    del db.rows['discoveries'][0]['shelfmarks'][0]['ie_id']
    read(window)
    window.community_tab.edit_post(window.community_tab.shown.community.post(1))
    dialog = opened(window)
    dialog.take(MS_B)
    dialog.send.click()
    settle()
    [place, _added] = db.writes[0][2]['shelfmarks']
    assert place['page_number'] == 2 and 'ie_id' not in place


def test_the_last_image_is_offered_where_the_index_skips_one(window):
    window.searcher.numbers = {MS_A: (1, 2, 4)}
    assert _images(form(window, places=(Place(MS_A, NAMES[MS_A]),))).itemText(4) == 'Image 4'


def test_volumes_nobody_named_offer_the_images_of_the_first(window, monkeypatch):
    """The list of volumes does not know them all: their pages come in one run, and five images were offered for three."""
    window.searcher.numbers = {MS_A: (1, 1, 2, 2, 3)}
    monkeypatch.setattr(shelfmark_tree_details, 'page_image_urls', lambda _sys_id, _meta, volume: ['https://example.org/1'] * 3)
    assert _images(form(window, places=(Place(MS_A, NAMES[MS_A]),))).count() == 1 + 3


def test_images_that_could_not_be_counted_are_asked_for_again(window, monkeypatch):
    window.searcher.numbers = {MS_A: ()}
    monkeypatch.setattr(shelfmark_tree_details, 'page_image_urls', lambda *_a, **_k: [])
    dialog = form(window, places=(Place(MS_A, NAMES[MS_A], 2),))
    assert _images(dialog).count() == 3 and dialog.totals == {}
    monkeypatch.setattr(shelfmark_tree_details, 'page_image_urls', lambda *_a, **_k: ['https://example.org/1'] * 4)
    dialog._draw_manuscripts()
    settle()
    assert _images(dialog).count() == 5


def test_in_hebrew_nothing_of_the_windows_is_left_in_english(window, monkeypatch):
    from PyQt6.QtWidgets import QAbstractButton, QComboBox, QLabel, QPlainTextEdit
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'he')
    said = []
    for dialog in (share_module.CommentWindow(window, Place(MS_A, 'x', 2), window),
                   share_module.ShareWindow(window, QUESTION, window, (Place(MS_A, 'x', 2),))):
        said += [dialog.windowTitle()] + [w.text() for kind in (QAbstractButton, QLabel) for w in dialog.findChildren(kind)]
        said += [w.placeholderText() for w in dialog.findChildren(QPlainTextEdit)]
        said += [b.itemText(n) for b in dialog.findChildren(QComboBox) for n in range(b.count())]
        dialog.deleteLater()
    settle()
    assert re.findall(r'[A-Za-z]{2,}', ' '.join(re.sub('<[^>]+>', '', text) for text in said)) == []


# --- the ways in -----------------------------------------------------------------------------------

@pytest.fixture
def ways_in(monkeypatch):
    """What each way in opened: ``(the program's window, the place)``."""
    came = []

    def record(window, place, parent=None, on_saved=None):
        came.append((window, place, parent, on_saved))
    for module in (share_module, result_dialog):
        monkeypatch.setattr(module, 'comment_or_ask', record)
    return came


@pytest.fixture
def program(client):
    class Host(genizah_app.GenizahGUI):
        def __init__(self):
            QMainWindow.__init__(self)
    host = Host()
    host.corrections_client, host.meta_mgr = client, Catalogue()
    yield host
    host.deleteLater()


def test_browse_names_its_image_and_its_volume(program, ways_in, monkeypatch):
    monkeypatch.setattr(share_module, 'volume_of', lambda _sys_id, volume: volume)
    program.current_browse_sid, program.current_browse_p, program.current_browse_volume_ie = MS_A, 4, 'IE20'
    program._browse_add_comment()
    assert ways_in[0][:2] == (program, Place(MS_A, NAMES[MS_A], 4, 'IE20'))


def test_browse_with_nothing_open_says_so(program, ways_in, monkeypatch):
    said = []
    monkeypatch.setattr(QMessageBox, 'warning', lambda *what: said.append(what[2]))
    program.current_browse_sid = None
    program._browse_add_comment()
    assert ways_in == [] and said == ['Please load a document first.']


def test_a_search_result_names_its_manuscript(program, ways_in):
    program._context_add_comment(MS_A, 'Unknown')
    assert ways_in[0][:2] == (program, Place(MS_A, NAMES[MS_A]))


def test_the_viewer_names_the_image_that_is_open(program, ways_in, monkeypatch):
    monkeypatch.setattr(share_module, 'volume_of', lambda _sys_id, volume: volume)
    viewer = types.SimpleNamespace(_app=program, current_sys_id=MS_B, current_p_num=2, current_volume_ie='IE30',
                                   lbl_shelf=types.SimpleNamespace(text=lambda: 'T-S B2.2'))
    result_dialog.ResultDialog.add_comment(viewer)
    assert ways_in == [(program, Place(MS_B, 'T-S B2.2', 2, 'IE30'), viewer, None)]


def test_the_comments_window_writes_one_and_is_read_again(program, client, ways_in, db):
    db.rows['comments'] = [note(1)]
    dialog = corrections_ui.CommentsViewerDialog(program, client, document_id=MS_A, shelfmark=NAMES[MS_A])
    dialog.open_add_comment()
    window, place, parent, on_saved = ways_in[0]
    assert window is program and place == Place(MS_A, NAMES[MS_A]) and parent is dialog
    asked = len(db.asked('select comments'))
    on_saved()
    settle()
    assert len(db.asked('select comments')) > asked
    dialog.done(0)
    dialog.deleteLater()


def test_the_programs_window_is_found_from_one_over_it(program):
    child = QWidget(program)
    assert share_module.main_window_of(QWidget(child)) is program
    assert share_module.main_window_of(types.SimpleNamespace(_app=program)) is program
    viewer = QWidget()                  # the Manuscript Viewer has no parent, and a window over it knows no ``_app``
    viewer._app = program
    assert share_module.main_window_of(QWidget(viewer)) is program
    APP.processEvents()
