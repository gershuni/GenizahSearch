# -*- coding: utf-8 -*-
"""The desktop's Community tab: its kinds, its rows, what is shown beside them, and what can be done there.

A real ``CommunityTab`` over the shared model and the real client, whose database is a stand-in
(tests/community_fakes.py): no test reaches the live one. What must stay off the UI thread is
tests/test_community_tab_off_ui_thread.py's.
"""
import re
import sys
from copy import copy
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
from PyQt6.QtCore import QRect, Qt
from PyQt6.QtGui import QImage, QPainter, QPixmap, QTextDocumentFragment
from PyQt6.QtWidgets import QCheckBox, QLabel, QMessageBox, QPushButton

import genizah_core
from desktop import community_actions as actions
from desktop import community_pictures as pictures
from desktop import community_tab as tab_module
from desktop.community_panes import STATUS_WORDS, CorrectionPane, PostPane
from desktop.community_parts import PictureView, Words, marked_line, opened, text_html, whole_side
from shared import community as model
from shared import community_words
from shared.community import Place
from shared.genizah_translations import TRANSLATIONS
from shared.text_changes import IN, OUT, SAME
from tests.community_fakes import (
    ME, MS_A, MS_B, MS_C, MS_D, NAMES, OTHER, Db, answer, correction, join, note, post, puzzle, refuse_real_clients)
from tests.community_window import UI, Window, answered, close, make_client, pump, read, settle, without_pictures

pytestmark = pytest.mark.gui
REAL_GET = pictures.Pictures.get          # the fixtures put one that fetches nothing in its place


@pytest.fixture(autouse=True)
def no_exception_in_a_qt_callback(monkeypatch):
    raised = []
    monkeypatch.setattr(sys, 'excepthook', lambda *exc: raised.append(exc))
    yield
    assert raised == [], [str(e[1]) for e in raised]


@pytest.fixture
def db(monkeypatch):
    refuse_real_clients(monkeypatch)
    db = Db(
        discoveries=[
            post(1, title='An old question', type='question', shelfmarks=[{'document_id': MS_A, 'shelfmark': NAMES[MS_A],
                                                                          'page_number': 2}]),
            post(2, title='A finding', user_id=ME, upvotes=3, shelfmarks=[{'document_id': MS_A}, {'document_id': MS_B}]),
            post(3, title='An answered question', type='question', status='answered', user_id=ME),
            post(4, title='What it is', type='identification', is_anonymous=True)],
        corrections=[correction(5, MS_A, 1), correction(6, MS_A, 2, original_text='a b c', corrected_text='a x c'),
                     correction(7, MS_B, 1, author_id=ME, status='rejected', rejection_reason='Not in the image'),
                     correction(8, MS_C, 1, author_id=ME, status='pending')],
        comments=[note(9, content='Bound upside down'), note(10, author_id=ME, content='For me alone', is_public=False)],
        fragment_joins=[join(11, MS_A, MS_B), join(12, MS_A, MS_D)], published_joins=[puzzle('p1', notes='Three pieces')],
        discovery_responses=[answer(13, 1, 'It is from the Mishnah'), answer(14, 1, 'Mine', is_anonymous=True, public_user_id=None)])
    yield db
    db.release()


@pytest.fixture
def images(monkeypatch):
    images = {}
    without_pictures(monkeypatch, images)
    return images


@pytest.fixture
def client(tmp_path, monkeypatch, db):
    return make_client(tmp_path, monkeypatch, db)


@pytest.fixture
def window(client, images):
    window = Window(client)
    yield window
    close(window)


def kinds(window):
    tab = window.community_tab
    return {view: button.text() for view, button in tab.kinds.items() if button.isVisibleTo(tab)}


def texts(widget):
    """Everything a widget says, its hidden parts left out."""
    out = [re.sub(r'<style>.*?</style>|<[^>]+>', ' ', w.text()) for w in widget.findChildren(QLabel) if w.isVisibleTo(widget)]
    return ' | '.join(out + [w.text() for w in widget.findChildren(QPushButton) if w.isVisibleTo(widget)]).translate(
        {0x2066: None, 0x2067: None, 0x2068: None, 0x2069: None, 0x2011: '-'})


def press(widget, name):
    [made] = [b for b in widget.findChildren(QPushButton) if b.text().split(' (')[0] == name and b.isVisibleTo(widget)]
    made.click()
    return made


def pane(window):
    return window.community_tab._pane


def choose(window, key, view='all'):
    tab = window.community_tab
    tab.show_view(view)
    assert tab.list.choose(key), f'{key} is not in {[row.key for row in tab.list.rows()]}'
    settle()
    return tab._pane


# --- the bar and the rows --------------------------------------------------------------------------

def test_the_kinds_have_their_true_numbers(window):
    read(window)
    assert kinds(window) == {'all': 'All', 'findings': 'Findings  2', 'questions': 'Questions  2', 'joins': 'Joins  2',
                             'corrections': 'Corrected readings  2', 'notes': 'Notes  1', 'mine': 'Mine'}


def test_a_title_is_shown_in_its_tooltip_as_it_was_written(window, db):
    db.rows['discoveries'][0]['title'] = '<img src="file:///x.png"> & <b>bold</b> "words"'
    read(window)
    shown = window.community_tab.list
    [tip] = [shown.item(n).toolTip() for n, row in enumerate(shown.rows()) if row.key == ('post', 1)]
    assert Qt.mightBeRichText(tip) and QTextDocumentFragment.fromHtml(tip).toPlainText() == db.rows['discoveries'][0]['title']


def test_a_kind_with_nothing_has_no_number_and_says_how_to_take_part(window, db):
    db.rows['published_joins'], db.rows['fragment_joins'], db.rows['comments'] = [], [], []
    read(window, 'joins')
    assert kinds(window)['joins'] == 'Joins' and kinds(window)['notes'] == 'Notes'
    assert not any(re.search(r'\b0\b', text) for text in kinds(window).values())
    tab = window.community_tab
    assert tab.stack.currentWidget() is tab.message
    said = texts(tab.message)
    assert 'Nothing here yet.' in said and 'Propose a join' in said and 'Correct a reading' in said
    press(tab.message, 'Propose a join')
    press(tab.message, 'Publish a puzzle')
    press(tab.message, 'Correct a reading')
    assert [what[0] for what in window.did] == ['open_join_workbench', '_open_puzzle_window', '_set_active_tab']


def test_the_open_question_comes_first_and_the_rest_by_date(window):
    """The finding is of 2 November; the three readers it helped put it three weeks later."""
    read(window)
    rows = window.community_tab.list.rows()
    assert rows[0].title == 'An old question' and rows[0].by.startswith('Open question')
    assert [row.kind for row in rows] == ['question', 'discovery', 'join', 'note', 'correction', 'identification', 'question', 'puzzle']
    assert window.community_tab.list.currentRow() == 0 and isinstance(pane(window), PostPane)


def test_a_row_says_what_it_is_and_never_names_who_is_anonymous(window):
    read(window)
    rows = {row.key: row for row in window.community_tab.list.rows()}
    assert rows['post', 1].by.endswith('2 answers')
    assert 'Dan' not in rows['post', 4].by and 'Anonymous' in rows['post', 4].by
    correction_row = rows['correction', 5]
    assert correction_row.title == NAMES[MS_A] and '2 images' in correction_row.by and correction_row.far == '2 places'
    assert (OUT, 'יוחנן') in correction_row.change and (IN, 'יהודה') in correction_row.change
    assert rows['join', 11].title == f'{NAMES[MS_A]} + {NAMES[MS_B]} + {NAMES[MS_D]}'
    assert rows['puzzle', 'p1'].lead == 'Three pieces' and rows['note', 9].lead == 'Bound upside down'


@pytest.mark.parametrize('lang, name', [('en', 'דב אבג'), ('he', 'Dan Example')])
def test_a_date_stays_whole_beside_a_name_in_the_other_script(window, db, monkeypatch, lang, name):
    """Drawn by the rules of two directions, "19 November" after a Hebrew name had its 19 before the name."""
    from desktop.community_panes import _by
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', lang)
    monkeypatch.setattr(sys.modules['tests.community_fakes'], 'PEOPLE', [
        {'id': who, 'full_name': name, 'username': 'x', 'affiliation': name} for who in (ME, OTHER)])
    db.rows['profiles'] = sys.modules['tests.community_fakes'].PEOPLE
    read(window)
    own = ('⁧' if lang == 'en' else '⁦') + name + '⁩'
    rows = [row for row in window.community_tab.list.rows() if name in row.by]
    assert rows and all(row.by.count(name) == row.by.count(own) for row in rows)
    [item] = [row.item for row in window.community_tab.list.rows() if row.key == ('post', 1)]
    assert _by(window.community_tab, item).startswith(f'{own} · {own} · ')


@pytest.mark.parametrize('now, said', [(2026, '9 Nov'), (2027, '9 Nov 2026')])
def test_who_could_not_be_named_is_not_called_anonymous(window, db, monkeypatch, now, said):
    """A note under its writer's name was once listed as "by Anonymous", because the names were not read.
    Its date has the year once that year is over."""
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(now, 12, 31, tzinfo=tz)

    monkeypatch.setattr(community_words, 'datetime', Clock)
    db.broken = {'profiles'}
    read(window)
    rows = {row.key: row for row in window.community_tab.list.rows()}
    assert rows['note', 9].by == f'Note · {said} · image 1' and 'Anonymous' in rows['post', 4].by
    assert 'Anonymous' not in texts(choose(window, ('note', 9))) and 'Anonymous' in texts(choose(window, ('post', 4)))


@pytest.mark.parametrize('dark', [False, True])
def test_every_kind_of_row_is_drawn_in_both_directions(window, monkeypatch, dark):
    from PyQt6.QtCore import Qt
    from desktop import community_parts
    monkeypatch.setattr(community_parts, 'dark', lambda: dark)
    read(window)
    for view in window.community_tab.kinds:
        window.community_tab.show_view(view)
        for side in (Qt.LayoutDirection.LeftToRight, Qt.LayoutDirection.RightToLeft):
            window.community_tab.list.setLayoutDirection(side)
            window.community_tab.list.resize(260, 700)
            canvas = QPixmap(260, 700)
            window.community_tab.list.render(canvas)
            settle()


def test_the_list_keeps_what_was_chosen_in_each_kind_and_over_a_refresh(window, db):
    read(window)
    choose(window, ('note', 9))
    choose(window, ('correction', 5), 'corrections')
    window.community_tab.show_view('all')
    assert window.community_tab._row.key == ('note', 9)
    before = pane(window)
    window.community_tab.refresh()
    answered(window)
    assert pane(window) is before, 'an unchanged item was drawn again under the reader'
    db.rows['comments'][0]['content'] = 'Bound the right way up'
    window.community_tab.refresh()
    answered(window)
    assert 'Bound the right way up' in texts(pane(window))


# --- mine, and what is new -------------------------------------------------------------------------

def test_mine_has_all_that_is_the_readers_with_where_each_stands(window):
    read(window, 'mine')
    rows = {row.key: row for row in window.community_tab.list.rows() if row.item is not None}
    assert set(rows) == {('post', 2), ('post', 3), ('correction', 7), ('correction', 8), ('note', 10)}
    assert 'not accepted' in rows['correction', 7].by and 'waiting for review' in rows['correction', 8].by
    assert 'only you see it' in rows['note', 10].by and 'in the list for all' in rows['post', 2].by
    assert 'Ruth' not in ' '.join(row.by for row in rows.values())
    shown = choose(window, ('correction', 7), 'mine')
    assert 'Not in the image' in texts(shown) and 'not accepted' in texts(shown) and 'Ruth Example' in texts(shown)
    assert 'Copy link' not in texts(shown), 'a correction that is not public has no address to give'


def test_what_is_new_is_counted_and_seen_once_mine_is_opened(window, db, monkeypatch):
    kept = {}
    monkeypatch.setattr(tab_module, 'load_app_config', lambda: dict(kept))
    monkeypatch.setattr(tab_module, 'save_app_config', kept.update)
    monkeypatch.setattr(tab_module.notices, 'first_seen', lambda: '2026-01-01')
    db.rows['corrections'][2].update(reviewed_at='2026-12-20T10:00:00+00:00', reviewed_by=OTHER)
    db.rows['discovery_responses'].append(answer(20, 2, 'I agree'))
    read(window)
    assert kinds(window)['mine'] == 'Mine  (2 new)'
    window.community_tab.show_view('mine')
    rows = window.community_tab.list.rows()
    assert [row.title for row in rows[:3]] == ['New for you', 'A reply to your post', 'Your correction was not accepted']
    assert [row.far for row in rows[1:3]] == ['New', 'New'] and 'Not in the image' in rows[2].by
    assert kinds(window)['mine'] == 'Mine' and kept == {tab_module.SEEN_KEY: {ME: '2026-12-21T10:00:00+00:00'}}
    window.community_tab.list.setCurrentRow(2)
    settle()
    assert isinstance(pane(window), CorrectionPane) and pane(window).manuscript.status == 'rejected'
    window.community_tab.refresh()
    answered(window)
    assert window.community_tab.list.rows()[0].title == 'Updates'


@pytest.mark.parametrize('others', [True, False])
def test_updates_that_could_not_be_read_are_said(window, db, monkeypatch, others):
    """"Nothing here yet" was said, or nothing at all, where there may be an answer or a review."""
    if not others:
        for table in ('discoveries', 'corrections', 'comments', 'fragment_joins', 'published_joins'):
            db.rows[table] = [row for row in db.rows[table] if ME not in (row.get('user_id'), row.get('author_id'))]

    def fails(*_a):
        raise TimeoutError('no answer')
    monkeypatch.setattr(tab_module.notices, 'read_own', fails)
    read(window, 'mine')
    tab = window.community_tab
    assert 'Some of this could not be loaded now.' in (tab.notice.full_text if others else texts(tab.message))
    assert (tab.stack.currentWidget() is tab.message) != others and 'Nothing here yet.' not in texts(tab.message)
    tab.show_view('all')
    assert not tab.notice_line.isVisibleTo(tab)


def test_mine_with_notices_alone_opens_the_first_of_them(window, db):
    """A reader who only answered others: nothing was chosen, and what All had shown stayed beside the notices."""
    for table in ('corrections', 'comments', 'fragment_joins', 'published_joins'):
        db.rows[table] = []
    db.rows['discoveries'] = [post(1, title='An old question', type='question'), post(4, title='Another')]
    db.rows['discovery_responses'] = [answer(13, 1, 'My own answer', author=ME), answer(20, 1, 'A later one')]
    read(window)
    assert choose(window, ('post', 4)).post.id == 4
    window.community_tab.show_view('mine')
    settle()
    shown = window.community_tab.list
    assert [row.kind for row in shown.rows()] == [tab_module.HEADING, tab_module.NOTICE] and shown.currentRow() == 1
    assert pane(window).post.id == 1


def test_every_status_a_correction_can_have_is_said_in_words():
    sql = (Path(__file__).resolve().parents[1] / 'supabase_setup.sql').read_text(encoding='utf-8')
    allowed = next(line for line in sql.splitlines() if 'status TEXT' in line and "'under_review'" in line)
    statuses = set(re.findall(r"'(\w+)'", allowed.split('CHECK')[1]))
    assert statuses == set(STATUS_WORDS) and set(STATUS_WORDS.values()) <= set(TRANSLATIONS)


def test_signed_out_there_is_no_mine(window, client):
    client.current_user = None
    read(window)
    assert 'mine' not in kinds(window)
    assert 'Edit' not in texts(pane(window)) and 'Delete' not in texts(pane(window))


# --- a post ----------------------------------------------------------------------------------------

def test_a_post_with_its_answers_and_the_readers_own_anonymous_one(window, db):
    db.functions['my_discovery_response_ids'] = lambda p_discovery_id: [{'id': 14}] if p_discovery_id == 1 else []
    read(window)
    shown = texts(choose(window, ('post', 1)))
    assert 'Dan Example' in shown and '2 answers' in shown and 'Noa Example' in shown and 'It is from the Mishnah' in shown
    assert 'Anonymous' in shown and shown.count('Delete') == 1           # one's own answer, and not the post
    assert 'Do you know the answer?' in shown and 'Mark as answered' not in shown
    assert db.on(UI) == []


@pytest.mark.parametrize('lost', ['my_discovery_response_ids', 'discovery_votes'])
def test_answers_show_though_what_is_the_readers_own_could_not_be_read(window, db, lost):
    """Whose an answer is decides its Delete button alone, and the vote the state of one button."""
    if lost == 'discovery_votes':
        db.broken = {lost}
    db.functions['my_discovery_response_ids'] = lambda **_asked: (
        TimeoutError('no answer') if lost == 'my_discovery_response_ids' else [{'id': 14}])
    read(window)
    shown = texts(choose(window, ('post', 1)))
    assert 'It is from the Mishnah' in shown and 'Mine' in shown and 'The answers could not be loaded.' not in shown
    assert shown.count('Delete') == (0 if lost == 'my_discovery_response_ids' else 1)


def test_when_the_readers_older_items_cannot_be_read_the_rest_is_there_and_mine_says_so(window, db, monkeypatch):
    """Others' newest had been read, and were dropped with them: the whole part "could not be loaded"."""
    monkeypatch.setattr(model, 'MOST_ROWS', 1)
    db.rows['discoveries'] = [post(2, title='An older one', user_id=ME), post(5), post(6)]
    read_table = model.read_table

    def without_the_readers(client, table, **more):
        if more:
            raise TimeoutError('no answer')
        return read_table(client, table)
    monkeypatch.setattr(model, 'read_table', without_the_readers)
    read(window)
    tab, said = window.community_tab, 'Some of this could not be loaded now.'
    assert ('post', 6) in _keys(window) and not tab.notice_line.isVisibleTo(tab)
    tab.show_view('mine')
    assert ('post', 2) not in _keys(window) and (tab.notice_line.isVisibleTo(tab) and tab.notice.text() == said
                                                 or said in texts(tab.message))


def test_the_readers_own_older_items_are_among_mine(window, db, monkeypatch):
    """Newer ones of others filled the list, and the reader's own were gone from Mine."""
    monkeypatch.setattr(model, 'MOST_ROWS', 1)
    db.rows['discoveries'] = [post(2, title='An older one', user_id=ME), post(5), post(6)]
    read(window)
    assert 'An older one' in texts(choose(window, ('post', 2), 'mine'))


def test_answers_that_could_not_be_read_are_said_and_asked_for_again(window, db):
    read(window)
    db.broken = {'discovery_responses'}
    shown = choose(window, ('post', 2))
    shown = choose(window, ('post', 1))
    assert 'The answers could not be loaded.' in texts(shown) and '0 answers' not in texts(shown)
    db.broken = set()
    press(shown, 'Load again')
    settle()
    assert 'It is from the Mishnah' in texts(shown)


def test_an_answer_is_posted_without_a_name_when_asked(window, db):
    read(window)
    shown = choose(window, ('post', 1))
    shown.box.setPlainText('  See the Bavli.\n')
    shown.anonymous.setChecked(True)
    press(shown, 'Post the answer')
    settle()
    answered(window)
    [(act, table, values, _ids)] = db.writes
    assert (act, table) == ('insert', 'discovery_responses')
    assert values == {'discovery_id': 1, 'user_id': ME, 'content': 'See the Bavli.', 'is_anonymous': True}
    assert window.said() == 'Reply posted' and window.community_tab.drafts == {}
    assert window.community_tab.list.rows()[0].by.endswith('3 answers')
    assert db.on(UI) == []


def test_an_empty_answer_is_not_sent_and_one_that_failed_stays_in_the_box(window, db, monkeypatch):
    said = []
    monkeypatch.setattr(actions, 'say', lambda _asker, text: said.append(text))
    read(window)
    shown = choose(window, ('post', 1))
    press(shown, 'Post the answer')
    assert window.said() == 'Write something first.' and db.writes == []
    shown.box.setPlainText('See the Bavli.')
    db.broken = {'discovery_responses'}
    press(shown, 'Post the answer')
    settle()
    assert said == ['Could not post the reply. Try again later.']
    assert shown.box.toPlainText() == 'See the Bavli.' and shown.send.isEnabled()


def test_what_was_typed_is_there_after_another_item_and_a_refresh(window):
    read(window)
    choose(window, ('post', 1)).box.setPlainText('Half an answer')
    choose(window, ('note', 9))
    assert choose(window, ('post', 1)).box.toPlainText() == 'Half an answer'


def _become(window, user):
    """Sign out (None), or in as *user*, as the program's window does."""
    window.corrections_client.current_user = user
    window.community_tab.refresh(cached_only=user is None)
    settle()
    answered(window)


def test_what_was_typed_is_its_readers_alone(window, client):
    """An answer half written stayed in the box for whoever signed in next."""
    read(window)
    ruth, dan = client.current_user, copy(client.current_user)
    dan._uuid = OTHER
    choose(window, ('post', 1)).box.setPlainText('Half an answer')
    for other in (None, dan):
        _become(window, other)
        assert pane(window).post.id == 1 and pane(window).box.toPlainText() == ''
    pane(window).box.setPlainText('Of the other')
    _become(window, ruth)
    assert pane(window).box.toPlainText() == 'Half an answer'


def test_what_was_typed_signed_out_goes_on_with_the_account(window, client):
    read(window)
    ruth = client.current_user
    choose(window, ('post', 1)).box.setPlainText('Begun before')
    _become(window, None)
    pane(window).box.setPlainText('Typed signed out')
    pane(window).anonymous.setChecked(True)
    _become(window, ruth)
    assert pane(window).box.toPlainText() == 'Begun before\n\nTyped signed out' and pane(window).anonymous.isChecked()
    _become(window, None)
    assert pane(window).box.toPlainText() == ''


def test_an_answer_that_asked_for_the_sign_in_is_sent_and_leaves_the_box(window, client, db, monkeypatch):
    read(window)
    ruth = client.current_user
    choose(window, ('post', 1))
    _become(window, None)

    def offer(*_asked):
        client.current_user = ruth
        window.community_tab.refresh()
        return True
    monkeypatch.setattr('desktop.corrections_ui.signed_in', offer)
    pane(window).box.setPlainText('See the Bavli.')
    press(pane(window), 'Post the answer')
    settle()
    answered(window)
    assert [values['content'] for _act, _table, values, _ids in db.writes] == ['See the Bavli.']
    assert window.community_tab.drafts == {} and pane(window).box.toPlainText() == ''


def test_what_is_typed_while_an_answer_is_sent_stays(window, db):
    read(window)
    shown = choose(window, ('post', 1))
    shown.box.setPlainText('See the Bavli.')
    db.hold()
    press(shown, 'Post the answer')
    shown.box.setPlainText('See the Bavli. And the Tosefta')
    db.release()
    settle()
    answered(window)
    assert [values['content'] for _act, _table, values, _ids in db.writes] == ['See the Bavli.']
    assert window.said() == 'Reply posted' and pane(window).box.toPlainText() == 'See the Bavli. And the Tosefta'


@pytest.mark.parametrize('saved', [True, False])
def test_an_answer_on_its_way_is_not_sent_again_from_the_pane_drawn_anew(window, db, monkeypatch, saved):
    """Another item and back: the words were in the box still, and a second press posted them twice."""
    monkeypatch.setattr(actions, 'say', lambda _asker, _text: None)
    read(window)
    choose(window, ('post', 1)).box.setPlainText('See the Bavli.')
    db.broken = set() if saved else {'discovery_responses'}
    db.hold()
    press(pane(window), 'Post the answer')
    tab = window.community_tab
    assert tab.list.choose(('note', 9)) and tab.list.choose(('post', 1))
    assert pane(window).box.toPlainText() == 'See the Bavli.' and not pane(window).send.isEnabled()
    pane(window).send.click()
    assert tab.list.choose(('post', 3)) and pane(window).send.isEnabled(), 'another post can be answered'
    assert tab.list.choose(('post', 1))
    db.release()
    settle()
    answered(window)
    assert len(db.writes) == saved and pane(window).send.isEnabled() and not tab.sending
    assert pane(window).box.toPlainText() == ('' if saved else 'See the Bavli.')


def test_helpful_shows_the_vote_the_server_keeps(window, db):
    db.rows['discovery_votes'] = [{'id': 1, 'discovery_id': 2, 'user_id': ME, 'vote': 1}]
    db.functions['cast_discovery_vote'] = lambda **asked: (votes.append(asked), [{'my_vote': None, 'up_count': 2, 'down_count': 0}])[1]
    votes = []
    read(window)
    shown = choose(window, ('post', 2))
    assert shown.helpful.text() == 'Helpful (3)' and shown.helpful.isChecked()
    shown.helpful.click()
    settle()
    assert votes == [{'p_discovery_id': 2, 'p_vote': 1, 'p_toggle': True}]
    assert shown.helpful.text() == 'Helpful (2)' and not shown.helpful.isChecked()


def _keys(window):
    return [row.key for row in window.community_tab.list.rows()]


def test_a_vote_moves_its_post_and_is_there_when_the_reader_comes_back(window, db):
    """The count was the button's alone: another post and back, and it was the old one, in the old place."""
    db.functions['cast_discovery_vote'] = lambda **_asked: [{'my_vote': 1, 'up_count': 40, 'down_count': 0}]
    read(window)
    tab, asked = window.community_tab, len(db.calls)
    shown = choose(window, ('post', 4), 'findings')
    assert _keys(window) == [('post', 2), ('post', 4)]
    shown.box.setPlainText('half an answer')
    shown.helpful.click()
    settle()
    assert _keys(window) == [('post', 4), ('post', 2)] and tab.list.rows()[tab.list.currentRow()].key == ('post', 4)
    assert pane(window) is shown and shown.box.toPlainText() == 'half an answer', 'what is being read stays'
    assert not [what for what, _thread in db.calls[asked:] if 'comments' in what], 'one vote reads nothing else again'
    choose(window, ('post', 2), 'findings')
    assert choose(window, ('post', 4), 'findings').helpful.text() == 'Helpful (40)'
    tab.show_view('all')
    assert _keys(window).index(('post', 4)) < _keys(window).index(('post', 2))


def test_a_vote_kept_after_the_reader_went_on_leaves_what_they_read_now(window, db):
    db.functions['cast_discovery_vote'] = lambda **_asked: [{'my_vote': 1, 'up_count': 40, 'down_count': 0}]
    read(window)
    shown = choose(window, ('post', 4), 'findings')
    db.hold()
    shown.helpful.click()
    window.community_tab.list.choose(('post', 2))
    now = pane(window)
    db.release()
    settle()
    assert pane(window) is now and now.post.id == 2 and _keys(window)[0] == ('post', 4)
    assert choose(window, ('post', 4), 'findings').helpful.text() == 'Helpful (40)'


@pytest.mark.parametrize('refreshing', [True, False])
def test_a_vote_during_a_refresh_has_it_made_again(window, db, monkeypatch, refreshing):
    """The refresh may have read the posts before the vote, and would put the old number back."""
    db.functions['cast_discovery_vote'] = lambda **_asked: [{'my_vote': 1, 'up_count': 40, 'down_count': 0}]
    read(window)
    tab, again = window.community_tab, []
    shown = choose(window, ('post', 4), 'findings')
    monkeypatch.setattr(tab.loader, 'busy', lambda: refreshing)
    monkeypatch.setattr(tab, 'refresh', lambda *_a, **_k: again.append('read again'))
    shown.helpful.click()
    settle()
    assert again == ['read again'] * refreshing


def test_a_post_nobody_voted_for_draws_no_zero(window):
    read(window)
    assert choose(window, ('post', 1)).helpful.text() == 'Helpful'


def test_a_vote_that_was_not_saved_changes_nothing(window, db, monkeypatch):
    said = []
    monkeypatch.setattr(actions, 'say', lambda _asker, text: said.append(text))
    db.functions['cast_discovery_vote'] = lambda **_asked: TimeoutError('no answer')
    read(window)
    shown = choose(window, ('post', 2))
    shown.helpful.click()
    settle()
    assert said == ['It could not be saved. Try again later.']
    assert shown.helpful.text() == 'Helpful (3)' and not shown.helpful.isChecked()


def test_the_author_edits_closes_and_deletes_and_no_one_else_may(window, db, monkeypatch):
    """GS-145: on the desktop an author could neither edit nor delete their own post."""
    asked = []
    monkeypatch.setattr(actions, 'ask', lambda _asker, question, *_more: asked.append(question) or True)
    db.mine_only = ME
    read(window)
    others = texts(choose(window, ('post', 1)))
    assert not [name for name in ('Edit', 'Delete', 'Mark as answered', 'Pin', 'Hide') if name in others]
    press(choose(window, ('post', 3)), 'Open it again')
    settle()
    answered(window)
    assert db.writes[-1] == ('update', 'discoveries', {'status': 'active'}, [3])
    assert 'Open question' in texts(pane(window)), 'the pane shows the post as it is now'
    press(pane(window), 'Delete')
    settle()
    answered(window)
    assert asked == ['Delete this post?'] and db.writes[-1] == ('delete', 'discoveries', None, [3])
    assert ('post', 3) not in [row.key for row in window.community_tab.list.rows()]


def test_nothing_is_deleted_when_the_reader_says_no(window, db, monkeypatch):
    monkeypatch.setattr(actions, 'ask', lambda *_a: False)
    read(window)
    press(choose(window, ('post', 2)), 'Delete')
    settle()
    assert db.writes == []


def test_a_change_the_database_refused_is_said(window, client, db, monkeypatch):
    """GS-149: an answer with no row is not a success."""
    said = []
    monkeypatch.setattr(actions, 'say', lambda _asker, text: said.append(text))
    client.current_user.role = 'admin'
    db.mine_only = ME                                  # the row is another reader's, and the rule says no
    read(window)
    press(choose(window, ('post', 1)), 'Pin')
    settle()
    assert said == ['Nothing was changed. You may not have permission.']


def test_an_admin_pins_and_hides_and_is_told_it_cannot_be_undone(window, client, db, monkeypatch):
    asked = []
    monkeypatch.setattr(actions, 'ask', lambda _asker, *what: asked.append(what) or True)
    client.current_user.role = 'admin'
    read(window)
    press(choose(window, ('post', 4)), 'Pin')
    settle()
    answered(window)
    assert db.writes[-1] == ('update', 'discoveries', {'is_pinned': True}, [4])
    window.community_tab.show_view('findings')
    assert window.community_tab.list.rows()[0].key == ('post', 4) and window.community_tab.list.rows()[0].far == 'Pinned'
    press(choose(window, ('post', 4)), 'Hide')
    settle()
    answered(window)
    assert asked[-1][0] == 'Hide this post?' and 'cannot be shown again' in asked[-1][2]        # GS-33
    assert db.writes[-1] == ('update', 'discoveries', {'is_hidden': True}, [4])
    assert ('post', 4) not in [row.key for row in window.community_tab.list.rows()]


def test_the_address_and_the_citation_are_copied(window):
    from PyQt6.QtGui import QGuiApplication
    read(window)
    shown = choose(window, ('post', 1))
    press(shown, 'Copy link')
    assert QGuiApplication.clipboard().text() == 'https://genizahsearch.com/discoveries/1' and window.said() == 'Link copied'
    press(shown, 'How to cite')
    press(shown, 'Copy')
    assert QGuiApplication.clipboard().text().startswith('Dan Example, "An old question", Dicta Genizah Search, Community, 1 November 2026')


# --- a corrected manuscript ------------------------------------------------------------------------

def test_a_correction_opens_as_one_marked_text_and_shows_two_with_gentle_marks(window):
    read(window)
    shown = choose(window, ('correction', 5))
    one = shown.text.text()
    assert 'line-through' in one and 'יוחנן' in one and 'יהודה' in one
    assert not shown.tick.isVisibleTo(shown) and '1 place changed' in texts(shown)
    press(shown, 'Side by side')
    before, after = [w for w in shown.findChildren(Words) if w.isVisibleTo(shown)]
    assert 'יוחנן' in before.text() and 'יהודה' not in before.text() and 'יהודה' in after.text()
    assert 'line-through' not in before.text() and before.text().count('background-color') == 1 == after.text().count('background-color')
    shown.tick.click()
    assert not any('background-color' in w.text() for w in shown.findChildren(Words) if w.isVisibleTo(shown))


def test_each_corrected_image_of_a_manuscript_has_its_button(window):
    read(window)
    shown = choose(window, ('correction', 5))
    press(shown, 'Image 2')
    assert shown.page.id == 6 and shown.picture.place.page == 2
    assert 'x' in re.sub('<[^>]+>', '', shown.text.text())


def test_lines_without_a_change_are_folded_until_they_are_asked_for(window, db):
    lines = [f'שורה {n}' for n in range(12)]
    db.rows['corrections'][0].update(original_text='\n'.join(lines), corrected_text='\n'.join(['אחרת', *lines[1:]]))
    db.rows['corrections'][1]['status'] = 'pending'
    read(window)
    shown = choose(window, ('correction', 5))
    assert 'lines without a change' in shown.text.text() and 'שורה 11' not in shown.text.text()
    shown.text.linkActivated.emit(re.search(r'fold:\d+', shown.text.text())[0])
    assert 'שורה 11' in shown.text.text()


def test_a_page_read_anew_opens_on_its_two_texts_without_marks(window, db):
    db.rows['corrections'][0].update(original_text='אבג דהו זחט', corrected_text='לגמרי טקסט אחר ושונה כאן')
    db.rows['corrections'][1]['status'] = 'pending'
    read(window)
    shown = choose(window, ('correction', 5))
    assert shown.both.isChecked() and not shown.tick.isChecked() and 'Most of the page read anew' in texts(shown)


@pytest.mark.parametrize('role', ['contributor', 'admin'])
@pytest.mark.parametrize('status', ['draft', 'pending', 'under_review', 'approved', 'rejected', 'merged'])
def test_a_reader_deletes_only_a_draft_of_their_own_and_an_admin_any(window, client, db, role, status):
    """The database refuses the reader the others: the button asked "Delete?" and then said nothing was changed."""
    client.current_user.role = role
    db.rows['corrections'] = [correction(20, MS_D, 1, author_id=ME, status=status)]
    read(window)
    shown = texts(choose(window, ('correction', 20), 'mine'))
    assert ('Delete' in shown) == (role == 'admin' or status == 'draft')


def test_deleting_a_correction_takes_every_saved_version_of_it(window, db, monkeypatch):
    asked = []
    monkeypatch.setattr(actions, 'ask', lambda _asker, *what: asked.append(what) or True)
    db.rows['corrections'] += [correction(n, MS_D, 1, author_id=ME, status='draft', corrected_text=text)
                               for n, text in ((20, 'משהו'), (21, 'אחר'))]
    db.mine_only = ME
    read(window)
    shown = choose(window, ('correction', 20), 'mine')
    press(shown, 'Delete')
    settle()
    answered(window)
    assert sorted(ids[0] for _act, _table, _values, ids in db.writes) == [20, 21] and asked[0][0] == 'Delete this correction?'
    assert asked[0][2] == ('Pages of this manuscript corrected by this reader: 1. Saved versions that will be deleted: 2. '
                           'This cannot be undone.')


def test_what_was_deleted_in_part_is_shown_as_it_is_now(window, db, monkeypatch):
    said, deletes = [], []
    monkeypatch.setattr(actions, 'ask', lambda *_a: True)
    monkeypatch.setattr(actions, 'say', lambda _asker, text: said.append(text))
    db.rows['fragment_joins'] = [join(11, MS_A, MS_B, user_id=ME), join(12, MS_A, MS_D, user_id=ME)]
    read(window)
    shown = choose(window, ('join', 11))

    def answer_once(what, real=db.answer):
        real(what)
        if what.startswith('delete') and deletes.append(what) is None and len(deletes) == 2:
            raise TimeoutError('no answer')
    monkeypatch.setattr(db, 'answer', answer_once)
    press(shown, 'Delete')
    settle()
    answered(window)
    assert len(db.rows['fragment_joins']) == 1 and said == ['It could not be saved. Try again later.']
    assert [len(group.joins) for group in window.community_tab.shown.community.joins] == [1]


# --- a join, a puzzle, a note ----------------------------------------------------------------------

@pytest.mark.parametrize('answer_,did', [(True, '_browse_rd_take_from_shelf'), (False, '_browse_enter_reading_desk'), (None, '')])
def test_a_reading_desk_already_open_is_asked_about_before_a_join_takes_its_place(window, monkeypatch, answer_, did):
    asked = []
    monkeypatch.setattr('desktop.catalog_chosen._join_the_desk', lambda _win, held: asked.append(held) or answer_)
    window.browse_reading_desk_active, window.browse_reading_desk_state = True, SimpleNamespace(entries=[1, 2, 3])
    read(window)
    press(choose(window, ('join', 11)), 'Open all in the Reading Desk')
    assert asked == [3] and [what[0] for what in window.did if what[0].startswith('_browse')] == ([did] if did else [])
    if did:
        assert [what for what in window.did if what[0] == did][0][1][0]['sys_id'] == MS_A
        assert ('_set_active_tab', window.browse_tab) in window.did


def test_a_join_opens_all_its_fragments_on_the_reading_desk(window):
    read(window)
    shown = choose(window, ('join', 11))
    assert 'Physical join' in texts(shown) and all(NAMES[s] in texts(shown) for s in (MS_A, MS_B, MS_D))
    press(shown, 'Open all in the Reading Desk')
    assert window.did[-1] == ('_browse_enter_reading_desk', [
        {'sys_id': s, 'shelfmark': NAMES[s], 'sequence_order': n} for n, s in enumerate((MS_A, MS_B, MS_D), 1)])


@pytest.fixture
def saved_puzzles(tmp_path, monkeypatch):
    """The real file of the saved puzzles, whose connection belongs to the thread that opens it."""
    from shared import puzzle_service
    monkeypatch.setattr(puzzle_service, '_service_instance', None)
    monkeypatch.setattr(puzzle_service, '_find_project_root', lambda: tmp_path)
    return puzzle_service


@pytest.mark.parametrize('open_before', [True, False])
def test_a_published_puzzle_opens_as_a_copy_that_is_saved(window, db, saved_puzzles, monkeypatch, open_before):
    """Saved on the worker, the copy was lost when the puzzles were open here; when they were not, the file
    became the worker's, and nothing more was saved until the program was started again."""
    said = []
    monkeypatch.setattr(actions, 'say', lambda _asker, text: said.append(text))
    if open_before:
        assert saved_puzzles.get_puzzle_service().list_documents() == []
    db.rows['published_joins'][0]['fragments_json'] = {'join_type': 'physical', 'fragments': [
        {'sys_id': MS_A, 'folio_label': '1r', 'fl_id': 'FL1', 'shelfmark': 'T-S A1.1', 'x': 1.0, 'y': 2.0, 'rotation': 0.0}]}
    read(window)
    press(choose(window, ('puzzle', 'p1')), 'Open a copy in the Fragment Puzzle')
    settle()
    assert pump(lambda: any(what[0] == 'puzzle' for what in window.did), 3), said
    opened_id = next(what[1] for what in window.did if what[0] == 'puzzle')
    service = saved_puzzles.get_puzzle_service()
    copy = service.load_document(opened_id)
    assert opened_id != 'p1' and copy.title == 'Fork of: A puzzle' and [f.sys_id for f in copy.fragments] == [MS_A]
    copy.title = 'Mine now'
    assert service.save_document(copy) == opened_id and db.on(UI) == []


@pytest.mark.parametrize('how', ['it is not there', 'no answer', 'it cannot be saved'])
def test_a_puzzle_that_does_not_open_is_said(window, db, monkeypatch, saved_puzzles, how):
    said = []
    monkeypatch.setattr(actions, 'say', lambda _asker, text: said.append(text))
    read(window)
    if how == 'it is not there':
        db.rows['published_joins'].clear()
    elif how == 'no answer':
        db.broken = {'published_joins'}
    else:
        monkeypatch.setattr(saved_puzzles.PuzzleService, 'save_document', lambda *_a, **_k: None)
    press(choose(window, ('puzzle', 'p1')), 'Open a copy in the Fragment Puzzle')
    settle()
    assert said == ['The puzzle could not be opened. Try again later.'] and window.did == []


def test_ones_own_note_can_be_deleted(window, db, monkeypatch):
    monkeypatch.setattr(actions, 'ask', lambda *_a: True)
    read(window)
    press(choose(window, ('note', 10), 'mine'), 'Delete')
    settle()
    answered(window)
    assert db.writes == [('delete', 'comments', None, [10])]


# --- the picture -----------------------------------------------------------------------------------

def test_the_picture_has_its_arrows_and_opens_its_image_in_browse(window, images):
    images.update({(MS_A, 2): (2, 3), (MS_A, 3): (3, 3)})
    read(window)
    picture = choose(window, ('post', 1)).picture
    assert picture._count.full_text == 'image 2 of 3' and picture._next.isEnabled() and picture._prev.isEnabled()
    picture._next.click()
    assert picture._count.full_text == 'image 3 of 3' and not picture._next.isEnabled()
    picture.browse.click()
    assert window.did[-1] == ('open_result_in_browse', {
        'sys_id': MS_A, 'raw_header': f'{MS_A}_IE1_P3_FL3', 'full_header': f'{MS_A}_IE1_P3_FL3'})


def test_a_post_on_two_manuscripts_shows_either(window):
    read(window)
    picture = choose(window, ('post', 2)).picture
    assert picture.place.sys_id == MS_A
    picture.chips[1].click()
    assert picture.place.sys_id == MS_B and picture._name.text().strip('\u2066\u2069') == NAMES[MS_B]


def test_a_place_in_a_volume_opens_in_that_volume(window):
    tab_module.open_in_browse(window, Place(MS_A, 'x', 2, 'IE20'))
    assert window.searcher.asked == [(MS_A, 2, 'IE20', True)] and 'IE20' in window.did[-1][1]['full_header']


@pytest.mark.parametrize('place,header', [
    (Place(MS_A, 'x', None, 'IE20'), f'{MS_A}_IE20_P1_FL1'),        # the whole of a volume: at its first image
    (Place(MS_A, 'x', 3, 'IE20'), f'{MS_A}_IE20_P2_FL2'),           # image 3 has no page: the one before it, in its volume
    (Place(MS_A, 'x'), None)])
def test_a_volume_is_kept_where_no_page_of_the_index_is_named(window, place, header):
    window.searcher.numbers = {MS_A: (1, 2, 4)}
    tab_module.open_in_browse(window, place)
    assert window.did[-1][1] == {'sys_id': MS_A, **({'raw_header': header, 'full_header': header} if header else {})}


def test_the_picture_of_a_page_is_the_index_pages_own_file(monkeypatch):
    """The index numbers a manuscript's pages by its own images; the library's list may hold others between them."""
    urls = [f'https://x/iiif/FL{n}/full' for n in (9, 1, 2, 3)]
    asked = []
    monkeypatch.setattr(pictures, 'page_image_urls', lambda sys_id, _meta, width, volume: asked.append((sys_id, width, volume)) or urls)
    monkeypatch.setattr(pictures.shelf_picker, '_load_image', lambda url: (url, True))
    from tests.community_window import Pages
    pages = Pages()
    assert pictures.find(Place(MS_A, '', 2), None, pages, 160) == (urls[2], 2, 4, True)
    assert pages.asked[-1][:3] == (MS_A, 2, None) and asked == [(MS_A, 160, 1)]


def test_no_other_image_stands_under_the_number_of_one_there_is_not(monkeypatch):
    monkeypatch.setattr(pictures, 'page_image_urls', lambda *_a: ['https://x/1', 'https://x/2'])
    monkeypatch.setattr(pictures.shelf_picker, '_load_image', lambda url: (url, True))
    assert pictures.find(Place(MS_A, '', 2), None, None, 160) == ('https://x/2', 2, 2, True)
    assert pictures.find(Place(MS_A, '', 7), None, None, 160) == (None, 7, 2, True)


def test_a_picture_that_did_not_come_is_asked_for_again_on_refresh(window, monkeypatch):
    monkeypatch.undo()                                  # the real ``Pictures.get``
    answers = [(None, 1, 1, False), (QImage(4, 4, QImage.Format.Format_RGB32), 1, 1, True)]
    monkeypatch.setattr(pictures, 'find', lambda *_a: answers.pop(0))
    made = pictures.Pictures(window)
    place = Place(MS_A, '', 1)
    assert made.get(place) is None
    settle()
    assert made.get(place).pixmap is None and not made.get(place).settled
    made.again()
    assert made.get(place) is None
    settle()
    assert made.get(place).pixmap is not None
    assert made.get(Place('97000001', '', 1)) == pictures.Picture(), 'My Library is not asked for at the library'


@pytest.mark.parametrize('key,view', [(('post', 1), 'all'), (('puzzle', 'p1'), 'joins')])
def test_the_picture_of_what_is_being_read_is_asked_for_again_on_refresh(window, db, monkeypatch, key, view):
    """What is read stays as it is when nothing in it changed, and its picture stayed "No image" with it."""
    db.rows['published_joins'][0]['thumbnail_path'] = 'p1.jpg'
    there = []
    picture = QImage(4, 4, QImage.Format.Format_RGB32)
    monkeypatch.setattr(pictures.Pictures, 'get', REAL_GET)
    monkeypatch.setattr(pictures, 'find', lambda *_a: (picture, 1, 1, True) if there else (None, 1, 0, False))
    monkeypatch.setattr(pictures.shelf_picker, '_load_image', lambda _url: (picture, True) if there else (None, False))
    read(window)
    shown = choose(window, key, view)
    settle()
    asked = []
    monkeypatch.setattr(pictures.Pictures, '_next', lambda self, real=pictures.Pictures._next: (asked.append(1), real(self))[1])
    window.community_tab.refresh(cached_only=True)
    settle()
    [large] = shown.findChildren(PictureView)
    assert not asked and not large.shown(), 'a sign-out asks for nothing'
    there.append(True)
    window.community_tab.refresh()
    settle()
    answered(window)
    assert pane(window) is shown and large.shown()


# --- what a reader wrote ---------------------------------------------------------------------------

def test_what_a_reader_wrote_is_escaped_and_its_addresses_are_shelfmarks(window):
    html = text_html(window, f'<b>x</b> https://genizahsearch.com/browse?sys_id={MS_A}&page=2 and https://example.org/a?b=1&c=2')
    assert '&lt;b&gt;x&lt;/b&gt;' in html and '<b>' not in html
    assert f'{NAMES[MS_A]}, image 2' in html and 'https://example.org/a?b=1&amp;c=2' in html


@pytest.mark.parametrize('href,place,post_id,outside', [
    (f'https://genizahsearch.com/browse?sys_id={MS_A}&page=2', Place(MS_A, '', 2), None, ''),
    ('/discoveries/5', None, 5, ''), ('https://genizahsearch.com/discoveries/5#answer', None, 5, ''),
    ('https://example.org/discoveries/5', None, None, 'https://example.org/discoveries/5'),
    ('/help', None, None, 'https://genizahsearch.com/help')])
def test_where_a_link_leads(href, place, post_id, outside):
    assert opened(href) == (place, post_id, outside)


def test_a_link_opens_browse_a_post_or_the_browser(window, monkeypatch):
    out = []
    monkeypatch.setattr(tab_module, 'open_outside', out.append)
    read(window, 'notes')
    window.community_tab.open_link('https://example.org/x')
    window.community_tab.open_link(f'/browse?sys_id={MS_B}')
    window.community_tab.open_link('/discoveries/2')
    settle()
    assert out == ['https://example.org/x'] and window.did[-1] == ('open_result_in_browse', {'sys_id': MS_B})
    assert window.community_tab.view == 'all' and pane(window).post.id == 2


@pytest.mark.parametrize('view', ['all', 'notes'])
def test_a_link_to_a_post_that_was_not_read_opens_it_on_the_website(window, monkeypatch, view):
    """Older than the newest, or removed: the first of the list was shown instead, as if it were the one."""
    out = []
    monkeypatch.setattr(tab_module, 'open_outside', out.append)
    read(window, view)
    before = pane(window)
    window.community_tab.open_link('/discoveries/99')
    settle()
    assert out == ['https://genizahsearch.com/discoveries/99']
    assert pane(window) is before and window.community_tab.view == view, 'what is being read stays'


def test_the_marks_of_a_change_escape_the_text():
    assert '&lt;i&gt;' in marked_line([(OUT, '<i>'), (IN, 'b'), (SAME, 'c')])
    assert 'background' not in whole_side([(SAME, 'a'), (IN, 'b')], False)


# --- the language ----------------------------------------------------------------------------------

def test_in_hebrew_nothing_of_the_programs_own_is_left_in_english(client, images, monkeypatch, db):
    """Every kind, every pane, and both windows' words: what readers wrote and shelfmarks aside."""
    from PyQt6.QtCore import Qt
    from tests.community_window import APP
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'he')
    client.current_user.role, client.current_user.full_name = 'admin', 'אבג'
    db.functions['my_discovery_response_ids'] = lambda p_discovery_id: [{'id': 14}]
    for name, rows in db.rows.items():                  # what is written is not the program's
        for row in rows:
            for column in ('title', 'content', 'notes', 'full_name', 'username', 'affiliation', 'rejection_reason'):
                if row.get(column):
                    row[column] = 'אבג'
    APP.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    window = Window(client)
    left = set()
    try:
        read(window)
        for view in list(window.community_tab.kinds):
            window.community_tab.show_view(view)
            for row in window.community_tab.list.rows():
                if row.item is not None:
                    window.community_tab.list.choose(row.key)
                    settle()
                    said = texts(window.community_tab) + ' '.join((row.title, row.by, row.far, row.lead))
                    boxes = [b.text() for b in window.community_tab.findChildren(QCheckBox)]
                    for mark in ('T-S 13J1.1', *NAMES.values()):
                        said = said.replace(mark, '')
                    left |= set(re.findall(r'[A-Za-z]{2,}', re.sub(r'&\w+;', ' ', said + ' '.join(boxes))))
    finally:
        close(window)
        APP.setLayoutDirection(Qt.LayoutDirection.LeftToRight)
    assert left - {'ENA', 'Ms', 'Heb'} == set()


def test_a_puzzle_named_by_its_shelfmarks_says_them_once(window, db):
    marks = 'T-S A1.1 + T-S B2.2'
    db.rows['published_joins'] = [puzzle('p1', title=marks), puzzle('p2', title='A wall of three')]
    read(window)
    assert texts(choose(window, ('puzzle', 'p1'))).count('T-S B2.2') == 1
    said = texts(choose(window, ('puzzle', 'p2')))
    assert said.count('T-S B2.2') == 1 and 'A wall of three' in said


def test_the_strings_of_the_tab_that_are_new_are_translated():
    for text in ('Load again', 'only you see it', 'Mark the changes', 'Close without sending?', 'waiting for review'):
        assert re.search('[א-ת]', TRANSLATIONS[text])


def test_the_window_asks_before_what_cannot_be_undone(window, monkeypatch):
    shown = {}

    def run(box):
        shown.update(text=box.text(), more=box.informativeText(), default=box.defaultButton().text())
    monkeypatch.setattr(QMessageBox, 'exec', run)
    assert actions.ask(window, 'Delete this post?', 'Delete') is False
    assert shown['text'] == 'Delete this post?' and shown['more'] == 'This action cannot be undone.' and 'Cancel' in shown['default']


def test_a_square_without_a_picture_draws_what_the_item_is(window):
    from desktop.community_parts import ICONS, square
    canvas = QImage(54, 54, QImage.Format.Format_ARGB32)
    canvas.fill(0)
    painter = QPainter(canvas)
    for kind in ICONS:
        square(painter, QRect(0, 0, 54, 54), None, kind, window)
    painter.end()
    assert canvas.pixelColor(27, 27).alpha() > 0
