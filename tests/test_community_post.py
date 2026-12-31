# -*- coding: utf-8 -*-
"""One post of the Community page with its answers, and one manuscript's corrected readings
(web/pages/community_post.py), drawn on a stand-in database: nothing here reaches the real one."""
from __future__ import annotations

import asyncio
import itertools
from types import SimpleNamespace

import pytest
from nicegui import core, ui
from nicegui.client import Client
from nicegui.testing.general import prepare_simulation
from postgrest.exceptions import APIError

import web.auth_state as auth_state
import web.supabase_client as supabase_client
from tests.image_count_fakes import SYS, VOLUMES, Library, index_of
from tests.test_discovery_replies import _MISSING_TABLE, _FakeSupabase
from web.community_feed import Author, CorrectedManuscript, CorrectedPage, Place, Post
from web.pages import community_parts, community_post
from web.translations import tr

_paths = itertools.count()
PAGES_OF = community_post.pages_of           # the ``site`` fixture puts a stand-in in its place
QUESTION = Post(id=7, kind='question', title='What is this text?', text='First part\n\nSecond part',
                author=Author('u1', 'Ruth Example', 'A Library'), created_at='2026-11-19T10:00:00+00:00')
REPLIES = [
    {'id': 1, 'discovery_id': 7, 'public_user_id': 'u1', 'content': 'my signed reply',
     'is_anonymous': False, 'created_at': '2026-12-01T10:00:00Z'},
    {'id': 2, 'discovery_id': 7, 'public_user_id': None, 'content': 'my anonymous reply',
     'is_anonymous': True, 'created_at': '2026-12-01T11:00:00Z'},
    {'id': 3, 'discovery_id': 7, 'public_user_id': 'u2', 'content': 'someone else',
     'is_anonymous': False, 'created_at': '2026-12-01T12:00:00Z'},
]


@pytest.fixture
def site(monkeypatch):
    """A visitor on a stand-in database: ``draw(function, *args)`` puts it on a page of its own."""
    s = SimpleNamespace(db=_FakeSupabase(), user='u1', admin=False, notes=[], went=[], kept={}, signin=[])

    async def run_now(_semaphore, fn, *args, **kwargs):
        return fn(*args, **kwargs)

    for name in ('get_client', 'get_user_client', 'get_public_read_client'):
        monkeypatch.setattr(supabase_client, name, lambda: s.db)
    monkeypatch.setattr(supabase_client, '_discovery_responses_ready', None)
    monkeypatch.setattr(community_post, 'get_user_client', lambda: s.db)
    monkeypatch.setattr(community_post, 'bounded_io_bound', run_now)
    monkeypatch.setattr(community_post, 'pages_of', lambda _sys_id, _volume='': 0)
    monkeypatch.setattr(auth_state.GlobalAuthState, 'is_logged_in', staticmethod(lambda: bool(s.user)))
    monkeypatch.setattr(auth_state.GlobalAuthState, 'get_user_id', staticmethod(lambda: s.user))
    monkeypatch.setattr(auth_state.GlobalAuthState, 'is_admin', staticmethod(lambda: s.admin))
    monkeypatch.setattr(community_post, 'safe_user_set', s.kept.__setitem__)
    monkeypatch.setattr(community_post, 'safe_user_pop', lambda key, default=None: s.kept.pop(key, default))
    monkeypatch.setattr(community_post, '_sign_in', s.signin.append)
    monkeypatch.setattr(ui, 'notify', lambda message, **kw: s.notes.append((message, kw.get('type'))))
    monkeypatch.setattr(ui.navigate, 'to', s.went.append)
    monkeypatch.setenv('GENIZAH_STORAGE_SECRET', 'x' * 40)

    def draw(function, *args, then=None):
        prepare_simulation()

        async def go():
            core.loop = asyncio.get_running_loop()
            with Client(ui.page(f'/_community_post_{next(_paths)}')) as client:
                made = function(*args)
                if then is not None:
                    await then(made)
            s.all = list(client.elements.values())
            return made
        return asyncio.run(go())
    s.draw = draw
    return s


def _texts(site):
    return [t for t in (getattr(e, 'text', None) or getattr(e, 'content', None) for e in site.all) if t]


def _buttons(site):
    return [e.text for e in site.all if isinstance(e, ui.button)]


def _answers(site, *steps, post=QUESTION):
    """The answers drawn and read, then each step (a coroutine function given them)."""
    async def then(answers):
        await answers.load()
        for step in steps:
            await step(answers)
    return site.draw(community_post.Answers, post, then=then)


def _inserted(site):
    return [args[0] for calls in site.db.calls_on('discovery_responses') for name, args, _k in calls if name == 'insert']


# --- answers ---------------------------------------------------------------------------------------

def test_answers_are_listed_and_counted_and_an_anonymous_one_has_no_name(site):
    site.db.replies = REPLIES
    site.db.profiles = [{'id': 'u2', 'full_name': 'Someone Else', 'username': 'x'}]
    answers = _answers(site)
    assert answers.title.text == tr('{n} answers').format(n=3)
    page = ' '.join(_texts(site))
    assert 'Someone Else' in page and 'my anonymous reply' in page and tr('Anonymous') in page


def test_a_question_without_an_answer_invites_one_and_counts_nothing(site):
    answers = _answers(site)
    assert answers.title.text == tr('Do you know the answer?')
    assert not any('0' in text for text in _texts(site))


def test_only_the_visitors_own_answers_can_be_deleted(site):
    site.db.replies, site.db.mine = list(REPLIES), {1, 2}
    _answers(site)
    assert _buttons(site).count(tr('Delete')) == 2


def test_a_visitor_who_is_not_signed_in_gets_no_delete_button_and_no_lookup(site):
    site.user = None
    site.db.replies, site.db.mine = list(REPLIES), {1, 2}
    _answers(site)
    assert tr('Delete') not in _buttons(site) and tr('Sign in and post') in _buttons(site)
    assert site.db.rpc_calls == []


def test_posting_an_answer_inserts_it_and_reads_the_list_again(site):
    async def write(answers):
        answers.box.value = '  an answer  '
        answers.anonymous.value = True
        site.db.replies = [REPLIES[1]]
        await answers._post()
    answers = _answers(site, write)
    assert _inserted(site) == [{'discovery_id': 7, 'user_id': 'u1', 'content': 'an answer', 'is_anonymous': True}]
    assert answers.box.value == '' and answers.title.text == tr('1 answer')
    assert site.notes == [(tr('Reply posted'), 'positive')]


def test_an_answer_written_before_signing_in_is_kept_and_not_posted(site):
    site.user = None

    async def write(answers):
        answers.box.value = 'I know this one'
        answers.anonymous.value = True
        await answers._post()
    _answers(site, write)
    assert _inserted(site) == [] and site.signin == ['/discoveries/7']
    site.user = 'u1'                                    # signed in, back on the page
    back = _answers(site)
    assert (back.box.value, back.anonymous.value) == ('I know this one', True)      # and still without a name
    again = _answers(site)
    assert (again.box.value, again.anonymous.value) == ('', False)                  # once


def test_a_kept_answer_belongs_to_its_own_post(site):
    site.kept[community_post._KEPT_ANSWER] = {'post': 8, 'text': 'for another post', 'anonymous': True}
    other = _answers(site)
    assert (other.box.value, other.anonymous.value) == ('', False)


def test_a_failed_post_keeps_the_text_and_shows_the_sites_message(site):
    async def write(answers):
        answers.box.value = 'an answer'
        site.db.errors['discovery_responses'] = APIError({'code': '23514', 'message': 'violates check constraint'})
        await answers._post()
    answers = _answers(site, write)
    assert answers.box.value == 'an answer'
    assert site.notes == [(tr('Could not post the reply. Try again later.'), 'negative')]


def test_deleting_an_answer(site):
    site.db.replies, site.db.mine = list(REPLIES), {1, 2}

    async def delete(answers):
        await answers._delete(2)
        await answers._delete(3)                        # not theirs
    answers = _answers(site, delete)
    assert answers.title.text == tr('{n} answers').format(n=2)
    assert site.notes == [(tr('Reply deleted'), 'positive'),
                          (tr('Nothing was changed. You may not have permission.'), 'negative')]


def test_a_failed_read_says_so_and_not_that_there_are_none(site, monkeypatch):
    site.db.errors['discovery_responses'] = TimeoutError('read timed out')
    _answers(site)
    assert tr('Could not load this section. Please refresh the page.') in _texts(site)


def test_a_database_without_the_table_shows_no_answers_section(site):
    site.db.errors['discovery_responses'] = APIError(_MISSING_TABLE)
    assert not _answers(site).section.visible


# --- the post --------------------------------------------------------------------------------------

@pytest.mark.parametrize('user,admin,shown,hidden', [
    (None, False, [], ['Edit', 'Delete', 'Mark as answered', 'Pin', 'Hide']),
    ('u2', False, [], ['Edit', 'Delete', 'Mark as answered', 'Pin', 'Hide']),
    ('u1', False, ['Edit', 'Delete', 'Mark as answered'], ['Pin', 'Hide']),
    ('u9', True, ['Delete', 'Mark as answered', 'Pin', 'Hide'], ['Edit']),
])
def test_who_may_do_what_with_a_post(site, user, admin, shown, hidden):
    site.user, site.admin = user, admin
    site.draw(community_post.create_post_page, QUESTION)
    buttons = _buttons(site)
    assert all(tr(name) in buttons for name in shown) and not any(tr(name) in buttons for name in hidden)
    assert tr('Copy link') in buttons and tr('How to cite') in buttons


def test_the_citation_names_who_what_when_and_where():
    text = community_post.citation(QUESTION)
    assert text.startswith('Ruth Example, "What is this text?"') and text.endswith('https://genizahsearch.com/discoveries/7')
    assert '2026' in text


def test_helpful_is_one_press_and_asks_a_visitor_to_sign_in(site):
    site.user = None

    async def press(_made):
        [button] = [e for e in ui.context.client.elements.values() if e.props.get('data-testid') == 'community-helpful']
        for listener in button._event_listeners.values():
            listener.handler(None)
    site.draw(community_post._helpful, QUESTION, then=press)
    assert site.signin == ['/discoveries/7'] and site.db.rpc_calls == []


def test_a_change_that_changed_nothing_says_so_and_stays(site):
    site.draw(community_post._gone, {'error': 'Nothing was changed', 'no_rows': True})
    assert site.went == [] and site.notes == [(tr('Nothing was changed. You may not have permission.'), 'negative')]
    site.draw(community_post._gone, {'success': True})
    assert site.went == ['/discoveries']


@pytest.mark.parametrize('text,direction', [
    ('Ms. VI B 137 (כי"ח פריס): נתן העזתי, "ספר הבריאה"', 'rtl'),
    ('Part 12 of the book, from "חלילה ליוצרם" to "להכניע היקר לזולל", with added clauses', 'ltr'), ('', 'ltr')])
def test_a_text_runs_as_most_of_its_letters_do(text, direction):
    assert community_parts.direction(text) == direction


@pytest.mark.parametrize('pages,volume,last', [({}, '', 3), ({'IE10': (1, 2, 4)}, '', 4),
                                               ({'IE10': range(1, 9), 'IE20': (2, 3)}, 'IE20', 3),
                                               ({'IE10': (1, 2, 3, 4), 'IE20': (1, 2)}, '', 4)])
def test_the_arrows_reach_the_last_image(site, monkeypatch, pages, volume, last):
    """Without a transcription, past an image the index skips, in a volume, and in the first where none is named."""
    from web.state import state
    library = Library({1: 3})
    monkeypatch.setattr(community_post, 'pages_of', PAGES_OF)
    monkeypatch.setattr('genizah_core.get_volumes_for_sys_id', lambda _s: VOLUMES)
    monkeypatch.setattr(state, 'searcher', index_of(pages, library))
    monkeypatch.setattr(state, 'meta_mgr', library)

    async def forward(box):
        await box._count_pages()
        assert box._arrows.visible
        for _press in range(12):
            box._step(1)
        assert (box._place.page, box._total, box._next.enabled) == (last, last, False)
    site.draw(community_post.PictureBox, (Place(SYS, 'T-S AS 9.9', None, volume),), then=forward)


def test_a_count_that_comes_after_the_reader_went_to_another_volume_is_not_its_count(site, monkeypatch):
    first, second = (Place(SYS, 'T-S AS 9.9', 1, ie) for ie in ('IE10', 'IE20'))
    monkeypatch.setattr('genizah_core.get_volumes_for_sys_id', lambda _s: VOLUMES)

    async def go_on(box):
        def slow(_sys_id, _volume):
            box._place = second                         # chosen while the first is counted
            return 9
        monkeypatch.setattr(community_post, 'pages_of', slow)
        await box._count_pages()
        assert box._total == 0
    site.draw(community_post.PictureBox, (first, second), then=go_on)


# --- what a reader wrote, as HTML -------------------------------------------------------------------

def test_a_readers_text_is_escaped_and_its_browse_links_show_the_shelfmark(monkeypatch):
    monkeypatch.setattr(community_parts, 'describe', lambda s: ('T-S A1.1', '', 'CUL'))
    out = community_parts.text_html('<img src=x onerror=alert(1)> see https://genizahsearch.com/browse?sys_id='
                                    '990000010205171&page=2 and javascript:alert(1)')
    assert '<img' not in out and '&lt;img' in out
    assert 'T-S A1.1' in out and 'href="javascript' not in out


def test_a_link_in_a_text_opens_what_its_writer_linked(monkeypatch):
    monkeypatch.setattr(community_parts, 'describe', lambda s: ('T-S A1.1', '', 'CUL'))
    monkeypatch.setattr('genizah_core.get_volumes_for_sys_id', lambda _s: [
        {'ie_id': 'IE10', 'suffix': 1}, {'ie_id': 'IE20', 'suffix': 2}])
    out = community_parts.text_html('see https://genizahsearch.com/browse?sys_id=990000010205171&page=3&volume_ie=IE20.')
    assert 'href="/browse?sys_id=990000010205171&amp;page=3&amp;volume_ie=IE20"' in out
    assert f'{tr("Volume")} 2, {tr("image")} 3</span></span>.' in out
    for url in ('/manuscript/990000010205171/text', '/browse?sys_id=990000010205171&amp;fl_id=FL7'):
        assert f'href="{url}"' in community_parts.text_html('https://genizahsearch.com' + url.replace('&amp;', '&'))
    for away in ('//example.org/browse?sys_id=990000010205171', '//example.org/a', '/\\example.org/a'):
        assert 'href="/example.org/' in community_parts.text_html('https://genizahsearch.com' + away)


def test_a_link_to_another_site_opens_there_without_a_referrer():
    out = community_parts.text_html('see https://example.org/a?b=1&c="><script>')
    assert '<script>' not in out and 'https://example.org/' in out and 'noopener' in out


# --- corrected readings ----------------------------------------------------------------------------

def test_a_correction_shows_what_changed(site):
    page = CorrectedPage(id=5, place=Place('', 'T-S A1.1', 2), original='אבג דהו זחט', corrected='אבג דהי זחט',
                         author=Author('u2', 'Ruth Example'), created_at='2026-11-01', versions=(5,))
    site.draw(community_post.create_correction_page, CorrectedManuscript((page,)), 5)
    page_html = ' '.join(_texts(site))
    assert 'cw-out' in page_html and 'דהו' in page_html and 'cw-in' in page_html and 'דהי' in page_html
    assert tr('Delete') not in _buttons(site)           # an admin's


def _saved_twice():
    pages = [CorrectedPage(id=ids[-1], place=Place('', 'T-S A1.1', n), original='אבג דהו', corrected='אבג דהי',
                           author=Author('u2', 'Ruth Example'), created_at='2026-11-01', versions=ids)
             for n, ids in ((2, (5, 8)), (3, (6,)))]
    return CorrectedManuscript(tuple(pages))


#: What is said before two pages saved in three versions are deleted.
GOES = tr('Pages of this manuscript corrected by this reader: {n}. Saved versions that will be deleted: '
          '{versions}. This cannot be undone.').format(n=2, versions=3)


def test_the_question_on_a_corrections_page_counts_the_versions_that_go(site, monkeypatch):
    asked, gone = [], []
    monkeypatch.setattr(community_post, 'confirm', lambda *what, note: asked.append((note, what[2])))
    monkeypatch.setattr(community_post, 'delete_correction', lambda version: gone.append(version) or {})
    monkeypatch.setattr(community_post, '_gone', lambda _result: None)
    site.admin = True

    async def press_delete(_made):
        button = next(e for e in ui.context.client.elements.values() if isinstance(e, ui.button) and e.text == tr('Delete'))
        for listener in button._event_listeners.values():
            if listener.type == 'click':
                listener.handler(None)
    site.draw(community_post.create_correction_page, _saved_twice(), then=press_delete)
    (said, yes), = asked
    yes()
    assert said == GOES and gone == [5, 8, 6]


def test_the_question_on_the_community_page_counts_them_too(monkeypatch):
    from web.pages import community
    asked, gone = [], []
    monkeypatch.setattr(community, 'confirm', lambda *what, note: asked.append((note, what[2])))
    monkeypatch.setattr(community, 'delete_correction', lambda version: gone.append(version) or {})
    community._Front._remove_correction(SimpleNamespace(_removed=lambda _results: None), _saved_twice())
    (said, yes), = asked
    yes()
    assert said == GOES and gone == [5, 8, 6]


def test_a_page_of_a_later_volume_says_so_and_shows_that_volumes_image(site, monkeypatch):
    monkeypatch.setattr('genizah_core.get_volumes_for_sys_id', lambda _s: [
        {'ie_id': 'IE10', 'suffix': 1}, {'ie_id': 'IE20', 'suffix': 2}])
    monkeypatch.setattr(community_parts, 'describe', lambda _s: ('T-S A1.1', '', 'CUL'))
    first, second = (CorrectedPage(id=n, place=Place('990000010205171', 'T-S A1.1', 1, f'IE{n}0'), original='אבג דהו',
                                   corrected='אבג דהי', author=Author('u2', 'Ruth Example'), created_at='2026-11-01')
                     for n in (1, 2))
    site.draw(community_post.create_correction_page, CorrectedManuscript((first, second)), 1)
    names = [f'{tr("Volume")} {n}, {tr("image")} 1' for n in (1, 2)]
    drawn = ' '.join(_texts(site))
    assert all(f'>{name}</h2>' in drawn for name in names)
    pictures = [str(e.props.get('src')) for e in site.all if e.tag == 'img']
    assert ['&suffix=1' in pictures[0], '&suffix=2' in pictures[1]] == [True, True], pictures
    assert not [e for e in site.all if '&amp;' in f'{e.props.get("src")} {e.props.get("href")}']
    links = [e.props.get('href') for e in site.all if isinstance(e, ui.button) and e.text == tr('Open in Browse')]
    assert links == [first.place.browse_url, second.place.browse_url]
    from web.pages.community import correction_html
    assert '; '.join(names) in correction_html(CorrectedManuscript((first, second)))
