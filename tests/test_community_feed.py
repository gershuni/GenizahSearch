# -*- coding: utf-8 -*-
"""What the Community page shows, from the tables' rows (web/community_feed.py).

No test here reaches the database: every client is a stand-in that only answers reads, and no write
of the website is called.
"""
from __future__ import annotations

import asyncio
import inspect
import threading
from types import SimpleNamespace

import pytest

from web import community_feed as feed
from web import supabase_client
from web.community_feed import CORRECTIONS, POSTS, Community, Place

MS_A, MS_B, MS_C, MS_D = (f'99000000{n}0205171' for n in range(1, 5))
PEOPLE = {'u1': {'id': 'u1', 'full_name': 'Ruth Example', 'username': 'ruth', 'affiliation': 'A Library'},
          'u2': {'id': 'u2', 'full_name': '', 'username': 'scribe', 'affiliation': None}}
NAMES = {MS_A: 'T-S A1.1', MS_B: 'T-S B2.2', MS_C: 'ENA 3.3', MS_D: 'Ms. Heb. d. 4'}


@pytest.fixture(autouse=True)
def no_database(monkeypatch):
    def refuse(*_a, **_k):
        raise AssertionError('a test asked for a real client')
    for name in ('get_client', 'get_user_client', 'get_public_read_client'):
        if hasattr(supabase_client, name):
            monkeypatch.setattr(supabase_client, name, refuse)


def _build(replies=None, **rows):
    return feed.build(rows, PEOPLE, replies=replies or {}, shelfmark_of=lambda s: NAMES.get(s, ''))


def _post(id_, **more):
    return {'id': id_, 'user_id': 'u1', 'type': 'discovery', 'title': f'Post {id_}', 'content': 'Text', 'shelfmarks': [],
            'is_anonymous': False, 'is_pinned': False, 'status': 'active', 'upvotes': 0,
            'created_at': f'2026-11-{id_:02d}T10:00:00+00:00', **more}


# --- a post's manuscripts --------------------------------------------------------------------------

def test_a_posts_manuscripts_come_from_the_column_both_apps_write():
    assert feed.places_of([{'document_id': MS_A, 'shelfmark': 'T-S A1.1', 'page_number': 2}, 'ENA 3.3', {}, None]) == (
        Place(MS_A, 'T-S A1.1', 2), Place('', 'ENA 3.3', None))


@pytest.mark.parametrize('text,place', [
    (f'See https://genizahsearch.com/browse?sys_id={MS_A}&page=3 there', Place(MS_A, '', 3)),
    (f'https://genizahsearch.com/browse?highlight=x&sys_id={MS_A}', Place(MS_A, '', None)),
    (f'https://genizahsearch.com/manuscript/{MS_B}', Place(MS_B, '', None)),
    (f'(https://genizahsearch.com/browse?volume_ie=IE20&page=3&sys_id={MS_A}).', Place(MS_A, '', 3, 'IE20')),
    (f'https://genizahsearch.com/browse?sys_id={MS_A}&page=3&volume_ie=IE20, there', Place(MS_A, '', 3, 'IE20')),
])
def test_a_post_that_names_none_takes_them_from_its_browse_links(text, place):
    assert feed.places_of([], text) == (place,)
    assert feed.places_of(None, 'no link here') == ()


def test_a_manuscript_named_without_an_image_takes_the_one_its_link_names():
    text = f'https://genizahsearch.com/browse?sys_id={MS_A}&page=29 and /browse?sys_id={MS_A}&page=30'
    assert feed.places_of([{'document_id': MS_A, 'shelfmark': 'T-S A1.1'}], text) == (Place(MS_A, 'T-S A1.1', 29),)
    assert feed.places_of([{'document_id': MS_A, 'shelfmark': 'T-S A1.1', 'page_number': 4}], text)[0].page == 4


def test_its_link_gives_the_volume_too_when_it_is_the_same_image():
    text = f'https://genizahsearch.com/browse?sys_id={MS_A}&page=3&volume_ie=IE20'
    for page, place in ((None, Place(MS_A, 'x', 3, 'IE20')), (3, Place(MS_A, 'x', 3, 'IE20')), (4, Place(MS_A, 'x', 4))):
        assert feed.places_of([{'document_id': MS_A, 'shelfmark': 'x', 'page_number': page}], text) == (place,)


def test_a_manuscript_named_twice_is_listed_once_in_its_first_place():
    text = ' '.join(f'https://genizahsearch.com/browse?sys_id={s}' for s in (MS_A, MS_B, MS_A))
    assert [p.sys_id for p in feed.places_of([], text)] == [MS_A, MS_B]


def test_a_post_about_a_manuscript_is_found_from_it():
    community = _build(discoveries=[_post(1, shelfmarks=[{'document_id': MS_A}]),
                                    _post(2, shelfmarks=[{'document_id': MS_B}, {'document_id': MS_A}]), _post(3)])
    assert [p.id for p in community.about(MS_A)] == [2, 1]
    assert community.about('') == () and community.about(MS_C) == ()
    assert community.post(1).places[0].shelfmark == 'T-S A1.1'       # looked up when the row has none


# --- posts -----------------------------------------------------------------------------------------

def test_pinned_first_then_the_newest_with_real_counts():
    """Post 4 was found helpful twice, so it stands two weeks ahead of its date (``Post.standing``)."""
    community = _build(replies={2: 4}, discoveries=[
        _post(1, is_pinned=True), _post(2, type='question'), _post(3, type='question', status='answered'),
        _post(4, type='identification', upvotes=2), _post(5, type='note')])
    assert [p.id for p in community.posts] == [1, 4, 5, 3, 2]
    assert [p.id for p in community.open_questions] == [2]
    assert (len(community.findings), len(community.questions)) == (3, 2)
    assert community.post(2).replies == 4 and community.post(4).helpful == 2 and community.post(5).kind == 'discovery'


@pytest.mark.parametrize('helpful,older_first', [(0, False), (1, False), (2, True)])
def test_each_reader_it_helped_puts_a_post_a_week_ahead_of_its_date(helpful, older_first):
    """Two posts ten days apart: one reader is not enough to bring the older one first, two are."""
    community = _build(discoveries=[_post(5, type='question', upvotes=helpful), _post(15, type='question')])
    assert [p.id for p in community.open_questions] == ([5, 15] if older_first else [15, 5])


def test_a_pinned_post_stays_before_the_most_helpful_one_and_a_bad_date_goes_last():
    community = _build(discoveries=[_post(1, is_pinned=True), _post(2, upvotes=50), _post(3, created_at='soon'),
                                    _post(4, upvotes=-3)])
    assert [p.id for p in community.posts] == [1, 2, 4, 3]


def test_an_anonymous_authors_name_is_nowhere_in_what_is_loaded():
    community = _build(discoveries=[_post(1, is_anonymous=True)])
    assert 'Ruth' not in repr(community) and 'A Library' not in repr(community)
    assert community.posts[0].anonymous and community.posts[0].author.name == ''
    assert community.of('u1').posts == community.posts        # still theirs to edit


def test_a_name_is_the_full_one_or_the_username():
    community = _build(comments=[{'id': 1, 'author_id': 'u2', 'sys_id': MS_A, 'content': 'note', 'created_at': '1'},
                                 {'id': 2, 'author_id': 'gone', 'sys_id': MS_A, 'content': 'note', 'created_at': '0'},
                                 {'id': 3, 'author_id': 'u1', 'sys_id': MS_A, 'content': '  ', 'created_at': '0'}])
    assert [n.author.name for n in community.notes] == ['scribe', '']        # an empty note is not shown


# --- corrections -----------------------------------------------------------------------------------

def _correction(id_, sys_id, page, author='u1', at='2026-11-01', **more):
    return {'id': id_, 'author_id': author, 'sys_id': sys_id, 'shelfmark': '', 'page_number': page,
            'original_text': 'before', 'corrected_text': f'after {id_}', 'created_at': at, **more}


def test_corrections_are_one_per_page_and_reader_and_together_by_manuscript():
    community = _build(corrections=[
        _correction(1, MS_A, 2, at='2026-11-01'), _correction(2, MS_A, 2, at='2026-11-03'),
        _correction(3, MS_A, 1, at='2026-11-02'), _correction(4, MS_A, 1, author='u2', at='2026-11-05'),
        _correction(5, MS_B, 1, at='2026-10-01')])
    shown = [[(p.id, p.place.page) for p in m.pages] for m in community.corrections]
    assert shown == [[(4, 1)], [(3, 1), (2, 2)], [(5, 1)]]
    mine = community.corrections[1]
    assert sorted(mine.versions) == [1, 2, 3] and mine.created_at == '2026-11-03'
    assert community.correction(1) is mine and community.correction(99) is None   # an older version's link


def test_the_same_image_number_in_two_volumes_is_two_pages(monkeypatch):
    volumes = {MS_A: [{'ie_id': 'IE20', 'suffix': 2}, {'ie_id': 'IE90', 'suffix': 1}], MS_B: [{'ie_id': 'IE30', 'suffix': 1}]}
    monkeypatch.setattr('genizah_core.get_volumes_for_sys_id', lambda sys_id: volumes.get(sys_id, []))
    rows = [_correction(1, MS_A, 1, ie_id='IE90', at='2026-11-01'), _correction(2, MS_A, 1, ie_id='IE20', at='2026-11-02'),
            _correction(3, MS_A, 1, at='2026-11-03'),               # names no volume: the first
            _correction(4, MS_B, 1, ie_id='IE30', at='2026-10-01'), _correction(5, MS_B, 1, at='2026-10-02')]
    community = feed.build({'corrections': rows}, PEOPLE, replies={}, shelfmark_of=NAMES.get, volume_of=feed.volume_of)
    of_a, of_b = community.corrections
    assert [(p.id, p.place.volume, p.versions) for p in of_a.pages] == [(3, 'IE90', (1, 3)), (2, 'IE20', (2,))]
    assert [(p.id, p.place.volume, p.versions) for p in of_b.pages] == [(5, '', (4, 5))]
    assert community.corrected_pages == 3
    assert of_a.pages[1].place.browse_url == f'/browse?sys_id={MS_A}&page=1&volume_ie=IE20'
    assert of_b.place.browse_url == f'/browse?sys_id={MS_B}&page=1'


# --- joins -----------------------------------------------------------------------------------------

def _join(id_, a, b, kind='content', user='u1', at=None, notes=''):
    return {'id': id_, 'user_id': user, 'fragment_a_sys_id': a, 'fragment_a_shelfmark': NAMES[a],
            'fragment_b_sys_id': b, 'fragment_b_shelfmark': NAMES[b], 'join_type': kind, 'notes': notes,
            'created_at': at or f'2026-11-{id_:02d}'}


def test_one_readers_joins_of_one_fragment_are_one_group():
    community = _build(fragment_joins=[_join(1, MS_B, MS_A, notes='a note'), _join(2, MS_C, MS_A, notes='a note'),
                                       _join(3, MS_A, MS_D, kind='physical'), _join(4, MS_A, MS_D, user='u2')])
    assert [sorted(j.id for j in g.joins) for g in community.joins] == [[4], [3], [1, 2]]
    group = community.joins[2]
    assert sorted(p.sys_id for p in group.places) == [MS_A, MS_B, MS_C]
    assert group.notes == ('a note',)


def test_a_join_that_links_two_groups_makes_one():
    community = _build(fragment_joins=[_join(1, MS_A, MS_B), _join(2, MS_C, MS_D), _join(3, MS_B, MS_C)])
    assert [sorted(j.id for j in g.joins) for g in community.joins] == [[1, 2, 3]]


# --- reading ---------------------------------------------------------------------------------------

class _Query:
    """A read of one table. It has no insert, update or delete: a write would raise."""

    def __init__(self, db, table):
        self.db, self.table, self.filters = db, table, {}
        self.sorted, self.most = None, None

    def select(self, *_a, **_k): return self
    def in_(self, *_a): return self

    def order(self, column, desc=False):
        self.sorted = (column, desc)
        return self

    def limit(self, most):
        self.most = most
        return self

    def range(self, start, _end):
        self.filters['from'] = start
        return self

    def eq(self, column, value):
        self.filters[column] = value
        return self

    def execute(self):
        self.db.asked[self.table] = {k: v for k, v in self.filters.items() if k != 'from'}
        if self.table in self.db.broken:
            raise TimeoutError('no answer')
        # A row that lacks a column passes its filter: most rows here give only what their test is about
        rows = [] if self.filters.get('from') else [
            row for row in self.db.rows.get(self.table, [])
            if all(row.get(k, v) == v for k, v in self.filters.items() if k != 'from')]
        if self.sorted and all(self.sorted[0] in row for row in rows):
            rows = sorted(rows, key=lambda row: row[self.sorted[0]], reverse=self.sorted[1])
        rows = rows[:self.most]
        return type('R', (), {'data': rows, 'count': len(rows)})()


class _Db:
    def __init__(self, **rows):
        self.rows, self.broken, self.asked = rows, set(), {}

    def table(self, name):
        return _Query(self, name)


@pytest.fixture
def db(monkeypatch, no_database):
    fake = _Db(discoveries=[_post(1)], profiles=list(PEOPLE.values()))
    monkeypatch.setattr(supabase_client, 'get_client', lambda: fake)
    monkeypatch.setattr(feed, '_shelfmark_of', lambda s: NAMES.get(s, ''))
    feed.forget()
    yield fake
    feed.forget()


def test_only_public_rows_are_asked_for(db):
    feed.read()
    assert db.asked['discoveries'] == {'is_hidden': False}
    assert db.asked['corrections'] == {'status': 'approved'}
    assert db.asked['comments'] == {'is_public': True}


def test_a_table_that_fails_is_named_and_the_others_show(db):
    db.broken = {'corrections'}
    community = feed.read()
    assert community.failed == {CORRECTIONS} and len(community.posts) == 1
    db.broken = {'discoveries'}
    assert feed.read().failed == {POSTS}


def test_who_answered_is_read_with_the_posts_and_an_anonymous_answer_names_no_one(db):
    db.rows['discovery_responses'] = [
        {'id': 5, 'discovery_id': 1, 'public_user_id': 'u2', 'is_anonymous': False, 'created_at': '2026-11-20'},
        {'id': 6, 'discovery_id': 1, 'public_user_id': 'u2', 'is_anonymous': True, 'created_at': '2026-11-21'}]
    anonymous, signed = feed.read().replies             # newest first
    assert (signed.post_id, signed.author.name) == (1, 'scribe')
    assert anonymous.anonymous and anonymous.author == feed.Author()


def test_the_page_shows_without_the_answers_when_they_cannot_be_read(db):
    db.broken = {'discovery_responses'}
    community = feed.read()
    assert community.replies == () and len(community.posts) == 1


def test_what_was_read_is_kept_until_it_is_forgotten(db):
    first = feed.load()
    assert feed.load() is first and feed.kept() is first
    db.rows['discoveries'] = [_post(1), _post(2)]
    feed.forget()
    assert feed.kept() is None and len(feed.load().posts) == 2


def test_a_read_with_a_failure_is_not_kept(db):
    db.broken = {'comments'}
    assert feed.load().failed
    db.broken = set()
    assert not feed.load().failed


def test_an_older_one_is_shown_while_it_is_read_again(db, monkeypatch):
    first = feed.load()
    monkeypatch.setattr(feed, 'KEEP_SECONDS', 0)
    db.rows['discoveries'] = [_post(1), _post(2)]
    assert feed.load() is first                     # no visitor waits
    for thread in threading.enumerate():
        if thread.name == 'community-refresh':
            thread.join(5)
    assert len(feed.load().posts) == 2


def test_one_older_than_the_newest_is_still_at_its_address(db, monkeypatch):
    monkeypatch.setattr('shared.community.MOST_ROWS', 1)
    db.rows.update(discoveries=[_post(1), _post(2)],
                   corrections=[_correction(1, MS_A, 1, at='2026-10-01'), _correction(2, MS_B, 1, at='2026-11-01')])
    assert feed.load().post(1) is None and feed.load().correction(1) is None
    assert feed.find_post(1).title == 'Post 1' and feed.find_post(1).author.name == 'Ruth Example'
    assert feed.find_correction(1).place.shelfmark == 'T-S A1.1'
    assert feed.find_post(2) is feed.load().post(2) and feed.find_correction(2) is feed.load().correction(2)
    assert feed.find_post(3) is None and feed.find_correction(3) is None and feed.find_post(2 ** 70) is None


def test_an_older_corrections_page_has_the_readers_other_pages_of_the_manuscript(db, monkeypatch):
    db.rows['corrections'] = [_correction(1, MS_A, 1), _correction(2, MS_A, 2), _correction(3, MS_A, 3, author='u2')]
    monkeypatch.setattr(feed, 'load', lambda: Community())
    assert [p.id for p in feed.find_correction(1).pages] == [1, 2]


def test_what_is_not_public_is_not_found_by_its_id_either(db):
    db.rows.update(discoveries=[_post(1, is_hidden=True)],
                   corrections=[_correction(1, MS_A, 1, status='pending'), _correction(2, MS_A, 1, status='approved')])
    assert feed.find_post(1) is None and feed.find_correction(1) is None
    assert [p.id for p in feed.find_correction(2).pages] == [2]


def test_a_post_that_could_not_be_read_is_not_a_post_that_is_gone(db):
    db.broken = {'discoveries'}
    with pytest.raises(TimeoutError):
        feed.find_post(1)
    from web.pages.community import one_now
    assert asyncio.run(one_now(feed.find_post, 1)) == (None, False)
    db.broken = set()
    found, answered = asyncio.run(one_now(feed.find_post, 1))
    assert found.id == 1 and answered
    assert asyncio.run(one_now(feed.find_post, 9)) == (None, True)


@pytest.mark.parametrize('post,answered,shown', [(True, True, 'post'), (False, True, 'missing'), (False, False, 'error')])
def test_the_addresses_ask_for_the_one_they_name(monkeypatch, post, answered, shown):
    """web/main.py's routes: what each shows when the post or correction is there, is gone, did not come."""
    from contextlib import nullcontext

    from web import main
    drawn, asked = [], []
    found = SimpleNamespace(id=7, title='T', text='x', url='/u', place=Place('', 'T-S A1.1')) if post else None

    async def one_now(find, item_id):
        asked.append((find, item_id))
        return found, answered
    monkeypatch.setattr('web.pages.community.one_now', one_now)
    monkeypatch.setattr(main, '_community_page', lambda *_a, **_k: nullcontext())
    monkeypatch.setattr(main.ui, 'column', lambda: SimpleNamespace(classes=lambda _c: None))
    monkeypatch.setattr('web.client_guard.show_load_error', lambda _where: drawn.append('error'))
    monkeypatch.setattr('web.pages.community_post.create_missing_page', lambda: drawn.append('missing'))
    monkeypatch.setattr('web.pages.community_post.create_post_page', lambda _post: drawn.append('post'))
    monkeypatch.setattr('web.pages.community_share.create_edit_page', lambda _post: drawn.append('post'))
    monkeypatch.setattr('web.pages.community_post.create_correction_page', lambda _found, _id: drawn.append('post'))

    async def go():
        await main._community_post_page(7, edit=False)
        await main._community_post_page(7, edit=True)
        await inspect.unwrap(main.community_correction_route)(8)
    asyncio.run(go())
    assert asked == [(feed.find_post, 7), (feed.find_post, 7), (feed.find_correction, 8)] and drawn == [shown] * 3


def test_what_a_write_changed_is_read_again(db):
    """The decorator itself, round a function of the test's own."""
    @supabase_client._changes_the_community
    def write():
        raise TimeoutError                          # its answer was lost: the row may be there
    feed.load()
    with pytest.raises(TimeoutError):
        write()
    assert feed.kept() is None


@pytest.mark.parametrize('name', '''create_correction update_correction delete_correction create_comment
    update_comment delete_comment create_discovery update_discovery set_discovery_answered
    set_discovery_pinned delete_discovery hide_discovery
    create_fragment_join create_fragment_joins delete_fragment_join create_discovery_response
    delete_discovery_response vote_discovery hide_published_join'''.split())
def test_every_write_the_page_shows_carries_it(name):
    # looked at, not called
    assert hasattr(getattr(supabase_client, name), '__wrapped__')


def test_nothing_is_an_empty_community_and_belongs_to_no_one():
    assert len(Community()) == 0 and len(_build(discoveries=[_post(1)]).of(None)) == 0
