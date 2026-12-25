# -*- coding: utf-8 -*-
"""What is new for one reader (web/community_notices.py): which answers and reviews they are told of,
and until when a notice is new. No test here reaches the database."""
from __future__ import annotations

import pytest

from tests.test_community_feed import MS_A, MS_B, _build, _post, no_database  # noqa: F401
from web import community_notices as notices
from web.community_notices import ALSO_ANSWERED, ANSWERED, APPROVED, NOT_ACCEPTED, News, _Own

ME, OTHER = 'u1', 'u2'


def _reply(id_, post, author=OTHER, day=20, anonymous=False):
    return {'id': id_, 'discovery_id': post, 'public_user_id': None if anonymous else author,
            'is_anonymous': anonymous, 'created_at': f'2026-11-{day:02d}T10:00:00+00:00'}


def _reviewed(id_, status='approved', sys_id=MS_A, day=22, by='u9', **more):
    return {'id': id_, 'sys_id': sys_id, 'shelfmark': 'T-S A1.1', 'page_number': id_, 'status': status,
            'reviewed_by': by, 'reviewed_at': f'2026-11-{day:02d}T10:00:00+00:00', 'rejection_reason': None,
            'notes': None, **more}


def _news(posts=(), replies=(), reviewed=(), answers=(), user=ME):
    community = _build(discoveries=list(posts), discovery_responses=list(replies))
    return notices.build(community, _Own(tuple(reviewed), frozenset(answers)), user)


def _kinds(news):
    return [(n.kind, n.url) for n in news.notices]


def test_an_answer_to_the_readers_post_is_told_and_their_own_is_not():
    news = _news([_post(1), _post(2)], [_reply(1, 1), _reply(2, 2, author=ME)])
    assert _kinds(news) == [(ANSWERED, '/discoveries/1#answer')]
    assert news.notices[0].author.name == 'scribe'


def test_of_several_answers_to_one_post_the_newest_is_told():
    news = _news([_post(1)], [_reply(1, 1, day=20), _reply(2, 1, day=25)])
    assert [n.at[:10] for n in news.notices] == ['2026-11-25']


def test_an_anonymous_answer_is_told_without_a_name_unless_it_is_the_readers_own():
    replies = [_reply(7, 1, anonymous=True)]
    [notice] = _news([_post(1)], replies).notices
    assert notice.author.id is None and not notice.author.name
    assert _news([_post(1)], replies, answers=[7]).notices == ()


def test_who_answered_a_post_is_told_of_later_answers_only():
    post = _post(1, user_id='u3')
    assert _kinds(_news([post], [_reply(1, 1, day=20), _reply(2, 1, author=ME, day=21)])) == []
    later = [_reply(2, 1, author=ME, day=21), _reply(3, 1, day=23)]
    assert _kinds(_news([post], later)) == [(ALSO_ANSWERED, '/discoveries/1#answer')]
    anonymous = [_reply(2, 1, day=21, anonymous=True), _reply(3, 1, day=23)]
    assert _kinds(_news([post], anonymous, answers=[2])) == [(ALSO_ANSWERED, '/discoveries/1#answer')]
    assert _kinds(_news([post], [_reply(3, 1)])) == [], 'a discussion they took no part in'


def test_an_answer_to_a_post_that_is_no_longer_shown_is_not_told():
    assert _news([], [_reply(1, 1)]).notices == ()


def test_the_corrections_of_one_manuscript_are_one_notice_for_each_outcome():
    rows = [_reviewed(1, day=20), _reviewed(2, day=22), _reviewed(3, sys_id=MS_B, day=21),
            _reviewed(4, 'rejected', day=23, rejection_reason='The word is clear', notes='x')]
    refused, approved, other = _news(reviewed=rows).notices
    assert (approved.kind, approved.count, approved.pages) == (APPROVED, 2, (1, 2))
    assert approved.url == '/discoveries/correction/2'
    assert (refused.kind, refused.url, refused.reason) == (NOT_ACCEPTED, '/corrections', 'The word is clear')
    assert (other.kind, other.count) == (APPROVED, 1)


def test_a_review_by_the_reader_and_a_correction_that_waits_are_not_told():
    assert _news(reviewed=[_reviewed(1, by=ME), _reviewed(2, 'pending'), _reviewed(3, reviewed_at=None)]).notices == ()


# --- what the reader has seen ----------------------------------------------------------------------

@pytest.fixture
def session(monkeypatch):
    kept = {}
    monkeypatch.setattr(notices, 'safe_user_get', lambda key, default=None: kept.get(key, default))
    monkeypatch.setattr(notices, 'safe_user_set', kept.__setitem__)
    return kept


def _at(value):
    return News((notices.Notice(ANSWERED, value, '/x'),))


def test_a_notice_is_new_until_it_was_seen(session):
    news = _at('2099-01-02T00:00:00+00:00')
    assert news.new(notices.seen(ME)) == news.notices
    notices.mark_seen(ME, news)
    assert news.new(notices.seen(ME)) == ()
    assert _at('2099-01-03T00:00:00+00:00').new(notices.seen(ME))


def test_an_old_notice_is_not_new_the_first_time(session):
    assert _at('2020-01-01T00:00:00+00:00').new(notices.seen(ME)) == ()


def test_seeing_older_news_does_not_make_the_newer_new_again_and_readers_are_apart(session):
    notices.mark_seen(ME, _at('2099-02-01T00:00:00+00:00'))
    notices.mark_seen(ME, _at('2099-01-01T00:00:00+00:00'))
    notices.mark_seen(OTHER, _at('2099-01-05T00:00:00+00:00'))
    assert notices.seen(ME).startswith('2099-02') and notices.seen(OTHER).startswith('2099-01-05')
    session['community_notices_seen'] = 'damaged'
    assert notices.seen(ME) < '2099'


# --- reading ---------------------------------------------------------------------------------------

@pytest.fixture
def reads(monkeypatch):
    """The community and the reader's own rows, counted; the clock stands still."""
    made = []
    state = {'community': _build(discoveries=[_post(1)], discovery_responses=[_reply(1, 1)]), 'fail': False}

    def own(user_id, client, community, reviewer):
        made.append((user_id, client, reviewer))
        if state['fail']:
            raise RuntimeError('slow')
        return _Own((_reviewed(1),), frozenset(), 3 if reviewer else 0, notices._unsigned(community))
    notices._kept.clear()
    monkeypatch.setattr(notices.feed, 'load', lambda: state['community'])
    monkeypatch.setattr(notices.feed, 'kept', lambda: state['community'])
    monkeypatch.setattr(notices, '_read_own', own)
    yield state, made
    notices._kept.clear()


def test_the_readers_rows_are_read_once_and_only_for_them(reads):
    _state, made = reads
    assert notices.kept(ME) is None
    assert len(notices.load(ME, 'client').notices) == 2
    assert len(notices.load(ME, 'client').notices) == 2 and len(notices.kept(ME).notices) == 2
    assert made == [(ME, 'client', False)]
    assert notices.kept(OTHER) is None, 'one reader never gets another\'s'
    assert notices.load(OTHER, 'theirs', reviewer=True).to_review == 3


def test_a_new_anonymous_answer_is_asked_about_before_it_is_told(reads):
    state, made = reads
    notices.load(ME, 'client')
    state['community'] = _build(discoveries=[_post(1)], discovery_responses=[_reply(2, 1, anonymous=True)])
    assert notices.kept(ME) is None
    notices.load(ME, 'client')
    assert len(made) == 2


def test_when_the_readers_rows_do_not_come_the_answers_show_and_it_is_tried_again(reads):
    state, made = reads
    state['fail'] = True
    assert _kinds(notices.load(ME, 'client')) == [(ANSWERED, '/discoveries/1#answer')]
    state['fail'] = False
    assert len(notices.load(ME, 'client').notices) == 2 and len(made) == 2


class _Query:
    """A query that only reads, and records what it was asked."""
    def __init__(self, table, asked, rows, count):
        self.asked, self.rows, self.count_ = asked, rows, count
        asked.append([table])
        self.not_ = self

    def __getattr__(self, name):
        if name not in ('select', 'eq', 'neq', 'is_', 'order', 'limit'):
            raise AssertionError(f'a read called {name}')

        def step(*args, **_kw):
            self.asked[-1].append((name, *args))
            return self
        return step

    def execute(self):
        from types import SimpleNamespace
        return SimpleNamespace(data=self.rows, count=self.count_)


def test_only_a_reviewer_asks_how_many_corrections_wait(monkeypatch):
    from types import SimpleNamespace

    from web import supabase_client
    monkeypatch.setattr(supabase_client, 'get_my_discovery_response_ids', lambda post, client: {post * 10})
    community = _build(discoveries=[_post(1)], discovery_responses=[_reply(10, 1, anonymous=True), _reply(11, 1)])
    asked = []
    client = SimpleNamespace(table=lambda name: _Query(name, asked, [_reviewed(1)], 4))
    own = notices._read_own(ME, client, community, reviewer=False)
    assert (own.to_review, own.answers, own.asked, len(asked)) == (0, {10}, {10}, 1)
    assert ('eq', 'author_id', ME) in asked[0]
    assert notices._read_own(ME, client, community, reviewer=True).to_review == 4
    assert ('eq', 'status', 'pending') in asked[-1] and ('neq', 'author_id', ME) in asked[-1]
