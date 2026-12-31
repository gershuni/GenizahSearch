# -*- coding: utf-8 -*-
"""What the website and the desktop share of the community, where one of them alone uses it or a cache is between:
the rows kept as JSON, a read that failed in part, the reader's own rows, and the first change of a correction.

The rules themselves are tests/test_community_feed.py's, the words tests/test_community_post.py's and the notices
tests/test_community_notices.py's. No test reaches the database: tests/community_fakes.py stands in for it.
"""
from __future__ import annotations

import json
import re
from dataclasses import replace
from pathlib import Path

import pytest

from shared import community as model
from shared import community_store as store
from shared import community_words as words
from shared.community import Community, Place
from shared.text_changes import BRIEF_WORDS, IN, OUT, SAME, brief, compare
from tests.community_fakes import ME, MS_A, MS_B, MS_D, NAMES, OTHER, Db, answer, correction, join, note, post, puzzle


def _db(**more):
    return Db(**{'discoveries': [post(1), post(2, type='question', is_anonymous=True)], 'corrections': [correction(3)],
                 'comments': [note(4), note(5, author_id=ME, is_public=False)], 'fragment_joins': [join(6, MS_A, MS_B)],
                 'published_joins': [puzzle('p1')], 'discovery_responses': [answer(7, 1), answer(8, 2)], **more})


def _read(db):
    return model.read_rows(db, count_replies=lambda ids: store.count_answers(db, ids))


def _built(read):
    return model.from_rows(read, shelfmark_of=lambda s: NAMES.get(s, ''))


# --- what is kept ----------------------------------------------------------------------------------

def test_rows_kept_as_json_give_the_same_community():
    read = _read(_db())
    again = json.loads(json.dumps(read, ensure_ascii=False))
    assert _built(again) == _built(read)
    assert _built(again).post(1).replies == 1, "a post's number is text once it was a key in JSON"
    assert (len(_built(read).posts), len(_built(read).notes), len(_built(read).joins)) == (2, 1, 1)


def test_the_name_behind_an_anonymous_post_is_not_even_asked_for():
    db = _db(discoveries=[post(1, user_id='u-secret', is_anonymous=True)], corrections=[], comments=[], fragment_joins=[],
             published_joins=[], discovery_responses=[])
    db.rows['profiles'].append({'id': 'u-secret', 'full_name': 'Secret Name', 'username': 's', 'affiliation': ''})
    read = _read(db)
    assert 'u-secret' not in read['people'] and 'Secret Name' not in repr(_built(read))


def test_no_table_read_is_no_answer_and_an_empty_one_is():
    db = _db()
    db.broken = {'discoveries', 'corrections', 'comments', 'fragment_joins', 'published_joins'}
    assert model.nothing_read(_read(db))
    empty = Db(discoveries=[], corrections=[], comments=[], fragment_joins=[], published_joins=[], discovery_responses=[])
    assert not model.nothing_read(_read(empty))


@pytest.mark.parametrize('kept', [True, False])
def test_a_part_that_failed_is_filled_from_what_was_kept_or_said_to_be_missing(kept):
    earlier = _read(_db(comments=[note(20, content='kept')]))
    db = _db(discoveries=[post(1), post(9)])
    db.broken = {'comments', 'published_joins'}
    read, stale = model.with_kept(_read(db), earlier if kept else None)
    community = _built(read)
    assert {p.id for p in community.posts} == {1, 9}
    if kept:
        assert stale == {'notes', 'joins'} and community.failed == frozenset()
        assert [n.text for n in community.notes] == ['kept'] and len(community.puzzles) == 1
    else:
        assert stale == frozenset() and community.failed == {'notes', 'joins'} and community.notes == ()


def test_kept_posts_have_the_number_of_answers_they_were_kept_with():
    earlier = _read(_db())
    db = _db()
    db.broken = {'discoveries'}
    read, stale = model.with_kept(_read(db), earlier)
    assert stale == {'posts'} and _built(read).post(1).replies == 1


@pytest.mark.parametrize('kept', ['kept', 'none', 'kept without it'])
def test_answers_that_could_not_be_counted_leave_the_rest_and_are_said(kept):
    """The count raising threw away the tables that had been read."""
    db = _db(discoveries=[post(1), post(9)])
    db.broken = {'discovery_responses'}
    fresh = _read(db)
    earlier = {'kept': _read(_db()), 'none': None, 'kept without it': json.loads(json.dumps(fresh))}[kept]
    read, stale = model.with_kept(fresh, earlier)
    community = _built(read)
    assert {p.id for p in community.posts} == {1, 9} and len(community.corrections) == len(community.notes) == 1
    assert (stale, community.failed) == (({'posts'}, frozenset()) if kept == 'kept' else (frozenset(), {'posts'}))
    assert community.post(1).replies == (1 if kept == 'kept' else 0)


def test_a_whole_read_takes_nothing_from_what_was_kept():
    read = _read(_db())
    assert model.with_kept(read, _read(_db(comments=[note(20)]))) == (read, frozenset())


def test_a_new_number_of_votes_puts_a_post_in_its_new_place_and_a_pinned_one_stays_first():
    community = _built(_read(_db(discoveries=[post(1), post(2), post(3, is_pinned=True)])))
    assert [p.id for p in community.posts] == [3, 2, 1]
    voted = community.with_helpful(1, 5)
    assert [(p.id, p.helpful) for p in voted.posts] == [(3, 0), (1, 5), (2, 0)]
    assert replace(voted, posts=community.posts) == community and community.post(1).helpful == 0


# --- the reader's own ------------------------------------------------------------------------------

def test_the_readers_own_rows_stand_among_their_public_ones():
    db = _db(corrections=[correction(3, author_id=ME), correction(9, MS_D, author_id=ME, status='rejected', rejection_reason=' why '),
                          correction(10, MS_B, author_id=ME, status='draft'), correction(11, MS_B, author_id=OTHER, status='pending')])
    rows = model.read_own(db, ME)
    assert {row['id'] for row in rows['corrections']} == {9, 10} and [row['id'] for row in rows['comments']] == [5]
    community = _built(_read(db))
    mine = model.with_own(community.of(ME), rows, shelfmark_of=lambda s: NAMES.get(s, ''))
    assert [(m.status, m.reason) for m in mine.corrections] == [('draft', ''), ('rejected', 'why'), ('approved', '')]
    assert [(n.id, n.public) for n in mine.notes] == [(5, False)]
    assert community.correction(9) is None and len(community.notes) == 1, 'what is private is in no public list'


def test_the_readers_corrections_are_there_in_every_status_the_table_allows():
    sql = Path(__file__).resolve().parents[1] / 'supabase_setup.sql'
    allowed = re.search(r"CREATE TABLE[^;]*\bcorrections \(.*?status TEXT[^(]*CHECK \(status IN \(([^)]*)\)",
                        sql.read_text(encoding='utf-8'), re.S).group(1)
    statuses = re.findall(r"'(\w+)'", allowed)
    assert 'under_review' in statuses
    db = _db(corrections=[correction(30 + n, MS_B, author_id=ME, status=status) for n, status in enumerate(statuses)])
    mine = model.with_own(_built(_read(db)).of(ME), model.read_own(db, ME), shelfmark_of=lambda s: NAMES.get(s, ''))
    assert sorted(m.status for m in mine.corrections) == sorted(statuses)


def _busy(**more):
    """The reader's own rows of every kind, each older than the two of others that fill its table."""
    return _db(discoveries=[post(1, user_id=ME), post(2), post(3)],
               corrections=[correction(1, author_id=ME), correction(2, MS_B), correction(3, MS_D),
                            correction(4, MS_B, author_id=ME, status='pending')],
               comments=[note(1, author_id=ME), note(2), note(3), note(4, author_id=ME, is_public=False)],
               fragment_joins=[join(1, MS_A, MS_B, user_id=ME), join(2, MS_A, MS_B), join(3, MS_B, MS_D)],
               published_joins=[puzzle('p1', user_id=ME, created_at='2026-01-01'), puzzle('p2'), puzzle('p3')],
               discovery_responses=[answer(7, 1)], **more)


def test_newer_rows_of_others_do_not_push_out_the_readers_own(monkeypatch):
    monkeypatch.setattr(model, 'MOST_ROWS', 2)
    db = _busy()
    assert not len(_built(_read(db)).of(ME)), 'read for everybody, they are past the newest'
    community = _built(model.read_rows(db, count_replies=lambda ids: store.count_answers(db, ids), reader=ME))
    mine = community.of(ME)
    assert [len(part) for part in (mine.posts, mine.corrections, mine.notes, mine.joins, mine.puzzles)] == [1] * 5
    assert mine.posts[0].replies == 1 and mine.posts[0].author.name == 'Ruth Example'
    assert mine.corrections[0].status == 'approved' and mine.notes[0].public, 'the public ones: the rest is read_own\'s'
    assert len(community.posts) == 3, "others' are the newest, as before"


def test_older_rows_of_the_readers_that_cannot_be_read_take_nothing_from_the_others(monkeypatch):
    monkeypatch.setattr(model, 'MOST_ROWS', 2)
    db, read_table = _busy(), model.read_table

    def without_the_readers(client, table, **more):
        if more and table in ('discoveries', 'comments'):
            raise TimeoutError('no answer')
        return read_table(client, table, **more)
    monkeypatch.setattr(model, 'read_table', without_the_readers)
    read = model.read_rows(db, count_replies=lambda ids: store.count_answers(db, ids), reader=ME)
    assert (read['failed'], read['own_failed']) == ([], sorted([model.POSTS, model.NOTES]))
    community = _built(read)
    assert [len(part) for part in (community.posts, community.notes, community.corrections)] == [2, 2, 3]
    assert not community.failed and len(community.of(ME).corrections) == 1
    kept, _stale = model.with_kept({**read, 'failed': [model.JOINS], 'rows': {t: rows for t, rows in read['rows'].items()
                                                                            if t != 'fragment_joins'}}, _read(_busy()))
    assert kept['own_failed'] == read['own_failed'] and len(kept['rows']['fragment_joins']) == 2


def test_the_readers_own_are_asked_for_only_where_a_table_is_full_and_are_there_once(monkeypatch):
    db = _db(discoveries=[post(1, user_id=ME), post(2, user_id=ME)])
    def read():
        before = len(db.calls)
        rows = model.read_rows(db, count_replies=lambda ids: store.count_answers(db, ids), reader=ME)['rows']['discoveries']
        return [row['id'] for row in rows], [what for what, _thread in db.calls[before:]].count('select discoveries')
    assert read() == ([2, 1], 1)
    monkeypatch.setattr(model, 'MOST_ROWS', 2)
    assert read() == ([2, 1], 2)


def test_a_page_corrected_again_after_it_was_approved_is_both():
    db = _db(corrections=[correction(3, author_id=ME), correction(9, author_id=ME, status='pending', corrected_text='אחר')])
    mine = model.with_own(_built(_read(db)).of(ME), model.read_own(db, ME), shelfmark_of=str)
    assert [(m.status, m.pages[0].id) for m in mine.corrections] == [('pending', 9), ('approved', 3)]


# --- what a correction changed, in a line -----------------------------------------------------------

def _corrected(*pages):
    community = _built(_read(_db(corrections=[correction(n, page=n, original_text=a, corrected_text=b)
                                              for n, (a, b) in enumerate(pages, 1)])))
    return community.corrections[0]


def test_the_first_change_is_of_the_first_page_that_has_words_changed_and_all_are_counted():
    manuscript = _corrected(('אבג דהו', 'אבג\nדהו'), ('אבג דהו זחט', 'אבג דהז זחט'), ('כלם נסע', 'כלם נסצ'))
    comparison, total = model.first_change(manuscript)
    assert total == 2 and (IN, 'דהז') in brief(comparison)


def test_a_manuscript_with_line_breaks_alone_has_no_first_change():
    comparison, total = model.first_change(_corrected(('אבג דהו', 'אבג\nדהו')))
    assert total == 0 and comparison.same_words and brief(comparison) == ()


def test_a_long_page_read_anew_has_no_brief_change_and_a_short_one_has():
    def anew(words_):
        return brief(compare(' '.join(f'מלה{n}' for n in range(words_)), ' '.join(f'אחרת{n}' for n in range(words_))))
    assert anew(3 * BRIEF_WORDS) == ()
    assert [kind for kind, _text in anew(2)] == [OUT, IN]


def test_the_brief_change_is_short_and_keeps_what_was_taken_out_and_put_in():
    before = ' '.join(f'מלה{n}' for n in range(40))
    pieces = brief(compare(before, before.replace('מלה20', 'אחרת')))
    assert (OUT, 'מלה20') in pieces and (IN, 'אחרת') in pieces
    around = [text for kind, text in pieces if kind == SAME]
    assert all(len(text.split()) <= BRIEF_WORDS + 1 for text in around), around     # the words and an ellipsis


def test_hebrew_points_are_compared_and_kept_as_they_were_written():
    pieces = brief(compare('שָׁלוֹם רב', 'שׁלום רב'))
    assert (OUT, 'שָׁלוֹם') in pieces and (IN, 'שׁלום') in pieces


# --- order -----------------------------------------------------------------------------------------

def test_what_is_together_is_by_date_with_posts_at_their_standing():
    db = _db(discoveries=[post(1, upvotes=3), post(20), post(2, is_pinned=True)], corrections=[correction(21)], comments=[note(19)],
             fragment_joins=[], published_joins=[])
    community = _built(_read(db))
    items = model.newest_first([*community.posts, *community.corrections, *community.notes])
    assert [getattr(item, 'id', None) or item.pages[0].id for item in items] == [2, 1, 21, 20, 19]


# --- what is saved ---------------------------------------------------------------------------------

def test_a_vote_is_read_for_its_reader_alone():
    db = Db(discovery_votes=[{'id': 1, 'discovery_id': 5, 'user_id': OTHER, 'vote': 1}, {'id': 2, 'discovery_id': 5, 'user_id': ME, 'vote': -1}])
    assert store.my_vote(db, 5, ME) == -1 and store.my_vote(db, 6, ME) is None


@pytest.mark.parametrize('write', [
    lambda of: store.delete_row(of, 'comments', 4), lambda of: store.set_pinned(of, 1, True), lambda of: store.set_answered(of, 1, True),
    lambda of: store.update_post(of, 1, {'title': 'x'}), lambda of: store.hide_puzzle(of, 'p1')])
def test_a_row_the_rules_leave_out_is_not_a_success(write):
    db = _db()
    db.mine_only = ME                       # every row above is another reader's
    result = write(lambda: db)
    assert result['no_rows'] and 'success' not in result


def test_a_write_that_fails_says_so_and_does_not_raise():
    db = _db()
    db.broken = {'comments', 'discoveries', 'discovery_responses'}
    for result in (store.create_note(lambda: db, ME, MS_A, 'x'), store.create_post(lambda: db, ME, 't', 'c', 'note'),
                   store.create_answer(lambda: db, 1, ME, 'x'), store.hide_post(lambda: db, 1)):
        assert result.get('error') and 'success' not in result


def test_an_author_cannot_pin_through_an_edit():
    db = _db()
    assert 'is_pinned' in store.update_post(lambda: db, 1, {'title': 'x', 'is_pinned': True})['error'] and db.writes == []


def test_places_are_kept_with_the_volume_only_where_there_is_one():
    places = (Place(MS_A, 'a', 2, 'IE20'), Place(MS_B, 'b'), Place('', 'typed'))
    entries = store.post_shelfmarks(store.place_entries(places))
    assert entries == [{'document_id': MS_A, 'shelfmark': 'a', 'page_number': 2, 'ie_id': 'IE20'},
                       {'document_id': MS_B, 'shelfmark': 'b'}, {'shelfmark': 'typed'}]
    assert model.places_of(entries, '') == places


# --- words -----------------------------------------------------------------------------------------

def test_the_pieces_of_a_line_joined_are_the_line():
    line = f'ראו https://genizahsearch.com/browse?sys_id={MS_A}&page=3). וגם [[shelfmark:T-S 1|id:{MS_B}]], (https://example.org/a_(b)).'
    found = words.pieces(line)
    assert ''.join(text for text, _url, _place in found) == line
    assert [place for _text, _url, place in found if place] == [Place(MS_A, '', 3), Place(MS_B, 'T-S 1')]
    assert [url for _text, url, _place in found if url][-1] == 'https://example.org/a_(b)'


def test_a_citation_of_an_anonymous_post_names_no_one():
    post_ = _built(_read(_db())).post(2)
    assert words.citation(post_, str, 'en') == (
        'Anonymous, "Post 2", Dicta Genizah Search, Community, 2 November 2026, https://genizahsearch.com/discoveries/2')


@pytest.mark.parametrize('saved, said', [
    (((3,),), '1. This cannot be undone.'),
    (((3,), (4,)), '2. This cannot be undone.'),                       # each saved once: the pages say it
    (((3, 5, 6),), '1. Saved versions that will be deleted: 3. This cannot be undone.'),
    (((3, 5), (4,), ()), '3. Saved versions that will be deleted: 4. This cannot be undone.'),
])
def test_the_question_before_deleting_a_correction_counts_what_goes(saved, said):
    pages = tuple(model.CorrectedPage(n, Place(MS_A, 'T-S 1', n), 'א', 'ב', versions=ids)
                  for n, ids in enumerate(saved, start=1))
    asked = words.deletion_note(model.CorrectedManuscript(pages), str)
    assert asked == f'Pages of this manuscript corrected by this reader: {said}'


def test_an_empty_community_is_nothing():
    assert len(Community()) == 0 and words.joined(Community()) == []
