# -*- coding: utf-8 -*-
"""The line spacing of two manuscripts (shared/line_spacing.py), its measurements (FjmsService), and what the
Joins Lab makes of it: its words, its sort, its filter and what a link may carry."""
from __future__ import annotations

import sqlite3
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from shared.fjms_service import FjmsService
from shared.joins_lab import order_candidates
from shared.image_scale import PhotoSize
from shared.line_spacing import SpacingMatch, compare_spacings, computed_spacings, possible_spacing, steady_spacings
from web.components import line_spacing
from web.components.candidate_grid import (
    _make_table_rows, compute_filtered, different_spacing_count, facet_options, filters_on, get_table_columns, more_filters_count,
)
from web.joins_lab_link import build_share_url, clean_share_state, decode_share_state

OWN = '990000000000000001'


def _page(spacing: float, lines: int = 20, letters: float = 3.0, **more) -> dict:
    return {'lines': lines, 'written_height_cm': (spacing * (lines - 1) + letters) / 10, 'letter_height_mm': letters,
            'written_width_cm': 10.0, 'least_margin_cm': 1.0, 'flagged': False, **more}


def test_only_pages_that_another_page_bears_out_count():
    assert steady_spacings([_page(8), _page(8.4)]) == [8.0, 8.4]
    assert steady_spacings([_page(8)]) == [], 'one page alone'
    assert steady_spacings([_page(8), _page(9.5)]) == [], 'the two do not say the same'
    assert steady_spacings([_page(8), _page(8, letters=4)]) == [], 'nor do their letters'
    assert steady_spacings([_page(8), _page(8, lines=7)]) == [], 'too few lines'
    assert steady_spacings([_page(8), _page(8, flagged=True)]) == []
    assert steady_spacings([_page(8), _page(8.4), _page(14), _page(5), _page(5.1)]) == [5.0, 5.1, 8.0, 8.4]


def test_a_computed_page_bears_out_another_where_fgp_has_no_steady_one():
    assert steady_spacings([_page(8)], [[8.3]]) == [8.0, 8.3], 'one of each'
    assert steady_spacings([], [[8], [12], [8.4]]) == [8, 8.4]
    assert steady_spacings([_page(8)], [[10]]) == steady_spacings([], [[8]]) == [], 'one alone, or two that differ'
    assert steady_spacings([_page(8), _page(8.4)], [[12], [12]]) == [8.0, 8.4], "FGP's own come first"
    assert steady_spacings([_page(8), _page(8, letters=4)], [[12]]) == [], 'it bears out no other two'


def test_two_columns_of_one_page_do_not_bear_each_other_out():
    assert steady_spacings([], [[8.0, 8.2]]) == steady_spacings([], [[8.0, 8.2], [12]]) == []
    assert steady_spacings([], [[8.0, 14], [8.2, 5]]) == [8.0, 8.2], 'only the columns that another page has'
    assert steady_spacings([_page(8)], [[8.2, 8.3]]) == [8.0, 8.2, 8.3]


def _lines(**pages):
    """The lines' service: pN=[(the image's aspect, [(lines, spacing in widths), ...]), ...]."""
    def on(shown):
        aspect, blocks = shown
        return SimpleNamespace(aspect=aspect, page=SimpleNamespace(
            blocks=[SimpleNamespace(lines=n, spacing=wide) for n, wide in blocks]))
    kept = {int(name[1:]): [on(shown) for shown in images] for name, images in pages.items()}
    return SimpleNamespace(page_numbers=lambda sys_id, most: sorted(kept)[:most], lines=lambda sys_id, ie, p_num: kept[p_num])


def test_the_computed_spacing_is_the_lines_by_the_photographs_width(monkeypatch):
    sizes = {1: PhotoSize(200, 100), 2: PhotoSize(100, 100), 4: PhotoSize(200, 100)}
    monkeypatch.setattr('shared.image_scale.page_photo_size', lambda sys_id, p_num, **_: sizes.get(p_num))

    def found(**pages):
        return computed_spacings(OWN, lines=_lines(**pages), nli=None, fjms=None)
    assert found(p1=[(2.0, [(12, 0.04), (5, 0.05), (4, 0.06), (1, None)])], p2=[(1.0, [(9, 0.081)])]) == ((8.0, 10.0), (8.1,))
    assert found(p1=[(1.4, [(12, 0.04)]), (2.02, [(12, 0.05)])]) == ((10.0,),), 'the image that is the photograph, not a cropped one'
    assert found(p1=[(0.5, [(12, 0.08)])]) == ((8.0,),), 'the photograph turned a quarter: its width there is its height'
    assert found(p1=[(1.9, [(12, 0.04)])]) == found(p3=[(2.0, [(12, 0.04)])]) == found(p4=[]) == ()


@pytest.mark.parametrize('broken', [
    {'lines': None}, {'lines': 1}, {'written_height_cm': None}, {'written_height_cm': 0}, {'letter_height_mm': None},
    {'letter_height_mm': -1}, {'written_height_cm': 400}])
def test_a_broken_measurement_is_none(broken):
    assert steady_spacings([{**_page(8), **broken}] * 2) == []


@pytest.mark.parametrize('own, others, verdict, pair', [
    ([8], [9.1], 'similar', (8, 9.1)), ([9.1], [8], 'similar', (9.1, 8)),
    ([8], [9.3], 'between', (8, 9.3)), ([8], [10.7], 'between', (8, 10.7)),
    ([8], [10.9], 'different', (8, 10.9)), ([10.9], [8], 'different', (10.9, 8)),
    ([6, 12], [8, 8.2, 11.5], 'similar', (12, 11.5)),       # the closest pages, not the means
    ([5, 20], [9, 10], 'different', (5, 9)),
])
def test_two_manuscripts_are_as_close_as_their_closest_pages(own, others, verdict, pair):
    assert compare_spacings(own, others) == SpacingMatch(verdict, *pair)


@pytest.mark.parametrize('others, verdict', [([9.5], 'similar'), ([9.7], 'between'), ([11.5], 'between'), ([11.7], 'different')])
def test_a_measurement_by_hand_has_wider_bounds(others, verdict):
    assert compare_spacings([8], others, by_hand=True) == SpacingMatch(verdict, 8, others[0])


@pytest.mark.parametrize('said, kept', [
    (7.913, 7.91), (12, 12.0), (1, None), (40, None), (-8, None), ('8', None), (None, None), (True, None), (float('nan'), None),
    (float('inf'), None)])
def test_what_can_be_a_line_spacing(said, kept):
    assert possible_spacing(said) == kept


def test_what_was_not_measured_is_not_called_different():
    assert compare_spacings([8], []) == SpacingMatch('unmeasured')
    assert compare_spacings([], [8]) is None, 'nothing to compare with'


def _fjms(tmp_path, *rows, table=True) -> FjmsService:
    """*rows*: (AlmaId, lines, written height, letters, the three flags[, written width, the four margins, the fourth flag])."""
    path = tmp_path / 'fjms.db'
    rows = [(*row, *(10.0, 2.0, 1.5, 3.0, 2.5, 0)[len(row) - 7:]) for row in rows]
    with sqlite3.connect(path) as db:
        if table:
            db.execute('CREATE TABLE computed_measurements (AlmaId TEXT, Num_Lines INTEGER, Written_Height_cm REAL, '
                       'Avg_Line_Height_Text_mm REAL, Flag_DPI_High INTEGER, Flag_DPI_Low INTEGER, Flag_Negative_Margin INTEGER, '
                       'Written_Width_cm REAL, Left_Margin_cm REAL, Right_Margin_cm REAL, Top_Margin_cm REAL, Bottom_Margin_cm REAL, '
                       'Flag_BifolioLoc_Error INTEGER, FGP TEXT, DisplayDPI INTEGER)')
            db.executemany('INSERT INTO computed_measurements VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,NULL,NULL)', rows)
    db.close()
    return FjmsService(db_path=str(path))


def test_the_batch_read_gives_every_page_and_tells_a_failure_from_nothing(tmp_path):
    many = [str(n) for n in range(1200)]
    service = _fjms(tmp_path, ('7', 20, 15.5, 3.0, 0, 0, 0), ('7', 21, 16.0, 3.1, 0, 1, 0), ('1100', 9, 7.0, 2.5, 0, 0, 0))
    found = service.get_line_pages_batch(many + ['7'])
    area = {'written_width_cm': 10.0, 'least_margin_cm': 1.5}
    assert found == {
        '7': [{'lines': 20, 'written_height_cm': 15.5, 'letter_height_mm': 3.0, 'flagged': False, **area},
              {'lines': 21, 'written_height_cm': 16.0, 'letter_height_mm': 3.1, 'flagged': True, **area}],
        '1100': [{'lines': 9, 'written_height_cm': 7.0, 'letter_height_mm': 2.5, 'flagged': False, **area}]}
    assert service.get_line_pages_batch([]) == {}


def test_a_page_with_any_of_the_four_error_flags_is_not_relied_on(tmp_path):
    good, area = ('7', 20, 15.5, 3.0), (10.0, 2.0, 1.5, 3.0, 2.5)
    rows = [(*good, *(int(n == one) for n in range(3)), *area, int(one == 3)) for one in range(5)]
    found = _fjms(tmp_path, *rows).get_line_pages_batch(['7'])['7']
    assert [page['flagged'] for page in found] == [True, True, True, True, False]


def test_a_sidecar_without_measurements_is_a_failure(tmp_path):
    assert _fjms(tmp_path, table=False).get_line_pages_batch(['7']) is None


# ── the lab ──────────────────────────────────────────────────────────────────

def _cand(sys_id: str, library: str = 'CUL'):
    return SimpleNamespace(sys_id=sys_id, uid=sys_id, page=1, shelfmark=sys_id, title='', library_code=library, score=1.0,
                           snippet='', key=(sys_id, 1), vs_rank=None)


SPACINGS = {OWN: [8.0], 'far': [14.0], 'none': [], 'near': [8.2], 'mid': [10.0], 'far2': [5.0]}
CANDS = [_cand('far'), _cand('none'), _cand('near'), _cand('mid'), _cand('far2', 'JTS'), _cand('unread')]


@pytest.fixture
def lab(monkeypatch):
    """(enrichment, LineSpacings) of a page whose fragment is OWN, with the switch on."""
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')
    monkeypatch.setattr(line_spacing, 'tr', str)
    monkeypatch.setattr(line_spacing, 'ui', SimpleNamespace(on=lambda *a: None, notify=lambda *a, **k: None))
    enrichment = {sys_id: {'line_spacings': list(found)} for sys_id, found in SPACINGS.items()}
    enrichment['unread'] = {'material': 'Paper'}
    return enrichment, line_spacing.LineSpacings(enrichment, lambda: OWN)


def _plain(text: str) -> str:
    return text.replace('\u00a0', ' ')


def _kept(lab, **filters) -> list:
    return [c.sys_id for c in compute_filtered(CANDS, filters, lab[0], {}, False, spacing_of=lab[1].of)]


def test_the_sort_puts_the_similar_first_and_the_different_last(lab):
    assert _kept(lab, order='spacing') == ['near', 'mid', 'none', 'unread', 'far', 'far2']
    assert _kept(lab) == [c.sys_id for c in CANDS]
    assert [c.sys_id for c in order_candidates(CANDS, 'spacing', lambda c: '')] == [c.sys_id for c in CANDS]


def test_the_filter_hides_the_different_ones_only(lab):
    assert _kept(lab, hide_spacing=True) == ['none', 'near', 'mid', 'unread']
    assert _kept(lab, hide_spacing=False) == [c.sys_id for c in CANDS]
    libraries, _domains = facet_options(CANDS, {'hide_spacing': True}, lab[0], {}, False, spacing_of=lab[1].of)
    assert [(row[0], row[2]) for row in libraries if row[2]] == [('CUL', 4)]
    assert (more_filters_count({'hide_spacing': True}), filters_on({'hide_spacing': True})) == (0, 1)


def test_how_many_it_hides_or_would_hide(lab):
    def hides(**filters):
        return different_spacing_count(CANDS, filters, lab[0], {}, spacing_of=lab[1].of)

    different = len(CANDS) - len(_kept(lab, hide_spacing=True))
    assert different and hides() == hides(hide_spacing=True) == different
    assert hides(libraries=['no such library']) == 0, 'of what the other filters keep'


def test_the_filter_stands_down_where_the_data_could_not_be_read(lab):
    kept = compute_filtered(CANDS, {'hide_spacing': True}, lab[0], {}, False, catalogue_ok=False, spacing_of=lab[1].of)
    assert kept == CANDS


def test_a_fragment_not_measured_hides_and_sorts_nothing(lab):
    lab[0][OWN]['line_spacings'] = []
    assert _kept(lab, hide_spacing=True, order='spacing') == [c.sys_id for c in CANDS]
    assert different_spacing_count(CANDS, {}, lab[0], {}, spacing_of=lab[1].of) == 0


def _said(lab, *, ready=True, failed=False, **filters) -> list:
    return lab[1].notices(filters, ready=ready, failed=failed,
                          count=lambda f: len(compute_filtered(CANDS, f, lab[0], {}, False, spacing_of=lab[1].of)))


def test_what_the_page_says(lab):
    assert _said(lab) == []
    assert _said(lab, hide_spacing=True) == [line_spacing.SPACING_NOTE, 'Hidden for a different line spacing: 2']
    assert _said(lab, hide_spacing=True, libraries=['CUL'])[1:] == ['Hidden for a different line spacing: 1']
    assert _said(lab, order='spacing') == [line_spacing.SPACING_NOTE], 'not known of every fragment'
    unread = ['The catalogue data could not be read: the filters that need it are not applied.']
    assert _said(lab, failed=True) == []
    assert _said(lab, failed=True, order='spacing') == unread
    lab[0][OWN]['line_spacings'] = []
    assert _said(lab) == _said(lab, hide_spacing=True) == [lab[1].draw_own]
    del lab[0][OWN]
    assert _said(lab, ready=False, hide_spacing=True) == [], 'on its way'
    assert _said(lab) == [] and _said(lab, hide_spacing=True) == unread
    assert lab[1].missing


def _tell(lab, mm, page=f'{OWN}/IE1/2'):
    lab[1]._measured(SimpleNamespace(args={'page': page, 'mm': mm}))


def test_the_reader_measures_the_fragment(lab):
    filters = lab[1].keep_in({'hide_spacing': True, 'order': 'spacing'})
    again = []
    lab[1]._changed = lambda: again.append(1)
    lab[0][OWN]['line_spacings'] = []
    _tell(lab, 100)
    _tell(lab, 8.0, page='990000000000000002/IE1/1')
    lab[1]._measured(SimpleNamespace(args=None))
    assert 'own_spacing' not in filters and not again, 'no line spacing, or of another fragment'
    _tell(lab, 7.004)
    assert filters['own_spacing'] == [OWN, 7.0] and again == [1]
    assert (lab[1].by_hand, lab[1].own) == (7.0, [7.0])
    # mid, 10.0 mm, is 43% from it: "different" beside a measurement of FGP's, no verdict beside this one
    assert _kept(lab, **filters) == ['near', 'mid', 'far2', 'none', 'unread']
    assert _said(lab, **filters) == [
        lab[1].draw_own, line_spacing.SPACING_NOTE, 'Hidden for a different line spacing: 1']
    lab[1]._forget()
    assert 'own_spacing' not in filters and lab[1].own == [] and again == [1, 1]


def test_a_measurement_of_fgp_comes_before_the_readers(lab):
    lab[1].keep_in({'own_spacing': [OWN, 20.0]})
    assert (lab[1].by_hand, lab[1].own) == (None, [8.0])
    lab[0][OWN]['line_spacings'] = []
    lab[1]._filters['own_spacing'] = ['990000000000000002', 20.0]
    assert (lab[1].by_hand, lab[1].own) == (None, []), 'of another fragment'


LEAF = [8.0, 3.0, 100.0, 155.0, 20.0]


def _with_pages(lab, **pages):
    lab[0][OWN]['whole_pages'] = [LEAF]
    for sys_id, page in pages.items():
        lab[0][sys_id]['whole_pages'] = [page]


def test_a_similar_page_is_marked_and_sorted_and_hides_nothing(lab, monkeypatch):
    _with_pages(lab, near=[8.2, 3.1, 104.0, 160.0, 20.0], mid=[10.0, 3.0, 100.0, 155.0, 20.0], far=[14.0, *LEAF[1:]])
    assert [sys_id for sys_id in SPACINGS if sys_id != OWN and lab[1].of(sys_id).similar_page] == ['near']
    assert lab[1].of('near') == SpacingMatch('similar', 8.0, 8.2, True)
    assert _kept(lab, order='book') == ['near', 'far', 'none', 'mid', 'far2', 'unread'], 'the others as they stood'
    rows = _make_table_rows(CANDS, {}, lab[0], sort_mode='given', spacing_of=lab[1].of)
    assert [row['book'] for row in rows] == ['—', '—', 'Similar page', '—', '—', '—']
    assert _said(lab, order='book') == [line_spacing.PAGE_NOTE]


def test_a_torn_fragment_has_no_similar_page(lab):
    _with_pages(lab, near=LEAF)
    lab[0][OWN]['whole_pages'] = []
    assert not lab[1].of('near').similar_page
    assert _said(lab, order='book') == [line_spacing.NO_WHOLE_PAGE]
    assert _kept(lab, order='book') == [c.sys_id for c in CANDS]
    # measured by the reader: its line spacing is known, its page is not
    lab[0][OWN]['line_spacings'] = []
    lab[1].keep_in({'own_spacing': [OWN, 8.0]})
    assert lab[1].of('near') == SpacingMatch('similar', 8.0, 8.2)
    assert _said(lab, order='book') == [lab[1].draw_own, line_spacing.NO_WHOLE_PAGE]


def test_the_words(lab):
    of = lab[1].of
    assert line_spacing.spacing_text(of('near')).split(' ')[-2:] == ['8.2\u00a0mm,', 'yours\u00a08.0'], 'no break inside'
    assert _plain(line_spacing.spacing_text(of('near'))) == 'Similar line spacing: 8.2 mm, yours 8.0'
    assert _plain(line_spacing.spacing_text(of('mid'))) == 'Line spacing: 10.0 mm, yours 8.0'
    assert _plain(line_spacing.spacing_text(of('far'))) == 'Different line spacing: 14.0 mm, yours 8.0'
    assert line_spacing.spacing_text(of('none')) == 'Line spacing not measured'
    assert of('unread') is None and line_spacing.spacing_text(None) == ''


def test_the_table_has_a_column_only_with_it(lab):
    rows = _make_table_rows(CANDS, {}, lab[0], sort_mode='given', spacing_of=lab[1].of)
    assert [_plain(row['spacing']) for row in rows] == [
        'Different: 14.0 mm, yours 8.0', '—', 'Similar: 8.2 mm, yours 8.0', '10.0 mm, yours 8.0',
        'Different: 5.0 mm, yours 8.0', '—']
    assert {'spacing', 'book'} <= {column['name'] for column in get_table_columns(spacing=True)}
    assert not {'spacing', 'book'} & {column['name'] for column in get_table_columns()}
    assert 'spacing' not in _make_table_rows(CANDS, {}, lab[0])[0]


def test_the_enrichment_gets_them_only_while_it_is_on(tmp_path, monkeypatch):
    service = _fjms(tmp_path, *[('7', 20, 15.5, 3.0, 0, 0, 0)] * 2)
    enrichment = {'7': {'material': 'Paper'}}
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '0')
    line_spacing.add_line_spacings(enrichment, ['7', '8'], service)
    assert enrichment == {'7': {'material': 'Paper'}}
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')
    line_spacing.add_line_spacings(enrichment, ['7', '8'], service)
    assert enrichment == {'7': {'material': 'Paper', 'line_spacings': [8.0], 'whole_pages': [[8.0, 3.0, 100.0, 155.0, 20.0]]},
                          '8': {'line_spacings': [], 'whole_pages': []}}
    unread = {}
    line_spacing.add_line_spacings(unread, ['7'], SimpleNamespace(get_line_pages_batch=lambda ids: None))
    assert unread == {}


def test_where_fgp_has_none_they_are_computed_the_fragments_own_first(tmp_path, monkeypatch):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')
    service = _fjms(tmp_path, *[('steady', 20, 15.5, 3.0, 0, 0, 0)] * 2, ('one', 20, 15.5, 3.0, 0, 0, 0))
    asked, lines = [], Mock(is_available=lambda: True)
    monkeypatch.setattr('shared.word_positions_service.get_word_positions_service', lambda: lines)
    monkeypatch.setattr('shared.nli_crossref_service.get_nli_crossref_service', lambda **_: None)
    monkeypatch.setattr(line_spacing, 'computed_spacings', lambda sys_id, **_: asked.append(sys_id) or ((8.3,),))
    monkeypatch.setattr(line_spacing, 'MOST_COMPUTED', 2)
    line_spacing._computed.cache_clear()

    def added() -> dict:
        got = {}
        line_spacing.add_line_spacings(got, ['steady', 'one', 'late', OWN], service)
        return {sys_id: entry['line_spacings'] for sys_id, entry in got.items()}
    assert added() == {'steady': [8.0], 'one': [8.0, 8.3], 'late': [], OWN: []}
    assert asked == [OWN, 'one'], 'not what FGP has, and no more than the first ones'
    assert added()['one'] == [8.0, 8.3] and len(asked) == 2, 'kept'

    line_spacing._computed.cache_clear()
    monkeypatch.setattr(line_spacing, 'computed_spacings', lambda sys_id, **_: 1 / 0)
    assert added() == {'steady': [8.0], 'one': [], 'late': [], OWN: []}, "FGP's stay where the lines cannot be read"
    lines.is_available = lambda: False
    assert added()['one'] == []


def test_off_there_is_nothing_of_it(monkeypatch):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '0')
    off = line_spacing.LineSpacings({OWN: {'line_spacings': [8.0]}}, lambda: OWN)
    assert (off.of, off.draw, off.no_filter(), off.missing) == (None, None, {}, False)
    assert off.notices({'hide_spacing': True}, ready=True, failed=True, count=len) == []


def test_a_link_tells_the_readers_measurement_of_its_own_fragment_alone(monkeypatch):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')

    def told(sys_id):
        link = build_share_url(sys_id, state={'f': {'own_spacing': [OWN, 7.9], 'hide_spacing': True}})
        return decode_share_state(link.split('state=')[1])['f']

    assert told(OWN)['own_spacing'] == [OWN, 7.9]
    other = told('990000000000000002')
    assert 'own_spacing' not in other and other['hide_spacing'] is True


def test_a_link_carries_the_sort_and_the_filter_only_while_it_is_on(monkeypatch):
    sent = {'f': {'order': 'spacing', 'hide_spacing': True}}
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')
    kept = clean_share_state(sent)['f']
    assert (kept['order'], kept['hide_spacing']) == ('spacing', True)
    assert clean_share_state({'f': {'order': 'book'}})['f']['order'] == 'book'
    assert clean_share_state({'f': {'hide_spacing': 'yes'}})['f']['hide_spacing'] is False
    assert clean_share_state({'f': {'own_spacing': [OWN, 7.904]}})['f']['own_spacing'] == [OWN, 7.9]
    for broken in (None, 7.9, [OWN], ['x', 7.9], [OWN, 700], [OWN, '7.9'], [OWN, True]):
        assert 'own_spacing' not in clean_share_state({'f': {'own_spacing': broken}})['f']
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '0')
    kept = clean_share_state(sent)['f']
    assert kept['order'] == 'rank' and 'hide_spacing' not in kept
    assert clean_share_state({'f': {'order': 'book'}})['f']['order'] == 'rank'
    assert 'own_spacing' not in clean_share_state({'f': {'own_spacing': [OWN, 7.9]}})['f']
