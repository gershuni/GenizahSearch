# -*- coding: utf-8 -*-
"""Browse's bar to a search's other results (web/components/results_trail.py): the lists kept
for one browser, the address parameters, the list's HTML, and the search page keeping its list
once for each list it shows."""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from web.components import results_trail as rt
from web.components.results_trail import TrailItem


@pytest.fixture(autouse=True)
def _fresh():
    rt.clear()
    yield
    rt.clear()


def _items(n):
    return [TrailItem(url=f'/browse?sys_id=99{i:04d}', shelfmark=f'T-S {i}', text=f'text {i}') for i in range(n)]


def test_a_list_is_kept_for_its_own_browser_only():
    token = rt.keep_trail(_items(3), owner='a' * 32)
    assert token and rt.get_trail(token, owner='a' * 32).items[2].shelfmark == 'T-S 2'
    assert rt.get_trail(token, owner='b' * 32) is None
    assert rt.get_trail(token, owner=None) is None
    assert rt.get_trail('no such list', owner='a' * 32) is None


def test_no_owner_or_no_result_keeps_nothing():
    assert rt.keep_trail(_items(3), owner=None) is None
    assert rt.keep_trail([], owner='a' * 32) is None


def test_a_long_list_is_cut_and_says_there_are_more(monkeypatch):
    monkeypatch.setattr(rt, 'MAX_ITEMS', 5)
    trail = rt.get_trail(rt.keep_trail(_items(8), owner='o'), owner='o')
    assert len(trail.items) == 5 and trail.more
    assert rt.count_label(trail, 0).endswith('5+')


def test_lists_are_bounded_in_number_and_age(monkeypatch):
    monkeypatch.setattr(rt, 'MAX_TRAILS', 2)
    first = rt.keep_trail(_items(1), owner='o')
    rt.keep_trail(_items(1), owner='o')
    third = rt.keep_trail(_items(1), owner='o')
    assert rt.get_trail(first, owner='o') is None and rt.get_trail(third, owner='o')
    clock = [1000.0]
    monkeypatch.setattr(rt.time, 'monotonic', lambda: clock[0])
    old = rt.keep_trail(_items(1), owner='o')
    clock[0] += rt.KEEP_SECONDS + 1
    assert rt.get_trail(old, owner='o') is None


@pytest.mark.parametrize('value,expected', [('0', 0), ('12', 12), (' 3 ', 3), ('-1', None), ('x', None), (None, None)])
def test_parse_index(value, expected):
    assert rt.parse_index(value) == expected


def test_short_text_drops_the_markers_and_cuts():
    assert rt.short_text('one *two* ‖ three') == 'one two three'
    long = rt.short_text('א' * (rt.TEXT_CHARS + 10))
    assert len(long) == rt.TEXT_CHARS + 1 and long.endswith('…')


def test_short_title_is_the_titles_beginning():
    assert rt.short_title('  פירוש   לתורה ') == 'פירוש לתורה'
    assert rt.short_title(None) == ''
    cut = rt.short_title('ב' * (rt.TITLE_CHARS + 5))
    assert len(cut) == rt.TITLE_CHARS + 1 and cut.endswith('…')


def test_a_row_shows_the_titles_beginning_escaped_and_none_without_one():
    items = [TrailItem(url='/browse?sys_id=1', shelfmark='T-S 1', text='x', title='<i>Letter</i> to'),
             TrailItem(url='/browse?sys_id=2', shelfmark='T-S 2', text='z')]
    first, second = rt.list_html(rt.get_trail(rt.keep_trail(items, owner='o'), owner='o'), 0).split('</a>')[:2]
    assert 'results-trail-title' in first and '&lt;i&gt;Letter&lt;/i&gt; to' in first and '<i>' not in first
    assert first.index('results-trail-sm') < first.index('results-trail-title') < first.index('results-trail-text')
    assert 'results-trail-title' not in second


def test_the_current_row_has_a_dark_theme_colour_of_its_own():
    assert '[data-theme="dark"] .results-trail-item.is-current { background: var(--bg-active); }' in rt._STYLE


def test_each_link_carries_the_list_and_its_place():
    token = rt.keep_trail(_items(3), owner='o')
    trail = rt.get_trail(token, owner='o')
    assert rt.item_url(trail, 1) == f'/browse?sys_id=990001&trail={token}&r=1'
    assert rt.trail_params(None, 4) == ''


def test_the_list_html_escapes_and_marks_the_current_result():
    items = [TrailItem(url='/browse?sys_id=1&highlight=a"b', shelfmark='<b>T-S</b>', text='x & y'),
             TrailItem(url='/browse?sys_id=2', shelfmark='T-S 2', text='z')]
    trail = rt.get_trail(rt.keep_trail(items, owner='o'), owner='o')
    out = rt.list_html(trail, 1)
    assert '<b>T-S</b>' not in out and '&lt;b&gt;T-S&lt;/b&gt;' in out and 'x &amp; y' in out
    assert 'a&quot;b' in out
    first, second = out.split('</a>')[:2]
    assert 'data-current' not in first and 'data-current' in second and '&amp;r=1' in second


def test_browse_places_nothing_for_an_unknown_list_or_place(monkeypatch):
    import web.safe_storage as ss
    monkeypatch.setattr(ss, 'get_persisted_session_uuid', lambda: 'o')
    placed = []
    monkeypatch.setattr(rt, 'place_results_bar', lambda trail, index, on_close: placed.append(index))
    token = rt.keep_trail(_items(3), owner='o')
    for args in (None, ('nope-nope-nope', '0'), (token, '3'), (token, 'x')):
        kept = {}
        rt.browse_results_bar(args, kept=kept, on_close=lambda: None)
        assert kept == {} and placed == []
    kept = {}
    rt.browse_results_bar((token, '2'), kept=kept, on_close=lambda: None)
    assert kept == {'trail': token, 'r': 2} and placed == [2]


def test_closing_the_bar_drops_its_address_parameters(monkeypatch):
    import web.safe_storage as ss
    monkeypatch.setattr(ss, 'get_persisted_session_uuid', lambda: 'o')
    closers = []
    monkeypatch.setattr(rt, 'place_results_bar', lambda trail, index, on_close: closers.append(on_close))
    token = rt.keep_trail(_items(2), owner='o')
    kept, calls = {}, []
    rt.browse_results_bar((token, '0'), kept=kept, on_close=lambda: calls.append(dict(kept)))
    closers[0]()
    assert kept == {} and calls == [{}]


# --- the search page -------------------------------------------------------------------------

def _result(sys_id, shelfmark, snippet='a *b* c', title=''):
    return {'display': {'id': sys_id, 'shelfmark': shelfmark, 'title': title}, 'snippet': snippet}


def _search_state():
    from web.pages.search_state import SearchUIState
    return SearchUIState()


def test_the_search_keeps_its_list_once_and_a_new_list_anew(monkeypatch):
    import web.safe_storage as ss
    from web.pages import search_results as sr
    monkeypatch.setattr(ss, 'get_persisted_session_uuid', lambda: 'o')
    monkeypatch.setattr(sr, 'state', SimpleNamespace(meta_mgr=None))
    st = _search_state()
    results = [_result('990001', 'T-S 1', title='מכתב   מפוסטאט'), _result('990002', 'T-S 2')]
    sr.keep_results_trail(st, results)
    token = st.trail_token
    trail = rt.get_trail(token, owner='o')
    assert st.trail_size == 2 and [i.shelfmark for i in trail.items] == ['T-S 1', 'T-S 2']
    assert trail.items[0].url == '/browse?sys_id=990001&highlight=b' and trail.items[0].text == 'a b c'
    assert trail.items[0].title == 'מכתב מפוסטאט' and trail.items[1].title == ''
    sr.keep_results_trail(st, results)
    assert st.trail_token == token            # the same list: kept once
    sr.keep_results_trail(st, results[:1])
    assert st.trail_token != token and st.trail_size == 1


def test_the_list_stops_at_a_result_browse_cannot_open(monkeypatch):
    import web.safe_storage as ss
    from web.pages import search_results as sr
    monkeypatch.setattr(ss, 'get_persisted_session_uuid', lambda: 'o')
    monkeypatch.setattr(sr, 'state', SimpleNamespace(meta_mgr=None))
    st = _search_state()
    sr.keep_results_trail(st, [_result('990001', 'T-S 1'), _result(None, 'none'), _result('990003', 'T-S 3')])
    assert st.trail_size == 1 and rt.get_trail(st.trail_token, owner='o').more


def test_no_session_keeps_no_list(monkeypatch):
    import web.safe_storage as ss
    from web.pages import search_results as sr
    monkeypatch.setattr(ss, 'get_persisted_session_uuid', lambda: None)
    monkeypatch.setattr(sr, 'state', SimpleNamespace(meta_mgr=None))
    st = _search_state()
    sr.keep_results_trail(st, [_result('990001', 'T-S 1')])
    assert st.trail_token is None and st.trail_size == 0


def test_the_card_link_and_browse_are_wired():
    """The wiring sites, which a unit test of the helpers would not see (call sites)."""
    import inspect
    from web.pages import browse, search_results
    card = inspect.getsource(search_results.create_result_card)
    assert 'trail_params(search_state.trail_token, index)' in card
    assert 'keep_results_trail(search_state, results)' in inspect.getsource(search_results.render_results)
    page = inspect.getsource(browse.create_browse_page)
    assert 'browse_results_bar(results_trail, kept=trail_kept, on_close=_update_browser_url)' in page
    assert 'params.update(trail_kept)' in page


# --- Parallels Search ------------------------------------------------------------------------

def test_a_list_knows_the_page_it_came_from():
    search = rt.get_trail(rt.keep_trail(_items(1), owner='o'), owner='o')
    par = rt.get_trail(rt.keep_trail(_items(1), owner='o', source='parallels'), owner='o')
    assert rt.back_path(search) == '/search' and rt.back_path(par) == '/parallels'
    assert rt.bar_label(search) == rt.tr('Search results') and rt.bar_label(par) == rt.tr('Parallels Search')
    with pytest.raises(ValueError):
        rt.keep_trail(_items(1), owner='o', source='nowhere')


def _of_a_list(**more):
    return rt.get_trail(rt.keep_trail(_items(6), owner='o', source='catalog', **{
        'name': 'Domain: Letters', 'start': 98, 'total': 1234, 'back': '/catalog-browse?domain=Letters', 'page_size': 50,
        **more}), owner='o')


def test_a_list_of_browse_by_identification_says_what_it_is_and_the_place_in_all_of_it():
    trail = _of_a_list()
    assert rt.bar_label(trail) == 'Domain: Letters' and rt.back_path(trail) == '/catalog-browse'
    assert rt.count_label(trail, 0) == rt.tr('Shelfmark {index} of {total}').format(index='99', total='1,234')
    assert rt.step_labels(trail) == (rt.tr('Previous shelfmark'), rt.tr('Next shelfmark'))
    assert rt.step_labels(rt.get_trail(rt.keep_trail(_items(1), owner='o'), owner='o'))[1] == rt.tr('Next result')


def test_the_way_back_to_the_list_is_the_page_that_has_the_one_shown():
    trail = _of_a_list()
    assert rt.list_address(trail, 1) == '/catalog-browse?domain=Letters&page=2'      # the hundredth
    assert rt.list_address(trail, 2) == '/catalog-browse?domain=Letters&page=3'
    assert rt.list_address(_of_a_list(start=0), 3) == '/catalog-browse?domain=Letters'
    assert rt.list_address(_of_a_list(back='/catalog-browse'), 2) == '/catalog-browse?page=3'
    js = rt._back_to_list_js(trail, 2)
    assert '990002' in js and '/catalog-browse?domain=Letters&page=3' in js and rt.AT_KEY in js


def test_the_way_back_accepts_only_its_own_page():
    js = rt._back_js('tok12345', '/parallels')
    assert "let u = \"/parallels\"" in js and 'v.startsWith("/parallels")' in js
    assert 'v.startsWith("/search")' in rt._back_js('tok12345')


def test_the_way_back_to_quick_view_names_the_result_and_only_for_a_search():
    search = rt.get_trail(rt.keep_trail(_items(3), owner='o'), owner='o')
    par = rt.get_trail(rt.keep_trail(_items(3), owner='o', source='parallels'), owner='o')
    sys_id = rt.parse_qs(rt.urlsplit(search.items[1].url).query)['sys_id'][0]
    assert rt.quick_view_value(search, 1) == f'1:{sys_id}'          # its page unknown
    paged = rt.Trail(token=search.token, owner='o', touched=0.0, more=False, items=(
        rt.TrailItem(url='/browse?sys_id=990001&fl_id=1627&volume_ie=IE1&page=3', shelfmark='a', text=''),
        rt.TrailItem(url='/browse?sys_id=990002&page=4&highlight=x', shelfmark='b', text='')))
    assert rt.quick_view_value(paged, 0) == '0:990001:f1627' and rt.quick_view_value(paged, 1) == '1:990002:p4'
    assert rt.quick_view_value(par, 1) == '', 'Quick View is the search page\'s'
    assert rt.quick_view_value(search, 3) == '' and rt.quick_view_value(search, -1) == ''
    bare = rt.Trail(token=search.token, owner='o', items=(rt.TrailItem(url='/browse?shelfmark=x', shelfmark='x', text=''),),
                    more=False, touched=0.0)
    assert rt.quick_view_value(bare, 0) == ''
    # the way back sets qv with it, and always drops one kept in the address without it
    with_qv, plain = rt._back_js('tok12345', '/search', '1:99'), rt._back_js('tok12345')
    assert 'url.searchParams.delete("qv")' in with_qv and 'url.searchParams.set("qv", "1:99")' in with_qv
    assert 'url.searchParams.delete("qv")' in plain and 'if ("") ' in plain


def test_the_way_back_to_quick_view_is_wired():
    """The search route takes ``qv`` and the search page hands it on (call sites)."""
    import inspect
    import web.main
    from web.pages import search
    route = inspect.getsource(web.main.search_page_route)
    assert 'qv: str = None' in route and 'initial_quick_view=qv' in route
    assert 'reopen_quick_view(search_state, refs, initial_quick_view)' in inspect.getsource(search.create_search_page)
    # Quick View opened by the reader overtakes a way back still waiting
    from web.pages import search_results
    assert "search_state.quick_view_opened = getattr(search_state, 'quick_view_opened', 0) + 1" in \
        inspect.getsource(search_results.open_advanced_dialog)
    # a search's own list drawn once it ended is what a way back still waiting ends on: the page's
    # final draws say so (``settled``), a redraw (Select all, a filter, a page) never does
    drawn = inspect.getsource(search_results.render_results)
    assert "    if settled:\n        search_state.list_settled = getattr(search_state, 'search_generation', 0)" in drawn
    page = inspect.getsource(search.create_search_page)
    assert '_render_results(search_state, refs, results, page, scroll_to_top, reset_expansion, settled=settled)' in page
    finals = [line.strip() for line in page.splitlines() if 'settled=True)' in line]
    assert finals == ['render_results([], settled=True)'] * 3 + ['render_results(results, page=0, settled=True)'] * 2 + [
        'render_results(search_state.results, page=0, settled=True)', 'render_results([], settled=True)'], finals
    # the stopped search's draw comes after its titles' wait, not before
    stopped = page.split('_fetch_partial_titles) or {}', 1)[1]
    assert stopped.index('render_results(results, page=0, settled=True)') < stopped.index('return')


def _group(sys_id, shelfmark, *scores):
    return (sys_id or shelfmark, {'sys_id': sys_id, 'shelfmark': shelfmark,
                                  'items': [{'score': s, 'text': f'match *{s}*'} for s in scores]})


def _parallels(monkeypatch, owner='o'):
    import web.safe_storage as ss
    from web.pages import parallels as par
    monkeypatch.setattr(ss, 'get_persisted_session_uuid', lambda: owner)
    monkeypatch.setattr(par, 'state', SimpleNamespace(meta_mgr=None))
    monkeypatch.setattr(par, 'page_browse_url',
                        lambda sid, item, meta, snippet='': f"/browse?sys_id={sid}&s={item.get('score', 0)}")
    return par


def test_parallels_keeps_every_match_grouped_by_its_manuscript(monkeypatch):
    par = _parallels(monkeypatch)
    p_state = SimpleNamespace()
    groups = [_group('990002', 'T-S 2', 10, 90, 40), _group(None, 'Unknown', 5), _group('990001', 'T-S 1', 7)]
    par.keep_parallels_trail(p_state, groups)
    trail = rt.get_trail(p_state.trail_token, owner='o')
    assert trail.source == 'parallels' and not trail.more and rt.is_grouped(trail)
    assert [(i.shelfmark, i.text) for i in trail.items] == [
        ('T-S 2', 'match 10'), ('T-S 2', 'match 90'), ('T-S 2', 'match 40'), ('T-S 1', 'match 7')]
    assert [i.group for i in trail.items] == ['990002'] * 3 + ['990001']
    assert p_state.trail_index == {'990002': 1, '990001': 3}     # each manuscript's best match
    # A match's Browse link carries its own place; the shelfmark (no match given) its best.
    second = groups[0][1]['items'][2]
    assert par.trail_url(p_state, '/browse?x', '990002', second).endswith(f'&trail={p_state.trail_token}&r=2')
    assert par.trail_url(p_state, '/browse?x', '990002').endswith('&r=1')
    assert par.trail_url(p_state, '/browse?x', '990009') == '/browse?x'
    # A match the list does not hold gets no bar, even when its manuscript is in the list.
    assert par.trail_url(p_state, '/browse?x', '990002', {'score': 99}) == '/browse?x'


def test_a_match_past_the_cap_gets_no_bar(monkeypatch):
    par = _parallels(monkeypatch)
    monkeypatch.setattr(par, 'TRAIL_MAX_ITEMS', 2)
    p_state = SimpleNamespace()
    groups = [_group('990002', 'T-S 2', 10, 90, 40)]
    par.keep_parallels_trail(p_state, groups)
    assert rt.get_trail(p_state.trail_token, owner='o').more
    cut = groups[0][1]['items'][2]
    assert par.trail_url(p_state, '/browse?x', '990002', cut) == '/browse?x'
    assert par.trail_url(p_state, '/browse?x', '990002').endswith('&r=1')   # the best kept match


def test_parallels_keeps_the_same_list_once(monkeypatch):
    par = _parallels(monkeypatch)
    p_state = SimpleNamespace()
    groups = [_group('990002', 'T-S 2', 10), _group('990001', 'T-S 1', 7)]
    par.keep_parallels_trail(p_state, groups)
    token = p_state.trail_token
    par.keep_parallels_trail(p_state, list(groups))
    assert p_state.trail_token == token
    par.keep_parallels_trail(p_state, list(reversed(groups)))   # sorted anew: a new list
    assert p_state.trail_token != token and p_state.trail_index == {'990001': 0, '990002': 1}


def _grouped(*sizes):
    items = []
    for g, n in enumerate(sizes):
        items += [TrailItem(url=f'/browse?sys_id=99{g}&m={k}', shelfmark=f'T-S {g}', text=f'm{g}.{k}',
                            group=f'99{g}') for k in range(n)]
    return rt.get_trail(rt.keep_trail(items, owner='o', source='parallels'), owner='o')


def test_moving_by_shelfmark_goes_to_the_next_groups_first_result():
    trail = _grouped(3, 1, 2)           # results 0-2 | 3 | 4-5
    assert rt.group_starts(trail) == [0, 3, 4]
    assert [rt.group_of(trail, i) for i in range(6)] == [0, 0, 0, 1, 2, 2]
    assert rt.group_step(trail, 1, 1) == 3 and rt.group_step(trail, 1, -1) is None
    assert rt.group_step(trail, 5, -1) == 3 and rt.group_step(trail, 4, 1) is None
    assert rt.count_label(trail, 3) == (rt.tr('Result {index} of {total}').format(index='4', total='6') + ' · '
                                        + rt.tr('Shelfmark {index} of {total}').format(index='2', total='3'))


def test_an_ungrouped_list_counts_results_only():
    trail = rt.get_trail(rt.keep_trail(_items(3), owner='o'), owner='o')
    assert not rt.is_grouped(trail) and '·' not in rt.count_label(trail, 0)


def test_the_grouped_list_shows_each_shelfmark_once_with_its_results_under_it():
    trail = _grouped(2, 1)
    out = rt.list_html(trail, 1)
    assert out.count('results-trail-group') == 2 and out.count('results-trail-child') == 3
    assert out.index('T-S 0') < out.index('m0.0') < out.index('m0.1') < out.index('T-S 1') < out.index('m1.0')
    # The current result and its shelfmark are marked; a heading opens its group's first result.
    assert out.count('data-current') == 1 and 'is-current-group' in out.split('T-S 1')[0]
    assert f'href="/browse?sys_id=991&amp;m=0&amp;trail={trail.token}&amp;r=2"' in out


def test_parallels_without_a_session_keeps_no_list(monkeypatch):
    par = _parallels(monkeypatch, owner=None)
    p_state = SimpleNamespace()
    par.keep_parallels_trail(p_state, [_group('990001', 'T-S 1', 7)])
    assert p_state.trail_token is None and p_state.trail_index == {}
    assert par.trail_url(p_state, '/browse?sys_id=990001', '990001') == '/browse?sys_id=990001'


def test_the_parallels_links_are_wired():
    import inspect
    from web.pages import parallels
    src = inspect.getsource(parallels.create_parallels_page)
    assert 'keep_parallels_trail(p_state, sorted_groups)' in src
    assert src.count('trail_url(p_state, _match_url(') == 3
