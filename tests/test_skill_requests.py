"""What search.py, stage.py and browse.py send: the fields docs/SEARCH_API.md documents
for the scholarly editions, the catalogue search and the browse locator."""
from unittest.mock import Mock

import pytest

from skills.cairo_genizah_research.scripts import browse, parallels, search, stage


@pytest.fixture
def post(monkeypatch):
    monkeypatch.delenv('GENIZAH_API_BASE', raising=False)
    monkeypatch.setattr(search.throttle, 'acquire', lambda *a, **k: None)
    response = Mock(status_code=200, headers={})
    response.json.return_value = {'results': [], 'warnings': []}
    post = Mock(return_value=response)
    monkeypatch.setattr(search.requests, 'post', post)
    return post


@pytest.fixture
def get(monkeypatch):
    monkeypatch.delenv('GENIZAH_API_BASE', raising=False)
    monkeypatch.setattr(browse.throttle, 'acquire', lambda *a, **k: None)
    response = Mock(status_code=200, headers={})
    response.json.return_value = {'text_source': 'snippet'}
    get = Mock(return_value=response)
    monkeypatch.setattr(browse.requests, 'get', get)
    return get


# --- search.py ---------------------------------------------------------------

def test_request_without_new_options_is_unchanged(post):
    search.call_search(query='ויאמר', search_mode='exact')
    assert post.call_args.kwargs['json'] == {'search_mode': 'exact', 'query': 'ויאמר', 'gap': 0}


@pytest.mark.parametrize('sources', ['all', 'editions', 'automatic'])
def test_sources_is_sent(post, sources):
    search.call_search(query='ויאמר', search_mode='variants', sources=sources)
    assert post.call_args.kwargs['json']['sources'] == sources


def test_catalog_mode_with_its_options(post):
    search.call_search(query='סעדיה', search_mode='catalog', near_spellings=True,
                       include_translations=False)
    assert post.call_args.kwargs['json'] == {
        'search_mode': 'catalog', 'query': 'סעדיה', 'gap': 0,
        'near_spellings': True, 'include_translations': False}


def test_title_takes_near_spellings(post):
    search.call_search(query='אשרי', search_mode='title', near_spellings=True)
    assert post.call_args.kwargs['json']['near_spellings'] is True


@pytest.mark.parametrize('kwargs', [
    {'search_mode': 'exact', 'near_spellings': True},
    {'search_mode': 'title', 'include_translations': False},
    {'search_mode': 'catalog', 'sources': 'all'},
    {'search_mode': 'shelfmark', 'sources': 'editions'},
    {'search_mode': 'title', 'sources': 'editions'},
    {'search_mode': 'catalog', 'gap': 2},
    {'search_mode': 'exact', 'gap': 11},
    {'search_mode': 'variants', 'gap': 11},
    {'search_mode': 'fuzzy', 'gap': 11},
    {'search_mode': 'exact', 'responsa_options': {'variants': True}},
    {'search_mode': 'exact', 'sources': 'some'},
])
def test_server_refusals_are_refused_before_sending(post, kwargs):
    """A refused request still spends daily budget on the server: never send one."""
    result = search.call_search(query='x', **kwargs)
    assert result['error']['code'] == 'invalid_combination'
    post.assert_not_called()


@pytest.mark.parametrize('query, code', [
    ('', 'query_required'), ('   \n', 'query_required'),
    ('א' * 1001, 'query_too_long'), ('  ' + 'א' * 1001 + '  ', 'query_too_long'),
], ids=['empty', 'blank', 'long', 'long-padded'])
def test_query_the_server_refuses_is_refused_before_sending(post, query, code):
    """Counted after stripping, as the server counts it; stage.py sends each phrase
    through the same check."""
    assert search.call_search(query=query, search_mode='exact')['error']['code'] == code
    post.assert_not_called()


def test_query_at_the_cap_after_stripping_is_sent(post):
    query = '  ' + 'א' * 1000 + '  '
    search.call_search(query=query, search_mode='exact')
    assert post.call_args.kwargs['json']['query'] == query


@pytest.mark.parametrize('text, code', [
    ('', 'composition_required'), (' \n\t', 'composition_required'),
    ('א' * 20001, 'composition_too_long'),
], ids=['empty', 'blank', 'long'])  # a 20001-letter id overflows PYTEST_CURRENT_TEST on Windows
def test_parallels_text_the_server_refuses_is_refused_before_sending(post, text, code):
    for method in ('chunk', 'passage'):
        assert parallels.call_parallels(text=text, method=method)['error']['code'] == code
    post.assert_not_called()


def test_parallels_text_at_the_cap_after_stripping_is_sent(post):
    parallels.call_parallels(text=' ' + 'א' * 20000 + ' ', method='passage')
    assert post.call_count == 1


_MATERIAL = {'values': ['Paper']}
_PERIOD = {'from': 1000, 'to': 1100}


@pytest.mark.parametrize('filters', [
    {'materials': ['Paper'], 'criteria': {'material': _MATERIAL}},
    {'date_from': 1000, 'criteria': {'period': _PERIOD}},
    {'date_to': 1100, 'criteria': {'period': {}}},
], ids=['materials', 'date_from', 'date_to-empty-period'])
def test_older_filter_key_beside_its_criterion_is_refused_before_sending(post, filters):
    """The server reads materials as criteria.material and date_from/date_to as
    criteria.period, and refuses both at once (invalid_combination)."""
    assert search.call_search(query='x', filters=filters)['error']['code'] == 'invalid_combination'
    assert parallels.call_parallels(text='x', filters=filters)['error']['code'] == \
        'invalid_combination'
    post.assert_not_called()


@pytest.mark.parametrize('filters', [
    {'materials': ['Paper'], 'criteria': {'period': _PERIOD}},
    {'materials': [], 'criteria': {'material': _MATERIAL}},
    {'date_from': 1000, 'criteria': {'period': None}},
], ids=['different-criterion', 'empty-materials', 'null-period'])
def test_older_filter_key_without_its_criterion_is_sent(post, filters):
    search.call_search(query='x', filters=filters)
    assert post.call_args.kwargs['json']['filters'] == filters


def test_stage_refuses_criteria_json_that_duplicates_filters_json(post, capsys):
    stage._main(['--phrase', 'a', '--phrase', 'b',
                 '--filters-json', '{"materials":["Paper"]}',
                 '--criteria-json', '{"material":{"values":["Paper"]}}'])
    post.assert_not_called()
    import json
    out = json.loads(capsys.readouterr().out)
    assert [e['error']['code'] for e in out['errors']] == ['invalid_combination'] * 2


def test_stage_refuses_a_blank_phrase_and_sends_the_others(post):
    out = stage.stage_search(['  ', 'ברוך'], search_mode='exact')
    assert [e['error']['code'] for e in out['errors']] == ['query_required']
    assert post.call_count == 1


@pytest.mark.parametrize('search_mode, limit, code', [
    ('exact', 101, 'limit_too_high'),
    ('catalog', 101, 'limit_too_high'),
    ('responsa', 500, 'limit_too_high'),
    ('exact', 0, 'invalid_request'),
    ('fuzzy', 0, 'invalid_request'),
    ('fuzzy', 2001, 'invalid_request'),
])
def test_limit_the_server_refuses_is_refused_before_sending(post, search_mode, limit, code):
    """Every mode but fuzzy takes at most 100; fuzzy's own ceiling is the server's setting,
    never above 2000."""
    result = search.call_search(query='x', search_mode=search_mode, limit=limit)
    assert result['error']['code'] == code
    post.assert_not_called()


@pytest.mark.parametrize('search_mode, limit', [('exact', 100), ('fuzzy', 600), ('fuzzy', 2000)])
def test_limit_within_the_server_ceiling_is_sent(post, search_mode, limit):
    search.call_search(query='x', search_mode=search_mode, limit=limit)
    assert post.call_args.kwargs['json']['limit'] == limit


@pytest.mark.parametrize('search_mode, gap', [
    ('exact', -1), ('responsa', -1), ('responsa', 4_294_967_295)])
def test_gap_the_server_refuses_as_invalid_request(post, search_mode, gap):
    """A negative gap (Field ge=0) and one above the absolute ceiling, which binds
    Responsa too, are refused before sending."""
    result = search.call_search(query='x', search_mode=search_mode, gap=gap)
    assert result['error']['code'] == 'invalid_request'
    post.assert_not_called()


@pytest.mark.parametrize('search_mode, gap', [
    ('exact', 10), ('responsa', 11), ('responsa', 4_294_967_294)])
def test_gap_within_the_server_limit_is_sent(post, search_mode, gap):
    """The limit is the server's: 10 is allowed, and Responsa takes any gap."""
    search.call_search(query='x', search_mode=search_mode, gap=gap)
    assert post.call_args.kwargs['json']['gap'] == gap


def test_automatic_sources_allowed_with_metadata_modes(post):
    search.call_search(query='T-S 12', search_mode='shelfmark', sources='automatic')
    assert post.call_args.kwargs['json']['sources'] == 'automatic'


def test_cli_sends_new_options_and_criteria(post):
    search._main(['--query', 'ברוך', '--search-mode', 'exact', '--sources', 'editions',
                  '--library', 'CUL',
                  '--criteria-json', '{"style":{"values":["Square"]}}'])
    body = post.call_args.kwargs['json']
    assert body['sources'] == 'editions'
    assert body['filters'] == {'library': ['CUL'], 'criteria': {'style': {'values': ['Square']}}}


def test_cli_catalog_flags(post):
    search._main(['--query', 'Saadia', '--search-mode', 'catalog', '--near-spellings',
                  '--no-translations'])
    body = post.call_args.kwargs['json']
    assert body['near_spellings'] is True and body['include_translations'] is False


def test_cli_explicit_filters_criteria_wins(post):
    search._main(['--query', 'x', '--filters-json', '{"criteria":{"lines":{"min":20}}}',
                  '--criteria-json', '{"style":{"values":["Square"]}}'])
    assert post.call_args.kwargs['json']['filters'] == {'criteria': {'lines': {'min': 20}}}


def test_retry_after_passes_through(post):
    post.return_value.status_code = 429
    post.return_value.headers = {'Retry-After': '3600'}
    post.return_value.json.return_value = {'error': {'code': 'daily_limit_reached'}}
    result = search.call_search(query='x')
    assert result['error'] == {'code': 'daily_limit_reached', 'retry_after': '3600'}
    assert post.call_count == 1


# --- stage.py ----------------------------------------------------------------

@pytest.mark.parametrize('mode', ['fuzzy', 'catalog'])
def test_stage_accepts_every_search_mode(post, mode, capsys):
    stage._main(['--phrase', 'a', '--phrase', 'b', '--search-mode', mode])
    assert post.call_count == 2
    assert {c.kwargs['json']['search_mode'] for c in post.call_args_list} == {mode}


@pytest.mark.parametrize('mode', ['catalog', 'title', 'shelfmark'])
def test_stage_keeps_the_manuscript_results(post, mode):
    """These modes return one result per manuscript with an empty uid; staging them
    must not end in an empty candidate list with no error."""
    post.return_value.json.return_value = {'results': [
        {'uid': '', 'score': 1.0, 'locator': {'sys_id': '990001', 'volume_ie': None,
                                               'p_num': None}}], 'warnings': []}
    out = stage.stage_search(['a', 'b'], search_mode=mode)
    assert out['errors'] == []
    assert [(c['locator']['sys_id'], c['_tier']) for c in out['candidates']] == [('990001', 'B')]


def test_stage_sends_responsa_options(post, capsys):
    """SKILL.md tells a Responsa query to pass --responsa-options-json to stage.py."""
    stage._main(['--phrase', 'a', '--phrase', 'b', '--search-mode', 'responsa',
                 '--responsa-options-json', '{"variants":true,"ja":true}'])
    assert post.call_count == 2
    for call in post.call_args_list:
        assert call.kwargs['json']['responsa_options'] == {'variants': True, 'ja': True}


def test_stage_refuses_responsa_options_outside_responsa(post):
    out = stage.stage_search(['a'], search_mode='exact', responsa_options={'variants': True})
    assert out['errors'][0]['error']['code'] == 'invalid_combination'
    post.assert_not_called()


def test_stage_passes_options_and_keeps_warnings(post):
    post.return_value.json.return_value = {'results': [], 'warnings': ['results_cut_off']}
    out = stage.stage_search(['a'], search_mode='variants', sources='editions')
    assert post.call_args.kwargs['json']['sources'] == 'editions'
    assert out['warnings'] == [{'phrase': 'a', 'warnings': ['results_cut_off']}]


# --- browse.py ---------------------------------------------------------------

@pytest.mark.parametrize('kwargs, code', [
    ({'uid': 'ED:fgp:123'}, 'locator_conflict'),
    ({'uid': 'sys:990001'}, 'locator_conflict'),
    ({'uid': 'IE12345_P1'}, 'locator_conflict'),
    ({'uid': 'IE12345_P0_FL999'}, 'locator_conflict'),
    ({'uid': '990A_p1'}, 'locator_conflict'),
    ({'p_num': 0}, 'invalid_request'),
    ({'text_cap': 99}, 'invalid_request'),
    ({'text_cap': 10001}, 'invalid_request'),
])
def test_browse_refuses_before_sending(get, kwargs, code):
    """An edition hit with page_identified false has its own uid, which /api/browse
    refuses: never spend a request on it."""
    result = browse.call_browse(sys_id='990001234560205171', version='fgp:123', **kwargs)
    assert result['error']['code'] == code
    get.assert_not_called()


@pytest.mark.parametrize('sys_id', [None, '', '   ', 'T-S 12.123', '9900A', '990001 2'])
def test_browse_refuses_a_sys_id_that_is_not_a_system_number(get, sys_id):
    """The server refuses these (invalid_request) after spending budget: a shelfmark is
    looked up with search.py --search-mode shelfmark."""
    result = browse.call_browse(sys_id=sys_id, uid='IE12345_P1_FL999')
    assert result['error']['code'] == 'invalid_request'
    get.assert_not_called()


def test_browse_sends_a_system_number_without_its_surrounding_spaces(get):
    browse.call_browse(sys_id=' 990001234560205171 ')
    assert get.call_args.kwargs['params']['sys_id'] == '990001234560205171'


def test_browse_sends_a_page_uid_without_its_surrounding_spaces(get):
    """The server strips the uid before parsing it, so a padded page uid is a page uid."""
    browse.call_browse(sys_id='990001234560205171', uid=' IE12345_P1_FL999 ')
    assert get.call_args.kwargs['params']['uid'] == 'IE12345_P1_FL999'


def test_browse_edition_without_a_page(get):
    browse.call_browse(sys_id='990001234560205171', version='fgp:123')
    assert get.call_args.kwargs['params'] == {'sys_id': '990001234560205171',
                                              'version': 'fgp:123'}


def test_browse_sends_sys_id_with_uid(get):
    browse.call_browse(sys_id='990001234560205171', uid='IE12345_P1_FL999')
    assert get.call_args.kwargs['params'] == {'sys_id': '990001234560205171',
                                              'uid': 'IE12345_P1_FL999'}


def test_browse_page_and_volume(get):
    browse.call_browse(sys_id='990001234560205171', p_num=2, volume_ie='IE12345', text_cap=10000)
    assert get.call_args.kwargs['params'] == {'sys_id': '990001234560205171', 'p_num': 2,
                                              'volume_ie': 'IE12345', 'text_cap': 10000}


def test_browse_version(get):
    browse.call_browse(sys_id='990001234560205171', version='fgp:123')
    assert get.call_args.kwargs['params'] == {'sys_id': '990001234560205171',
                                              'version': 'fgp:123'}


@pytest.mark.parametrize('kwargs', [{'uid': 'IE12345_P1_FL999'}, {'fl_id': 'FL999'},
                                    {'sys_id': '990001234560205171', 'version': 'fgp'},
                                    {'sys_id': '990001234560205171', 'version': 'x:1'}])
def test_browse_refuses_what_the_api_refuses(get, kwargs):
    result = browse.call_browse(**kwargs)
    assert result['error']['code'] == 'invalid_request'
    get.assert_not_called()


def test_browse_cli_version_and_required_sys_id(get, capsys):
    browse._main(['--sys-id', '990001234560205171', '--version', 'pgp:7', '--p-num', '3'])
    assert get.call_args.kwargs['params'] == {'sys_id': '990001234560205171', 'p_num': 3,
                                              'version': 'pgp:7'}
    with pytest.raises(SystemExit):
        browse._main(['--uid', 'IE12345_P1_FL999'])
