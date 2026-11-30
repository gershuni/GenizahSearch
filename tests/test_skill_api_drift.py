"""The published research skill (skills/cairo-genizah-research/) keeps up with the public API.

The skill is a hand-written client of the API: nothing else ties the two together, and on
2026-11-29 it had fallen months behind (no editions, no catalogue search, no manuscript
features, a wrong error code, a library read from a field no result has). Each test here
reads the API's own definition -- the request models in web/search_api.py, the codes in
shared/api_errors.py, the text_source values the serializer assigns and docs/SEARCH_API.md
lists, the plain-page addresses in web/agent_addresses.py -- and fails when the skill does
not know a value, a field or a code.

When one fails, update the skill in the same change: the script that sends the field
(skills/cairo-genizah-research/scripts/), SKILL.md and references/api_contract.md. A value
the skill deliberately does not offer goes in that test's exemption, with its reason.
"""
from __future__ import annotations

import ast
import inspect
import re
from pathlib import Path
from typing import Literal, get_args, get_origin

import pytest

from shared import catalog_criteria, manuscript_details
from shared.api_errors import ERROR_CODES, WARNING_CODES, APIError
from shared.responsa import _MAX_GAP_TOKEN
from shared.search_engine import MAX_WORD_GAP
from skills.cairo_genizah_research.scripts import (
    browse, details, format_output, parallels, search, stage)
from web import agent_addresses
from web.api_near_misses import check_sys_id
from web.search_api import (
    _GAP_UNLIMITED_MODES, _UID_PATTERN, _parse_uid, BACKGROUND_JOB_MODES, FUZZY_HARD_MAX, MAX_BROWSE_TEXT_CAP,
    MAX_LIMIT, MIN_BROWSE_TEXT_CAP, COMPOSITION_LENGTH_CAP, QUERY_LENGTH_CAP, BrowseRequest, FiltersModel, ParallelsRequest, ResponsaOptions,
    SearchRequest)

REPO = Path(__file__).resolve().parent.parent
SKILL = REPO / 'skills' / 'cairo-genizah-research'
SKILL_MD = (SKILL / 'SKILL.md').read_text(encoding='utf-8')
CONTRACT_MD = (SKILL / 'references' / 'api_contract.md').read_text(encoding='utf-8')
README_MD = (SKILL / 'README.md').read_text(encoding='utf-8')
SEARCH_API_MD = (REPO / 'docs' / 'SEARCH_API.md').read_text(encoding='utf-8')
SKILL_DOCS = SKILL_MD + '\n' + CONTRACT_MD

FIX = ('Update skills/cairo-genizah-research in the same change: the script, SKILL.md and '
       'references/api_contract.md.')


def _literal_values(annotation) -> set:
    """Every value of the Literal(s) in an annotation, through Optional/Union."""
    if get_origin(annotation) is Literal:
        return set(get_args(annotation))
    values = set()
    for arg in get_args(annotation):
        values |= _literal_values(arg)
    return values


def _choices(model, field: str) -> set:
    values = _literal_values(model.model_fields[field].annotation)
    assert values, f'{model.__name__}.{field} is no longer a Literal: teach this test'
    return values


def _mentioned(name: str, text: str) -> bool:
    return re.search(r'(?<![A-Za-z0-9_])' + re.escape(name) + r'(?![A-Za-z0-9_])', text) is not None


# ---------------------------------------------------------------------------
# Values the requests take
# ---------------------------------------------------------------------------

def test_search_modes():
    """Every synchronous search_mode; the background-only ones (variants_extended) are
    left out on purpose: the scripts are synchronous, and the server refuses them there."""
    api = _choices(SearchRequest, 'search_mode') - set(BACKGROUND_JOB_MODES)
    assert search.SEARCH_MODES == api, f'search.py SEARCH_MODES vs the API: {FIX}'


def test_gap_limit():
    """search.py refuses a gap the server refuses, so its limit must be the server's."""
    assert search.MAX_WORD_GAP == MAX_WORD_GAP, f'search.py MAX_WORD_GAP: {FIX}'
    assert search.GAP_UNLIMITED_MODES == set(_GAP_UNLIMITED_MODES), \
        f'search.py GAP_UNLIMITED_MODES: {FIX}'


def test_gap_ceiling():
    assert search.MAX_GAP_TOKEN == _MAX_GAP_TOKEN, f'search.py MAX_GAP_TOKEN: {FIX}'


def test_browse_locator_rules():
    """browse.py refuses a uid and a text_cap the server refuses, so its rules must be
    the server's."""
    assert browse._UID_RE.pattern == _UID_PATTERN.pattern, f'browse.py _UID_RE: {FIX}'
    assert (browse.MIN_TEXT_CAP, browse.MAX_TEXT_CAP) == (
        MIN_BROWSE_TEXT_CAP, MAX_BROWSE_TEXT_CAP), f'browse.py text_cap range: {FIX}'


@pytest.mark.parametrize('uid', [
    'IE12345_P1_FL999', ' IE12345_P1_FL999 ', 'IE12345_P01_FL999', 'IE12345_P0_FL999',
    'IE12345_P00_FL999', 'IE12345_P1', 'ie12345_p1_fl999', '990A_p1', 'X_PAGE_3',
    'ED:fgp:3', 'sys:990001', 'part:990001:2', 'IE12345_P1_FL999\n', '   ', ''])
def test_browse_takes_the_uids_the_server_takes(uid):
    """browse.py sends a uid exactly when the server's _parse_uid reads it as a page."""
    server = _parse_uid(uid)
    assert (browse.page_uid(uid) is not None) == (server is not None), \
        f'browse.page_uid vs the server on {uid!r}: {FIX}'


@pytest.mark.parametrize('sys_id', [
    '990001234560205171', ' 990001234560205171 ', '990001234560205171\n', '', '   ',
    'T-S 12.123', '9900A', '990001 2', '١٢٣', '+990', '-990'])
def test_browse_takes_the_sys_ids_the_server_takes(sys_id):
    """browse.py sends a sys_id exactly when the server's check_sys_id takes it."""
    try:
        check_sys_id({'sys_id': sys_id})
        server_takes = True
    except APIError:
        server_takes = False
    assert (browse.system_number(sys_id) is not None) == server_takes, \
        f'browse.system_number vs the server on {sys_id!r}: {FIX}'


def test_text_length_caps():
    """search.py and parallels.py refuse a text the server refuses as too long."""
    assert search.QUERY_LENGTH_CAP == QUERY_LENGTH_CAP, f'search.py QUERY_LENGTH_CAP: {FIX}'
    assert parallels.COMPOSITION_LENGTH_CAP == COMPOSITION_LENGTH_CAP, \
        f'parallels.py COMPOSITION_LENGTH_CAP: {FIX}'


def test_legacy_filter_keys():
    assert search.LEGACY_FILTER_KEYS == catalog_criteria.LEGACY_FILTER_KEYS, \
        f'search.py LEGACY_FILTER_KEYS: {FIX}'


@pytest.mark.parametrize('filters', [
    {'materials': ['Paper'], 'criteria': {'material': {'values': ['Paper']}}},
    {'materials': ['Paper'], 'criteria': {'period': {'from': 1000}}},
    {'materials': [], 'criteria': {'material': {}}},
    {'materials': '', 'criteria': {'material': {}}},
    {'date_from': 1000, 'criteria': {'period': {}}},
    {'date_to': 1100, 'criteria': {'period': {'to': 1100}}},
    {'date_from': 0, 'criteria': {'period': {}}},
    {'date_from': 1000},
    {'criteria': {'material': {}, 'period': {}}},
    {},
])
def test_filter_conflict_is_the_servers(filters):
    """search.filter_conflict refuses exactly the filters legacy_conflicts names."""
    assert bool(search.filter_conflict(filters)) == bool(
        catalog_criteria.legacy_conflicts(filters)), \
        f'search.filter_conflict vs the server on {filters!r}: {FIX}'


def test_limit_ceilings():
    """search.py refuses a limit the server refuses, so its ceilings must be the server's."""
    assert search.MAX_LIMIT == MAX_LIMIT, f'search.py MAX_LIMIT: {FIX}'
    assert search.FUZZY_HARD_MAX == FUZZY_HARD_MAX, f'search.py FUZZY_HARD_MAX: {FIX}'


def test_search_sources():
    assert set(search.SOURCES) == _choices(SearchRequest, 'sources'), FIX


@pytest.mark.parametrize('module', [search, parallels], ids=['search', 'parallels'])
def test_library_filter_modes(module):
    assert set(module.LIBRARY_FILTER_MODES) == _choices(FiltersModel, 'library_filter_mode'), FIX


@pytest.mark.parametrize('constant,field', [
    ('PARALLELS_MODES', 'mode'), ('METHODS', 'method'), ('SORTS', 'sort'),
    ('BOUNDARY_MODES', 'boundary_mode')])
def test_parallels_choices(constant, field):
    assert set(getattr(parallels, constant)) == _choices(ParallelsRequest, field), FIX


def test_browse_version_pattern():
    """browse.py checks `version` locally (a refused request spends daily budget): the
    same pattern as the server's."""
    schema = BrowseRequest.model_json_schema()['properties']['version']
    patterns = [s['pattern'] for s in schema.get('anyOf', [schema]) if 'pattern' in s]
    assert patterns == [browse._VERSION_RE.pattern], FIX


def test_details_sections():
    assert set(details.SECTIONS) == set(manuscript_details.SECTIONS), FIX


# ---------------------------------------------------------------------------
# Fields: each has a script parameter and is named in the skill's documents
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('model,call', [
    (SearchRequest, search.call_search), (BrowseRequest, browse.call_browse),
    (ParallelsRequest, parallels.call_parallels)],
    ids=['search', 'browse', 'parallels'])
def test_every_request_field_has_a_script_parameter(model, call):
    params = set(inspect.signature(call).parameters)
    missing = sorted(set(model.model_fields) - params)
    assert not missing, f'{model.__name__} fields {call.__name__} cannot send: {missing}. {FIX}'


def test_stage_passes_every_search_field():
    """stage.py is search.py once per phrase: it must be able to send every field but
    the query (its phrases)."""
    params = set(inspect.signature(stage.stage_search).parameters)
    missing = sorted(set(SearchRequest.model_fields) - params - {'query'})
    assert not missing, f'SearchRequest fields stage_search cannot send: {missing}. {FIX}'


@pytest.mark.parametrize('model', [SearchRequest, BrowseRequest, ParallelsRequest, FiltersModel,
                                   ResponsaOptions],
                         ids=lambda m: m.__name__)
def test_every_field_is_documented(model):
    missing = sorted(f for f in model.model_fields if not _mentioned(f, SKILL_DOCS))
    assert not missing, f'{model.__name__} fields the skill documents never name: {missing}. {FIX}'


# ---------------------------------------------------------------------------
# Codes
# ---------------------------------------------------------------------------

# In ERROR_CODES but never raised: docs/SEARCH_API.md calls both reserved.
RESERVED_ERROR_CODES = {'invalid_mode', 'unknown_filter_key'}


def _skill_error_table() -> set:
    codes = set()
    for line in SKILL_MD.splitlines():
        if line.startswith('| `'):
            codes |= set(re.findall(r'`([a-z_]+)`', line.split('|')[1]))
    return codes


def test_every_error_code_is_in_the_skill_table():
    missing = sorted(ERROR_CODES - RESERVED_ERROR_CODES - _skill_error_table())
    assert not missing, f"error codes missing from SKILL.md's error table: {missing}. {FIX}"


@pytest.mark.parametrize('code', sorted(RESERVED_ERROR_CODES))
def test_reserved_codes_are_still_reserved(code):
    assert code in ERROR_CODES
    row = next(line for line in SEARCH_API_MD.splitlines() if line.startswith(f'| `{code}`'))
    assert 'reserved' in row, f'{code} is no longer reserved: give it a row in SKILL.md'


def test_every_warning_code_is_documented():
    missing = sorted(w for w in WARNING_CODES if not _mentioned(w, SKILL_DOCS))
    assert not missing, f'warning codes the skill never names: {missing}. {FIX}'


# ---------------------------------------------------------------------------
# text_source: the serializer -> docs/SEARCH_API.md -> format_output.py
# ---------------------------------------------------------------------------

def _documented_text_sources() -> set:
    section = SEARCH_API_MD.split('### `text_source` enum', 1)[1].split('\n### ', 1)[0]
    values = set()
    for line in section.splitlines():
        lead = re.match(r'- ((?:`[a-z_]+`(?: / )?)+)', line)
        if lead:
            values |= set(re.findall(r'`([a-z_]+)`', lead.group(1)))
    assert values, 'the text_source section of docs/SEARCH_API.md changed shape: teach this test'
    return values


def _serializer_text_sources() -> set:
    """Every value shared/search_serializer.py assigns to `text_source`: the constants, and
    f"{kind}_edition" -- or f"{kind}_{relation}", an edition or a translation
    (shared.editions_indexer.RELATIONS) -- for each kind browse's `version` names."""
    from shared.editions_indexer import RELATIONS
    tree = ast.parse((REPO / 'shared' / 'search_serializer.py').read_text(encoding='utf-8'))
    values = set()
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Assign)
                and any(isinstance(t, ast.Name) and t.id == 'text_source' for t in node.targets)):
            continue
        value = node.value
        if isinstance(value, ast.Constant) and isinstance(value.value, str):
            values.add(value.value)
        elif (isinstance(value, ast.JoinedStr) and isinstance(value.values[-1], ast.Constant)
              and value.values[-1].value == '_edition'):
            kinds = re.match(r'\^\(([a-z|]+)\):', browse._VERSION_RE.pattern).group(1)
            values |= {f'{kind}_edition' for kind in kinds.split('|')}
        elif (isinstance(value, ast.JoinedStr) and len(value.values) == 3
              and isinstance(value.values[1], ast.Constant) and value.values[1].value == '_'
              and isinstance(value.values[2], ast.FormattedValue)
              and isinstance(value.values[2].value, ast.Name)
              and value.values[2].value.id == 'relation'):
            kinds = re.match(r'\^\(([a-z|]+)\):', browse._VERSION_RE.pattern).group(1)
            values |= {f'{kind}_{relation}' for kind in kinds.split('|') for relation in RELATIONS}
        else:
            pytest.fail(f'text_source assigned from {ast.dump(value)[:80]}: teach this test')
    assert values, 'no text_source assignment found in shared/search_serializer.py'
    return values


def test_text_sources_the_server_assigns_are_documented():
    undocumented = sorted(_serializer_text_sources() - _documented_text_sources())
    assert not undocumented, (f'text_source values docs/SEARCH_API.md does not list: '
                              f'{undocumented}. Document them, then {FIX}')


def test_every_documented_text_source_is_classified():
    """Each value is full text, a translation or a snippet, exactly one: an unclassified one
    would silently be annotated as a snippet, and a translation counted as full text would be
    quoted as the manuscript's words."""
    full, snippet = format_output._FULL_TEXT_SOURCES, format_output._SNIPPET_TEXT_SOURCES
    translation = format_output._TRANSLATION_TEXT_SOURCES
    assert not full & snippet and not full & translation and not snippet & translation
    unclassified = sorted(_documented_text_sources() - full - snippet - translation)
    assert not unclassified, (f'text_source values format_output.py does not classify: '
                              f'{unclassified}. {FIX}')
    stale = sorted((full | snippet | translation) - _documented_text_sources())
    assert not stale, f'format_output.py classifies values the API no longer has: {stale}'


# ---------------------------------------------------------------------------
# The ways in without scripts
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('address', agent_addresses.PAGES, ids=lambda a: a.path)
def test_every_plain_page_is_named(address):
    """The pages /llms.txt lists: all of them in README.md, the /manuscript ones in SKILL.md
    too (an agent that cannot run the scripts reads them)."""
    assert address.path in README_MD, f'README.md does not name {address.path}. {FIX}'
    if address.path.startswith('/manuscript'):
        assert address.path in SKILL_MD, f'SKILL.md does not name {address.path}. {FIX}'


def test_mcp_server_is_named():
    url = agent_addresses.SITE + agent_addresses.MCP_PATH
    assert url in README_MD and url in SKILL_MD, FIX


def test_plain_text_pages_limits():
    """How many entries the whole-text page shows at a time (a page with no automatic text
    is one of them), and where the text pages cut a text, as SKILL.md and README.md state
    them."""
    from web.manuscript_text_page import TEXTS_PER_REQUEST, window
    from web.transcription_page import page_text_cap
    for name, text in (('SKILL.md', SKILL_MD), ('README.md', README_MD)):
        assert re.search(rf'\b{TEXTS_PER_REQUEST}\s+entries\s', text), (
            f'{name} does not say the whole-text page shows {TEXTS_PER_REQUEST} entries at a time. {FIX}')
    empty_pages = [{'uid': f'IE1_P{n}_FL{n}'} for n in range(1, TEXTS_PER_REQUEST + 2)]
    end, _, shown = window([], empty_pages, 1)
    assert end == TEXTS_PER_REQUEST and len(shown) == TEXTS_PER_REQUEST, (
        f'The whole-text window no longer counts a page without text as an entry. {FIX}')
    assert re.search(rf'cut\s+at\s+{page_text_cap():,}\s+characters', SKILL_MD), (
        f'SKILL.md does not say the text pages cut a text at {page_text_cap():,} characters. {FIX}')


def test_unread_notice_is_quoted():
    """SKILL.md quotes the plain pages' notice for a source that could not be read, so an
    agent recognises an incomplete record or page."""
    from web.record_page import UNREAD
    assert UNREAD in re.sub(r'\s+', ' ', SKILL_MD), f'SKILL.md does not quote {UNREAD!r}. {FIX}'


# Shelfmark search examples: the query, then shelfmarks other than the one typed that the
# catalogue's search returns for it. SKILL.md gives them all, the MCP server's instructions
# each query with one of its answers.
SHELFMARK_EXAMPLES = (('T-S NS J22', ('T-S NS J220', 'T-S NS J229')),
                      ('T-S 12', ('T-S 12.123', 'T-S AS 100.12')))
MCP_INSTRUCTIONS = REPO / 'integrations' / 'mcp' / 'server_instructions.md'


def test_shelfmark_examples_are_given():
    """SKILL.md and the MCP server's instructions tell an agent to pick the exact shelfmark,
    with the examples test_shelfmark_examples_are_the_catalogues_answers checks."""
    skill = re.sub(r'\s+', ' ', SKILL_MD)
    instructions = re.sub(r'\s+', ' ', MCP_INSTRUCTIONS.read_text(encoding='utf-8'))
    for query, found in SHELFMARK_EXAMPLES:
        for shelfmark in (query, *found):
            assert f'`{shelfmark}`' in skill, f'SKILL.md does not give {shelfmark!r}. {FIX}'
        assert query in instructions and any(shelfmark in instructions for shelfmark in found), (
            f'The MCP instructions do not give {query!r} with one of {found}.')


# A busy answer starts nothing and carries Retry-After: the synchronous concurrency budgets'
# codes (every *_busy code) and the background job stores' (web/research_api.py).
BUSY_CODES = {code for code in ERROR_CODES if code.endswith('_busy')} | {'research_queue_full',
                                                                         'research_jobs_busy'}


def test_the_skill_says_to_wait_and_retry_on_every_busy_answer():
    """The scripts make one request each; the agent waits out a busy answer and runs the
    script again, a bounded number of times, and gives up on every other error."""
    rule = next((item for item in SKILL_MD.split('\n- ') if item.startswith('**Busy answers')), '')
    rule = re.sub(r'\s+', ' ', rule)
    missing = sorted(code for code in BUSY_CODES if f'`{code}`' not in rule)
    assert rule and not missing, f"SKILL.md's busy-answer rule does not name {missing}. {FIX}"
    assert 'Retry-After' in rule and 'at most twice' in rule
    contract = re.sub(r'\s+', ' ', CONTRACT_MD)
    missing = sorted(code for code in BUSY_CODES if not _mentioned(code, contract.split('exception is a busy answer')[-1]))
    assert 'exception is a busy answer' in contract and not missing, \
        f'references/api_contract.md does not say to retry {missing}. {FIX}'


@pytest.fixture(scope='module')
def real_catalogue(tmp_path_factory):
    from tests.shelfmark_corpus import MIN_ROWS, load_real_manager
    manager = load_real_manager(tmp_path_factory.mktemp('cudl_report'))
    if len(manager.csv_bank) < MIN_ROWS:
        pytest.skip(f'libraries.csv has only {len(manager.csv_bank)} rows (corpus not present)')
    return manager


def test_shelfmark_examples_are_the_catalogues_answers(real_catalogue):
    """Each example is a shelfmark the catalogue holds and Shelfmark search returns for its
    query (``search_by_meta``, the engine's Shelfmark mode), on the tracked libraries.csv:
    an example the catalogue does not hold, or a search that no longer returns it, fails."""
    for query, found in SHELFMARK_EXAMPLES:
        ids = real_catalogue.search_by_meta(query, 'shelfmark')
        stored = {real_catalogue.csv_bank[i].get('shelfmark', '') for i in ids if i in real_catalogue.csv_bank}
        for shelfmark in found:
            assert any(s == shelfmark or s.endswith(' ' + shelfmark) for s in stored), (
                f'Shelfmark search for {query!r} does not return {shelfmark!r}. {FIX}')
