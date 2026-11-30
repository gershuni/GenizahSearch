"""search_api_request says what kind of client made the call (`ua_family`), never its User-Agent.

The events store only a hashed address, so without a coarse class of the User-Agent the
research skill, plain scripts and AI clients all look alike. These tests pin the class of the
User-Agents seen on the server, drive the production wiring (init_search_api on the /api
sub-app with the GPT facade on top, as web/main.py mounts it) and read the real event off the
capture queue. The MCP adapter's side is in tests/test_mcp_server.py.
"""
import json
import time
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from skills.cairo_genizah_research.scripts import _config as skill_config
from web import api_hardening
from web import chatgpt_details as details
from web.api_hardening import UA_FAMILIES, UA_FAMILY_SCOPE_KEY, request_ua_family, ua_family
from web.chatgpt_api import register_chatgpt_api
from web.search_api import init_search_api

EMPTY_QUERY = {'query': '   ', 'search_mode': 'exact'}  # 400 query_required, no search runs
CHROME = ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) '
          'Chrome/139.0.0.0 Safari/537.36')

USER_AGENTS = [
    ('genizah-research-skill/1.0', 'genizah-skill'),
    ('python-requests/2.32.3', 'python-requests'),
    ('curl/8.7.1', 'curl'),
    ('claude-code/2.0.31', 'claude-code'),
    ('Claude-User (claude-code/2.0.31; +https://support.anthropic.com/)', 'claude-code'),
    ('Claude-User/1.0; +Claude-User@anthropic.com', 'claude-user'),
    ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) '
     'Claude/1.0.1307 Chrome/138.0.7204.251 Electron/37.6.0 Safari/537.36', 'claude-user'),
    ('openai-mcp/1.0.0', 'openai-mcp'),
    ('codex-mcp-client/0.46.0', 'codex'),
    ('codex_cli_rs/0.46.0 (Mac OS 15.6.1; arm64)', 'codex'),
    ('Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko); compatible; ChatGPT-User/1.0; '
     '+https://openai.com/bot', 'chatgpt-user'),
    ('Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/139.0.0.0 '
     'Mobile Safari/537.36 (compatible; Google-Agent)', 'google-agent'),
    ('Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) '
     'HeadlessChrome/120.0.0.0 Safari/537.36', 'headless'),
    (CHROME, 'browser'),
    ('Mozilla/5.0 (X11; Linux x86_64; rv:133.0) Gecko/20100101 Firefox/133.0', 'browser'),
    ('Mozilla/5.0 (iPhone; CPU iPhone OS 18_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) '
     'Version/18.1 Mobile/15E148 Safari/604.1', 'browser'),
    ('Mozilla/5.0 (compatible; GenizahArchiveDownloader/5.0)', 'other'),
    ('Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)', 'other'),
    ('Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko; compatible; GPTBot/1.1; '
     '+https://openai.com/gptbot)', 'other'),
    ('Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko; compatible; Perplexity-User/1.0; '
     '+https://perplexity.ai/perplexity-user)', 'other'),
    ('python-httpx/0.28.1', 'other'),
    ('', 'other'),
    (None, 'other'),
]


@pytest.mark.parametrize('user_agent,family', USER_AGENTS)
def test_family_of_each_user_agent(user_agent, family):
    assert ua_family(user_agent) == family


def test_every_family_is_reached_and_none_is_unlisted():
    assert {family for _, family in USER_AGENTS} == set(UA_FAMILIES)


def test_the_skill_user_agent_is_its_own_family():
    assert skill_config.USER_AGENT.startswith('genizah-research-skill/')
    assert ua_family(skill_config.USER_AGENT) == 'genizah-skill'


def test_a_scope_mark_wins_over_the_header_and_an_unknown_mark_is_ignored():
    curl = [(b'user-agent', b'curl/8.7.1')]
    from starlette.requests import Request
    assert request_ua_family(Request({'type': 'http', 'headers': curl,
                                      UA_FAMILY_SCOPE_KEY: 'claude-code'})) == 'claude-code'
    assert request_ua_family(Request({'type': 'http', 'headers': curl,
                                      UA_FAMILY_SCOPE_KEY: 'made-up'})) == 'curl'


# --- the events --------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def _fresh_search_limiters():
    # These tests raise SEARCH_API_RATE_LIMIT; the buckets they fill would otherwise refuse the
    # next file's requests under the default limit.
    import web.search_api as search_api
    limiters = [v for v in vars(search_api).values()
                if isinstance(v, (api_hardening.RateLimiter, api_hardening.DailyBudget))]
    for limiter in limiters:
        limiter.reset_for_tests()
    yield
    for limiter in limiters:
        limiter.reset_for_tests()


@pytest.fixture
def events(monkeypatch):
    monkeypatch.setenv('SEARCH_API_MODE', 'open')
    monkeypatch.setenv('SEARCH_API_RATE_LIMIT', '1000')
    monkeypatch.setenv('SEARCH_API_POSTHOG_SAMPLE_N', '1')
    from web.state import state
    monkeypatch.setattr(state, 'searcher', MagicMock())
    monkeypatch.setattr(state, 'meta_mgr', MagicMock())
    captured = []

    class FakeQueue:
        def put_nowait(self, item):
            captured.append(item)

    monkeypatch.setattr('web.api_hardening._event_queue', FakeQueue())
    monkeypatch.setattr('web.api_hardening._start_drain_thread_once', lambda: None)
    return captured


@pytest.fixture
def client(events):
    child = FastAPI()
    init_search_api(app_override=child, path_prefix='')
    register_chatgpt_api(child)
    parent = FastAPI()
    parent.mount('/api', child)
    with TestClient(parent) as c:
        yield c


def _only_event(events):
    assert len(events) == 1, events
    event = events.pop()
    assert event['event'] == 'search_api_request'
    return event['properties']


@pytest.mark.parametrize('path', ['/api/search', '/api/chatgpt/search'])
def test_search_endpoint_reports_ua_family(client, events, path):
    client.post(path, json=EMPTY_QUERY, headers={'User-Agent': 'python-requests/2.32.3'})
    assert _only_event(events)['ua_family'] == 'python-requests'


@pytest.mark.parametrize('path', ['/api/browse', '/api/chatgpt/browse'])
def test_wrapped_endpoint_reports_ua_family(client, events, path):
    client.get(path, headers={'User-Agent': skill_config.USER_AGENT})  # 400: no sys_id
    props = _only_event(events)
    assert (props['endpoint'], props['ua_family']) == ('browse', 'genizah-skill')


def test_a_background_job_keeps_the_callers_family(client, events):
    submitted = client.post('/api/search/jobs', json=EMPTY_QUERY, headers={'User-Agent': 'curl/8.7.1'})
    assert submitted.status_code == 202, submitted.text
    url = '/api/research/jobs/' + submitted.json()['job_id']
    for _ in range(200):
        if client.get(url).json()['state'] not in ('queued', 'running'):
            break
        time.sleep(0.02)
    props = _only_event(events)
    assert (props['channel'], props['ua_family']) == ('api_job', 'curl')


def test_a_caller_cannot_claim_a_family_by_header(client, events):
    client.post('/api/search', json=EMPTY_QUERY,
                headers={'User-Agent': 'curl/8.7.1', UA_FAMILY_SCOPE_KEY: 'genizah-skill'})
    assert _only_event(events)['ua_family'] == 'curl'


def test_the_raw_user_agent_is_never_sent(client, events):
    marker = 'Marker-7f3a/9.9'
    client.post('/api/search', json=EMPTY_QUERY, headers={'User-Agent': f'{CHROME} {marker}'})
    event = events.pop()
    assert event['properties']['ua_family'] == 'browser'
    assert marker.lower() not in json.dumps(event).lower()


def test_a_raw_user_agent_passed_by_mistake_goes_out_as_other(events):
    api_hardening.capture_api_event(endpoint='search', mode=None, latency_seconds=0.0,
                                    result_count=None, status_code=200, error_code=None,
                                    client_ip='198.51.100.7', ua_family='python-requests/2.32.3')
    api_hardening.capture_mcp_tool_event(tool='get_capabilities', status_code=200, error_code=None,
                                         latency_seconds=0.0, protocol_version=None,
                                         client_label=None, client_ip='198.51.100.7',
                                         ua_family='curl/8.7.1 extra')
    assert [e['properties']['ua_family'] for e in events] == ['other', 'other']


# --- manuscript details --------------------------------------------------------------------

ROWS = ([{'citation': 'Author, title'}], 'local_records')
DETAILS = '/chatgpt/manuscript-details'
PARAMS = {'sys_id': '99001', 'section': 'fjms_bibliography'}


def _details_app():
    app = FastAPI()
    details.register_manuscript_details(app, lambda request: request.client.host, lambda *a: ROWS,
                                        SimpleNamespace(check=lambda caller: None),
                                        details.make_details_daily_budget())
    return app


def test_details_reports_an_answer(events):
    with TestClient(_details_app()) as c:
        assert c.get(DETAILS, params=PARAMS, headers={'User-Agent': skill_config.USER_AGENT}).status_code == 200
    props = _only_event(events)
    assert (props['endpoint'], props['status_code'], props['error_code'], props['channel'],
            props['ua_family']) == ('manuscript_details', 200, None, 'chatgpt', 'genizah-skill')


def test_details_reports_the_daily_budget_refusal(events, monkeypatch):
    monkeypatch.setenv('MANUSCRIPT_DETAILS_DAILY_LIMIT', '1')
    with TestClient(_details_app()) as c:
        assert c.get(DETAILS, params=PARAMS).status_code == 200
        assert c.get(DETAILS, params=PARAMS, headers={'User-Agent': 'python-requests/2.32.3'}).status_code == 429
    props = [e['properties'] for e in events]
    assert [(p['endpoint'], p['status_code'], p['error_code']) for p in props] == [
        ('manuscript_details', 200, None), ('manuscript_details', 429, 'daily_limit_reached')]
    assert props[1]['ua_family'] == 'python-requests'


def test_details_in_production_wiring_reports_an_invalid_request(client, events):
    response = client.get('/api/chatgpt/manuscript-details', params={'sys_id': '99001', 'section': 'nope'},
                          headers={'User-Agent': 'curl/8.7.1'})
    assert response.status_code == 400
    props = _only_event(events)
    assert (props['endpoint'], props['error_code'], props['channel'], props['ua_family']) == (
        'manuscript_details', 'invalid_request', 'chatgpt', 'curl')


def test_details_keeps_the_mcp_channel(events):
    app = _details_app()

    async def mcp_marked(scope, receive, send):
        await app({**scope, api_hardening.API_CHANNEL_SCOPE_KEY: 'mcp'}, receive, send)
    with TestClient(mcp_marked) as c:
        assert c.get(DETAILS, params=PARAMS).status_code == 200
    assert _only_event(events)['channel'] == 'mcp'
