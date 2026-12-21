# -*- coding: utf-8 -*-
"""Verified Googlebot spends no daily budget on the plain record and whole-text pages.

Verified is a Googlebot user agent AND an address in Google's published Googlebot ranges,
with GOOGLEBOT_DAILY_EXEMPT_ENABLED on (web/verified_googlebot.py). On the whole-text page it
also spends none of the per-minute browse limiter; the record page's minute limiter still
applies, and the details API (which MCP reaches) is never exempt.
"""
from __future__ import annotations

import io
import threading

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import shared.shelfmark_bridge as bridge
from shared.api_errors import APIError
from tests import record_page_fixture as fx
from tests.test_record_page_text import _texts
from web import api_hardening, manuscript_limits, search_api
from web import verified_googlebot as vg

GOOGLE = '66.249.79.32'
GOOGLE_V6 = '2001:4860:4801:10::7'
ELSEWHERE = '203.0.113.7'
GOOGLEBOT = 'Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)'
BROWSER = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0 Safari/537.36'
RANGES = {'creationTime': '2026-12-14T23:46:05.000000',
          'prefixes': [{'ipv4Prefix': '66.249.79.32/27'}, {'ipv6Prefix': '2001:4860:4801:10::/64'}]}
UNKNOWN = '/manuscript/990000009990205171'   # answered 404, after the charge


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    for name in (vg.EXEMPT_ENV, 'MANUSCRIPT_DETAILS_DAILY_LIMIT', 'SEARCH_API_DAILY_LIMIT',
                 'SEARCH_API_RATE_LIMIT', 'SEARCH_API_MODE', 'SEARCH_API_BROWSE_TEXT_CAP', 'WEB_FGP_ENABLED'):
        monkeypatch.delenv(name, raising=False)
    counters = (vg.reset_for_tests, manuscript_limits.reset_for_tests,
                search_api._browse_rate_limiter.reset_for_tests, search_api._daily_budget.reset_for_tests)
    for reset in counters:
        reset()
    yield
    for reset in counters:
        reset()


def _install(monkeypatch, ranges=RANGES):
    monkeypatch.setenv(vg.EXEMPT_ENV, '1')
    assert vg.refresh_once(lambda: (vg.parse_ranges(ranges), ranges['creationTime']))


# ---------------------------------------------------------------- the list

def test_the_list_gives_both_address_families():
    assert [str(n) for n in vg.parse_ranges(RANGES)] == ['66.249.79.32/27', '2001:4860:4801:10::/64']


@pytest.mark.parametrize('broad', ['66.0.0.0/8', '2001::/16'])
def test_a_list_naming_a_network_broader_than_the_floor_is_refused_whole(broad):
    family = 'ipv6Prefix' if ':' in broad else 'ipv4Prefix'
    with pytest.raises(ValueError, match='broader'):
        vg.parse_ranges({'prefixes': RANGES['prefixes'] + [{family: broad}]})


@pytest.mark.parametrize('payload', [[], {}, {'prefixes': []}, {'prefixes': [{'other': '1.2.3.0/24'}]},
                                     {'prefixes': ['66.249.64.0/19']}, {'prefixes': [{'ipv4Prefix': 'no'}]}])
def test_anything_but_a_list_of_networks_is_refused(payload):
    with pytest.raises(ValueError):
        vg.parse_ranges(payload)


def test_a_response_over_the_size_cap_is_refused(monkeypatch):
    class Response(io.BytesIO):
        status = 200

    monkeypatch.setattr(vg.urllib.request, 'urlopen',
                        lambda url, timeout: Response(b' ' * (vg.MAX_BYTES + 1)))
    with pytest.raises(ValueError, match='too large'):
        vg.fetch_ranges()


def test_the_list_is_read_from_googles_published_address(monkeypatch):
    asked = []

    class Response(io.BytesIO):
        status = 200

    def urlopen(url, timeout):
        asked.append(url)
        return Response(b'{"creationTime": "2026-12-14", "prefixes": [{"ipv4Prefix": "66.249.79.32/27"}]}')

    monkeypatch.setattr(vg.urllib.request, 'urlopen', urlopen)
    networks, created = vg.fetch_ranges()
    assert asked == ['https://developers.google.com/static/search/apis/ipranges/googlebot.json']
    assert [str(n) for n in networks] == ['66.249.79.32/27'] and created == '2026-12-14'


# ---------------------------------------------------------------- who is verified

@pytest.mark.parametrize('user_agent,address,verified', [
    (GOOGLEBOT, GOOGLE, True),
    (GOOGLEBOT, GOOGLE_V6, True),
    (GOOGLEBOT, '::ffff:' + GOOGLE, True),        # an IPv4 address written as IPv6
    (GOOGLEBOT, ELSEWHERE, False),                # the user agent alone proves nothing
    (BROWSER, GOOGLE, False),                     # nor does the address alone
    ('Mozilla/5.0 (compatible; GoogleOther)', GOOGLE, False),
    (GOOGLEBOT, 'unknown', False),
    (GOOGLEBOT, '', False),
])
def test_verified_needs_the_user_agent_and_the_address(monkeypatch, user_agent, address, verified):
    _install(monkeypatch)
    assert vg.is_verified(user_agent, address) is verified


def test_with_the_switch_off_nobody_is_verified(monkeypatch):
    _install(monkeypatch)
    monkeypatch.setenv(vg.EXEMPT_ENV, '0')
    assert vg.is_verified(GOOGLEBOT, GOOGLE) is False


def test_with_no_list_nobody_is_verified(monkeypatch):
    monkeypatch.setenv(vg.EXEMPT_ENV, '1')
    assert vg.is_verified(GOOGLEBOT, GOOGLE) is False


def test_a_list_older_than_the_maximum_age_is_not_used(monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(vg.time, 'monotonic', lambda: now[0])
    _install(monkeypatch)
    now[0] += vg.MAX_AGE_SECONDS - 1
    assert vg.is_verified(GOOGLEBOT, GOOGLE) is True
    now[0] += 2
    assert vg.is_verified(GOOGLEBOT, GOOGLE) is False


def test_a_failed_refresh_keeps_the_previous_list(monkeypatch):
    _install(monkeypatch)

    def fails():
        raise OSError('network down')

    assert vg.refresh_once(fails) is False
    assert vg.is_verified(GOOGLEBOT, GOOGLE) is True


def test_the_refresh_runs_in_its_own_thread_and_only_with_the_switch_on(monkeypatch):
    ran = threading.Event()

    def refresh():
        ran.set()
        return True

    monkeypatch.setattr(vg, 'refresh_once', refresh)
    assert vg.start() is False and not ran.wait(0.2)
    monkeypatch.setenv(vg.EXEMPT_ENV, '1')
    assert vg.start() is True
    assert ran.wait(5)
    assert vg._thread is not threading.current_thread() and vg._thread.daemon


# ---------------------------------------------------------------- the record page

@pytest.fixture
def records(monkeypatch, tmp_path):
    from web.state import state
    fx.install_sidecars(monkeypatch, tmp_path)
    monkeypatch.setattr(bridge, 'lookup_cudl', lambda text: None)
    monkeypatch.setattr(state, 'meta_mgr', fx.manager())
    monkeypatch.setattr(state, 'searcher', fx.searcher())


def _record_app():
    from web.chatgpt_details import register_manuscript_details
    from web.record_page import register_record_routes
    app = FastAPI()
    register_record_routes(app)
    register_manuscript_details(app, lambda request: api_hardening._resolve_rate_limit_key(request),
                                lambda sys_id, section: ([{'citation': 'x'}], 'local_records'))
    return app


def _statuses(address, user_agent, path, times):
    with TestClient(_record_app(), client=(address, 50000)) as client:
        return [client.get(path, headers={'user-agent': user_agent}).status_code for _ in range(times)]


def test_verified_googlebot_spends_no_daily_budget_on_the_record_page(monkeypatch, records):
    _install(monkeypatch)
    monkeypatch.setenv('MANUSCRIPT_DETAILS_DAILY_LIMIT', '2')
    assert _statuses(GOOGLE, GOOGLEBOT, UNKNOWN, 5) == [404] * 5


@pytest.mark.parametrize('address,user_agent,switch', [
    (ELSEWHERE, GOOGLEBOT, '1'),     # Googlebot's name from an address not Google's
    (GOOGLE, BROWSER, '1'),          # Google's address, another user agent
    (GOOGLE, GOOGLEBOT, '0'),        # the switch off
])
def test_anyone_else_spends_the_daily_budget_as_before(monkeypatch, records, address, user_agent, switch):
    _install(monkeypatch)
    monkeypatch.setenv(vg.EXEMPT_ENV, switch)
    monkeypatch.setenv('MANUSCRIPT_DETAILS_DAILY_LIMIT', '2')
    assert _statuses(address, user_agent, UNKNOWN, 3) == [404, 404, 429]


def test_verified_googlebot_still_spends_the_minute_limiter(monkeypatch, records):
    _install(monkeypatch)
    monkeypatch.setenv('SEARCH_API_RATE_LIMIT', '2')
    assert _statuses(GOOGLE, GOOGLEBOT, UNKNOWN, 3) == [404, 404, 429]


def test_the_details_api_is_never_exempt(monkeypatch, records):
    """The same verified caller: the record pages spend nothing of the day, the details route
    (which MCP reaches) spends it as before."""
    _install(monkeypatch)
    monkeypatch.setenv('MANUSCRIPT_DETAILS_DAILY_LIMIT', '2')
    details = ('/chatgpt/manuscript-details', {'sys_id': fx.SYS, 'section': 'fjms_bibliography'})
    with TestClient(_record_app(), client=(GOOGLE, 50000)) as client:
        pages = [client.get(UNKNOWN, headers={'user-agent': GOOGLEBOT}).status_code for _ in range(3)]
        api = [client.get(details[0], params=details[1], headers={'user-agent': GOOGLEBOT}).status_code
               for _ in range(3)]
    assert pages == [404, 404, 404]
    assert api == [200, 200, 429]


# ---------------------------------------------------------------- the whole-text page

@pytest.fixture
def pool(monkeypatch, tmp_path):
    from web.record_page import RecordPool
    monkeypatch.setattr(bridge, 'lookup_cudl', lambda text: None)
    fx.install_sidecars(monkeypatch, tmp_path)
    fx.install_pages(monkeypatch)
    p = RecordPool(places=12)
    yield p
    p.shutdown()


def _whole_texts(pool, address, user_agent, times):
    from web.record_page import register_record_routes
    app = FastAPI()
    register_record_routes(app, pool=pool)
    with TestClient(app, base_url='http://127.0.0.1:8081', client=(address, 50000)) as client:
        return [client.get(f'/manuscript/{fx.SYS_DATED}/text', headers={'user-agent': user_agent})
                for _ in range(times)]


def _whole_text(pool, address, user_agent):
    return _whole_texts(pool, address, user_agent, 1)[0]


def test_verified_googlebot_gets_every_text_with_one_request_left_of_the_day(monkeypatch, pool):
    _install(monkeypatch)
    monkeypatch.setenv('SEARCH_API_DAILY_LIMIT', '1')
    page = _whole_text(pool, GOOGLE, GOOGLEBOT)
    assert page.status_code == 200
    assert len(_texts(page.text)) == 5 and 'id="withheld"' not in page.text


def test_a_googlebot_name_from_elsewhere_gets_what_its_day_pays_for(monkeypatch, pool):
    _install(monkeypatch)
    monkeypatch.setenv('SEARCH_API_DAILY_LIMIT', '1')
    page = _whole_text(pool, ELSEWHERE, GOOGLEBOT)
    assert len(_texts(page.text)) == 1 and 'id="withheld"' in page.text


def test_verified_googlebot_gets_every_text_past_the_browse_minute_limiter(monkeypatch, pool):
    """2026-12-19..21 Google was refused 381-620 whole texts a day by this limiter alone (a page
    costs one request a text): verified, it spends none of it on this page."""
    _install(monkeypatch)
    monkeypatch.setenv('SEARCH_API_RATE_LIMIT', '3')
    page = _whole_text(pool, GOOGLE, GOOGLEBOT)
    assert page.status_code == 200
    assert len(_texts(page.text)) == 5 and 'id="withheld"' not in page.text


def test_verified_googlebot_is_not_refused_a_whole_text_for_its_rate(monkeypatch, pool):
    """The request's own charge, before anything is read, refused it too (outcome rate_limited)."""
    _install(monkeypatch)
    monkeypatch.setenv('SEARCH_API_RATE_LIMIT', '1')
    pages = _whole_texts(pool, GOOGLE, GOOGLEBOT, 3)
    assert [p.status_code for p in pages] == [200, 200, 200]
    assert all(len(_texts(p.text)) == 5 for p in pages)


@pytest.mark.parametrize('address,user_agent,switch', [
    (ELSEWHERE, GOOGLEBOT, '1'),     # Googlebot's name from an address not Google's
    (GOOGLE, BROWSER, '1'),          # Google's address, another user agent
    (GOOGLE, GOOGLEBOT, '0'),        # the switch off
])
def test_anyone_else_spends_the_browse_minute_limiter_for_each_text(monkeypatch, pool, address, user_agent,
                                                                     switch):
    _install(monkeypatch)
    monkeypatch.setenv(vg.EXEMPT_ENV, switch)
    monkeypatch.setenv('SEARCH_API_RATE_LIMIT', '3')
    page = _whole_text(pool, address, user_agent)
    assert len(_texts(page.text)) == 3 and 'id="withheld"' in page.text
    assert [p.status_code for p in _whole_texts(pool, address, user_agent, 1)] == [429]


def test_the_browse_api_and_the_transcription_page_still_spend_the_minute_limiter():
    """Only the whole-text page passes minute=False: charge_browse's default keeps the limiter
    for /api/browse and each transcribed page's own page (web/transcription_page.py)."""
    limiter = search_api._browse_rate_limiter
    for _ in range(limiter._current_limit()):
        search_api.charge_browse(GOOGLE, daily=False)
    with pytest.raises(APIError) as refused:
        search_api.charge_browse(GOOGLE, daily=False)
    assert refused.value.code == 'rate_limited'
