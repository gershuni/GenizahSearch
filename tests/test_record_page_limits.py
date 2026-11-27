# -*- coding: utf-8 -*-
"""The plain record page spends the manuscript-details counters (owner decision D3).

One owner holds the 30-a-minute limiter and the daily budget (web/manuscript_limits.py);
the details route and the record page are both handed them, so neither is a second door
to the same records. The caller is the address _resolve_rate_limit_key gives; a request is
charged once, the minute limiter first; SEARCH_API_MODE does not apply to pages.
"""
from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import shared.shelfmark_bridge as bridge
from tests import record_page_fixture as fx
from web import api_hardening
from web.state import state

UNKNOWN = '/manuscript/990000009990205171'   # answered 404, after the charge


@pytest.fixture(autouse=True)
def _catalogue(monkeypatch, tmp_path):
    fx.install_sidecars(monkeypatch, tmp_path)
    monkeypatch.setattr(bridge, 'lookup_cudl', lambda text: None)
    monkeypatch.setattr(state, 'meta_mgr', fx.manager())
    monkeypatch.setattr(state, 'searcher', fx.searcher())
    for name in ('MANUSCRIPT_DETAILS_DAILY_LIMIT', 'SEARCH_API_RATE_LIMIT', 'SEARCH_API_MODE'):
        monkeypatch.delenv(name, raising=False)


def _app():
    from web.chatgpt_details import register_manuscript_details
    from web.record_page import register_record_routes
    app = FastAPI()
    register_record_routes(app)
    register_manuscript_details(app, lambda request: api_hardening._resolve_rate_limit_key(request),
                                lambda sys_id, section: ([{'citation': 'x'}], 'local_records'))
    return app


def test_the_2001st_request_in_a_day_gets_the_daily_budget_answer(monkeypatch):
    clock = [1_000_000.0]
    monkeypatch.setattr(api_hardening.time, 'time', lambda: clock[0])
    with TestClient(_app()) as client:
        for i in range(2000):
            clock[0] += 3.0   # 20 a minute: the minute limiter never refuses
            response = client.get(UNKNOWN)
            assert response.status_code == 404, (i, response.status_code)
        clock[0] += 3.0
        refused = client.get(UNKNOWN)
    assert clock[0] - 1_000_000.0 < 86400
    assert refused.status_code == 429
    assert 'Daily manuscript-details budget for this address reached.' in refused.text
    assert int(refused.headers['Retry-After']) >= 1
    assert refused.headers['cache-control'] == 'no-store'


def test_a_details_call_and_a_page_request_each_spend_the_shared_counters_once(monkeypatch):
    from web import manuscript_limits
    spent = {'minute': [], 'day': []}
    real_minute = manuscript_limits.MINUTE_LIMITER.check
    real_day = manuscript_limits.DAILY_BUDGET.check
    monkeypatch.setattr(manuscript_limits.MINUTE_LIMITER, 'check',
                        lambda caller: (spent['minute'].append(caller), real_minute(caller)))
    monkeypatch.setattr(manuscript_limits.DAILY_BUDGET, 'check',
                        lambda caller: (spent['day'].append(caller), real_day(caller)))
    with TestClient(_app()) as client:
        assert client.get('/chatgpt/manuscript-details',
                          params={'sys_id': fx.SYS, 'section': 'fjms_bibliography'}).status_code == 200
        assert (len(spent['minute']), len(spent['day'])) == (1, 1)
        assert client.get(UNKNOWN).status_code == 404
        assert (len(spent['minute']), len(spent['day'])) == (2, 2)
        # A lookup that redirects is two requests, and counts as two.
        response = client.get('/manuscript', params={'shelfmark': 'ENA 2554.1'})
        assert response.status_code == 200 and response.url.path == f'/manuscript/{fx.SYS_BARE}'
        assert (len(spent['minute']), len(spent['day'])) == (4, 4)
    assert spent['minute'] == spent['day']


def test_the_shared_budget_refuses_the_other_door(monkeypatch):
    monkeypatch.setenv('MANUSCRIPT_DETAILS_DAILY_LIMIT', '2')
    with TestClient(_app()) as client:
        assert client.get(UNKNOWN).status_code == 404
        assert client.get('/chatgpt/manuscript-details',
                          params={'sys_id': fx.SYS, 'section': 'fjms_bibliography'}).status_code == 200
        assert client.get(UNKNOWN).status_code == 429
        refused = client.get('/chatgpt/manuscript-details',
                             params={'sys_id': fx.SYS, 'section': 'fjms_bibliography'})
    assert refused.json()['error']['code'] == 'daily_limit_reached'


def test_a_request_the_minute_limiter_refuses_spends_no_daily_budget(monkeypatch):
    monkeypatch.setenv('SEARCH_API_RATE_LIMIT', '1')
    monkeypatch.setenv('MANUSCRIPT_DETAILS_DAILY_LIMIT', '2')
    with TestClient(_app()) as client:
        assert client.get(UNKNOWN).status_code == 404
        refused = client.get(UNKNOWN)
        assert refused.status_code == 429 and 'Too many requests' in refused.text
    monkeypatch.setenv('SEARCH_API_RATE_LIMIT', '30')
    with TestClient(_app()) as client:
        assert client.get(UNKNOWN).status_code == 404   # the second of two allowed


def test_the_caller_is_the_trusted_proxy_rule_address(monkeypatch):
    """Behind the local proxy, X-Forwarded-For names the caller: two visitors through
    one proxy have a budget each."""
    monkeypatch.setenv('MANUSCRIPT_DETAILS_DAILY_LIMIT', '1')
    with TestClient(_app(), client=('127.0.0.1', 50000)) as client:
        assert client.get(UNKNOWN, headers={'X-Forwarded-For': '203.0.113.7'}).status_code == 404
        assert client.get(UNKNOWN, headers={'X-Forwarded-For': '198.51.100.9'}).status_code == 404
        assert client.get(UNKNOWN, headers={'X-Forwarded-For': '203.0.113.7'}).status_code == 429


def test_search_api_mode_does_not_apply_to_the_pages(monkeypatch):
    monkeypatch.setenv('SEARCH_API_MODE', 'disabled')
    with TestClient(_app()) as client:
        assert client.get(f'/manuscript/{fx.SYS_BARE}').status_code == 200
