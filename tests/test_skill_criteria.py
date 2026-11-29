"""Portable criteria transport: one request, its own throttle bucket, errors kept."""
from unittest.mock import Mock

import pytest

from skills.cairo_genizah_research.scripts import criteria

_LIST = {
    'schema_version': 1, 'request': {}, 'corpus': 255723, 'uncatalogued': 29169,
    'sections': [
        {'key': 'script', 'label_en': 'Script', 'criteria': [
            {'key': 'style', 'kind': 'list', 'label_en': 'Style', 'available': True,
             'values': [{'value': 'Square', 'label_en': 'Square', 'count': 21270}]},
            {'key': 'region', 'kind': 'list', 'label_en': 'Region', 'available': True,
             'values': [{'value': 'Oriental', 'label_en': 'Oriental', 'count': 1}]},
        ]},
        {'key': 'lines', 'label_en': 'Lines', 'criteria': [
            {'key': 'lines', 'kind': 'range', 'label_en': 'Lines', 'available': True,
             'sources': ['either', 'catalogue', 'measured']},
        ]},
    ],
}


@pytest.fixture
def transport(monkeypatch):
    monkeypatch.delenv('GENIZAH_API_BASE', raising=False)
    monkeypatch.setattr(criteria.throttle, 'acquire', Mock())
    response = Mock(status_code=200, headers={})
    response.json.return_value = _LIST
    get = Mock(return_value=response)
    monkeypatch.setattr(criteria.requests, 'get', get)
    return get, response


def test_one_get_on_its_own_bucket(transport):
    get, response = transport
    body = criteria.call_criteria(base_url='https://example.org')
    assert body == _LIST
    assert get.call_count == 1
    assert get.call_args.args[0] == 'https://example.org/api/criteria'
    assert 'params' not in get.call_args.kwargs
    # Above the ~20 s first build after a server restart.
    assert get.call_args.kwargs['timeout'] >= 30
    assert criteria.throttle.acquire.call_args.args == ('criteria',)
    assert criteria.throttle.acquire.call_args.kwargs['rpm'] <= 24
    assert criteria.throttle.acquire.call_args.kwargs['burst'] == 1


def test_env_base_wins(transport, monkeypatch):
    monkeypatch.setenv('GENIZAH_API_BASE', 'https://configured.example')
    criteria.call_criteria(base_url='https://ignored.example')
    assert transport[0].call_args.args[0] == 'https://configured.example/api/criteria'


@pytest.mark.parametrize('status,body', [
    (503, {'error': {'code': 'filter_vocabulary_unavailable', 'message': 'not loaded'}}),
    (429, {'error': {'code': 'rate_limited', 'message': 'slow down'}}),
    (502, None), (404, None)])
def test_errors_preserve_http_and_retry_information(transport, status, body):
    get, response = transport
    response.status_code = status
    response.headers = {'Retry-After': '20'}
    response.json.return_value = body
    result = criteria.call_criteria()
    assert result['error']['http_status'] == status
    assert result['error']['retry_after'] == '20'
    if body:
        assert result['error']['code'] == body['error']['code']
    assert get.call_count == 1


def test_cli_keys_only_drops_values(transport, capsys):
    assert criteria._main(['--keys-only']) == 0
    out = capsys.readouterr().out
    assert '"style"' in out and '"lines"' in out
    assert 'Square' not in out


def test_cli_one_criterion_with_values(transport, capsys):
    assert criteria._main(['--criterion', 'style', '--criterion', 'nonesuch']) == 0
    out = capsys.readouterr().out
    assert 'Square' in out
    assert 'Oriental' not in out
    assert '"not_listed"' in out and 'nonesuch' in out


def test_cli_error_exit_status(transport, capsys):
    transport[1].status_code = 503
    transport[1].json.return_value = {'error': {'code': 'filter_vocabulary_unavailable'}}
    assert criteria._main([]) == 1
    assert 'filter_vocabulary_unavailable' in capsys.readouterr().out
