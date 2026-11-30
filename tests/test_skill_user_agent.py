"""Every request the research skill makes says it is the skill (genizah-research-skill/<version>).

Without it the skill sends python-requests' default User-Agent and its use cannot be told apart
from any other script's (web/api_hardening.py::ua_family).
"""
from unittest.mock import Mock

import pytest

from skills.cairo_genizah_research.scripts import _config, browse, criteria, details, parallels, search
from web.api_hardening import ua_family

CALLS = [
    (search, 'post', lambda: search.call_search(query='x', search_mode='exact')),
    (browse, 'get', lambda: browse.call_browse(sys_id='990001234560205171')),
    (parallels, 'post', lambda: parallels.call_parallels(text='x', method='passage')),
    (criteria, 'get', lambda: criteria.call_criteria()),
    (details, 'get', lambda: details.call_details(sys_id='99001', section='pgp_sources')),
]


@pytest.mark.parametrize('module,method,make_call', CALLS, ids=[c[0].__name__.rsplit('.', 1)[-1] for c in CALLS])
def test_each_script_sends_the_skill_user_agent(monkeypatch, module, method, make_call):
    monkeypatch.delenv('GENIZAH_API_BASE', raising=False)
    monkeypatch.setattr(module.throttle, 'acquire', lambda *a, **k: None)
    response = Mock(status_code=200, headers={})
    response.json.return_value = {'results': [], 'warnings': [], 'records': []}
    sent = Mock(return_value=response)
    monkeypatch.setattr(module.requests, method, sent)
    make_call()
    assert sent.call_count == 1
    assert sent.call_args.kwargs['headers'] == {'User-Agent': _config.USER_AGENT}


def test_the_user_agent_names_the_skill_and_its_version():
    assert _config.USER_AGENT == f'genizah-research-skill/{_config.SKILL_VERSION}'
    assert ua_family(_config.USER_AGENT) == 'genizah-skill'


def test_each_call_gets_its_own_headers():
    """A caller that changes the dict it was given must not change the next request's."""
    first = _config.request_headers()
    first['User-Agent'] = 'changed'
    assert _config.request_headers() == {'User-Agent': _config.USER_AGENT}
