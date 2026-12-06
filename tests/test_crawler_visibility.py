from pathlib import Path

from fastapi import FastAPI
from fastapi.testclient import TestClient

from web.api import init_api_routes
from web.crawler_visibility import (
    ARCHIVE_DISALLOWED_PATHS,
    ARCHIVE_RUNTIME_BLOCKED_PATHS,
    ARCHIVE_USER_AGENT_TOKENS,
    should_block_archive_request,
    should_mark_noindex,
)


def test_robots_txt_limits_wayback_to_public_pages():
    bare = FastAPI()
    init_api_routes(app_override=bare)

    response = TestClient(bare).get('/robots.txt')

    assert response.status_code == 200
    text = response.text
    assert 'User-agent: *' in text
    for agent in ARCHIVE_USER_AGENT_TOKENS:
        assert f'User-agent: {agent}' in text
    for path in ARCHIVE_DISALLOWED_PATHS:
        assert f'Disallow: {path}' in text


def test_llms_txt_exposes_site_overview():
    bare = FastAPI()
    init_api_routes(app_override=bare)

    response = TestClient(bare).get('/llms.txt')

    assert response.status_code == 200
    assert response.headers['content-type'].startswith('text/plain')
    text = response.text
    assert text.startswith('# Dicta Genizah Search')
    assert 'genizahsearch.com/about' in text
    assert 'sitemap.xml' in text


def test_archive_crawler_runtime_block_only_hits_non_public_paths():
    archive_ua = (
        'Mozilla/5.0 (compatible; archive.org_bot '
        '+http://www.archive.org/details/archive.org_bot)'
    )

    blocked_paths = tuple(
        f'{path}probe'
        for path in ARCHIVE_RUNTIME_BLOCKED_PATHS
        if path.endswith('/')
    ) + ('/favicon.ico', '/search', '/search/results')
    for path in blocked_paths:
        assert should_block_archive_request(path, archive_ua)

    assert not should_block_archive_request('/', archive_ua)
    assert not should_block_archive_request('/about', archive_ua)
    assert not should_block_archive_request('/api/search', archive_ua)
    assert not should_block_archive_request('/static/common.css', 'Googlebot/2.1')


def test_non_document_paths_get_x_robots_tag_policy():
    assert should_mark_noindex('/_nicegui/3.8.0/components/input.js')
    assert should_mark_noindex('/static/og-image.png')
    assert should_mark_noindex('/favicon.ico')
    assert not should_mark_noindex('/')
    assert not should_mark_noindex('/api/search')
    assert not should_mark_noindex('/about')


def test_homepage_schema_does_not_advertise_literal_search_template():
    source = Path('web/main.py').read_text(encoding='utf-8')

    assert 'SearchAction' not in source
    assert 'search_term_string' not in source


def test_only_the_trailing_slash_redirect_is_made_permanent():
    from web.crawler_visibility import is_slash_redirect
    assert is_slash_redirect('GET', '/about/', 307, 'http://testserver/about')
    assert is_slash_redirect('HEAD', '/browse/', 307, 'https://genizahsearch.com/browse?sys_id=99')
    for method, path, status, location in [
        ('POST', '/about/', 307, 'http://testserver/about'),     # a POST keeps its 307
        ('GET', '/about', 307, 'http://testserver/about/'),      # adding a slash
        ('GET', '/', 307, 'http://testserver/'),
        ('GET', '/chatgpt/', 307, 'https://chatgpt.com/g/x'),     # somewhere else
        ('GET', '/about/', 302, 'http://testserver/about'),
        ('GET', '/about/', 307, None),
    ]:
        assert not is_slash_redirect(method, path, status, location), (method, path, status, location)
