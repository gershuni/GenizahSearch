"""The website's privacy policy at /privacy (web/legal/privacy.html).

The Google sign-in consent screen links to this page, so what it says has to follow the code.
Each disclosure below is pinned in both directions to the code it describes: when the code
stops doing something, or starts, the test fails until the page is updated. The page is in
English, like the other policy pages (/ai/privacy, /terms, /privacy-extension).
"""
from __future__ import annotations

import html
import inspect
import re
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from web.public_pages import PAGES, register_public_pages

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / 'web' / 'legal' / 'privacy.html'


def _read(rel: str) -> str:
    return (ROOT / rel).read_text(encoding='utf-8')


@pytest.fixture(scope='module')
def page() -> str:
    app = FastAPI()
    register_public_pages(app)
    with TestClient(app) as client:
        response = client.get('/privacy')
        head = client.head('/privacy')
    assert response.status_code == 200 and response.headers['content-type'].startswith('text/html')
    assert head.status_code == 200 and head.headers['content-type'].startswith('text/html')
    return response.text


@pytest.fixture(scope='module')
def words(page) -> str:
    """The page's visible words on one line, entities decoded."""
    body = re.search(r'<main>(.*)</main>', page, re.S).group(1)
    return ' '.join(html.unescape(re.sub(r'<[^>]+>', ' ', body)).split())


def test_the_page_is_the_tracked_file(page):
    assert PAGES['/privacy'] == SOURCE
    assert page == SOURCE.read_text(encoding='utf-8')
    assert '<html lang="en">' in page and len(re.findall('<h2>', page)) >= 10


def test_the_page_names_no_person_and_no_address(page):
    for personal in ('Gershuni', 'mailto:', '@'):
        assert personal not in page, personal


def test_it_links_to_the_other_policies_and_the_support_page(page):
    links = set(re.findall(r'href="([^"]+)"', page))
    assert {'https://genizahsearch.com/ai/privacy', 'https://genizahsearch.com/privacy-extension',
            'https://genizahsearch.com/support'} <= links


def test_it_names_the_sign_in_button_as_the_site_does(words):
    from shared.genizah_translations import TRANSLATIONS
    assert 'Login with Google' in TRANSLATIONS
    assert '“Login with Google”' in words


def test_the_session_cookie_figures_follow_the_middleware(words):
    from starlette.middleware.sessions import SessionMiddleware

    from web.framework_patches import _CacheSafeSessionMiddleware
    from web.puzzle_image_access import SESSION_COOKIE_NAME
    params = inspect.signature(_CacheSafeSessionMiddleware).parameters
    assert params['max_age'].default == 14 * 24 * 60 * 60
    assert params['session_cookie'].default == SESSION_COOKIE_NAME == 'session'
    assert issubclass(_CacheSafeSessionMiddleware, SessionMiddleware)
    # ui.run is given no session settings, so the defaults above are the live ones.
    assert 'session_middleware_kwargs' not in _read('web/main.py')
    assert 'one cookie of its own, named session' in words
    assert 'expires 14 days after your last visit' in words


def test_the_storage_retention_figure_follows_the_setting(words, monkeypatch):
    from web.export_state import storage_retention_days_from_env
    monkeypatch.delenv('GENIZAH_STORAGE_RETENTION_DAYS', raising=False)
    assert storage_retention_days_from_env() == 90
    # The old files are deleted only by a startup hook: NiceGUI's own periodic prune closes
    # in-memory storage and leaves the files.
    at_startup = 'app.on_startup(compact_export_storage_on_startup)' in _read('web/main.py')
    assert at_startup == ('gone 90 days without use is deleted the next time the server restarts' in words)
    assert at_startup == ('deleted at the first server restart after 90 days without use' in words)


@pytest.mark.parametrize('code_file, code_phrase, disclosure', [
    # Sign-in sends the account's email and display name to PostHog.
    ('web/auth_state.py', 'posthog.identify({uid},{{email:{email},name:{name}}})',
     'linked to your account identifier, email address and display name'),
    # The same identify runs at every sign-in, Google's included (GlobalAuthState.set_auth).
    ('web/auth_state.py', 'cls._posthog_identify(user, profile)',
     'also attached to the PostHog records described under Analytics'),
    # A password reaches Supabase through the web server.
    ('web/auth_state.py', 'run.io_bound(supabase_sign_in, email, password)',
     'the password passes through our server to Supabase'),
    # "Remember me" keeps the email in browser storage, which is the signed session cookie.
    ('web/auth_state.py', 'app.storage.browser[REMEMBER_EMAIL_KEY] = login_email.value',
     'if you tick “Remember me” when you sign in with a password, your email address'),
    # Session recordings, with typed input masked.
    ('web/main.py', 'maskAllInputs: true', 'Recordings hide everything typed into input fields'),
    ('web/main.py', "api_host: 'https://eu.i.posthog.com'", 'on its servers in the European Union'),
    # The search event carries the search text.
    ('web/pages/search.py', "'query': clean_query", 'the searches you run, including the search text'),
    # Sign-in tokens are scrubbed from every PostHog event.
    ('web/main.py', 'before_send: window.__ghScrubEvent', 'Sign-in tokens in the address'),
    # Unhandled server exceptions reach PostHog error tracking, scrubbed, under a fixed id.
    ('web/error_tracking.py', "EVENT_NAME = '$exception'",
     "When the website's server meets an unexpected error, PostHog also receives an error report"),
    ('web/error_tracking.py', "DISTINCT_ID = 'web-server'",
     'Error reports are not linked to you or your account'),
    ('web/error_tracking.py', "text = _SCRIPT_TEXT_RE.sub('[text]', text)",
     'with email addresses, sign-in tokens and Hebrew and Arabic text removed'),
    # Neither analytics tag loads in an automated browser.
    ('web/analytics_bot_filter.py', 'if (!window.__ghAutomated', 'Neither is loaded in automated browsers'),
    ('web/analytics_bot_filter.py', "GA_HOSTS = ('genizahsearch.com', 'www.genizahsearch.com')",
     'It runs only on genizahsearch.com itself'),
    # Public API events are keyed by a hash of the caller's IP, never the query.
    ('web/api_hardening.py', "'distinct_id': hash_ip(client_ip)",
     "linked to a one-way, salted hash of the caller's IP address, and never the search text"),
    # Discovery votes are readable only by their owner; correction votes by anyone.
    ('migrations/add_discovery_vote_counts.sql', 'create policy "Users read their own discovery votes"',
     'and your votes on discoveries (others see only the totals)'),
    ('supabase_setup.sql',
     'CREATE POLICY "Users can view all votes" ON correction_votes FOR SELECT USING (true);',
     'Votes on corrections are not private either'),
    # The desktop app sends usage statistics only with consent.
    ('desktop/telemetry.py', 'If consent is absent or False, no event is enqueued.',
     'it sends usage statistics only if you agree'),
    # Files the browser loads straight from other hosts.
    ('web/pages/puzzle.py', 'https://cdn.jsdelivr.net/', 'a drawing library from the jsDelivr network'),
    # The About page loads nothing from another host either (its banner's photograph went with it).
    ('web/pages/about.py', 'https://upload.wikimedia.org/', 'on the About page from Wikimedia Commons'),
    # The home page loads nothing from another host (its carousel's illustration went with it).
    ('web/pages/home.py', 'https://upload.wikimedia.org/', 'illustrations on the home and About pages'),
    ('web/auth_state.py', "icon='img:https://www.google.com/favicon.ico'",
     'the Google logo on the buttons for signing in with Google, from Google'),
])
def test_each_disclosure_follows_the_code(words, code_file, code_phrase, disclosure):
    assert (code_phrase in _read(code_file)) == (disclosure in words), (code_file, disclosure)


def test_the_surveys_are_disclosed_while_the_code_lets_them_show(words):
    # posthog-js shows the surveys set up in PostHog unless init turns them off; their
    # answers, written text included, join the records linked to a signed-in account.
    surveys_on = 'disable_surveys: true' not in _read('web/main.py')
    assert surveys_on == ('PostHog also shows some visitors a short, optional survey' in words)
    assert surveys_on == ('while you are signed in, linked to your account in the same way' in words)


def test_the_page_makes_no_promise_the_code_breaks(words):
    # Passwords pass through the web server; Google sign-in data also reaches PostHog.
    for overclaim in ('we never see them', 'only to create your account'):
        assert overclaim not in words, overclaim


def test_google_sign_in_asks_for_no_extra_scopes(words):
    # The page promises the basic profile only. Supabase's Google provider asks for email
    # and profile; requesting any other scope must come with a change to the page.
    from web.supabase_client import get_oauth_url
    assert 'scopes' not in inspect.getsource(get_oauth_url)
    assert 'We do not ask for access to any other Google data' in words


def test_the_menu_and_the_sitemap_link_to_the_page():
    from shared.genizah_translations import TRANSLATIONS
    from web.api import init_api_routes
    assert "ui.link(tr('Privacy Policy'), '/privacy')" in _read('web/main.py')
    assert TRANSLATIONS['Privacy Policy'] == 'מדיניות פרטיות'
    bare = FastAPI()
    init_api_routes(app_override=bare)
    sitemap = TestClient(bare).get('/sitemap-static.xml')
    assert '<loc>https://genizahsearch.com/privacy</loc>' in sitemap.text
