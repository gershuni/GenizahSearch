# -*- coding: utf-8 -*-
"""A page whose socket dropped is kept five minutes, and the socket's ping is not touched.

NiceGUI deletes a page ``reconnect_timeout`` seconds (30 here) after its socket
drops. A laptop that slept, a phone, a background tab the browser froze were
away longer: their handshake was refused and the page reloaded, behind the
"Connection lost" notice. Measured against the real app in Chromium: a 10 s
outage resumed in place, a 45 s one reloaded; with the page kept 300 s the 45 s
one resumed too, and the page still answered.

The obvious setting, ``ui.run(reconnect_timeout=300)``, is the wrong one:
NiceGUI derives the socket's ping from it (interval 0.8 x, timeout 0.4 x), so an
idle socket would be pinged every 240 s -- longer than a proxy keeps an idle
connection open -- and a dead one noticed minutes late. NiceGUI reads the time a
page is kept from the PAGE, though, so ``web.framework_patches._patch_page_keep``
answers there and leaves the app-wide value alone. Pinned here: the answer, its
limits, that a real client outlives the app-wide time and still goes at the end
of its own, and the lines of the INSTALLED NiceGUI all of this stands on.

The cost is memory: a kept page is its whole element tree, about 2.1 MB each on
this app (measured: one visitor moving between pages 160 times, RssAnon +336 MB
while they were kept), and every page a visitor navigates away from waits as
long. So the longer time is given only while no more than
RECONNECT_PAGE_KEEP_MAX (200) pages are waiting; past that, a page whose socket
drops gets NiceGUI's own time, as before.

A page a crawler asked for goes 5 s after its socket drops: nobody comes back to it. Measured
2026-12-13, crawlers opened about 4,000 sockets an hour, enough to keep all 200 places full, and
garbage collection over their pages stopped the web process for 3-4 s about every 24 s; with
NiceGUI's own 30 s for them, still 1.8-2.3 s about every 14 s. A crawler that never opens a socket
(Meta's, ElevenLabs') has its page deleted 5 s after it is sent, not at NiceGUI's 60 s.
"""

from __future__ import annotations

import asyncio
import itertools
import re
from pathlib import Path

import nicegui
import nicegui.nicegui as nicegui_server
import pytest
from nicegui import core, ui
from nicegui.client import Client
from nicegui.testing.general import prepare_simulation
from starlette.requests import Request

import web.analytics_bot_filter as abf
import web.framework_patches as fp
from web.crawler_visibility import is_automated_user_agent

NICEGUI = Path(nicegui.__file__).resolve().parent
ROOT = Path(__file__).resolve().parents[1]
_paths = itertools.count()


GOOGLEBOT = ('Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko; compatible; Googlebot/2.1; '
             '+http://www.google.com/bot.html) Chrome/141.0.7390.122 Safari/537.36')
CHROME = ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) '
          'Chrome/142.0.0.0 Safari/537.36')
CRAWLERS = (
    GOOGLEBOT,
    'Mozilla/5.0 (compatible; GoogleOther)',
    'Mozilla/5.0 (Linux; Android 6.0.1; Nexus 5X Build/MMB29P) AppleWebKit/537.36 (KHTML, like '
    'Gecko) Chrome/141.0.7390.122 Mobile Safari/537.36 (compatible; GoogleOther)',
    'meta-webindexer/1.1 (+https://developers.facebook.com/docs/sharing/webmasters/crawler)',
    'facebookexternalhit/1.1 (+http://www.facebook.com/externalhit_uatext.php)',
    'Mozilla/5.0 (compatible; ElevenlabsCrawler/1.0; +https://elevenlabs.io/docs/bots)',
    'Mozilla/5.0 (compatible; YandexBot/3.0; +http://yandex.com/bots)',
    'Mozilla/5.0 (compatible; bingbot/2.0; +http://www.bing.com/bingbot.htm)',
    'Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko; compatible; ClaudeBot/1.0; +claudebot@anthropic.com)',
    'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) HeadlessChrome/131.0.0.0 Safari/537.36',
)
PEOPLE = (
    CHROME,
    'Mozilla/5.0 (iPhone; CPU iPhone OS 18_6 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like '
    'Gecko) Version/18.6 Mobile/15E148 Safari/604.1',
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:145.0) Gecko/20100101 Firefox/145.0',
    'Mozilla/5.0 (Linux; Android 10; CUBOT X30) AppleWebKit/537.36 (KHTML, like Gecko) '
    'Chrome/142.0.0.0 Mobile Safari/537.36',
    'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) '
    'Chrome/142.0.0.0 Safari/537.36 Edg/142.0.0.0',
    # In-app browsers: Instagram's and Facebook's (iOS, Android). Never Facebook's preview fetcher.
    'Mozilla/5.0 (iPhone; CPU iPhone OS 18_6 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like '
    'Gecko) Mobile/15E148 Instagram 400.0.0.21.83 (iPhone15,2; iOS 18_6; en_US; en; scale=3.00; 1179x2556)',
    'Mozilla/5.0 (iPhone; CPU iPhone OS 18_6 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like '
    'Gecko) Mobile/15E148 [FBAN/FBIOS;FBAV/500.0.0.40.100;FBDV/iPhone15,2;FBMD/iPhone;FBSN/iOS;FBSV/18.6]',
    'Mozilla/5.0 (Linux; Android 14; SM-S918B Build/UP1A.231005.007; wv) AppleWebKit/537.36 (KHTML, '
    'like Gecko) Version/4.0 Chrome/142.0.0.0 Mobile Safari/537.36 [FB_IAB/FB4A;FBAV/500.0.0.40.100;]',
    '',
    None,
)


def _request(path: str, user_agent: str | None = None) -> Request:
    headers = [(b'user-agent', user_agent.encode('latin-1'))] if user_agent else []
    return Request({'type': 'http', 'method': 'GET', 'path': path, 'headers': headers,
                    'query_string': b'',
                    'session': {'id': '11111111-1111-4111-8111-111111111111'}})


async def _handshake(client: Client, sid: str) -> bool:
    return await nicegui_server._on_handshake(sid, {
        'client_id': client.id, 'tab_id': 'tab-1', 'document_id': 'doc-1',
        'next_message_id': str(client.outbox.next_message_id)})


@pytest.fixture
def patched(monkeypatch):
    """The patch as the web app applies it, with the default five minutes."""
    for name in ('RECONNECT_PAGE_KEEP_SECONDS', 'RECONNECT_PAGE_KEEP_MAX'):
        monkeypatch.delenv(name, raising=False)
    prepare_simulation()
    fp.apply_all_patches()
    assert fp._page_keep_seconds == 300.0 and fp._page_keep_max == 200
    monkeypatch.setattr(fp, '_pages_waiting_counted_at', float('-inf'))  # count afresh in each test
    yield
    for name in ('RECONNECT_PAGE_KEEP_SECONDS', 'RECONNECT_PAGE_KEEP_MAX'):
        monkeypatch.delenv(name, raising=False)
    fp.apply_all_patches()  # whatever a test set, the next test starts from the defaults


# --- the setting ----------------------------------------------------------------------------


@pytest.mark.parametrize('raw, expected', [
    (None, 300.0), ('', 300.0), ('120', 120.0), ('45.5', 45.5), (' 600 ', 600.0),
    ('0', 0.0),                                             # off: NiceGUI's own rule
    ('soon', 300.0), ('-5', 300.0), ('inf', 300.0), ('nan', 300.0),   # unreadable: the default
])
def test_the_setting_is_read_from_the_environment(monkeypatch, raw, expected):
    if raw is None:
        monkeypatch.delenv('RECONNECT_PAGE_KEEP_SECONDS', raising=False)
    else:
        monkeypatch.setenv('RECONNECT_PAGE_KEEP_SECONDS', raw)
    assert fp.page_keep_seconds() == expected
    assert fp.DEFAULT_PAGE_KEEP_SECONDS == 300.0


@pytest.mark.parametrize('raw, expected', [
    (None, 200), ('', 200), ('50', 50), (' 1000 ', 1000),
    ('0', 200), ('-3', 200), ('many', 200), ('2.5', 200),   # unreadable or below 1: the default
])
def test_the_limit_is_read_from_the_environment(monkeypatch, raw, expected):
    if raw is None:
        monkeypatch.delenv('RECONNECT_PAGE_KEEP_MAX', raising=False)
    else:
        monkeypatch.setenv('RECONNECT_PAGE_KEEP_MAX', raw)
    assert fp.page_keep_max() == expected
    assert fp.DEFAULT_PAGE_KEEP_MAX == 200


# --- the answer -----------------------------------------------------------------------------


def test_a_page_is_kept_five_minutes_and_the_app_wide_value_is_left_alone(patched):
    app_wide = core.app.config.reconnect_timeout
    assert app_wide < 300, 'the simulation runs with a short reconnect_timeout'
    assert ui.page(f'/_page_keep_{next(_paths)}').resolve_reconnect_timeout() == 300.0
    # The ping is derived from THIS value (see the seams below): it must not have moved.
    assert core.app.config.reconnect_timeout == app_wide


def test_a_page_that_sets_its_own_time_keeps_it(patched):
    """tests/test_citation_chip_reconnect.py sets 0.1 s on a page and waits for the deletion."""
    assert ui.page(f'/_page_keep_{next(_paths)}', reconnect_timeout=0.1).resolve_reconnect_timeout() == 0.1
    assert ui.page(f'/_page_keep_{next(_paths)}', reconnect_timeout=900).resolve_reconnect_timeout() == 900


def test_the_answer_is_never_below_the_app_wide_value_and_zero_turns_it_off(patched, monkeypatch):
    page = ui.page(f'/_page_keep_{next(_paths)}')
    app_wide = core.app.config.reconnect_timeout
    monkeypatch.setattr(fp, '_page_keep_seconds', app_wide / 2)
    assert page.resolve_reconnect_timeout() == app_wide
    monkeypatch.setattr(fp, '_page_keep_seconds', 0.0)
    assert page.resolve_reconnect_timeout() == app_wide
    monkeypatch.setenv('RECONNECT_PAGE_KEEP_SECONDS', '0')
    fp.apply_all_patches()  # a second apply re-reads the setting and wraps nothing twice
    assert fp._page_keep_seconds == 0.0
    assert page.resolve_reconnect_timeout() == app_wide
    assert fp._nicegui_resolve_reconnect_timeout(page) == app_wide
    assert not getattr(fp._nicegui_resolve_reconnect_timeout, '_genizah_page_keep', False), \
        "the patch wrapped itself: NiceGUI's own answer is lost"


# --- a real client --------------------------------------------------------------------------


def test_a_dropped_page_outlives_the_app_wide_time_resumes_and_is_deleted_at_the_end(patched, monkeypatch):
    monkeypatch.setattr(core.app.config, 'reconnect_timeout', 0.05)   # NiceGUI's own rule: gone in 0.05 s
    monkeypatch.setattr(fp, '_page_keep_seconds', 0.6)

    async def _run():
        core.loop = asyncio.get_running_loop()
        path = f'/_page_keep_{next(_paths)}'
        client = Client(ui.page(path), request=_request(path))
        with client:
            ui.label('kept')
        assert await _handshake(client, 'test-keep-1')

        client.handle_disconnect('test-keep-1')          # the socket drops ...
        await asyncio.sleep(0.3)                         # ... for six times the app-wide time
        assert client.id in Client.instances and not client.is_deleted, \
            'the page was deleted at the app-wide reconnect_timeout: a returning browser reloads'
        assert await _handshake(client, 'test-keep-2'), 'the kept page refused its own browser'
        assert client.has_socket_connection

        client.handle_disconnect('test-keep-2')          # it drops again and never comes back
        await asyncio.sleep(1.0)
        assert client.id not in Client.instances, 'a page nobody returned to was kept past its time'

    asyncio.run(_run())


# --- the limit ------------------------------------------------------------------------------


def test_past_the_limit_a_dropped_page_gets_niceguis_own_time_again(patched, monkeypatch):
    """Three pages drop with room for two: the third is gone at the app-wide time, the two
    that were given the longer time keep it, and the count is there for /_internal/memstat."""
    monkeypatch.setattr(core.app.config, 'reconnect_timeout', 0.05)
    monkeypatch.setattr(fp, '_page_keep_seconds', 30.0)
    monkeypatch.setattr(fp, '_page_keep_max', 2)
    monkeypatch.setattr(fp, '_PAGES_WAITING_RECOUNT_S', 0.0)   # count at every question

    async def _run():
        core.loop = asyncio.get_running_loop()
        clients = []
        for n in range(3):
            path = f'/_page_keep_{next(_paths)}'
            client = Client(ui.page(path), request=_request(path))
            with client:
                ui.label('kept')
            assert await _handshake(client, f'test-limit-{n}')
            clients.append(client)
        waiting_before = fp._page_keep_snapshot()['waiting']
        monkeypatch.setattr(fp, '_page_keep_max', waiting_before + 2)   # room for two more
        for n, client in enumerate(clients):
            client.handle_disconnect(f'test-limit-{n}')
            await asyncio.sleep(0.01)                    # each deletion asks for its time in turn
        snapshot = fp._page_keep_snapshot()
        assert {key: snapshot[key] for key in ('seconds', 'max', 'waiting')} == \
            {'seconds': 30.0, 'max': waiting_before + 2, 'waiting': waiting_before + 3}
        await asyncio.sleep(0.4)
        first, second, third = clients
        assert first.id in Client.instances and second.id in Client.instances, 'pages within the limit were not kept'
        assert third.id not in Client.instances, 'a page past the limit was kept all the same'
        assert await _handshake(first, 'test-limit-back'), 'a kept page refused its own browser'
        for client in (first, second):
            client.delete()

    asyncio.run(_run())


# --- crawlers -------------------------------------------------------------------------------


def test_a_crawlers_page_gets_niceguis_own_time_while_a_persons_is_kept(patched, monkeypatch):
    monkeypatch.setattr(core.app.config, 'reconnect_timeout', 0.05)
    monkeypatch.setattr(fp, '_page_keep_seconds', 0.6)
    monkeypatch.setattr(fp, '_crawler_pages_not_kept', 0)

    async def _run():
        core.loop = asyncio.get_running_loop()
        clients = {}
        for who, user_agent in (('crawler', GOOGLEBOT), ('person', CHROME)):
            path = f'/_page_keep_{next(_paths)}'
            client = Client(ui.page(path), request=_request(path, user_agent))
            with client:
                ui.label('kept')
            assert await _handshake(client, f'test-crawler-{who}')
            clients[who] = client
        for who, client in clients.items():
            client.handle_disconnect(f'test-crawler-{who}')
        assert not fp._crawler_page_dropping.get(), 'the mark outlived the disconnect'
        await asyncio.sleep(0.3)                         # six times the app-wide time
        assert clients['crawler'].id not in Client.instances, "a crawler's page was kept"
        person = clients['person']
        assert person.id in Client.instances and not person.is_deleted, "a person's page was not kept"
        assert fp._crawler_pages_not_kept == 1
        assert fp._page_keep_snapshot()['crawler_pages_not_kept'] == 1
        assert await _handshake(person, 'test-crawler-back'), "the person's page refused its browser"
        person.delete()

    asyncio.run(_run())


def test_a_crawlers_page_is_kept_five_seconds():
    assert fp.CRAWLER_PAGE_SECONDS == 5.0


async def _connected_page(user_agent, sid):
    path = f'/_page_keep_{next(_paths)}'
    client = Client(ui.page(path), request=_request(path, user_agent))
    with client:
        ui.label('crawled')
    assert await _handshake(client, sid)
    return client


def test_a_crawlers_page_lives_until_crawler_seconds_then_goes_not_at_niceguis_own_time(patched, monkeypatch):
    """NiceGUI's own time is long here (30 s): the crawler's page goes in CRAWLER_PAGE_SECONDS, not
    before, and one whose socket comes back within that time is kept."""
    monkeypatch.setattr(core.app.config, 'reconnect_timeout', 30.0)
    monkeypatch.setattr(fp, 'CRAWLER_PAGE_SECONDS', 0.3)

    async def _run():
        core.loop = asyncio.get_running_loop()
        gone = await _connected_page(GOOGLEBOT, 'test-crawler-gone')
        back = await _connected_page(GOOGLEBOT, 'test-crawler-back')
        gone.handle_disconnect('test-crawler-gone')
        back.handle_disconnect('test-crawler-back')
        await asyncio.sleep(0.1)
        assert gone.id in Client.instances and not gone.is_deleted, "a crawler's page went before its time"
        assert await _handshake(back, 'test-crawler-back-2'), "a crawler's page refused its socket in time"
        await asyncio.sleep(0.5)
        assert gone.id not in Client.instances, "a crawler's page waited NiceGUI's own 30 s"
        assert back.id in Client.instances and not back.is_deleted, \
            "a crawler's page whose socket came back in time was deleted"
        back.delete()

    asyncio.run(_run())


def test_a_persons_page_dropped_inside_a_crawlers_disconnect_is_still_kept(patched, monkeypatch):
    """The crawler's mark is copied into whatever its disconnect runs: a person's page dropped
    from there (a disconnect handler, a task it started) must not get the crawler's time."""
    monkeypatch.setattr(core.app.config, 'reconnect_timeout', 0.05)
    monkeypatch.setattr(fp, '_page_keep_seconds', 2.0)
    monkeypatch.setattr(fp, 'CRAWLER_PAGE_SECONDS', 0.05)

    async def _run():
        core.loop = asyncio.get_running_loop()
        crawler = await _connected_page(GOOGLEBOT, 'test-nested-crawler')
        person = await _connected_page(CHROME, 'test-nested-person')
        crawler.on_disconnect(lambda: person.handle_disconnect('test-nested-person'))
        crawler.handle_disconnect('test-nested-crawler')
        assert not person.has_socket_connection, 'the handler did not drop the person\'s page'
        await asyncio.sleep(1.0)                         # room for a slow runner to start the deletions
        assert crawler.id not in Client.instances, "a crawler's page was kept"
        assert person.id in Client.instances and not person.is_deleted, \
            "a person's page dropped inside a crawler's disconnect got the crawler's time"
        person.delete()

    asyncio.run(_run())


def _sent_page(user_agent):
    """A page built and sent as the app sends it, through Client.build_response."""
    path = f'/_page_keep_{next(_paths)}'
    request = _request(path, user_agent)
    client = Client(ui.page(path), request=request)
    with client:
        ui.label('sent')
    client.build_response(request)
    return client


META = CRAWLERS[3]
# Crawlers taken never to run a page (web/crawler_visibility.py::never_connects_user_agent), one
# user agent for each name on its list.
NEVER_CONNECTS = (
    META,
    CRAWLERS[4],                                            # facebookexternalhit
    CRAWLERS[5],                                            # ElevenlabsCrawler
    CRAWLERS[8],                                            # ClaudeBot
    'meta-externalagent/1.1 (+https://developers.facebook.com/docs/sharing/webmasters/crawler)',
    'Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko; compatible; GPTBot/1.2; +https://openai.com/gptbot)',
    'CCBot/2.0 (https://commoncrawl.org/faq/)',
    'Mozilla/5.0 (Linux; Android 5.0) AppleWebKit/537.36 (KHTML, like Gecko) Mobile Safari/537.36 '
    '(compatible; Bytespider; spider-feedback@bytedance.com)',
)


def test_a_page_for_a_crawler_that_never_connects_goes_soon_after_it_is_sent(patched, monkeypatch):
    monkeypatch.setattr(fp, 'CRAWLER_PAGE_SECONDS', 0.3)
    monkeypatch.setattr(fp, '_crawler_pages_dropped_unconnected', 0)
    assert 'meta-webindexer' in META

    async def _run():
        core.loop = asyncio.get_running_loop()
        dropped = _sent_page(META)
        # Google runs the page and connects, sometimes late: its page keeps NiceGUI's own 60 s.
        google, person = _sent_page(GOOGLEBOT), _sent_page(CHROME)
        connected = _sent_page(META)       # one that did open its socket is left alone
        assert await _handshake(connected, 'test-never-connects')
        await asyncio.sleep(0.1)
        assert dropped.id in Client.instances and not dropped.is_deleted, 'a page was dropped before its time'
        await asyncio.sleep(0.5)
        assert dropped.id not in Client.instances and dropped.is_deleted, \
            "a page for a crawler that never connects waited NiceGUI's 60 s"
        for kept in (google, person, connected):
            assert kept.id in Client.instances and not kept.is_deleted, kept.request.headers.get('user-agent')
        assert fp._crawler_pages_dropped_unconnected == 1
        assert fp._page_keep_snapshot()['crawler_pages_dropped_unconnected'] == 1
        for kept in (google, person, connected):
            kept.delete()

    asyncio.run(_run())


def test_the_early_drop_leaves_a_page_whose_socket_dropped_to_its_own_deletion(patched, monkeypatch):
    """A listed crawler that connected and then dropped keeps the time handle_disconnect gave it,
    counted from the drop, not from the page being sent."""
    monkeypatch.setattr(fp, 'CRAWLER_PAGE_SECONDS', 0.3)
    monkeypatch.setattr(fp, '_crawler_pages_dropped_unconnected', 0)

    async def _run():
        core.loop = asyncio.get_running_loop()
        page = _sent_page(META)                    # its early drop is due at 0.3 s
        assert await _handshake(page, 'test-pending')
        await asyncio.sleep(0.2)
        page.handle_disconnect('test-pending')     # its own deletion is due at 0.5 s
        await asyncio.sleep(0.2)                   # 0.4 s: the early drop has run
        assert page.id in Client.instances and not page.is_deleted, \
            'the early drop cut short the time a dropped socket was given'
        assert fp._crawler_pages_dropped_unconnected == 0
        await asyncio.sleep(0.4)
        assert page.id not in Client.instances, 'the dropped page was never deleted'

    asyncio.run(_run())


def test_only_crawlers_that_run_no_scripts_are_named_as_never_connecting():
    from web.crawler_visibility import never_connects_user_agent
    for user_agent in NEVER_CONNECTS:
        assert never_connects_user_agent(user_agent), user_agent
        # Every one is a crawler too, so its page also goes soon after its socket drops.
        assert is_automated_user_agent(user_agent), user_agent
    # Google, Bing, Yandex (its documentation says it renders pages) and headless browsers run
    # scripts and may connect late; people's browsers, in-app ones included, are never named.
    assert 'YandexBot' in CRAWLERS[6]
    for user_agent in tuple(ua for ua in CRAWLERS if ua not in NEVER_CONNECTS) + PEOPLE:
        assert not never_connects_user_agent(user_agent), user_agent


def test_crawlers_are_told_from_people_by_their_user_agent():
    for user_agent in CRAWLERS:
        assert is_automated_user_agent(user_agent), user_agent
    for user_agent in PEOPLE:
        assert not is_automated_user_agent(user_agent), user_agent


def test_every_user_agent_the_analytics_filter_flags_is_a_crawler_here():
    """The two tests must not drift apart: the browser's (AUTOMATED_JS) is the older one."""
    found = re.search(r'return /(.+)/i\s*\n\s*\.test\(navigator\.userAgent', abf.AUTOMATED_JS)
    assert found, 'user-agent test not found in AUTOMATED_JS'
    in_the_browser = re.compile(found.group(1), re.IGNORECASE)
    # Each alternative of the browser's test, as a user agent of its own.
    samples = tuple(f"x {alternative.replace(chr(92) + 'b', '').replace(chr(92), '')} y"
                    for alternative in found.group(1).split('|'))
    assert len(samples) >= 10
    for user_agent in CRAWLERS + PEOPLE + samples:
        if user_agent and in_the_browser.search(user_agent):
            assert is_automated_user_agent(user_agent), user_agent
    for user_agent in samples:
        assert in_the_browser.search(user_agent), user_agent


def test_the_count_is_taken_at_most_once_a_second(patched, monkeypatch):
    """It is asked for every message sent to every page: it must not walk every page each time."""
    walks = []

    class _Counting(dict):
        def values(self):
            walks.append(1)
            return super().values()

    monkeypatch.setattr(Client, 'instances', _Counting(Client.instances))
    page = ui.page(f'/_page_keep_{next(_paths)}')
    for _ in range(500):
        assert page.resolve_reconnect_timeout() == 300.0
    assert len(walks) == 1, len(walks)


def test_the_count_is_registered_for_memstat(patched):
    from web.api import get_runtime_cache_stats
    snapshot = get_runtime_cache_stats()['page_keep']
    assert snapshot['seconds'] == 300.0 and snapshot['max'] == 200 and snapshot['waiting'] >= 0
    assert snapshot['crawler_seconds'] == 5.0
    assert snapshot['crawler_pages_not_kept'] >= 0 and snapshot['crawler_pages_dropped_unconnected'] >= 0


# --- the installed NiceGUI ------------------------------------------------------------------


def test_the_installed_nicegui_still_reads_these_times_where_the_patch_expects():
    """A NiceGUI upgrade that moves one of these must fail here, not in production."""
    client = (NICEGUI / 'client.py').read_text(encoding='utf-8')
    assert 'await asyncio.sleep(self.page.resolve_reconnect_timeout())' in client, \
        'the deletion no longer waits for the PAGE\'s time'
    outbox = (NICEGUI / 'outbox.py').read_text(encoding='utf-8')
    assert re.search(r'max_age = .*client\.page\.resolve_reconnect_timeout\(\)', outbox), \
        'the messages kept to resend are no longer aged by the PAGE\'s time: a page kept five ' \
        'minutes would resume without the messages it missed'
    server = (NICEGUI / 'nicegui.py').read_text(encoding='utf-8')
    assert 'sio.eio.ping_interval = max(app.config.reconnect_timeout * 0.8, 4)' in server
    assert 'sio.eio.ping_timeout = max(app.config.reconnect_timeout * 0.4, 2)' in server
    # Nothing else may read the page's time: a third reader would get five minutes unasked.
    readers = [path.relative_to(NICEGUI).as_posix() for path in sorted(NICEGUI.rglob('*.py'))
               if 'resolve_reconnect_timeout()' in path.read_text(encoding='utf-8')]
    assert readers == ['client.py', 'outbox.py'], readers
    # The page's time can drop to NiceGUI's own once the limit is passed, and _emit ages the
    # resend history by it. That is safe only because nothing is sent to a page with no socket
    # and the rewind on return comes before anything new is sent: a waiting page's history is
    # never aged. A NiceGUI that sent to it while it waits would reload it on return.
    assert 'if not client or not client.has_socket_connection:' in outbox
    assert 'return self.tab_id is not None' in client and 'self.tab_id = None' in client
    rewind, handlers = client.find('self.outbox.try_rewind('), client.find('for t in self.connect_handlers:')
    assert 0 <= rewind < handlers, 'the rewind on return no longer comes before anything new is sent'
    # Pruning leaves a page that is waiting for its browser alone, however long it waits;
    # the same dict is how the limit counts the pages that are waiting.
    assert 'not client._delete_tasks and' in client
    assert 'self._delete_tasks[document_id] = \\' in client and 'self._delete_tasks.pop(document_id)' in client


def test_the_installed_nicegui_starts_the_deletion_inside_handle_disconnect():
    """The crawler mark reaches the deletion only because NiceGUI starts the deletion task inside
    ``Client.handle_disconnect`` and a new task copies the caller's context variables."""
    client = (NICEGUI / 'client.py').read_text(encoding='utf-8')
    start = client.index('    def handle_disconnect(')
    body = client[start:client.index('\n    def ', start + 1)]
    assert 'await asyncio.sleep(self.page.resolve_reconnect_timeout())' in body
    assert "background_tasks.create(delete_content(), name=f'delete content {document_id}')" in body
    tasks = (NICEGUI / 'background_tasks.py').read_text(encoding='utf-8')
    assert 'task = core.loop.create_task(_ensure_coroutine(awaitable), name=name)' in tasks
    server = (NICEGUI / 'nicegui.py').read_text(encoding='utf-8')
    assert 'client.handle_disconnect(sid)' in server


def test_the_installed_nicegui_sends_every_page_through_build_response_and_prunes_at_60_s():
    """The early drop of a never-connected crawler page hangs on these, and on a socket for a
    page that is gone making the browser reload it (why Google's pages are left alone)."""
    page = (NICEGUI / 'page.py').read_text(encoding='utf-8')
    assert 'client.build_response(request' in page
    client = (NICEGUI / 'client.py').read_text(encoding='utf-8')
    assert 'def prune_instances(cls, *, client_age_threshold: float = 60.0)' in client
    server = (NICEGUI / 'nicegui.py').read_text(encoding='utf-8')
    handshake = server[server.index('async def _on_handshake'):]
    assert "client = Client.instances.get(data['client_id'])\n    if not client:\n        return False" in handshake
    script = (NICEGUI / 'static' / 'nicegui.js').read_text(encoding='utf-8')
    assert 'reloading because handshake failed' in script


def test_the_app_wide_timeout_is_still_passed_to_nicegui_unchanged():
    """ui.run keeps NICEGUI_RECONNECT_TIMEOUT (30): the ping follows it."""
    source = (ROOT / 'web' / 'main.py').read_text(encoding='utf-8')
    assert "reconnect_timeout = int(os.environ.get('NICEGUI_RECONNECT_TIMEOUT', '30'))" in source
    assert 'reconnect_timeout=reconnect_timeout,' in source
    assert "('Page keep', _patch_page_keep)," in (ROOT / 'web' / 'framework_patches.py').read_text(encoding='utf-8')
