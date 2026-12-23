# -*- coding: utf-8 -*-
"""shared/bodleian_images.py: GenizahSearch's one client of the Bodleian's image host (GS-255).

What the Bodleian is promised, each pinned here: the client names itself and sends no Referer,
asks at most once a second and two at a time, stops when it is refused, keeps each image so it
asks once, and counts its requests by day. And no reader's browser and no desktop asks the
Bodleian's image host itself: they ask the website.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
import requests

from shared import bodleian_images as bi

ROOT = Path(__file__).resolve().parent.parent
FULL = 'https://hebrew.bodleian.ox.ac.uk/fragments/full/MS_HEB_f_21_21a.jpg'
THUMB = 'https://hebrew.bodleian.ox.ac.uk/fragments/thumbs/MS_HEB_f_21_21a.jpg'
JPEG = b'\xff\xd8\xff\xe0' + b'\x00' * 300


# --- addresses -------------------------------------------------------------------------

@pytest.mark.parametrize('url, expected', [
    (FULL, ('full', 'MS_HEB_f_21_21a.jpg')),
    (THUMB, ('thumbs', 'MS_HEB_f_21_21a.jpg')),
    ('https://hebrew.bodleian.ox.ac.uk/fragments/full/MS_Georg_c_1(P)_2b.jpg?v=3',
     ('full', 'MS_Georg_c_1(P)_2b.jpg')),
    ('https://hebrew.bodleian.ox.ac.uk/fragments/full/../secret.jpg', None),
    ('https://hebrew.bodleian.ox.ac.uk/fragments/other/MS_HEB_f_21_21a.jpg', None),
    ('https://hebrew.bodleian.ox.ac.uk/fragments/full/MS_HEB_f_21_21a.png', None),
    ('https://hebrew.bodleian.ox.ac.uk/', None),
    ('http://hebrew.bodleian.ox.ac.uk/fragments/full/MS_HEB_f_21_21a.jpg', None),
    ('https://evil.example/fragments/full/MS_HEB_f_21_21a.jpg', None),
    ('https://user@hebrew.bodleian.ox.ac.uk/fragments/full/MS_HEB_f_21_21a.jpg', None),
    ('', None),
    (None, None),
])
def test_parse_image_url(url, expected):
    assert bi.parse_image_url(url) == expected


def test_proxy_path_and_via_website():
    assert bi.proxy_path(FULL) == '/api/bodleian_image/full/MS_HEB_f_21_21a.jpg'
    assert bi.proxy_path(FULL, thumbnail=True) == '/api/bodleian_image/thumbs/MS_HEB_f_21_21a.jpg'
    assert bi.proxy_path('https://iiif.nli.org.il/x.jpg') == ''
    assert bi.via_website(FULL) == 'https://genizahsearch.com/api/bodleian_image/full/MS_HEB_f_21_21a.jpg'
    other = 'https://iiif.nli.org.il/IIIFv21/FL1/full/400,/0/default.jpg'
    assert bi.via_website(other) == other


def test_the_user_agent_names_genizahsearch(monkeypatch):
    monkeypatch.delenv('BODLEIAN_CONTACT', raising=False)
    agent = bi.user_agent()
    assert re.fullmatch(r'GenizahSearch/[0-9A-Za-z.\-]+ \(\+https://genizahsearch\.com\)', agent), agent
    assert 'Mozilla' not in agent


@pytest.mark.parametrize('contact, shown', [
    ('images@example.org', True),
    ('https://genizahsearch.com/support', True),
    ('x\r\nX-Evil: 1', False),
    ('not a contact', False),
    ('https://example.org/\u05e7\u05e9\u05e8', False),     # Hebrew in a header stops every request
])
def test_the_user_agent_carries_a_valid_contact_only(monkeypatch, contact, shown):
    monkeypatch.setenv('BODLEIAN_CONTACT', contact)
    agent = bi.user_agent()
    assert (contact in agent) is shown
    assert '\n' not in agent and '\r' not in agent
    agent.encode('latin-1')                              # what http.client sends a header as


# --- the fetcher -----------------------------------------------------------------------

class Clock:
    def __init__(self):
        self.now = 1000.0
        self.slept = []
        self.scheduled = []                       # (seconds, fn): the fetcher's later work, not run

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.slept.append(seconds)
        self.now += seconds


def _resp(status=200, content=JPEG, content_type='image/jpeg', headers=None):
    h = {'Content-Type': content_type} if content_type else {}
    h.update(headers or {})
    return SimpleNamespace(status_code=status, content=content, headers=h)


def _fetcher(tmp_path, answers, clock=None, **kwargs):
    calls = []
    answers = list(answers)

    def getter(url, **kw):
        calls.append((url, kw))
        answer = answers.pop(0) if len(answers) > 1 else answers[0]
        if isinstance(answer, BaseException):
            raise answer
        return answer

    clock = clock or Clock()
    folder = str(tmp_path) if tmp_path is not None else None
    kwargs.setdefault('later', lambda seconds, fn: clock.scheduled.append((seconds, fn)))
    fetcher = bi.BodleianImageFetcher(folder, getter=getter, clock=clock, sleep=clock.sleep,
                                      today=lambda: '2026-12-16', **kwargs)
    return fetcher, calls, clock


def test_asks_once_names_itself_and_sends_no_referer(tmp_path):
    fetcher, calls, _ = _fetcher(tmp_path, [_resp()])
    first = fetcher.get('full', 'MS_HEB_f_21_21a.jpg')
    second = fetcher.get('full', 'MS_HEB_f_21_21a.jpg')
    assert (first.status, second.status) == ('ok', 'cached')
    assert first.content == second.content == JPEG
    assert len(calls) == 1
    url, kw = calls[0]
    assert url == FULL
    assert kw['headers']['User-Agent'] == bi.user_agent()
    assert not any(name.lower() == 'referer' for name in kw['headers'])
    assert kw['allow_redirects'] is False
    assert kw['timeout'] == bi.BODLEIAN_TIMEOUT
    assert (tmp_path / 'full' / 'MS_HEB_f_21_21a.jpg').read_bytes() == JPEG


def test_an_invalid_name_is_never_asked(tmp_path):
    fetcher, calls, _ = _fetcher(tmp_path, [_resp()])
    assert fetcher.get('full', '../x.jpg').status == 'invalid'
    assert fetcher.get('other', 'MS_HEB_f_21_21a.jpg').status == 'invalid'
    assert calls == []


def test_the_cache_path_never_escapes_cache_dir_even_past_is_valid(tmp_path):
    """``get`` already refuses a ``kind``/``name`` that could escape (``is_valid``), but
    ``_path``/``_read_cache``/``_write_cache`` are exercised directly here -- as CodeQL's
    path-injection query models them, with no caller's guard visible -- to pin the guard
    that keeps them inside ``cache_dir`` regardless (py/path-injection). A sentinel already
    sits where the traversal points, so ``_read_cache`` returning None proves refusal, not
    just that nothing happened to be there; the sentinel's bytes staying put after
    ``_write_cache`` proves the same for the write side."""
    fetcher, _calls, _ = _fetcher(tmp_path, [_resp()])
    (tmp_path / 'full').mkdir()                    # realpath resolves ".." through a real dir on every OS
    escaped = tmp_path.parent / 'escaped.jpg'
    escaped.write_bytes(b'sentinel')
    traversal = '../../escaped.jpg'

    assert fetcher._path('full', traversal) is None
    assert fetcher._read_cache('full', traversal) is None
    fetcher._write_cache('full', traversal, b'leaked')
    assert escaped.read_bytes() == b'sentinel'


def test_the_cache_dir_itself_is_refused_as_a_path(tmp_path):
    """An empty ``kind``/``name`` joins back to exactly ``cache_dir`` -- still refused:
    ``_write_cache`` would otherwise create its temp file in ``cache_dir``'s PARENT (the
    ``os.path.dirname`` of ``cache_dir`` itself) and ``os.replace`` it onto ``cache_dir``."""
    fetcher, _calls, _ = _fetcher(tmp_path, [_resp()])
    assert fetcher._path('', '') is None


def test_one_request_a_second(tmp_path):
    fetcher, calls, clock = _fetcher(tmp_path, [_resp()], min_interval=1.0, max_wait=3.0)
    fetcher.get('full', 'A_1a.jpg')
    fetcher.get('full', 'A_1b.jpg')
    fetcher.get('full', 'A_2a.jpg')
    assert len(calls) == 3
    assert clock.slept == [1.0, 1.0]


def test_a_request_past_the_wait_is_not_made(tmp_path):
    clock = Clock()
    fetcher, calls, _ = _fetcher(tmp_path, [_resp()], clock=clock, min_interval=1.0, max_wait=0.5)
    clock.sleep = lambda seconds: None      # the turn is taken; time does not move
    fetcher._sleep = clock.sleep
    assert fetcher.get('full', 'A_1a.jpg').status == 'ok'
    answer = fetcher.get('full', 'A_1b.jpg')
    assert answer.status == 'busy'
    assert len(calls) == 1
    assert fetcher.counts()['2026-12-16']['not_asked'] == 1


@pytest.mark.parametrize('resp', [
    _resp(200, b'<html>Making sure you&#39;re not a bot!</html>', 'text/html'),
    _resp(403, b'', 'text/html'),
    _resp(429, b'', 'text/plain'),
    _resp(503, b'', 'text/html'),
])
def test_a_refusal_stops_every_request_for_the_pause(tmp_path, resp):
    fetcher, calls, clock = _fetcher(tmp_path, [resp, _resp()], pause=900)
    assert fetcher.get('full', 'A_1a.jpg').status == 'refused'
    clock.now += 899
    paused = fetcher.get('full', 'A_1b.jpg')
    assert paused.status == 'paused' and paused.retry_after >= 1
    assert len(calls) == 1
    clock.now += 2
    assert fetcher.get('full', 'A_1b.jpg').status == 'ok'
    assert len(calls) == 2


def test_retry_after_longer_than_the_pause_is_kept(tmp_path):
    fetcher, calls, clock = _fetcher(tmp_path, [_resp(429, b'', 'text/plain', {'Retry-After': '7200'})],
                                     pause=900)
    assert fetcher.get('full', 'A_1a.jpg').retry_after == 7200
    clock.now += 7000
    assert fetcher.get('full', 'A_1b.jpg').status == 'paused'
    assert len(calls) == 1


def test_missing_is_not_a_refusal(tmp_path):
    fetcher, calls, _ = _fetcher(tmp_path, [_resp(404, b'', 'text/html'), _resp()])
    assert fetcher.get('full', 'A_1a.jpg').status == 'missing'
    assert fetcher.get('full', 'A_1b.jpg').status == 'ok'
    assert len(calls) == 2


def test_a_redirect_is_never_followed(tmp_path):
    moved = _resp(302, b'', 'text/html', headers={'Location': 'https://elsewhere.example/x.jpg'})
    fetcher, calls, _ = _fetcher(tmp_path, [moved])
    answer = fetcher.get('full', 'MS_HEB_f_21_21a.jpg')
    assert answer.status == 'error' and not answer.has_image
    assert [url for url, _ in calls] == [FULL]
    assert calls[0][1]['allow_redirects'] is False


def test_without_a_getter_the_request_goes_through_requests(tmp_path, monkeypatch):
    seen = []
    monkeypatch.setattr(bi.requests, 'get', lambda url, **kw: seen.append(url) or _resp())
    fetcher = bi.BodleianImageFetcher(str(tmp_path), sleep=lambda _s: None)
    assert fetcher.get('thumbs', 'MS_HEB_f_21_21a.jpg').status == 'ok'
    assert seen == [bi.image_url('thumbs', 'MS_HEB_f_21_21a.jpg')]


def test_a_timeout_pauses_a_minute(tmp_path):
    fetcher, calls, clock = _fetcher(tmp_path, [requests.exceptions.ReadTimeout('slow'), _resp()])
    assert fetcher.get('full', 'A_1a.jpg').status == 'error'
    clock.now += 30
    assert fetcher.get('full', 'A_1a.jpg').status == 'paused'
    clock.now += 31
    assert fetcher.get('full', 'A_1a.jpg').status == 'ok'
    assert len(calls) == 2


def test_an_image_without_a_content_type_is_kept_when_it_is_a_jpeg(tmp_path):
    fetcher, _calls, _ = _fetcher(tmp_path, [_resp(content_type='')])
    assert fetcher.get('full', 'A_1a.jpg').status == 'ok'


def test_the_copy_on_disk_drops_the_least_recently_read(tmp_path):
    fetcher, _calls, _ = _fetcher(tmp_path, [_resp(content=b'\xff\xd8\xff' + b'x' * 997)], max_bytes=2500)
    fetcher.get('full', 'A_1a.jpg')
    os.utime(tmp_path / 'full' / 'A_1a.jpg', (1, 1))
    fetcher.get('full', 'A_1b.jpg')
    os.utime(tmp_path / 'full' / 'A_1b.jpg', (2, 2))
    fetcher.get('full', 'A_2a.jpg')          # 3,000 bytes > 2,500: the oldest goes
    assert sorted(p.name for p in (tmp_path / 'full').iterdir()) == ['A_1b.jpg', 'A_2a.jpg']


def test_without_a_folder_nothing_is_kept_and_each_request_asks(tmp_path):
    fetcher, calls, _ = _fetcher(None, [_resp()])
    fetcher.get('full', 'A_1a.jpg')
    fetcher.get('full', 'A_1a.jpg')
    assert len(calls) == 2


def test_counts_by_day_are_written_and_summed_by_month(tmp_path):
    fetcher, _calls, _ = _fetcher(tmp_path, [_resp(), _resp(404, b'', 'text/html')])
    fetcher.get('full', 'A_1a.jpg')
    fetcher.get('full', 'A_1a.jpg')
    fetcher.get('full', 'A_9a.jpg')
    fetcher.flush_counts()
    written = json.loads((tmp_path / 'requests_by_day.json').read_text(encoding='utf-8'))
    assert written == {'2026-12-16': {'asked': 2, 'fetched': 1, 'from_disk': 1, 'missing': 1}}
    again = bi.BodleianImageFetcher(str(tmp_path))
    assert again.counts() == written
    month = bi.monthly_counts({**written, '2026-12-17': {'asked': 3}, '2027-01-01': {'asked': 1}})
    assert month == {'2026-12': {'asked': 5, 'fetched': 1, 'from_disk': 1, 'missing': 1},
                     '2027-01': {'asked': 1}}


def test_the_server_fetchers_counts_are_written_when_the_process_exits(tmp_path):
    """Counts are written a minute after a request: a server restarted within the minute must
    still leave them on disk. The image is on disk already, so nothing is asked of the Bodleian."""
    (tmp_path / 'full').mkdir()
    (tmp_path / 'full' / 'A_1a.jpg').write_bytes(JPEG)
    script = ("import requests\n"
              "def no_network(*a, **k):\n"
              "    raise AssertionError('a request was made')\n"
              "requests.get = no_network\n"
              "from shared import bodleian_images as bi\n"
              "assert bi.default_fetcher().get('full', 'A_1a.jpg').status == 'cached'\n")
    env = {**os.environ, 'BODLEIAN_IMAGE_CACHE_DIR': str(tmp_path), 'PYTHONPATH': str(ROOT),
           'BODLEIAN_IMAGE_CACHE_MAX_BYTES': '1000000'}
    run = subprocess.run([sys.executable, '-c', script], cwd=str(ROOT), env=env,
                         capture_output=True, text=True, timeout=120)
    assert run.returncode == 0, run.stderr
    written = json.loads((tmp_path / 'requests_by_day.json').read_text(encoding='utf-8'))
    assert list(written.values()) == [{'from_disk': 1}]


def test_the_counts_are_written_a_minute_on_without_another_request(tmp_path):
    """The last requests before a quiet hour reach the disk a minute later, with no request after
    them to write them (the report, run then, has them all); never on a request's own path."""
    fetcher, _calls, clock = _fetcher(tmp_path, [_resp(), _resp(429, b'', 'text/html')])
    fetcher.get('full', 'A_1a.jpg')
    fetcher.get('full', 'A_2a.jpg')
    assert not (tmp_path / 'requests_by_day.json').exists()
    assert [seconds for seconds, _fn in clock.scheduled] == [60.0]          # one write, a minute on
    clock.scheduled.pop()[1]()
    written = json.loads((tmp_path / 'requests_by_day.json').read_text(encoding='utf-8'))
    assert written == {'2026-12-16': {'asked': 2, 'fetched': 1, 'refused': 1}}
    fetcher.get('full', 'A_1a.jpg')                                         # a new count: a new write
    assert len(clock.scheduled) == 1


def test_writing_the_counts_never_holds_back_a_pause(tmp_path):
    """The counts' write (to disk, perhaps slow) holds nothing that a refusal's pause or a request's
    dispatch needs: a 429 that comes during the write pauses at once, and no request goes out."""
    import threading
    fetcher, _calls, clock = _fetcher(tmp_path, [_resp()])
    fetcher.get('full', 'A_1a.jpg')
    during = []
    real_write = fetcher._write_counts_locked

    def slow_write():
        refused = threading.Thread(target=fetcher._pause_for, args=(3600, 'HTTP 429 for another image'))
        refused.start()
        refused.join(2)
        done = not refused.is_alive()
        # never asked while the lock is held: it would hang
        during.append(done and getattr(fetcher._space_out(float('inf')), 'status', '') == 'paused')
        real_write()
    fetcher._write_counts_locked = slow_write
    clock.scheduled.pop()[1]()
    assert during == [True]


def test_the_later_work_runs_on_its_own_thread():
    import threading
    ran = threading.Event()
    bi._later_in_thread(0.01, ran.set)
    assert ran.wait(5)


def test_the_counts_are_kept_when_no_image_is(tmp_path):
    fetcher, calls, _ = _fetcher(tmp_path, [_resp()], max_bytes=0)
    assert fetcher.get('full', 'A_1a.jpg').status == 'ok'
    fetcher.flush_counts()
    assert not (tmp_path / 'full').exists()
    written = json.loads((tmp_path / 'requests_by_day.json').read_text(encoding='utf-8'))
    assert written == {'2026-12-16': {'asked': 1, 'fetched': 1}}


def test_a_reader_taking_the_lead_after_another_kept_the_image_does_not_ask_again(tmp_path):
    """Reader A misses the disk copy; before A takes the lead, reader B's request ends and keeps
    the image. A finds it on disk and does not ask the Bodleian a second time."""
    fetcher, calls, _ = _fetcher(tmp_path, [_resp()])
    (tmp_path / 'full').mkdir()
    (tmp_path / 'full' / 'A_1a.jpg').write_bytes(JPEG)
    real_read, reads = fetcher._read_cache, []

    def first_read_misses(kind, name):
        reads.append(name)
        return None if len(reads) == 1 else real_read(kind, name)
    fetcher._read_cache = first_read_misses
    answer = fetcher.get('full', 'A_1a.jpg')
    assert answer.status == 'cached' and answer.content == JPEG
    assert calls == [] and len(reads) == 2


def test_a_retry_after_given_as_a_date_is_obeyed(tmp_path):
    from datetime import datetime, timedelta, timezone
    from email.utils import format_datetime
    when = format_datetime(datetime.now(timezone.utc) + timedelta(hours=2), usegmt=True)
    fetcher, calls, _ = _fetcher(tmp_path, [_resp(429, b'', 'text/html', {'Retry-After': when})])
    answer = fetcher.get('full', 'A_1a.jpg')
    assert answer.status == 'refused'
    assert 7200 - 60 <= answer.retry_after <= 7200
    assert fetcher.get('full', 'A_2a.jpg').status == 'paused' and len(calls) == 1


@pytest.mark.parametrize('value, expected', [
    ('120', 900), ('3600', 3600), ('', 900), ('soon', 900), ('-5', 900),
    ('inf', 7 * 24 * 3600), ('1e400', 7 * 24 * 3600), ('nan', 900),
    ('Wed, 21 Oct 2015 07:28:00 GMT', 900),          # a date already past: the pause alone
    ('Thu, 17 Dec 9999999999 03:00:00 GMT', 900),    # a date too far off to read: the pause alone
])
def test_retry_after_values(tmp_path, value, expected):
    fetcher, _calls, _ = _fetcher(tmp_path, [_resp(503, b'', 'text/html', {'Retry-After': value})])
    assert fetcher.get('full', 'A_1a.jpg').retry_after == expected


def test_requests_keep_their_gap_however_late_one_went_out(tmp_path):
    """The gap is kept between requests as they go out, not only between the turns they were
    given: a turn given early (a request held up after it, say by a slow write) does not let the
    next request follow the last one at once."""
    clock = Clock()
    sent = []
    fetcher, calls, _ = _fetcher(tmp_path, [_resp()], clock=clock)
    real_getter = fetcher._getter

    def timed(url, **kw):
        sent.append(clock())
        return real_getter(url, **kw)
    fetcher._getter = timed
    fetcher.get('full', 'A_1a.jpg')
    fetcher._next_turn = 0.0                 # the next turn as if given before the first went out
    fetcher.get('full', 'A_2a.jpg')
    assert len(sent) == 2 and sent[1] - sent[0] >= fetcher.min_interval


def _two_readers(fetcher, kind='full', name='A_1a.jpg'):
    """The leader's request is held until the second reader is waiting for it; both answers."""
    import threading
    entered, release, waiting = threading.Event(), threading.Event(), threading.Event()
    real_getter = fetcher._getter

    def held(url, **kw):
        entered.set()
        release.wait(5)
        return real_getter(url, **kw)
    fetcher._getter = held

    class Spy(threading.Event):
        def wait(self, timeout=None):
            waiting.set()
            return super().wait(timeout)

    answers = {}
    leader = threading.Thread(target=lambda: answers.__setitem__('leader', fetcher.get(kind, name)))
    leader.start()
    assert entered.wait(5)
    fetcher._inflight[(kind, name)].done = Spy()
    follower = threading.Thread(target=lambda: answers.__setitem__('follower', fetcher.get(kind, name)))
    follower.start()
    assert waiting.wait(5)
    release.set()
    leader.join(5)
    follower.join(5)
    return answers['leader'], answers['follower']


def test_a_reader_waiting_on_anothers_request_gets_its_image_even_when_none_is_kept(tmp_path):
    fetcher, calls, _ = _fetcher(tmp_path, [_resp()], max_bytes=0)
    leader, follower = _two_readers(fetcher)
    assert leader.status == 'ok' and follower.status == 'cached' and follower.content == JPEG
    assert len(calls) == 1


@pytest.mark.parametrize('answer, status, retry_after', [
    (_resp(200, b'<html>', 'text/html'), 'refused', 900),
    (_resp(404, b'', 'text/html'), 'missing', 0),
])
def test_a_reader_waiting_on_anothers_request_gets_its_answer(tmp_path, answer, status, retry_after):
    fetcher, calls, _ = _fetcher(tmp_path, [answer])
    leader, follower = _two_readers(fetcher)
    assert leader.status == follower.status == status
    assert follower.retry_after == retry_after
    assert len(calls) == 1


@pytest.mark.parametrize('answer, outcome, pauses', [
    (_resp(), 'fetched', False),
    (_resp(404, b'', 'text/html'), 'missing', False),
    (_resp(302, b'', 'text/html', {'Location': FULL}), 'other', False),
    (_resp(200, b'', 'image/jpeg'), 'other', False),
    (_resp(200, b'<html>', 'text/html'), 'refused', True),
    (_resp(429, b'', 'text/html', {'Retry-After': '3600'}), 'refused', True),
    (requests.exceptions.ConnectTimeout('slow'), 'failed', True),
])
def test_each_request_is_counted_with_its_answer_after_its_pause(tmp_path, answer, outcome, pauses):
    """A request and its answer are counted together, so the counts on disk never hold one without
    the other; and a refusal's pause is in place before that count (which may write the counts),
    so no request goes out after a refusal while the counts are written."""
    fetcher, _calls, _ = _fetcher(tmp_path, [answer])
    seen = []
    real = fetcher._count

    def count(*whats):
        seen.append((whats, fetcher._paused_for() > 0))
        real(*whats)
    fetcher._count = count
    fetcher.get('full', 'A_1a.jpg')
    assert seen == [(('asked', outcome), pauses)]


def test_a_request_waiting_for_its_gap_is_not_sent_once_another_is_refused(tmp_path):
    """The pause is checked as each request goes out: one that waited for its gap while another
    request was refused (Retry-After 3600) is not sent."""
    fetcher, calls, clock = _fetcher(tmp_path, [_resp()])
    fetcher._last_sent = clock()                 # the request before went out just now

    def refused_meanwhile(seconds):
        fetcher._pause_for(3600, 'HTTP 429 for another image')
        clock.sleep(seconds)
    fetcher._sleep = refused_meanwhile
    answer = fetcher.get('full', 'A_1a.jpg')
    assert answer.status == 'paused' and answer.retry_after >= 3599
    assert calls == []
    assert fetcher.counts() == {'2026-12-16': {'not_asked': 1}}


def test_a_reader_waits_no_longer_than_max_wait_in_all(tmp_path):
    """Waiting for a place (2.2 s) and then for the turn (1.8 s) is 4 s, past max_wait (3 s): the
    request is not made, and the reader gets "busy"."""
    fetcher, calls, clock = _fetcher(tmp_path, [_resp()])

    class TakenPlaces:
        def acquire(self, timeout=None):
            if timeout is not None and timeout < 2.2:
                return False
            clock.now += 2.2
            return True

        def release(self):
            pass
    fetcher._slots = TakenPlaces()
    fetcher._next_turn = clock() + 2.2 + 1.8
    answer = fetcher.get('full', 'A_1a.jpg')
    assert answer.status == 'busy'
    assert calls == []
    assert fetcher.counts() == {'2026-12-16': {'not_asked': 1}}


def test_the_gap_counts_toward_max_wait(tmp_path):
    """A gap that would end after max_wait (the one before went out just now, and the gap is 5 s):
    the request is not made, and the reader gets "busy"."""
    fetcher, calls, clock = _fetcher(tmp_path, [_resp()], min_interval=5.0)
    fetcher._last_sent = clock()
    answer = fetcher.get('full', 'A_1a.jpg')
    assert answer.status == 'busy'
    assert calls == [] and clock.slept == []


def test_no_wait_at_all_still_asks_when_nothing_waits(tmp_path):
    """BODLEIAN_MAX_WAIT=0: a request that needs no wait goes, though the clock moved on between
    setting the deadline and taking the turn; one that would wait is not made."""
    fetcher, calls, clock = _fetcher(tmp_path, [_resp()], max_wait=0.0)

    class Places:
        def acquire(self, timeout=None):
            clock.now += 0.001                    # time passes, however little
            return True

        def release(self):
            pass
    fetcher._slots = Places()
    assert fetcher.get('full', 'A_1a.jpg').status == 'ok' and len(calls) == 1
    assert fetcher.get('full', 'A_2a.jpg').status == 'busy' and len(calls) == 1    # its turn is 1 s on


def test_a_pause_outlives_a_restart(tmp_path):
    """A deploy restarts the server: a pause the Bodleian asked for is still kept after it."""
    wall = [5_000_000.0]
    fetcher, _calls, _ = _fetcher(tmp_path, [_resp(429, b'', 'text/html', {'Retry-After': '7200'})],
                                  wall=lambda: wall[0])
    assert fetcher.get('full', 'A_1a.jpg').status == 'refused'
    wall[0] += 600                               # restarted ten minutes later
    again, calls, _ = _fetcher(tmp_path, [_resp()], wall=lambda: wall[0])
    answer = again.get('full', 'A_2a.jpg')
    assert answer.status == 'paused' and 6590 <= answer.retry_after <= 6601
    assert calls == []
    wall[0] += 7200                              # restarted once the pause is over: asked
    later, calls, _ = _fetcher(tmp_path, [_resp()], wall=lambda: wall[0])
    assert later.get('full', 'A_2a.jpg').status == 'ok' and len(calls) == 1


@pytest.mark.parametrize('text', ['not json', '{}', '{"until": "soon"}', '[1]', '{"until": 1e400}'])
def test_an_unreadable_pause_file_is_no_pause(tmp_path, text):
    (tmp_path / 'paused_until.json').write_text(text, encoding='utf-8')
    fetcher, calls, _ = _fetcher(tmp_path, [_resp()])
    assert fetcher.get('full', 'A_1a.jpg').status == 'ok' and len(calls) == 1


def test_a_request_the_hosts_breaker_stops_is_not_counted_as_asked(tmp_path, monkeypatch):
    from shared import upstream_fetch

    def breaker_open(url, **_kw):
        raise upstream_fetch.HostUnavailable('hebrew.bodleian.ox.ac.uk', 30)
    monkeypatch.setattr(upstream_fetch, 'guarded_get', breaker_open)
    fetcher, _calls, _ = _fetcher(tmp_path, [_resp()])
    answer = fetcher.get('full', 'A_1a.jpg')
    assert answer.status == 'paused' and answer.retry_after == 30
    assert fetcher.counts() == {'2026-12-16': {'not_asked': 1}}


def test_an_empty_answer_is_not_a_refusal(tmp_path):
    fetcher, calls, _ = _fetcher(tmp_path, [_resp(200, b'', 'image/jpeg'), _resp()])
    assert fetcher.get('full', 'A_1a.jpg').status == 'error'
    assert fetcher.get('full', 'A_1a.jpg').status == 'ok'          # asked again: no pause
    assert len(calls) == 2


def test_an_image_that_is_not_a_jpeg_is_not_kept_and_does_not_pause(tmp_path):
    fetcher, calls, _ = _fetcher(tmp_path, [_resp(200, b'<html>not an image</html>', 'image/jpeg'), _resp()])
    assert fetcher.get('full', 'A_1a.jpg').status == 'error'
    assert not (tmp_path / 'full' / 'A_1a.jpg').exists()
    assert fetcher.get('full', 'A_1a.jpg').status == 'ok'          # asked again: no pause
    assert len(calls) == 2


# --- no other way to the Bodleian's image host -----------------------------------------

HTTP_FULL = 'http://hebrew.bodleian.ox.ac.uk/fragments/full/MS_HEB_f_21_21a.jpg'


@pytest.mark.parametrize('url, expected', [
    (FULL, True),
    (HTTP_FULL, True),
    ('https://HEBREW.Bodleian.ox.ac.uk./fragments/full/MS_HEB_f_21_21a.jpg', True),
    ('//hebrew.bodleian.ox.ac.uk/fragments/full/MS_HEB_f_21_21a.jpg', True),
    ('https://hebrew.bodleian.ox.ac.uk:8443/anything', True),
    ('https://digital.bodleian.ox.ac.uk/objects/x', False),
    ('https://evil.example/?u=https://hebrew.bodleian.ox.ac.uk/', False),
    ('', False),
    (None, False),
])
def test_is_bodleian_host(url, expected):
    assert bi.is_bodleian_host(url) is expected


def _record_gets(monkeypatch, answer=None):
    calls = []

    def get(url, **_kwargs):
        calls.append(url)
        return answer
    monkeypatch.setattr(requests, 'get', get)
    return calls


@pytest.mark.parametrize('url', [FULL, HTTP_FULL])
def test_the_checked_get_never_asks_the_bodleian_host_whatever_it_is_allowed(monkeypatch, url):
    from shared.puzzle_image_service import RedirectNotFollowed, get_with_checked_redirects
    calls = _record_gets(monkeypatch)
    with pytest.raises(RedirectNotFollowed):
        get_with_checked_redirects(url, allowed=lambda _u: True)
    assert calls == []


def test_a_library_redirect_to_the_bodleian_is_not_followed(monkeypatch):
    from shared.puzzle_image_service import RedirectNotFollowed, get_with_checked_redirects
    library = 'https://luna.manchester.ac.uk/iiif/x/full/800,/0/default.jpg'
    calls = _record_gets(monkeypatch, SimpleNamespace(status_code=302, headers={'Location': FULL},
                                                      close=lambda: None))
    with pytest.raises(RedirectNotFollowed):
        get_with_checked_redirects(library)
    assert calls == [library]


def test_the_desktop_get_never_asks_the_bodleian_host(monkeypatch):
    from shared.nli_fetch import RedirectNotAllowed, nli_image_get
    library = 'https://images.lib.cam.ac.uk/iiif/x.jp2/full/600,/0/default.jpg'
    calls = _record_gets(monkeypatch, SimpleNamespace(status_code=302, is_redirect=True,
                                                      next=SimpleNamespace(url=FULL), close=lambda: None))
    with pytest.raises(RedirectNotAllowed):
        nli_image_get(HTTP_FULL)
    assert calls == []
    with pytest.raises(RedirectNotAllowed):
        nli_image_get(library)                       # its redirect to the Bodleian is not followed
    assert calls == [library]


@pytest.mark.parametrize('web', [True, False])
def test_the_puzzle_does_not_ask_the_bodleian_for_an_address_it_cannot_route(monkeypatch, tmp_path, web):
    from shared import puzzle_image_service as pis
    calls = _record_gets(monkeypatch)
    token = pis._web_rules.set(web)
    try:
        assert pis.PuzzleImageService(cache_dir=tmp_path)._fetch_direct_url(HTTP_FULL, 800) is None
    finally:
        pis._web_rules.reset(token)
    assert calls == []


@pytest.mark.parametrize('web', [True, False])
def test_the_puzzle_does_not_follow_a_library_redirect_to_the_bodleian(monkeypatch, tmp_path, web):
    from shared import puzzle_image_service as pis
    library = 'https://luna.manchester.ac.uk/iiif/x/full/800,/0/default.jpg'
    calls = []

    def get(url, allow_redirects=True, **_kwargs):
        calls.append(url)
        if allow_redirects:              # as requests does: the redirect followed, to the Bodleian
            calls.append(FULL)
        return SimpleNamespace(status_code=302, headers={'Location': FULL}, content=b'', close=lambda: None)
    monkeypatch.setattr(requests, 'get', get)
    token = pis._web_rules.set(web)
    try:
        assert pis.PuzzleImageService(cache_dir=tmp_path)._fetch_direct_url(library, 800) is None
    finally:
        pis._web_rules.reset(token)
    assert calls == [library]


def _py_constant(relpath: str, name: str) -> str:
    """The value of a module-level string constant, read without importing the module."""
    import ast
    tree = ast.parse((ROOT / relpath).read_text(encoding='utf-8'))
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(getattr(t, 'id', None) == name for t in node.targets):
            return ast.literal_eval(node.value)
    raise AssertionError(f'{name} not found in {relpath}')


def _js_method(src: str, name: str) -> str:
    """``function(...) {...}`` of the object method ``name:`` in ``src`` (braces matched,
    strings and comments skipped)."""
    start = src.index(f'{name}: ')
    head = src.index('function', start)
    if src[start + len(name) + 2:head].strip() == 'async':
        head = start + len(name) + 2
    i, depth = src.index('{', head), 0
    while True:
        ch = src[i]
        if ch in '\'"`':
            j = i + 1
            while src[j] != ch:
                j += 2 if src[j] == '\\' else 1
            i = j
        elif src.startswith('//', i):
            i = src.index('\n', i)
        elif ch == '{':
            depth += 1
        elif ch == '}':
            depth -= 1
            if depth == 0:
                return src[head:i + 1]
        i += 1


def _node_json(tmp_path, script: str):
    from tests.test_manuscript_viewer_js import _node
    path = tmp_path / 'check.js'
    path.write_text(script, encoding='utf-8')
    run = subprocess.run([_node(), str(path)], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0, run.stdout + run.stderr
    return json.loads(run.stdout.strip().splitlines()[-1])


def test_the_puzzle_never_falls_back_to_the_bodleians_own_address(tmp_path):
    """The Puzzle's external image failed (the website answered 503): the image as it is comes
    through /api/bodleian_image, never from the Bodleian; an address it cannot route, not at all."""
    canvas = _py_constant('web/pages/puzzle.py', 'PUZZLE_CANVAS_JS')
    methods = ',\n'.join(f'{name}: {_js_method(canvas, name)}'
                         for name in ('_directImageUrl', '_loadImageWithFallbacks'))
    script = (
        'const canvas = {\n' + methods + '\n};\n'
        "globalThis.fetch = async () => ({ ok: false, status: 503 });\n"
        "console.warn = () => {};\n"
        "const urls = [" + ', '.join(json.dumps(u) for u in (
            FULL, THUMB, HTTP_FULL, '//hebrew.bodleian.ox.ac.uk/fragments/full/MS_HEB_f_21_21a.jpg',
            'https://hebrew.bodleian.ox.ac.uk/fragments/full/../x.jpg',
            'https://luna.manchester.ac.uk/iiif/x')) + "];\n"
        "(async () => {\n"
        "  const out = [];\n"
        "  for (const u of urls) {\n"
        "    const meta = { external_provider: 'oxford', sys_id: '990053464220205171', image_url: u, size: 800 };\n"
        "    out.push((await canvas._loadImageWithFallbacks('', meta, 'k')).url);\n"
        "  }\n"
        "  console.log(JSON.stringify(out));\n"
        "})();\n")
    assert _node_json(tmp_path, script) == [
        '/api/bodleian_image/full/MS_HEB_f_21_21a.jpg',
        '/api/bodleian_image/thumbs/MS_HEB_f_21_21a.jpg',
        '',                                                 # http: not one of its images
        '/api/bodleian_image/full/MS_HEB_f_21_21a.jpg',     # //: https on the website's page
        '',                                                 # another path
        'https://luna.manchester.ac.uk/iiif/x/full/800,/0/default.jpg',
    ]


def test_the_shelf_pickers_zoom_sharpens_an_oxford_thumbnail_to_its_full_image(tmp_path):
    zoom = _py_constant('web/components/shelfmark_tree_picker.py', '_ZOOM_JS')
    script = (
        "globalThis.window = {};\n"
        "const made = [];\n"
        "globalThis.Image = class { set src(v) { this._s = v; made.push(this); } get src() { return this._s; } };\n"
        + zoom + "\n"
        "const out = [];\n"
        "for (const src of ['/api/bodleian_image/thumbs/MS_HEB_f_21_21a.jpg',\n"
        "                   '/api/nli_image_by_sysid/1?page=1&width=300', '/api/bodleian_image/full/X.jpg']) {\n"
        "  made.length = 0;\n"
        "  const img = { dataset: {}, getAttribute: () => src, set src(v) { this._s = v; }, get src() { return this._s; } };\n"
        "  window.__stpZoom.sharpen({ __z: { z: 2 }, querySelector: () => img });\n"
        "  if (made.length) made[0].onload();\n"
        "  out.push([made.length ? made[0].src : '', img.src || '']);\n"
        "}\n"
        "console.log(JSON.stringify(out));\n")
    assert _node_json(tmp_path, script) == [
        ['/api/bodleian_image/full/MS_HEB_f_21_21a.jpg', '/api/bodleian_image/full/MS_HEB_f_21_21a.jpg'],
        ['/api/nli_image_by_sysid/1?page=1&width=1200', '/api/nli_image_by_sysid/1?page=1&width=1200'],
        ['', ''],
    ]


_LOOK_HARNESS = r"""
globalThis.window = { devicePixelRatio: 1, addEventListener() {} };
globalThis.getComputedStyle = () => ({ paddingLeft: '0', paddingRight: '0', paddingTop: '0', paddingBottom: '0' });
const comes = COMES, made = [];
const settle = (el, v) => setTimeout(() => {
  if (el._s !== v) return;
  el._pending = false;
  if (comes.some((c) => String(v).startsWith(c))) { el.naturalWidth = 600; el.naturalHeight = 800; el.onload && el.onload(); }
  else { el.onerror && el.onerror(); }
}, 1);
globalThis.Image = class { set src(v) { this._s = v; made.push(v); settle(this, v); } get src() { return this._s; } };
const spinner = new Set();
const stage = { clientWidth: 800, clientHeight: 600,
                classList: { toggle(c, on) { if (on) spinner.add(c); else spinner.delete(c); } } };
const img = { dataset: {}, style: {}, _pending: false, get complete() { return !this._pending; }, naturalWidth: 0, naturalHeight: 0, onload: null, onerror: null,
              _s: null, getAttribute(k) { return k === 'src' ? this._s : null; },
              removeAttribute(k) { if (k === 'src') { this._s = null; this._pending = false; } },
              set src(v) { this._s = v; this._pending = true; settle(this, v); }, get src() { return this._s; }, addEventListener() {} };
const box = { parentElement: stage, querySelector: () => img, isConnected: true, dataset: {} };
globalThis.document = { getElementById: (id) => (id === 'c1' ? box : null) };
"""


def test_the_shelf_pickers_quick_look_never_shows_another_pages_picture(tmp_path):
    """Paging from the recto, whose full image came, to the verso, whose full image does not: the
    recto is not left under the verso's number. The image ahead is asked for only once the one
    asked for has come."""
    look = _py_constant('web/components/shelfmark_tree_picker.py', '_LOOK_JS')
    recto, verso = '/api/bodleian_image/full/A_1a.jpg?w=__W__', '/api/bodleian_image/full/A_1b.jpg?w=__W__'
    script = (_LOOK_HARNESS.replace('COMES', json.dumps(['/thumb/a', '/api/bodleian_image/full/A_1a.jpg']))
              + look + "\n"
              "const tick = () => new Promise((r) => setTimeout(r, 20));\n"
              "(async () => {\n"
              f"  window.__stpLook.show(1, '/thumb/a', {json.dumps(recto)}, [{json.dumps(verso)}], {{ fresh: true }});\n"
              "  await tick(); await tick();\n"
              "  const first = { src: img.src, made: made.slice() };\n"
              f"  window.__stpLook.show(1, '', {json.dumps(verso)}, [], {{}});\n"
              "  await tick(); await tick();\n"
              "  console.log(JSON.stringify({ first, after: img.src, spinner: spinner.size }));\n"
              "})();\n")
    out = _node_json(tmp_path, script)
    assert out['first']['src'].startswith('/api/bodleian_image/full/A_1a.jpg?w=')
    # the page, and only then the image ahead
    made = [u.split('?')[0] for u in out['first']['made']]
    assert made == ['/api/bodleian_image/full/A_1a.jpg', '/api/bodleian_image/full/A_1b.jpg']
    assert out['after'] is None and out['spinner'] == 0


def test_the_shelf_pickers_quick_look_asks_for_the_page_when_the_first_picture_fails(tmp_path):
    """The look opens on a small picture before its list of images is known; the list comes while
    that picture is still coming, and the picture does not come: the page is still asked for and
    shown, and the spinner stops."""
    look = _py_constant('web/components/shelfmark_tree_picker.py', '_LOOK_JS')
    page = '/api/bodleian_image/full/A_1a.jpg?w=__W__'
    script = (_LOOK_HARNESS.replace('COMES', json.dumps(['/api/bodleian_image/full/A_1a.jpg']))
              + look + "\n"
              "const tick = () => new Promise((r) => setTimeout(r, 20));\n"
              "(async () => {\n"
              "  window.__stpLook.show(1, '/thumb/a', '', [], { fresh: true });\n"
              f"  window.__stpLook.show(1, '/thumb/a', {json.dumps(page)}, [], {{}});\n"
              "  await tick(); await tick(); await tick();\n"
              "  console.log(JSON.stringify({ src: img.src, spinner: spinner.size }));\n"
              "})();\n")
    out = _node_json(tmp_path, script)
    assert (out['src'] or '').startswith('/api/bodleian_image/full/A_1a.jpg?w='), out
    assert out['spinner'] == 0


def test_the_shelf_pickers_quick_look_shows_an_oxford_leafs_full_image(monkeypatch):
    from web.components import shelfmark_tree_picker as stp
    monkeypatch.setattr(stp, '_opening', lambda sys_id: (2, 0))
    monkeypatch.setattr(stp, '_code_of', lambda sys_id: 'Oxford')
    pages, start, low, _next = stp._look_pages('990053464220205171', 'MS heb. f.21/21')
    assert pages == ['/api/bodleian_image/full/MS_HEB_f_21_21a.jpg',
                     '/api/bodleian_image/full/MS_HEB_f_21_21b.jpg']
    assert start == 0 and low == '/api/bodleian_image/thumbs/MS_HEB_f_21_21a.jpg'


def test_the_report_script_reads_the_servers_env_first(monkeypatch, tmp_path):
    import dotenv
    from scripts import bodleian_requests
    monkeypatch.delenv('BODLEIAN_IMAGE_CACHE_DIR', raising=False)
    monkeypatch.setattr(dotenv, 'load_dotenv',
                        lambda *a, **k: monkeypatch.setenv('BODLEIAN_IMAGE_CACHE_DIR', str(tmp_path)))
    assert bodleian_requests.server_folder() == str(tmp_path)


def test_flushing_the_server_fetcher_builds_none(monkeypatch, tmp_path):
    monkeypatch.setattr(bi, '_default', None)
    bi.flush_default_counts()
    assert bi._default is None and not any(tmp_path.iterdir())


def test_the_report_script_prints_the_months(tmp_path, capsys):
    from scripts import bodleian_requests
    (tmp_path / 'requests_by_day.json').write_text(
        json.dumps({'2026-12-16': {'asked': 2, 'fetched': 2}}), encoding='utf-8')
    assert bodleian_requests.main(['--dir', str(tmp_path)]) == 0
    out = capsys.readouterr().out.splitlines()
    assert out[0].split('\t') == ['period', *bi.COUNT_NAMES]
    assert out[1].split('\t')[:3] == ['2026-12', '2', '2']


# --- the website's routes --------------------------------------------------------------

@pytest.fixture
def client(monkeypatch, tmp_path):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from web import api

    app = FastAPI()
    api.init_api_routes(app_override=app)
    with TestClient(app, follow_redirects=False) as test_client:
        yield test_client


def _install(monkeypatch, tmp_path, answers):
    fetcher, calls, clock = _fetcher(tmp_path, answers)
    monkeypatch.setattr(bi, '_default', fetcher)
    return calls


def test_the_route_serves_the_image_and_lets_it_be_kept(client, monkeypatch, tmp_path):
    calls = _install(monkeypatch, tmp_path, [_resp()])
    resp = client.get('/api/bodleian_image/full/MS_HEB_f_21_21a.jpg')
    assert resp.status_code == 200 and resp.content == JPEG
    assert resp.headers['content-type'].startswith('image/jpeg')
    assert 'max-age' in resp.headers['cache-control']
    assert [url for url, _kw in calls] == [FULL]


def test_the_route_answers_a_refusal_with_503_never_a_redirect(client, monkeypatch, tmp_path):
    _install(monkeypatch, tmp_path, [_resp(200, b'<html>', 'text/html')])
    resp = client.get('/api/bodleian_image/thumbs/MS_HEB_f_21_21a.jpg')
    assert resp.status_code == 503
    assert 'location' not in resp.headers
    assert resp.headers['cache-control'] == 'no-store'
    assert int(resp.headers['retry-after']) >= 1


def test_the_route_refuses_other_paths_without_asking(client, monkeypatch, tmp_path):
    calls = _install(monkeypatch, tmp_path, [_resp()])
    assert client.get('/api/bodleian_image/other/MS_HEB_f_21_21a.jpg').status_code == 404
    assert client.get('/api/bodleian_image/full/x.png').status_code == 404
    assert calls == []


def test_proxy_image_takes_a_bodleian_image_through_the_one_client(client, monkeypatch, tmp_path):
    calls = _install(monkeypatch, tmp_path, [_resp()])
    resp = client.get('/api/proxy_image', params={'url': FULL})
    assert resp.status_code == 200 and resp.content == JPEG
    assert calls[0][1]['headers']['User-Agent'] == bi.user_agent()
    other = client.get('/api/proxy_image', params={'url': 'https://hebrew.bodleian.ox.ac.uk/fragments/'})
    assert other.status_code == 403
    assert len(calls) == 1


def test_the_route_is_session_free_and_charged_to_the_visitor():
    from web import framework_patches, image_proxy_limits
    path = '/api/bodleian_image/full/MS_HEB_f_21_21a.jpg'
    assert framework_patches._is_public_image_route(path)
    assert image_proxy_limits.is_image_proxy_path(path)


# --- nobody else asks the Bodleian -----------------------------------------------------

def test_the_website_gives_readers_its_own_address():
    from web.services import get_oxford_image_src
    assert get_oxford_image_src('MS heb. f.21/21', 0) == '/api/bodleian_image/full/MS_HEB_f_21_21a.jpg'
    assert get_oxford_image_src('MS heb. f.21/21', 1, thumbnail=True) == \
        '/api/bodleian_image/thumbs/MS_HEB_f_21_21b.jpg'
    assert get_oxford_image_src('T-S 12.123', 0) == ''


def test_the_viewer_script_retries_through_the_website():
    script = (ROOT / 'web' / 'static' / 'manuscript_viewer.js').read_text(encoding='utf-8')
    assert 'function bodleianProxyPath' in script
    assert 'const oxfordUrl = exactOxfordSrc ||' in script


def test_no_code_fakes_a_browser_or_a_referer_toward_the_bodleian():
    """The Bodleian could not tell GenizahSearch from the scrapers its check keeps out: the
    server sent a browser's User-Agent and the Bodleian's own address as Referer."""
    offenders = []
    for folder in ('web', 'shared', 'desktop'):
        for path in (ROOT / folder).rglob('*.py'):
            text = path.read_text(encoding='utf-8', errors='replace')
            if re.search(r"Referer['\"]\s*:\s*['\"]https://hebrew\.bodleian", text):
                offenders.append(str(path.relative_to(ROOT)))
    assert offenders == []


def test_the_desktop_image_loader_asks_the_website(monkeypatch):
    pytest.importorskip('PyQt6.QtGui')
    from desktop import image_loader

    seen = []

    def fake_guarded_get(url, **kwargs):
        seen.append(url)
        return SimpleNamespace(status_code=404, headers={}, content=b'', close=lambda: None)

    monkeypatch.setattr(image_loader, 'guarded_get', fake_guarded_get)
    loader = image_loader.ImageLoaderThread.__new__(image_loader.ImageLoaderThread)
    loader._cancelled = False
    loader._download_bytes(FULL, {})
    assert seen == ['https://genizahsearch.com/api/bodleian_image/full/MS_HEB_f_21_21a.jpg']
