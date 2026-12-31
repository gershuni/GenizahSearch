# -*- coding: utf-8 -*-
"""desktop/data_update.py: the research-data update, without a network.

A fake HTTP source truncates, fails mid-stream, returns the wrong hash or succeeds;
the run's summary for mixed outcomes; Cancel; the manifest check tells a failure or a
rate limit from "no updates"; the sidecar map matches the services' own constants.
The download threads run synchronously here (``start`` calls ``run``): the QThread
lifetimes are pinned by tests/test_update_check_thread_lifetime_qt.py.
"""
import hashlib
import importlib
import logging
import os
import sqlite3
import sys

import pytest
import requests

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

from PyQt6.QtCore import QObject, pyqtSignal  # noqa: E402
from PyQt6.QtWidgets import QApplication, QWidget  # noqa: E402

APP = QApplication.instance() or QApplication(sys.argv)

import genizah_core  # noqa: E402
from desktop import data_update as du  # noqa: E402
from shared import data_catalog, data_signing, data_state  # noqa: E402
from tests.data_release_fakes import FakeRelease, manifest_bytes, new_key, sha, sqlite_entry  # noqa: E402

URL = "https://github.com/gershuni/GenizahSearch/releases/download/data-latest/"


@pytest.fixture(autouse=True)
def _app_logger_reaches_caplog(monkeypatch):
    """Records of the 'genizah' loggers reach caplog, whatever ran before.

    The desktop modules log under 'genizah.desktop.*', so their lines reach genizah.log.
    Importing genizah_core anywhere earlier in the run configures the app's 'genizah' logger
    with propagate=False (genizah_core.configure_logger), and caplog listens on the root
    logger: the log assertions here would then depend on which test files share the process.
    """
    monkeypatch.setattr(logging.getLogger("genizah"), "propagate", True)


@pytest.fixture(autouse=True)
def _english(monkeypatch):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'en')


@pytest.fixture(autouse=True)
def _slot_errors_fail(monkeypatch):
    """An exception inside a slot fails the test instead of aborting the process."""
    errors = []
    monkeypatch.setattr(sys, 'excepthook', lambda *a: errors.append(a))
    yield
    assert not errors, errors


def make_db(path, version='2.0.0', table='meta'):
    conn = sqlite3.connect(str(path))
    conn.execute(f"CREATE TABLE {table} (key TEXT PRIMARY KEY, value TEXT)")
    conn.execute(f"INSERT INTO {table} VALUES ('version', ?)", (version,))
    conn.execute("CREATE TABLE rows (id INTEGER PRIMARY KEY, body TEXT)")
    conn.executemany("INSERT INTO rows (body) VALUES (?)", [("x" * 200,) for _ in range(200)])
    conn.commit()
    conn.close()
    return path.read_bytes()


class FakeResp:
    def __init__(self, data=b'', status=200, headers=None, fail_at=None, json_data=None, chunk=1000):
        self.data = data
        self.status_code = status
        self.headers = headers if headers is not None else {'content-length': str(len(data))}
        self.fail_at = fail_at
        self._json = json_data
        self.chunk = chunk
        self.closed = False

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code} error")

    def iter_content(self, chunk_size=None):
        for n, i in enumerate(range(0, len(self.data), self.chunk)):
            if self.fail_at is not None and n == self.fail_at:
                raise requests.ConnectionError("connection reset")
            yield self.data[i:i + self.chunk]

    def json(self):
        if isinstance(self._json, Exception):
            raise self._json
        return self._json

    def close(self):
        self.closed = True


def getter(responses):
    """A requests.get stand-in: url -> FakeResp (or an exception to raise)."""
    def get(url, **kw):
        r = responses[url]
        if isinstance(r, Exception):
            raise r
        return r
    return get


def item(name='pgp.db', **kw):
    d = {'name': name, 'subdir': 'pgp_data', 'url': URL + name, 'current': '1.0.0', 'available': '2.0.0',
         'size_mb': 1}
    d.update(kw)
    return du.UpdateItem.from_dict(d)


# ── One file ────────────────────────────────────────────────────────


def test_a_good_download_is_verified_and_replaces_the_installed_file(tmp_path):
    data = make_db(tmp_path / 'src.db')
    target = tmp_path / 'pgp.db'
    target.write_bytes(b'old')
    it = item(sha256=hashlib.sha256(data).hexdigest(), bytes=len(data))
    tmp = str(target) + '.tmp'
    seen = []
    du.fetch_verified(it, tmp, get=getter({it.url: FakeResp(data)}), progress=lambda d, t: seen.append((d, t)))
    assert os.path.exists(tmp) and target.read_bytes() == b'old'   # nothing replaced before install
    assert seen[-1] == (len(data), len(data))
    assert it.file_version == '2.0.0'
    du.install_verified(tmp, str(target))
    assert target.read_bytes() == data and not os.path.exists(tmp)


def test_the_three_field_manifest_still_works(tmp_path):
    data = make_db(tmp_path / 'src.db')
    it = item()                                 # no sha256, no bytes
    tmp = str(tmp_path / 'pgp.db.tmp')
    du.fetch_verified(it, tmp, get=getter({it.url: FakeResp(data, headers={})}))  # no Content-Length either
    assert os.path.getsize(tmp) == len(data)


@pytest.mark.parametrize('case, words', [
    ('truncated', 'incomplete'),
    ('midstream', 'stopped'),
    ('hash', 'checksum'),
    ('bytes', 'does not match the update list'),
    ('not_db', 'not a database'),
    ('damaged', 'damaged'),
    ('http', 'Network error'),
    ('host', 'not a GenizahSearch release'),
])
def test_a_bad_download_fails_with_its_reason_and_leaves_nothing_behind(tmp_path, case, words):
    data = make_db(tmp_path / 'src.db')
    kw, resp = {}, FakeResp(data)
    if case == 'truncated':
        resp = FakeResp(data[:-1000], headers={'content-length': str(len(data))})
    elif case == 'midstream':
        resp = FakeResp(data, fail_at=3)
    elif case == 'hash':
        kw['sha256'] = '0' * 64
    elif case == 'bytes':
        kw['bytes'] = len(data) + 1
        resp = FakeResp(data, headers={})
    elif case == 'not_db':
        resp = FakeResp(b'<html>rate limited</html>' * 100)
    elif case == 'damaged':
        bad = bytearray(data)
        bad[100:4000] = b'\xff' * 3900      # the header stays, the schema page is garbage
        resp = FakeResp(bytes(bad))
    elif case == 'http':
        resp = FakeResp(b'', status=404)
    elif case == 'host':
        kw['url'] = 'https://example.com/gershuni/GenizahSearch/pgp.db'
    it = item(**kw)
    target = tmp_path / 'pgp.db'
    target.write_bytes(b'old')
    tmp = str(target) + '.tmp'
    with pytest.raises(du.UpdateError) as exc:
        du.fetch_verified(it, tmp, get=getter({it.url: resp}))
    assert words in str(exc.value)
    assert not os.path.exists(tmp)
    assert target.read_bytes() == b'old'


def test_cancel_during_the_download_removes_the_partial_file(tmp_path):
    data = make_db(tmp_path / 'src.db')
    it = item()
    tmp = str(tmp_path / 'pgp.db.tmp')
    calls = []

    def cancelled():
        calls.append(1)
        return len(calls) > 2

    with pytest.raises(du.DownloadCancelled):
        du.fetch_verified(it, tmp, get=getter({it.url: FakeResp(data)}), cancelled=cancelled)
    assert not os.path.exists(tmp)


def test_a_locked_installed_file_is_left_as_it_was(tmp_path, monkeypatch):
    target = tmp_path / 'pgp.db'
    target.write_bytes(b'old')
    tmp = tmp_path / 'pgp.db.tmp'
    tmp.write_bytes(b'new')

    def locked(src, dst):
        raise PermissionError(13, 'in use')

    monkeypatch.setattr(du.os, 'replace', locked)
    with pytest.raises(du.UpdateError) as exc:
        du.install_verified(str(tmp), str(target))
    assert 'in use' in str(exc.value)
    assert target.read_bytes() == b'old' and not tmp.exists()


def test_not_enough_disk_space_fails_before_downloading(tmp_path, monkeypatch):
    data = make_db(tmp_path / 'src.db')
    monkeypatch.setattr(du.shutil, 'disk_usage', lambda p: type('U', (), {'free': 10})())
    it = item()
    with pytest.raises(du.UpdateError) as exc:
        du.fetch_verified(it, str(tmp_path / 'x.tmp'), get=getter({it.url: FakeResp(data)}))
    assert 'disk space' in str(exc.value)


def test_not_enough_disk_space_names_the_folder_that_lacks_room(tmp_path, monkeypatch):
    """So the Data Manager can offer to move the data there (data location, board 9)."""
    data = make_db(tmp_path / 'src.db')
    monkeypatch.setattr(du.shutil, 'disk_usage', lambda p: type('U', (), {'free': 10})())
    it = item()
    with pytest.raises(du.UpdateError) as exc:
        du.fetch_verified(it, str(tmp_path / 'pgp_data' / 'x.tmp'), get=getter({it.url: FakeResp(data)}))
    assert exc.value.room_folder == str(tmp_path / 'pgp_data') and exc.value.retryable


def test_other_failures_name_no_folder(tmp_path):
    it = item()
    with pytest.raises(du.UpdateError) as exc:
        du.fetch_verified(it, str(tmp_path / 'x.tmp'),
                          get=getter({it.url: requests.ConnectionError("refused")}))
    assert exc.value.room_folder is None


# ── Versions ────────────────────────────────────────────────────────


@pytest.mark.parametrize('remote, local, newer', [
    ('2.0.0', '1.9.9', True),
    ('1.10.0', '1.9.0', True),
    ('1.0.0', '1.0.0', False),
    ('1.0.0', None, True),
    ('', None, False),
    ('not-a-version', '1.0.0', False),
    ('11.6.1-hotfix', '11.6.1', True),
    ('11.6.1', '11.6.1-hotfix', False),
    ('11.7.0b1', '11.6.1', True),
])
def test_is_newer(remote, local, newer):
    assert du.is_newer(remote, local) is newer


def test_parse_version_reads_hotfix_names_and_rejects_tags_that_are_no_version():
    assert du.parse_version('v11.6.1') == du.parse_version('11.6.1')
    assert du.parse_version('11.6.1-hotfix2') > du.parse_version('11.6.1-hotfix')
    assert du.parse_version('data-latest') is None
    assert du.parse_version('') is None


# ── The list check ──────────────────────────────────────────────────


KEY_ID, KEY, KEYS = new_key()


def _release(artifacts, sequence=1, envelope=None):
    """A fake data-latest release holding one signed list of ``artifacts``."""
    rel = FakeRelease()
    body = manifest_bytes(sequence, artifacts)
    rel.put(data_signing.envelope_name(sequence),
            envelope if envelope is not None else data_signing.make_envelope(body, [(KEY_ID, KEY)]))
    return rel


def _check(rel, tmp_path, versions, **kw):
    kw.setdefault('keys', KEYS)
    kw.setdefault('revoked', ())
    kw.setdefault('shipped_floor', 0)
    kw.setdefault('absent', lambda name: False)        # every file is there unless a test says not
    kw.setdefault('identical', lambda name, offer: False)   # no file here is the list's, unless a test says so
    return du.check_manifest(get=rel.get, versions=versions, state_file=str(tmp_path / 'state.json'), **kw)


def test_the_list_offers_only_newer_known_databases_with_their_parts(tmp_path):
    pgp, nli, fgp = b'p' * 50, b'n' * 40, b'f' * 30
    artifacts = {
        'pgp.db': sqlite_entry(pgp, 'pgp.db', '2.0.0'),
        'nli_crossref.db': sqlite_entry(nli, 'nli_crossref.db', '1.0.0'),
        'fjms_enrichment.db': dict(sqlite_entry(b'j' * 9, 'fjms_enrichment.db', '3.0.0'),
                                   parts=[{'url': 'https://evil.example/fjms.db', 'bytes': 9, 'sha256': 'a' * 64}]),
        'unknown.db': sqlite_entry(b'u', 'unknown.db', '9.0.0'),
        'fgp_transcriptions.db': sqlite_entry(fgp, 'fgp_transcriptions.db', '1.1.0'),
        'shelfmark_tree.db': sqlite_entry(b's' * 7, 'shelfmark_tree.db', '0.5.0'),
    }
    local = {'pgp.db': '1.0.0', 'nli_crossref.db': '1.0.0', 'fjms_enrichment.db': '1.0.0',
             'fgp_transcriptions.db': None, 'shelfmark_tree.db': '1.0.0'}
    result = _check(_release(artifacts, sequence=4), tmp_path, local.get,
                    absent=lambda name: name == 'fgp_transcriptions.db')
    assert result.status == 'updates' and result.sequence == 4
    by_name = {u['name']: u for u in result.updates}
    # never an older shelf tree; never a database with no file here (the first-run box and the
    # Data Manager offer those, not every start)
    assert set(by_name) == {'pgp.db'}
    assert by_name['pgp.db']['sha256'] == sha(pgp) and by_name['pgp.db']['bytes'] == len(pgp)
    assert by_name['pgp.db']['subdir'] == 'pgp_data' and by_name['pgp.db']['sequence'] == 4
    it = du.UpdateItem.from_dict(by_name['pgp.db'])
    assert it.parts[0]['bytes'] == len(pgp) and it.compression == 'none' and it.sequence == 4


def test_the_startup_check_offers_no_absent_database_but_a_present_unreadable_one(tmp_path):
    """The installer carries no research data, so the startup check would offer every database at
    every start. An absent file is not offered; a file that is there but does not open, or is of a
    schema this build does not read (its version reads as None), is still offered."""
    artifacts = {name: sqlite_entry(name.encode() * 9, name, '2.0.0')
                 for name in ('pgp.db', 'fgp_transcriptions.db', 'catalog_text.db', 'nli_crossref.db')}
    on_disk = {'pgp.db': '1.0.0', 'fgp_transcriptions.db': None, 'catalog_text.db': None}
    result = _check(_release(artifacts, sequence=2), tmp_path, on_disk.get,
                    absent=lambda name: name not in on_disk)
    by_name = {u['name']: u for u in result.updates}
    assert set(by_name) == {'pgp.db', 'fgp_transcriptions.db', 'catalog_text.db'}    # nli: no file
    assert by_name['pgp.db']['current'] == '1.0.0'
    assert by_name['fgp_transcriptions.db']['current'] == 'installed (version unknown)'
    assert by_name['catalog_text.db']['current'] == 'installed (version unknown)'


def _sqlite_file(path, rows=3):
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path))
    conn.execute('CREATE TABLE t (x)')
    conn.executemany('INSERT INTO t VALUES (?)', [(i,) for i in range(rows)])
    conn.commit()
    conn.close()
    return path.read_bytes()


def test_a_copy_that_is_the_lists_file_is_not_offered_again(tmp_path, monkeypatch):
    """A copy an earlier installer left has no version of its own. When it is byte for byte the
    list's file, the startup check does not offer it (an upgrade does not download what it already
    has); a copy of the same size with other bytes still is. The match is kept, so
    the copy reads as the list's version from then on (the next start, the Data Manager, the offline
    pack) without being hashed again, until the file changes."""
    bundle, data = tmp_path / 'bundle', tmp_path / 'data'
    data.mkdir()
    same = _sqlite_file(bundle / 'libraries_translations.db')
    other = bundle / 'shelfmark_tree_data' / 'shelfmark_tree.db'
    other.parent.mkdir(parents=True)
    other.write_bytes(b'o' * 64)
    monkeypatch.setattr(data_catalog, 'bundle_dir', lambda root='internal': str(bundle))
    monkeypatch.setattr(data_catalog, 'user_data_dir', lambda: str(data))
    entry = sqlite_entry(same, 'libraries_translations.db', '2026.12.6')
    artifacts = {'libraries_translations.db': entry,
                 'shelfmark_tree.db': sqlite_entry(b's' * 64, 'shelfmark_tree.db', '2026.12.6')}
    state_file = str(data / 'state.json')

    def check(arts, versions):
        return du.check_manifest(get=_release(arts, sequence=3).get, versions=versions, state_file=state_file,
                                 keys=KEYS, revoked=(), shipped_floor=0, absent=lambda name: False)

    result = check(artifacts, lambda name: None)
    assert [u['name'] for u in result.updates] == ['shelfmark_tree.db']     # same size, other bytes
    state, _ = data_state.load_state(state_file)
    assert set(state['matched']) == {'libraries_translations.db'}
    spec = data_catalog.spec('libraries_translations.db')
    disk = data_catalog.inspect_artifact(spec, state=state)
    assert disk.source == data_catalog.BUNDLED and disk.version == '2026.12.6'

    # the next start reads the version from the state: nothing offered, nothing hashed
    monkeypatch.setattr(du, '_file_sha256', lambda path: pytest.fail('hashed again'))

    def versions(name):
        st, _ = data_state.load_state(state_file)
        return data_catalog.inspect_artifact(data_catalog.spec(name), state=st).version

    assert check({'libraries_translations.db': entry}, versions).status == 'none'

    # a changed file is another copy: no version of its own until it is matched again
    os.utime(bundle / 'libraries_translations.db', ns=(1_000_000_000, 1_000_000_000))
    assert data_catalog.inspect_artifact(spec, state=state).version is None


def test_the_startup_check_asks_the_disk_by_default(tmp_path, monkeypatch):
    """Without ``absent`` the check asks ``data_catalog.missing`` (no file opened)."""
    asked = []
    monkeypatch.setattr(data_catalog, 'missing', lambda name, data_dir=None: asked.append(name) or True)
    rel = _release({'pgp.db': sqlite_entry(b'p' * 9, 'pgp.db', '2.0.0')})
    result = du.check_manifest(get=rel.get, versions=lambda n: None, state_file=str(tmp_path / 's.json'),
                               keys=KEYS, revoked=(), shipped_floor=0)
    assert result.status == 'none' and asked == ['pgp.db']


@pytest.mark.parametrize('lang, words', [('en', 'pgp.db: installed (version unknown) → 2.0.0'),
                                         # its own isolate, so the arrow and the number stay after it
                                         ('he', 'pgp.db: \u2068מותקן (גרסה לא ידועה)\u2069 → 2.0.0')])
def test_the_offer_names_a_copy_whose_version_is_unknown(monkeypatch, lang, words):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', lang)
    asked = []
    upd = {'name': 'pgp.db', 'current': 'installed (version unknown)', 'available': '2.0.0', 'size_mb': 1,
           'url': 'x', 'subdir': 'pgp_data'}
    du.offer_data_update(None, [upd], ask=lambda t: asked.append(t) and False)
    assert words in asked[0]
    asked.clear()
    du.offer_data_update(None, [dict(upd, current='not installed')], ask=lambda t: asked.append(t) and False)
    assert ('not installed' if lang == 'en' else 'לא מותקן') in asked[0]


def test_up_to_date_is_none(tmp_path, caplog):
    rel = _release({'pgp.db': sqlite_entry(b'p', 'pgp.db', '1.0.0')})
    result = _check(rel, tmp_path, lambda n: '1.0.0')
    assert result.status == 'none' and result.updates == []
    with caplog.at_level(logging.INFO, logger=du.logger.name):
        du.log_manifest_check(result)
    assert 'up to date' in caplog.text


@pytest.mark.parametrize('responses, status, words', [
    ({du.RELEASE_URL: FakeResp(status=403, headers={'X-RateLimit-Remaining': '0'})}, 'rate_limited', 'rate limit'),
    ({du.RELEASE_URL: FakeResp(status=429, headers={})}, 'rate_limited', 'rate limit'),
    ({du.RELEASE_URL: FakeResp(status=500, headers={})}, 'failed', 'HTTP 500'),
    ({du.RELEASE_URL: requests.ConnectionError('offline')}, 'failed', 'offline'),
    ({du.RELEASE_URL: FakeResp(json_data={'assets': []})}, 'unavailable', 'no signed update list'),
    ({du.RELEASE_URL: FakeResp(json_data=ValueError('bad json'))}, 'failed', 'unreadable'),
])
def test_a_failed_or_rate_limited_check_is_not_read_as_no_updates(tmp_path, caplog, responses, status, words):
    result = du.check_manifest(get=getter(responses), versions=lambda n: '1.0.0', keys=KEYS, revoked=(),
                               state_file=str(tmp_path / 'state.json'))
    assert result.status == status and result.updates == []
    assert words in result.detail
    with caplog.at_level(logging.INFO, logger=du.logger.name):
        du.log_manifest_check(result)
    assert 'up to date' not in caplog.text
    assert ('FAILED' if status == 'failed' else 'NOT checked') in caplog.text


def test_a_list_that_does_not_verify_is_reported_as_such_and_offers_nothing(tmp_path, caplog):
    _, other, _ = new_key('someone-else')
    forged = data_signing.make_envelope(manifest_bytes(1, {'pgp.db': sqlite_entry(b'p', 'pgp.db', '9.0.0')}),
                                        [('someone-else', other)])
    result = _check(_release({}, envelope=forged), tmp_path, lambda n: '1.0.0')
    assert result.status == 'unverified' and result.updates == []
    with caplog.at_level(logging.INFO, logger=du.logger.name):
        du.log_manifest_check(result)
    assert 'could not be verified' in caplog.text and 'up to date' not in caplog.text


def test_a_build_with_no_key_logs_the_startup_check_as_not_checked(caplog):
    """Every start of such a build makes this check; it is not a failure of the list."""
    result = du.check_manifest(get=lambda *a, **k: pytest.fail("asked GitHub"), versions=lambda n: None,
                               keys={}, revoked=(), state_file='unused.json')
    assert result.status == 'unverified' and result.detail == data_signing.NO_KEY_PINNED
    with caplog.at_level(logging.INFO, logger=du.logger.name):
        du.log_manifest_check(result)
    assert 'NOT checked' in caplog.text and 'no key' in caplog.text and 'FAILED' not in caplog.text


def test_this_build_refuses_a_list_its_pinned_keys_did_not_sign(tmp_path, caplog):
    """With this build's own keys: a list signed by another key is refused and logged as a
    failed check, never as "no key pinned"."""
    result = du.check_manifest(get=_release({}).get, versions=lambda n: None,
                               state_file=str(tmp_path / 'state.json'), shipped_floor=0)
    assert result.status == 'unverified' and data_signing.NO_KEY_PINNED not in result.detail
    with caplog.at_level(logging.INFO, logger=du.logger.name):
        du.log_manifest_check(result)
    assert 'FAILED' in caplog.text


def test_a_list_older_than_one_accepted_is_refused(tmp_path):
    rel = _release({'pgp.db': sqlite_entry(b'p', 'pgp.db', '2.0.0')}, sequence=7)
    assert _check(rel, tmp_path, lambda n: '1.0.0').status == 'updates'
    old = _release({'pgp.db': sqlite_entry(b'p', 'pgp.db', '1.5.0')}, sequence=5)
    result = _check(old, tmp_path, lambda n: '1.0.0')
    assert result.status == 'unverified' and 'older than one already accepted' in result.detail


# ── The sidecar map ─────────────────────────────────────────────────


@pytest.mark.parametrize('name', sorted(du.SIDECARS))
def test_every_mapped_database_matches_its_service(name):
    spec = du.SIDECARS[name]
    mod = importlib.import_module(spec.module)
    assert mod._SIDECAR_FILENAME == name
    assert mod._SIDECAR_DIR == spec.subdir
    assert callable(getattr(mod, spec.getter)) and callable(getattr(mod, spec.reset))
    service_class = type(getattr(mod, spec.getter)())
    assert callable(getattr(service_class, 'get_version')) and callable(getattr(service_class, 'is_available'))


def test_releasing_closes_every_service_the_metadata_manager_and_the_window_cache(monkeypatch):
    calls = []
    for name, spec in du.SIDECARS.items():
        monkeypatch.setattr(importlib.import_module(spec.module), spec.reset,
                            lambda name=name: calls.append(name))
    extra = [s for s in data_catalog.SPECS if s.reset and s.name not in du.SIDECARS]
    for spec in extra:
        module, _, func = spec.reset.partition(':')
        monkeypatch.setattr(importlib.import_module(module), func, lambda name=spec.name: calls.append(name))
    import shared.metadata_manager as mm
    monkeypatch.setattr(mm, 'reset_sidecar_services', lambda: calls.append('metadata_manager'))
    from desktop import title_helpers
    monkeypatch.setattr(title_helpers, 'reset_title_service', lambda: calls.append('titles'))
    du.release_sidecar_handles(lambda: calls.append('window'))
    assert calls == list(du.SIDECARS) + [s.name for s in extra] + ['metadata_manager', 'titles', 'window']


def test_releasing_closes_the_title_lookups_databases(tmp_path, monkeypatch):
    """The title lookups keep pgp.db, fjms_enrichment.db and libraries_translations.db open for
    the session. A data run must close them: on Windows an open file cannot be replaced."""
    from desktop import title_helpers
    from shared.translation_service import TranslationService
    pgp, fjms = tmp_path / 'pgp.db', tmp_path / 'fjms.db'
    make_db(pgp)
    make_db(fjms)
    monkeypatch.setattr(TranslationService, '_find_titles_db', lambda self: None)
    svc = TranslationService(pgp_db_path=str(pgp), fjms_db_path=str(fjms))
    held = [svc._pgp_conn, svc._fjms_conn]
    assert all(conn is not None for conn in held)
    monkeypatch.setattr(title_helpers, '_title_svc_singleton', svc)
    du.release_sidecar_handles()
    assert title_helpers._title_svc_singleton is None
    for conn in held:
        with pytest.raises(sqlite3.ProgrammingError):
            conn.execute('SELECT 1')


class _Window(QWidget):
    """The main window's part of the shelf tree: the slot its opener reports to."""

    def __init__(self):
        super().__init__()
        self.opened = []

    def _on_shelf_tree_opened(self, ok=False):
        self.opened.append(ok)


def _until_opened(win):
    assert win._shelf_tree_opener.wait(10000)
    for _ in range(50):
        QApplication.processEvents()
        if win.opened:
            break


def test_a_finished_run_opens_the_shelf_tree_again(tmp_path):
    """A run closes the shelf tree with the other databases, and the desktop only peeks at it
    afterwards (shelfmark_tree_picker.shelf_tree_service): without a new opener, Pick from the
    shelf and previous / next in shelf order are gone until a restart."""
    from desktop.widgets.shelfmark_tree_picker import ShelfTreeOpener
    from shared.shelfmark_tree_service import reset_shelfmark_tree_service
    win = _Window()
    run = du.DataUpdateRun(win, [], str(tmp_path / 'data'), on_reset=lambda: None,
                           release=lambda on_reset: None, inspect=disk(), dialog=False)
    try:
        run._end()
        assert isinstance(win._shelf_tree_opener, ShelfTreeOpener)
        _until_opened(win)
        assert len(win.opened) == 1
    finally:
        reset_shelfmark_tree_service()


def test_reopening_the_shelf_tree_leaves_a_parent_without_the_slot_alone():
    du.reopen_shelf_tree(None)
    bare = QWidget()
    du.reopen_shelf_tree(bare)
    assert not hasattr(bare, '_shelf_tree_opener')


def test_the_metadata_managers_own_services_are_closed_and_dropped(monkeypatch):
    import shared.metadata_manager as mm
    closed = []

    class Svc:
        def __init__(self, n):
            self.n = n

        def close(self):
            closed.append(self.n)

    monkeypatch.setattr(mm, '_nli_crossref_svc', Svc('nli'))
    monkeypatch.setattr(mm, '_fjms_svc', Svc('fjms'))
    mm.reset_sidecar_services()
    assert closed == ['nli', 'fjms']
    assert mm._nli_crossref_svc is None and mm._fjms_svc is None


# ── The run ─────────────────────────────────────────────────────────


class SyncDownload(du.SidecarDownloadThread):
    """The real download thread, run on the caller's thread when started."""
    get = None

    def __init__(self, it, tmp):
        super().__init__(it, tmp, get=SyncDownload.get)

    def start(self):
        self.run()


class _Editions:
    def __init__(self, busy=False):
        self.calls = []
        self._busy = busy

    def suspend(self, why):
        self.calls.append(('suspend', why))

    def resume(self, why):
        self.calls.append(('resume', why))

    def busy(self):
        return self._busy


def disk(before=None):
    """An inspector: a database in the data folder reports its own version (downloaded);
    otherwise what ``before`` says was installed (absent when it says nothing)."""
    before = before or {}

    def inspect(name, data_dir):
        path = os.path.join(data_dir, 'pgp_data', name)
        version = du.file_version(path) if os.path.isfile(path) else None
        if version:
            return du.InstalledFile(present=True, version=version, source=du.DOWNLOADED, path=path, opens=True)
        return before.get(name, du.InstalledFile())
    return inspect


def bundled(version):
    return du.InstalledFile(present=True, version=version, source=du.BUNDLED, path='/bundled', opens=True)


def _run(tmp_path, updates, *, editions=None, factory=SyncDownload, inspect=None, dialog=False):
    releases = []
    run = du.DataUpdateRun(None, updates, str(tmp_path / 'data'), editions=editions,
                           on_reset=lambda: None, thread_factory=factory,
                           release=lambda on_reset: releases.append(on_reset),
                           inspect=inspect or disk(), dialog=dialog)
    ended = []
    run.finished.connect(lambda items: ended.append(items))
    return run, releases, ended


def _upd(name, **kw):
    d = {'name': name, 'subdir': 'pgp_data', 'url': URL + name, 'current': '1.0.0', 'available': '2.0.0',
         'size_mb': 1}
    d.update(kw)
    return d


def test_a_run_s_item_keeps_the_folder_that_lacked_room(tmp_path, monkeypatch):
    data = make_db(tmp_path / 'src.db')
    SyncDownload.get = getter({URL + 'a.db': FakeResp(data), URL + 'b.db': FakeResp(data)})
    real = du.shutil.disk_usage

    def usage(path):
        if os.path.basename(os.path.normpath(path)) == 'other_data':
            return type('U', (), {'free': 10})()
        return real(path)

    monkeypatch.setattr(du.shutil, 'disk_usage', usage)
    run, _releases, ended = _run(tmp_path, [_upd('a.db', subdir='other_data'), _upd('b.db')])
    run.start()
    a, b = run.items
    assert a.state == du.FAILED and a.room_folder == str(tmp_path / 'data' / 'other_data')
    assert b.state == du.REPLACED and b.room_folder == ''


def test_a_run_with_mixed_outcomes_installs_only_the_verified_files_and_says_which_failed(tmp_path):
    data = make_db(tmp_path / 'src.db')
    folder = tmp_path / 'data' / 'pgp_data'
    folder.mkdir(parents=True)
    for n in ('a.db', 'b.db', 'c.db', 'd.db'):
        (folder / n).write_bytes(b'old')
    SyncDownload.get = getter({
        URL + 'a.db': FakeResp(data),
        URL + 'b.db': FakeResp(data[:-1000], headers={'content-length': str(len(data))}),
        URL + 'c.db': FakeResp(data),
        URL + 'd.db': FakeResp(data, fail_at=2),
    })
    editions = _Editions()
    run, releases, ended = _run(tmp_path, [_upd('a.db'), _upd('b.db'), _upd('c.db', sha256='1' * 64), _upd('d.db')],
                                editions=editions,
                                inspect=disk({'b.db': bundled('1.0.0'), 'c.db': bundled('1.0.0')}))
    run.start()
    assert run.ended and len(ended) == 1
    states = {i.name: (i.state, i.reason) for i in run.items}
    assert states['a.db'] == (du.REPLACED, '')
    assert states['b.db'][0] == du.FAILED and 'incomplete' in states['b.db'][1]
    assert states['c.db'][0] == du.FAILED and 'checksum' in states['c.db'][1]
    assert states['d.db'][0] == du.FAILED and 'stopped' in states['d.db'][1]
    assert (folder / 'a.db').read_bytes() == data
    for n in ('b.db', 'c.db', 'd.db'):
        assert (folder / n).read_bytes() == b'old'
    assert not list(folder.glob('*.tmp'))
    # suspended and resumed exactly once; released at the start, before the one install, at the end
    assert editions.calls == [('suspend', 'sidecars'), ('resume', 'sidecars')]
    assert len(releases) == 3
    headline, lines = du.summarize(run.items)
    assert headline == "Some of the research data could not be updated."
    assert lines[0] == "a.db 2.0.0: Updated"
    assert lines[1].startswith("b.db 2.0.0: Failed — The download is incomplete")
    assert lines[1].endswith("Not updated; version 1.0.0 stays in use.")
    assert lines[3].endswith("Not installed.")           # d.db: nothing the app reads
    # the file on disk is a state of its own: replaced for a, unchanged for b and c
    disk_after = {i.name: i.on_disk for i in run.items}
    assert disk_after['a.db'].version == '2.0.0' and disk_after['a.db'].source == du.DOWNLOADED
    assert disk_after['b.db'] == bundled('1.0.0') and not disk_after['d.db'].present


def test_the_transcriptions_go_in_with_their_credit_beside_them(tmp_path, monkeypatch):
    """CC BY: the credit goes with the copy. ATTRIBUTION.txt beside the installed
    Transcriptions.txt holds the full citation, the licence with its link, and says the file is
    MiDRASH's own, unchanged."""
    from shared.config import Config
    from shared.export_utils import MIDRASH_INLINE_CITATION, MIDRASH_LICENCE_URL
    monkeypatch.setattr(Config, 'FILE_V8', str(tmp_path / 'not-beside-the-program.txt'))
    text = '==> 990001_IE1_P000001_FL1 <==\nשלום\n'.encode('utf-8') * 50
    SyncDownload.get = getter({URL + 'Transcriptions.txt': FakeResp(text)})
    upd = _upd('Transcriptions.txt', subdir='corpus', kind='file', current='', available='0.8',
               bytes=len(text), sha256=hashlib.sha256(text).hexdigest())
    run, _r, _e = _run(tmp_path, [upd], inspect=lambda n, d: du.InstalledFile())
    run.start()
    assert run.items[0].state == du.REPLACED
    folder = tmp_path / 'data' / 'corpus'
    assert (folder / 'Transcriptions.txt').read_bytes() == text
    credit = (folder / data_catalog.CORPUS_ATTRIBUTION_NAME).read_text(encoding='utf-8')
    assert MIDRASH_INLINE_CITATION in credit and MIDRASH_LICENCE_URL in credit and 'unchanged' in credit


def test_a_run_where_everything_fails_never_says_complete(tmp_path):
    SyncDownload.get = getter({URL + 'a.db': requests.ConnectionError('offline')})
    run, _releases, _ended = _run(tmp_path, [_upd('a.db')])
    run.start()
    headline, _ = du.summarize(run.items)
    assert headline == "The research data could not be updated."
    assert "updated" not in headline.split("could not")[0]


def test_a_successful_run_says_so_and_notes_a_file_the_app_does_not_read(tmp_path):
    data = make_db(tmp_path / 'src.db', version='2.0.0')
    SyncDownload.get = getter({URL + 'a.db': FakeResp(data), URL + 'b.db': FakeResp(data)})
    reads = {'a.db': '2.0.0', 'b.db': '3.1.0'}      # b: a newer bundled copy wins
    run, _r, _e = _run(tmp_path, [_upd('a.db'), _upd('b.db')],
                       inspect=lambda n, d: bundled(reads[n]))
    run.start()
    assert [i.state for i in run.items] == [du.REPLACED, du.REPLACED]
    assert run.items[0].note == ''
    assert 'still reads version 3.1.0' in run.items[1].note
    assert du.summarize(run.items)[0] == "Research data has been updated. New data will be used immediately."


class GatedDownload(QObject):
    """Starts, then waits for the test to finish it."""
    progress_signal = pyqtSignal(object, object)
    stage_signal = pyqtSignal(str)
    finished_signal = pyqtSignal(str, str, str)
    finished = pyqtSignal()          # QThread's, which _keep_until_finished listens to
    made = []

    def __init__(self, it, tmp):
        super().__init__()
        self.item, self.tmp_path = it, tmp
        self.sidecar_name = it.name
        self.cancelled = False
        GatedDownload.made.append(self)

    def start(self):
        pass

    def isRunning(self):
        return False

    def cancel(self):
        self.cancelled = True


@pytest.fixture
def gated():
    GatedDownload.made.clear()
    yield GatedDownload
    GatedDownload.made.clear()


def test_cancel_stops_the_running_download_and_skips_the_rest(tmp_path, gated):
    editions = _Editions()
    run, releases, ended = _run(tmp_path, [_upd('a.db'), _upd('b.db')], editions=editions, factory=gated)
    run.start()
    assert len(gated.made) == 1
    run.cancel()
    assert gated.made[0].cancelled and not run.ended     # waits for the thread to stop
    gated.made[0].finished_signal.emit(du.CANCELLED, '', 'a.db')
    assert run.ended and len(ended) == 1 and len(gated.made) == 1
    assert [i.state for i in run.items] == [du.CANCELLED, du.CANCELLED]
    assert editions.calls == [('suspend', 'sidecars'), ('resume', 'sidecars')]
    assert len(releases) == 2
    assert du.summarize(run.items)[0] == "The update was cancelled. Nothing was changed."


def test_a_file_verified_after_cancel_is_not_installed(tmp_path, gated):
    run, _releases, _ended = _run(tmp_path, [_upd('a.db')], factory=gated)
    run.start()
    tmp = tmp_path / 'a.db.tmp'
    tmp.write_bytes(b'verified')
    run.cancel()
    gated.made[0].finished_signal.emit('verified', str(tmp), 'a.db')
    assert run.items[0].state == du.CANCELLED
    assert not tmp.exists() and not (tmp_path / 'data' / 'pgp_data' / 'a.db').exists()


def test_cancel_after_one_file_keeps_it_and_says_so(tmp_path, gated):
    run, _releases, _ended = _run(tmp_path, [_upd('a.db'), _upd('b.db')], factory=gated)
    run.start()
    folder = tmp_path / 'data' / 'pgp_data'
    folder.mkdir(parents=True)
    tmp = folder / 'a.db.tmp'
    tmp.write_bytes(b'new')
    gated.made[0].finished_signal.emit('verified', str(tmp), 'a.db')
    assert (folder / 'a.db').read_bytes() == b'new'
    run.cancel()
    gated.made[1].finished_signal.emit(du.CANCELLED, '', 'b.db')
    assert [i.state for i in run.items] == [du.REPLACED, du.CANCELLED]
    assert du.summarize(run.items)[0] == "The update was cancelled. The files already updated are in use."


def test_cancel_while_waiting_for_the_editions_index_ends_at_once(tmp_path, gated, monkeypatch):
    retries = []
    monkeypatch.setattr(du.QTimer, 'singleShot', lambda ms, fn: retries.append(fn))
    editions = _Editions(busy=True)
    run, releases, ended = _run(tmp_path, [_upd('a.db')], editions=editions, factory=gated)
    run.start()
    assert retries and not gated.made
    run.cancel()
    assert run.ended and gated.made == [] and len(ended) == 1
    retries.pop()()                                    # the pending wait finds the run ended
    assert editions.calls == [('suspend', 'sidecars'), ('resume', 'sidecars')]
    assert len(releases) == 2 and gated.made == []


def test_the_run_waits_for_a_running_pass_of_the_editions_index(tmp_path, gated, monkeypatch):
    retries = []
    monkeypatch.setattr(du.QTimer, 'singleShot', lambda ms, fn: retries.append(fn))
    editions = _Editions(busy=True)
    run, _releases, _ended = _run(tmp_path, [_upd('a.db')], editions=editions, factory=gated)
    run.start()
    retries.pop()()
    assert gated.made == [] and len(retries) == 1
    editions._busy = False
    retries.pop()()
    assert len(gated.made) == 1 and retries == []


def test_a_late_signal_from_a_finished_run_changes_nothing(tmp_path, gated):
    run, releases, ended = _run(tmp_path, [_upd('a.db')], factory=gated)
    run.start()
    gated.made[0].finished_signal.emit(du.FAILED, 'boom', 'a.db')
    gated.made[0].finished_signal.emit(du.FAILED, 'again', 'a.db')
    assert len(ended) == 1 and run.items[0].reason == 'boom' and len(releases) == 2


def test_shutdown_stops_the_download_and_reports_nothing(tmp_path, gated):
    run, releases, ended = _run(tmp_path, [_upd('a.db')], factory=gated)
    run.start()
    run.shutdown()
    assert gated.made[0].cancelled
    gated.made[0].finished_signal.emit(du.CANCELLED, '', 'a.db')   # disconnected: never arrives
    assert ended == [] and len(releases) == 1


class StuckDownload(GatedDownload):
    """A download whose read waits on a silent connection: Cancel does not stop it, and it
    runs on until the read timeout."""
    running = True

    def isRunning(self):
        return self.running


def test_a_download_that_cancel_does_not_stop_ends_the_run_and_is_cleaned_up_later(tmp_path, gated,
                                                                                   monkeypatch):
    """Measured on Windows: Cancel on a silent connection waited 59 s (the read timeout),
    then said "Failed". The run now ends after a short grace; the thread ends on its own."""
    timers = []
    monkeypatch.setattr(du.QTimer, 'singleShot', lambda ms, fn: timers.append((ms, fn)))
    monkeypatch.setattr(du, '_FINISHING', set())
    run, _releases, ended = _run(tmp_path, [_upd('a.db'), _upd('b.db')], factory=StuckDownload)
    run.start()
    stuck = gated.made[0]
    tmp = tmp_path / 'data' / 'pgp_data' / 'a.db.tmp'
    tmp.parent.mkdir(parents=True)
    tmp.write_bytes(b'partial')
    run.cancel()
    assert stuck.cancelled and not run.ended
    [(ms, give_up)] = timers
    assert ms == run.CANCEL_GRACE_MS
    give_up()                                       # the grace is over and the read still waits
    assert run.ended and len(ended) == 1 and len(gated.made) == 1
    assert [i.state for i in run.items] == [du.CANCELLED, du.CANCELLED]
    assert du.summarize(run.items)[0] == "The update was cancelled. Nothing was changed."
    assert tmp.exists() and str(tmp) in du._FINISHING        # the thread still writes it
    stuck.finished_signal.emit(du.FAILED, 'Read timed out', 'a.db')   # no longer listened to
    assert run.items[0].state == du.CANCELLED and len(ended) == 1
    stuck.running = False
    stuck.finished.emit()                           # the read timed out; the thread ends
    assert not tmp.exists() and du._FINISHING == set()


def test_a_download_that_stops_within_the_grace_ends_the_run_as_before(tmp_path, gated, monkeypatch):
    timers = []
    monkeypatch.setattr(du.QTimer, 'singleShot', lambda ms, fn: timers.append(fn))
    run, _releases, ended = _run(tmp_path, [_upd('a.db')], factory=gated)
    run.start()
    run.cancel()
    gated.made[0].finished_signal.emit(du.CANCELLED, '', 'a.db')
    assert run.ended and len(ended) == 1
    timers.pop()()                                  # the grace ends after the run: nothing more
    assert len(ended) == 1 and run.items[0].state == du.CANCELLED


def test_a_new_run_waits_for_a_cancelled_download_of_the_same_file_to_end(tmp_path, gated, monkeypatch):
    retries = []
    monkeypatch.setattr(du.QTimer, 'singleShot', lambda ms, fn: retries.append(fn))
    run, _releases, _ended = _run(tmp_path, [_upd('a.db')], factory=gated)
    tmp = run.target(run.items[0]) + '.tmp'
    monkeypatch.setattr(du, '_FINISHING', {tmp})
    run.start()
    assert gated.made == [] and len(retries) == 1 and run.items[0].state == du.QUEUED
    retries.pop()()
    assert gated.made == [] and len(retries) == 1   # still ending
    du._FINISHING.discard(tmp)
    retries.pop()()
    assert len(gated.made) == 1 and gated.made[0].tmp_path == tmp


def test_a_download_cut_short_after_cancel_is_reported_as_cancelled(tmp_path):
    def get(url, **kw):
        raise requests.ConnectionError("Read timed out.")
    t = du.SidecarDownloadThread(item(), str(tmp_path / 'pgp.db.tmp'), get=get)
    got = []
    t.finished_signal.connect(lambda *a: got.append(a))
    t.cancel()
    t.run()
    assert got == [(du.CANCELLED, '', 'pgp.db')]


def test_the_dialog_cancels_while_running_and_closes_after_the_summary(tmp_path, gated):
    parent = QWidget()
    run = du.DataUpdateRun(parent, [_upd('a.db')], str(tmp_path), thread_factory=gated,
                           release=lambda on_reset: None,
                           inspect=lambda n, d: du.InstalledFile())
    run.start()
    d = run.dialog
    assert d.isVisible() and d.button.text() == "Cancel"
    gated.made[0].progress_signal.emit(512 * 1024, 1024 * 1024)
    assert d.bar.value() == 500 and d.bytes_label.text() == "0.5 MB of 1.0 MB"
    d.reject()                                   # Escape / the X: Cancel, the dialog stays
    assert run.cancel_requested and d.isVisible()
    gated.made[0].finished_signal.emit(du.CANCELLED, '', 'a.db')
    assert d.button.text() == "Close" and "cancelled" in d.current.text()
    assert d.list.item(0).text() == "a.db 2.0.0: Cancelled Not installed."
    d.button.click()
    assert not d.isVisible()
    parent.deleteLater()


def test_the_summary_wraps_a_long_reason_and_drops_the_bar(tmp_path, gated):
    """A failure's reason is long (the network's own words). On one line the end of it,
    which version stays in use, was out of sight; and the bar read 0 % beside files that
    were updated."""
    parent = QWidget()
    run = du.DataUpdateRun(parent, [_upd('a.db'), _upd('b.db')], str(tmp_path), thread_factory=gated,
                           release=lambda on_reset: None,
                           inspect=lambda n, d: du.InstalledFile(present=True, version='1.0.0'))
    run.start()
    d = run.dialog
    d.resize(d.minimumWidth(), 360)
    reason = "The download stopped: " + "Connection broken: ConnectionResetError(10054, " * 6
    gated.made[0].finished_signal.emit(du.FAILED, reason, 'a.db')
    gated.made[1].finished_signal.emit(du.CANCELLED, '', 'b.db')
    QApplication.processEvents()
    assert d.list.wordWrap() and d.list.horizontalScrollBar().maximum() == 0
    line = d.list.item(0)
    assert line.text().endswith("Not updated; version 1.0.0 stays in use.")
    assert d.list.visualItemRect(line).width() <= d.list.viewport().width()
    assert d.list.visualItemRect(line).height() > d.list.fontMetrics().height() * 2   # wrapped
    assert not d.bar.isVisible() and d.button.text() == "Close"
    d.close()                                          # modal: left open, it stands over the tests after this one
    parent.deleteLater()


def test_offer_asks_first_and_leaves_a_running_run_alone(tmp_path, monkeypatch):
    started = []
    monkeypatch.setattr(du.DataUpdateRun, 'start', lambda self: started.append(self) or setattr(self, 'started', True))
    assert du.offer_data_update(None, [], None) is None
    assert du.offer_data_update(None, [_upd('a.db')], None, ask=lambda msg: False) is None
    asked = []
    run = du.offer_data_update(None, [_upd('a.db', size_mb=12)], None, ask=lambda msg: asked.append(msg) or True)
    assert started == [run] and 'a.db: 1.0.0 → 2.0.0 (12 MB)' in asked[0]
    again = du.offer_data_update(None, [_upd('b.db')], run, ask=lambda msg: True)
    assert again is run and started == [run]


def test_the_release_can_be_pointed_at_another_release_of_this_project_only(monkeypatch):
    monkeypatch.delenv('GENIZAH_DATA_RELEASE_URL', raising=False)
    assert du.release_url() == du.RELEASE_URL
    test_release = "https://api.github.com/repos/gershuni/GenizahSearch/releases/tags/data-test"
    monkeypatch.setenv('GENIZAH_DATA_RELEASE_URL', test_release)
    assert du.release_url() == test_release
    monkeypatch.setenv('GENIZAH_DATA_RELEASE_URL', "https://example.com/repos/gershuni/GenizahSearch/releases/x")
    assert du.release_url() == du.RELEASE_URL


def test_the_file_version_is_read_where_its_service_reads_it(tmp_path):
    """FgpService.get_version reads fgp_meta before meta; the others read meta."""
    path = tmp_path / 'fgp.db'
    make_db(path, version='1.1.0', table='fgp_meta')
    conn = sqlite3.connect(str(path))
    conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT)")
    conn.execute("INSERT INTO meta VALUES ('version', '0.9')")
    conn.commit()
    conn.close()
    assert du.file_version(str(path), du.SIDECARS['fgp_transcriptions.db'].version_tables) == '1.1.0'
    assert du.file_version(str(path), du.SIDECARS['pgp.db'].version_tables) == '0.9'
    assert du.file_version(str(tmp_path / 'missing.db')) is None


def test_a_cancelled_update_of_an_installed_database_says_its_version_stays(tmp_path, gated):
    run, _releases, _ended = _run(tmp_path, [_upd('a.db')], factory=gated, inspect=disk({'a.db': bundled('1.4.0')}))
    run.start()
    run.cancel()
    gated.made[0].finished_signal.emit(du.CANCELLED, '', 'a.db')
    assert run.items[0].state == du.CANCELLED and run.items[0].on_disk == bundled('1.4.0')
    assert du.summarize(run.items)[1] == ["a.db 2.0.0: Cancelled Not updated; version 1.4.0 stays in use."]


class _Svc:
    def __init__(self, path, version='1.2.0', available=True):
        self._db_path, self._version, self._available = path, version, available

    def is_available(self):
        return self._available

    def get_version(self):
        return self._version


def test_inspect_installed_tells_a_downloaded_copy_from_the_bundled_one_and_from_none(tmp_path, monkeypatch):
    data_dir = tmp_path / 'data'
    downloaded = data_dir / 'pgp_data' / 'pgp.db'
    downloaded.parent.mkdir(parents=True)
    downloaded.write_bytes(b'x')
    shipped = tmp_path / 'app' / 'pgp_data' / 'pgp.db'
    shipped.parent.mkdir(parents=True)
    shipped.write_bytes(b'x')

    monkeypatch.setattr(du, '_service', lambda name: _Svc(str(downloaded)))
    got = du.inspect_installed('pgp.db', str(data_dir))
    assert (got.present, got.version, got.source, got.opens) == (True, '1.2.0', du.DOWNLOADED, True)
    assert got.checked is None                       # quick_check is not run here

    monkeypatch.setattr(du, '_service', lambda name: _Svc(str(shipped)))
    assert du.inspect_installed('pgp.db', str(data_dir)).source == du.BUNDLED

    monkeypatch.setattr(du, '_service', lambda name: _Svc(str(shipped), available=False))
    got = du.inspect_installed('pgp.db', str(data_dir))
    assert got.present and got.opens is False and got.version is None

    monkeypatch.setattr(du, '_service', lambda name: _Svc(str(tmp_path / 'gone.db')))
    assert du.inspect_installed('pgp.db', str(data_dir)).present is False


def test_an_installed_copy_with_no_version_still_stays_in_use():
    it = du.UpdateItem(name='a.db', subdir='x', url='', available='2.0.0', state=du.FAILED, reason='boom',
                       on_disk=du.InstalledFile(present=True))
    assert du.item_line(it) == "a.db 2.0.0: Failed — boom Not updated; the installed copy stays in use."


def test_shutdown_removes_a_verified_file_whose_result_was_still_queued(tmp_path):
    """The download verified its file just before the window closed, and
    its 'verified' result was still queued when shutdown() disconnected the slot that
    installs or removes it. The complete .tmp must not be left behind."""
    data = make_db(tmp_path / 'src.db')
    run = du.DataUpdateRun(None, [_upd('a.db')], str(tmp_path / 'data'), editions=None,
                           thread_factory=lambda it, tmp: du.SidecarDownloadThread(
                               it, tmp, get=getter({URL + 'a.db': FakeResp(data)})),
                           release=lambda on_reset: None, inspect=disk(), dialog=False)
    run.start()
    t = run.thread
    assert t.wait(10_000)                     # finished; its 'verified' is queued, not delivered
    tmp = tmp_path / 'data' / 'pgp_data' / 'a.db.tmp'
    assert tmp.exists() and run.items[0].state == du.DOWNLOADING
    run.shutdown()
    QApplication.processEvents()
    assert not tmp.exists()
    assert not (tmp_path / 'data' / 'pgp_data' / 'a.db').exists()   # nothing installed on the way out


def test_shutdown_during_a_download_leaves_no_temporary_file(tmp_path):
    """Closing mid-download: the thread stops at its next chunk and removes the .tmp; once
    it has finished, nothing is left whatever point it had reached."""
    import threading
    data = make_db(tmp_path / 'src.db')
    gate, reached = threading.Event(), threading.Event()

    class Slow(FakeResp):
        def iter_content(self, chunk_size=None):
            for n, i in enumerate(range(0, len(self.data), self.chunk)):
                if n == 2:
                    reached.set()
                    gate.wait(10)
                yield self.data[i:i + self.chunk]

    run = du.DataUpdateRun(None, [_upd('a.db')], str(tmp_path / 'data'),
                           thread_factory=lambda it, tmp: du.SidecarDownloadThread(
                               it, tmp, get=getter({URL + 'a.db': Slow(data)})),
                           release=lambda on_reset: None, inspect=disk(), dialog=False)
    run.start()
    t = run.thread
    assert reached.wait(10)
    run.shutdown()
    gate.set()
    assert t.wait(10_000)
    QApplication.processEvents()
    assert not list((tmp_path / 'data' / 'pgp_data').glob('*.tmp'))


def test_the_startup_check_removes_a_temporary_file_left_by_a_killed_app(tmp_path, monkeypatch):
    monkeypatch.setenv('LOCALAPPDATA', str(tmp_path))
    left = tmp_path / 'GenizahSearchPro' / 'data' / 'pgp_data' / 'pgp.db.tmp'
    left.parent.mkdir(parents=True)
    left.write_bytes(b'half a download')
    installed = left.with_name('pgp.db')
    installed.write_bytes(b'kept')
    monkeypatch.setattr(du, 'check_manifest', lambda **kw: du.ManifestCheck('none', []))
    du.SidecarUpdateThread().run()
    assert not left.exists() and installed.read_bytes() == b'kept'


def test_the_startup_check_seeds_the_update_floor_outside_the_data_folder(tmp_path, monkeypatch):
    """shared/data_state.py: the highest list accepted is kept at <base>/update-floor.json too, so a
    data folder replaced later never lowers it. An upgraded install copies it at its first check."""
    monkeypatch.setenv('LOCALAPPDATA', str(tmp_path))
    from shared import data_location
    data_state.write_state_durable(data_state.state_path(du.user_data_dir()),
                                   {'state_format': 1, 'max_sequence': 20, 'installed': {}})
    monkeypatch.setattr(du, 'check_manifest', lambda **kw: du.ManifestCheck('none', []))
    du.SidecarUpdateThread().run()
    assert data_state.load_base_floor(data_location.update_floor_path()) == 20


def test_the_startup_cleanup_never_removes_a_file_a_run_of_this_process_writes(tmp_path, monkeypatch):
    """The first-run box can start a download before the startup check runs. The run cleans a
    killed app's .tmp files first; the check's cleanup later must leave the file that download
    is writing (on Linux it unlinked it, and the install then failed)."""
    monkeypatch.setenv('LOCALAPPDATA', str(tmp_path))
    data = du.user_data_dir()
    tmp = os.path.join(data, 'pgp_data', 'pgp.db.tmp')
    os.makedirs(os.path.dirname(tmp))
    with open(tmp, 'wb') as f:
        f.write(b'left by a killed app')
    run = du.DataUpdateRun(None, [], data, on_reset=lambda: None, release=lambda on_reset: None,
                           inspect=disk(), dialog=False)
    run.start()
    assert not os.path.exists(tmp)
    with open(tmp, 'wb') as f:
        f.write(b'being written by this run')
    monkeypatch.setattr(du, 'check_manifest', lambda **kw: du.ManifestCheck('none', []))
    du.SidecarUpdateThread().run()
    with open(tmp, 'rb') as f:
        assert f.read() == b'being written by this run'


def test_the_downloads_go_through_the_data_session(tmp_path, monkeypatch):
    """With no ``get`` given, a database download and the index download ask
    ``shared/data_http.py`` (the system's certificate store), never a bare ``requests.get``."""
    from desktop import index_download as idl
    from shared import data_http
    from shared.data_manifest import Offer, Part
    asked = []

    def get(url, **kw):
        asked.append(url)
        raise requests.ConnectionError("offline")
    monkeypatch.setattr(data_http, 'get', get)
    monkeypatch.setattr(requests, 'get', lambda *a, **k: pytest.fail("a bare requests.get"))
    item = du.UpdateItem.from_dict({'name': 'pgp.db', 'subdir': 'pgp_data', 'url': URL + 'pgp.db',
                                    'available': '2.0.0', 'bytes': 10, 'sha256': 'a' * 64})
    with pytest.raises(du.UpdateError):
        du.fetch_verified(item, str(tmp_path / 'pgp.db.tmp'))
    offer = Offer('main-index', 'tantivy-index', '1.0', [Part(URL + 'index-part', 10, 'a' * 64)], 'zstd',
                  extra={'unpacked_bytes': 10})
    with pytest.raises(idl.DownloadError):
        idl.IndexDownloadThread(offer, str(tmp_path)).work()
    assert asked == [URL + 'pgp.db', URL + 'index-part']


def test_a_database_that_completes_what_is_here_is_offered_while_it_is_absent(tmp_path):
    """A small database the list gains after the app came out (``ArtifactSpec.follows``): a computer that has
    what it completes is offered it, as not installed; one that does not is not."""
    name = 'text_corrections.db'
    rel = _release({name: sqlite_entry(b'c' * 20, name, '1.0.0'),
                    'pgp.db': sqlite_entry(b'p' * 9, 'pgp.db', '2.0.0')}, sequence=2)
    with_index = _check(rel, tmp_path, lambda n: None, absent=lambda n: True, completes=lambda n: n == name)
    assert [(u['name'], u['current']) for u in with_index.updates] == [(name, 'not installed')]
    assert with_index.updates[0]['subdir'] == 'text_corrections_data'
    assert not _check(rel, tmp_path, lambda n: None, absent=lambda n: True, completes=lambda n: False).updates
    held = _check(rel, tmp_path, {name: '1.0.0'}.get, absent=lambda n: n == 'pgp.db', completes=lambda n: n == name)
    assert held.status == 'none'
