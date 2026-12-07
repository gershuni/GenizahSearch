# -*- coding: utf-8 -*-
"""shared/data_http.py: the research data's requests trust the system's certificate store.

The update list's read and the downloads go through a session whose HTTPS adapter carries a
``truststore`` context (directly and through a proxy); without ``truststore``, or when its context
cannot be made, the session is a plain one. Nothing here touches the network.
"""
import logging
import sys
import threading

import pytest
from requests.adapters import HTTPAdapter

from shared import data_http, data_manifest
from tests.data_release_fakes import new_key

URL = "https://github.com/gershuni/GenizahSearch/releases/download/data-latest/pgp.db"


@pytest.fixture(autouse=True)
def _app_logger_reaches_caplog(monkeypatch):
    """Records of the 'genizah' loggers reach caplog, whatever ran before.

    Importing genizah_core anywhere earlier in the run configures the app's 'genizah' logger
    with propagate=False (genizah_core.configure_logger), and caplog listens on the root
    logger: the log assertions here would then depend on which test files share the process.
    """
    monkeypatch.setattr(logging.getLogger("genizah"), "propagate", True)


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.setattr(data_http, '_local', threading.local())
    monkeypatch.setattr(data_http, '_said', set())
    data_manifest.forget_memo()
    yield
    data_manifest.forget_memo()


def test_the_session_uses_the_system_certificate_store_when_truststore_is_there():
    truststore = pytest.importorskip('truststore')
    adapter = data_http.new_session().get_adapter(URL)
    assert isinstance(adapter, data_http.SystemTrustAdapter)
    ctx = adapter.poolmanager.connection_pool_kw['ssl_context']
    assert type(ctx) is truststore.SSLContext
    proxied = adapter.proxy_manager_for('http://proxy.example:3128')
    assert proxied.connection_pool_kw['ssl_context'] is ctx           # also behind a proxy


def test_only_the_data_session_carries_it():
    pytest.importorskip('truststore')
    import ssl

    import requests
    data_http.new_session()
    assert ssl.SSLContext.__module__ == 'ssl'                          # not injected process-wide
    plain = requests.Session().get_adapter(URL)
    assert type(plain) is HTTPAdapter and 'ssl_context' not in plain.poolmanager.connection_pool_kw


def test_without_truststore_the_session_is_a_plain_one(monkeypatch, caplog):
    monkeypatch.setitem(sys.modules, 'truststore', None)               # import truststore fails
    with caplog.at_level(logging.INFO, logger=data_http.LOGGER.name):
        session = data_http.new_session()
        data_http.new_session()
    adapter = session.get_adapter(URL)
    assert type(adapter) is HTTPAdapter and 'ssl_context' not in adapter.poolmanager.connection_pool_kw
    assert caplog.text.count('truststore is not installed') == 1       # said once


def test_a_system_store_that_cannot_be_used_falls_back(monkeypatch, caplog):
    truststore = pytest.importorskip('truststore')

    def refuse(*a, **k):
        raise OSError("no certificate store")
    monkeypatch.setattr(truststore, 'SSLContext', refuse)
    with caplog.at_level(logging.WARNING, logger=data_http.LOGGER.name):
        adapter = data_http.new_session().get_adapter(URL)
    assert type(adapter) is HTTPAdapter and 'no certificate store' in caplog.text


def test_one_session_per_thread():
    mine = data_http.session()
    assert data_http.session() is mine
    other = []
    t = threading.Thread(target=lambda: other.append(data_http.session()))
    t.start()
    t.join()
    assert other[0] is not mine


def test_get_goes_through_this_threads_session(monkeypatch):
    seen = []

    class Session:
        def get(self, url, **kw):
            seen.append((url, kw))
            return 'answer'
    monkeypatch.setattr(data_http, 'session', lambda: Session())
    assert data_http.get(URL, stream=True, timeout=(15, 60)) == 'answer'
    assert seen == [(URL, {'stream': True, 'timeout': (15, 60)})]


def test_the_update_list_is_read_through_the_data_session(tmp_path, monkeypatch):
    asked = []

    def get(url, **kw):
        asked.append(url)
        raise ConnectionError("offline")
    monkeypatch.setattr(data_http, 'get', get)
    _, _, keys = new_key()
    result = data_manifest.read_manifest(state_file=str(tmp_path / 's.json'), keys=keys, revoked=())
    assert result.status == data_manifest.FAILED and asked == [data_manifest.RELEASE_API]
