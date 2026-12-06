# -*- coding: utf-8 -*-
"""HTTP for the research data: the update list's read and the downloads, nothing else.

Those requests go through a ``requests`` session that verifies the server with the operating
system's certificate store (``truststore``), so a computer behind an institution's TLS-inspecting
proxy, whose own certificate is installed in Windows, can still download the data. The rest of
the process is untouched (no ``truststore.inject_into_ssl()``): the session's adapter alone
carries the context. The data's integrity does not rest on TLS: the update list is signed and
every file is checked against it (``shared/data_signing.py``, ``shared/data_manifest.py``).

Without ``truststore`` (not installed, or its context cannot be made on this system) the session
is a plain one, verified as ``requests`` always does, and the log says so once.

One session per thread: a ``requests.Session`` is not documented as safe to share between
threads, and the list read, a database run and the index download each run in their own.
"""
from __future__ import annotations

import logging
import ssl
import threading

import requests
from requests.adapters import HTTPAdapter

LOGGER = logging.getLogger("genizah." + __name__)

_local = threading.local()
_said = set()


class SystemTrustAdapter(HTTPAdapter):
    """An HTTPS adapter whose connections, direct or through a proxy, use ``ssl_context``."""

    def __init__(self, ssl_context, **kwargs):
        self.ssl_context = ssl_context
        super().__init__(**kwargs)

    def init_poolmanager(self, *args, **kwargs):
        kwargs.setdefault('ssl_context', self.ssl_context)
        return super().init_poolmanager(*args, **kwargs)

    def proxy_manager_for(self, proxy, **proxy_kwargs):
        proxy_kwargs.setdefault('ssl_context', self.ssl_context)
        return super().proxy_manager_for(proxy, **proxy_kwargs)


def _say_once(level: int, text: str, *args) -> None:
    if text not in _said:
        _said.add(text)
        LOGGER.log(level, text, *args)


def system_context():
    """A ``truststore`` SSL context (the system's certificate store), or None without one."""
    try:
        import truststore
    except ImportError:
        _say_once(logging.INFO, "Data downloads: truststore is not installed; using the bundled certificates")
        return None
    try:
        return truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    except Exception as e:                                          # noqa: BLE001
        _say_once(logging.WARNING, "Data downloads: the system certificate store cannot be used (%s); "
                  "using the bundled certificates", e)
        return None


def new_session() -> requests.Session:
    """A session for the data requests: the system's certificate store where it can be used."""
    session = requests.Session()
    ctx = system_context()
    if ctx is not None:
        session.mount('https://', SystemTrustAdapter(ctx))
    return session


def session() -> requests.Session:
    """This thread's data session (made on first use)."""
    s = getattr(_local, 'session', None)
    if s is None:
        s = _local.session = new_session()
    return s


def get(url: str, **kwargs):
    """``requests.get`` through this thread's data session (the same arguments, the same answer)."""
    return session().get(url, **kwargs)
