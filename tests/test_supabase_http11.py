# -*- coding: utf-8 -*-
"""The desktop's Supabase client speaks HTTP/1.1 only (GS-78).

One client serves every thread of the desktop app (the UI thread, the list-sync runner, the
joins sync, the Community tab's worker, the auth refresh timer). The library gives each of
its parts an httpx client with HTTP/2, which multiplexes every thread's requests over one
connection, and httpcore's HTTP/2 connection is not safe for that: it encodes request headers
outside its locks, so concurrent requests corrupt hpack's header table ("deque mutated during
iteration") and can lose a stream, leaving a thread waiting until the timeout. Measured on
2026-12-09 against a local HTTP/2 server: one shared HTTP/2 client, 8 threads x 150 requests,
had read timeouts, KeyError(<stream id>) and protocol errors on every run; the same over
HTTP/1.1 had none.

The client is built from the real library: no network, except a local HTTP/1.1 server.
"""
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import httpcore
import pytest

from desktop import supabase_corrections_client as scc

ANON_KEY = "dummy-anon-key"


@pytest.fixture
def pools(monkeypatch):
    """The http2 flag of every connection pool built from now on: every httpx client builds one."""
    made = []
    real = httpcore.ConnectionPool.__init__

    def spy(self, *a, **k):
        made.append(bool(k.get("http2", False)))
        real(self, *a, **k)

    monkeypatch.setattr(httpcore.ConnectionPool, "__init__", spy)
    return made


def _desktop_client(tmp_path, monkeypatch, url="https://example.supabase.co"):
    monkeypatch.setattr(scc, "SUPABASE_URL", url)
    monkeypatch.setattr(scc, "SUPABASE_ANON_KEY", ANON_KEY)
    corrections = scc.SupabaseCorrectionsClient(config_path=tmp_path / "corrections")
    client = corrections._get_client()
    assert client is not None
    return client


def test_no_part_of_the_desktop_client_uses_http2(tmp_path, monkeypatch, pools):
    client = _desktop_client(tmp_path, monkeypatch)
    # Each part the desktop uses: the database, auth, storage (the published puzzles' images).
    parts = [client.postgrest.session, client.auth._http_client, client.storage.session]
    # A token refresh makes the library build the database part again.
    client._listen_to_auth_events("TOKEN_REFRESHED", None)
    parts.append(client.postgrest.session)
    assert pools, "no connection pool was built"
    assert pools == [False] * len(pools), f"a part of the client was built with HTTP/2: {pools}"
    # One HTTP/1.1 pool for all of them: a refresh no longer leaves a new client behind.
    assert all(part is parts[0] for part in parts)


def test_each_part_keeps_the_timeout_it_had(tmp_path, monkeypatch):
    from postgrest.constants import DEFAULT_POSTGREST_CLIENT_TIMEOUT
    from storage3.constants import DEFAULT_TIMEOUT as STORAGE_TIMEOUT
    http = scc.client_options().httpx_client

    def timeout_for(path):
        request = http.build_request("GET", "https://example.supabase.co" + path)
        for hook in http.event_hooks["request"]:
            hook(request)
        return request.extensions["timeout"]["read"]

    assert timeout_for("/auth/v1/user") == 5.0             # httpx's default, as GoTrue had it
    assert timeout_for("/storage/v1/object/b/x") == STORAGE_TIMEOUT
    assert timeout_for("/rest/v1/discoveries") == DEFAULT_POSTGREST_CLIENT_TIMEOUT


def test_each_client_gets_its_own_options():
    """The options carry the auth session's storage: one shared object would share sessions."""
    a, b = scc.client_options(), scc.client_options()
    assert a is not b and a.storage is not b.storage and a.httpx_client is not b.httpx_client


class _Echo(BaseHTTPRequestHandler):
    """A PostgREST stand-in: answers each read with the id it asked for and the key it sent."""
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        query = parse_qs(urlparse(self.path).query)
        body = json.dumps([{"id": query.get("id", [""])[0].removeprefix("eq."),
                            "apikey": self.headers.get("apikey"),
                            "authorization": self.headers.get("Authorization")}]).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


@pytest.fixture
def echo_server(monkeypatch):
    for var in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Echo)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()
    server.server_close()


def test_threads_sharing_the_client_each_get_their_own_answer(tmp_path, monkeypatch, echo_server):
    """The shared pool still sends each part's own headers with each request."""
    client = _desktop_client(tmp_path, monkeypatch, url=echo_server)
    wrong, failed = [], []
    barrier = threading.Barrier(8)

    def reader(t):
        barrier.wait()
        for i in range(20):
            want = f"{t}-{i}"
            try:
                [row] = client.table("discoveries").select("*").eq("id", want).execute().data
            except Exception as e:   # pragma: no cover - reported below
                failed.append(repr(e))
                continue
            if (row["id"], row["apikey"], row["authorization"]) != (want, ANON_KEY, f"Bearer {ANON_KEY}"):
                wrong.append((want, row))

    threads = [threading.Thread(target=reader, args=(t,)) for t in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(60)
    assert failed == [] and wrong == []
