# -*- coding: utf-8 -*-
"""ThreadLocalConnection never closes a connection while a query or a cursor is using it.

Closing a sqlite3 connection from another thread during that thread's ``execute`` frees the
statement cache and database handle the call is still using: the process dies with a
segmentation fault (an access violation on Windows). Browse's enrichment threads met it when a
test closed its fixture sidecar while the page was still loading (render-smoke CI,
2026-11-28); the website meets it when the discovery artifact is swapped under a request.
Closing it while a cursor is still being read aborts the read ("Cannot operate on a closed
database"), so a connection stays open until its cursors are done.
"""
from __future__ import annotations

import _thread
import sqlite3
import subprocess
import sys
import textwrap
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from shared.thread_local_db import ThreadLocalConnection

REPO = Path(__file__).resolve().parents[1]
GATED = 'SELECT 1 AS one /* gated */'


class _Gate:
    """Connections made while installed stop inside a ``GATED`` execute until released, and
    record each close: whether it came during such a call, and from which thread. Both ways
    a query reaches sqlite are gated: ``Connection.execute`` and ``Connection.cursor().execute``."""

    def __init__(self):
        self.inside = threading.Event()
        self.release = threading.Event()
        self.closes: list[tuple[bool, int]] = []
        gate = self

        def held(conn, run):
            conn.in_call = True
            try:
                gate.inside.set()
                gate.release.wait(10)
                return run()
            finally:
                conn.in_call = False

        class GateConnection(sqlite3.Connection):
            in_call = False

            def execute(self, sql, parameters=()):
                if sql != GATED:
                    return super().execute(sql, parameters)
                return held(self, lambda: super(GateConnection, self).execute(sql, parameters))

            def cursor(self, factory=sqlite3.Cursor):
                conn = self

                class GatedCursor(factory):
                    def execute(self, sql, parameters=()):
                        if sql != GATED:
                            return super().execute(sql, parameters)
                        return held(conn, lambda: super(GatedCursor, self).execute(sql, parameters))

                return super().cursor(GatedCursor)

            def close(self):
                gate.closes.append((self.in_call, threading.get_ident()))
                super().close()

        self.factory = GateConnection


@pytest.fixture
def db(tmp_path):
    path = tmp_path / 'side.db'
    conn = sqlite3.connect(path)
    conn.execute('CREATE TABLE t (id INTEGER PRIMARY KEY)')
    conn.executemany('INSERT INTO t (id) VALUES (?)', [(i,) for i in range(1, 51)])
    conn.commit()
    conn.close()
    return f'file:{path.as_posix()}?mode=ro'


@pytest.fixture
def gate(monkeypatch):
    gate = _Gate()
    real_connect = sqlite3.connect
    monkeypatch.setattr(sqlite3, 'connect', lambda *a, **kw: real_connect(*a, factory=gate.factory, **kw))
    return gate


def _in_thread(target):
    """Run *target* on a new thread; ``outcome`` gets its result or its exception."""
    outcome = {}

    def run():
        try:
            outcome['result'] = target()
        except BaseException as e:  # noqa: BLE001 -- reported by the test
            outcome['error'] = e

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread, outcome


def test_close_waits_for_a_query_another_thread_is_inside(db, gate):
    pool = ThreadLocalConnection(db)
    worker, outcome = _in_thread(lambda: pool.execute(GATED).fetchall())
    assert gate.inside.wait(5)

    closer, _ = _in_thread(pool.close)
    closer.join(0.5)
    assert gate.closes == []  # before: closed at once, under the running query
    assert closer.is_alive()

    gate.release.set()
    worker.join(5)
    closer.join(5)
    assert not closer.is_alive()
    assert outcome == {'result': [(1,)]}, outcome
    assert gate.closes == [(False, worker.ident)]  # closed when the query had been read


def test_close_waits_for_a_cursor_another_thread_is_still_reading(db, gate):
    pool = ThreadLocalConnection(db)
    read_one, go_on = threading.Event(), threading.Event()

    def work():
        cursor = pool.execute('SELECT id FROM t ORDER BY id')
        first = cursor.fetchone()[0]
        read_one.set()
        go_on.wait(5)
        return first, [row[0] for row in cursor.fetchall()]

    worker, outcome = _in_thread(work)
    assert read_one.wait(5)
    closer, _ = _in_thread(pool.close)
    closer.join(0.5)
    assert gate.closes == []  # before: closed under the half-read cursor
    assert closer.is_alive()

    go_on.set()
    worker.join(5)
    closer.join(5)
    assert not closer.is_alive()
    assert outcome == {'result': (1, list(range(2, 51)))}, outcome  # before: "Cannot operate on a closed database"
    assert gate.closes == [(False, worker.ident)]


def test_a_query_still_running_when_the_wait_ends_closes_when_it_is_read(db, gate, monkeypatch):
    monkeypatch.setattr(ThreadLocalConnection, 'CLOSE_WAIT_SECONDS', 0.2)
    pool = ThreadLocalConnection(db)
    again = threading.Event()

    def work():
        first = pool.execute(GATED).fetchall()
        again.wait(5)
        return first, pool.execute('SELECT count(*) FROM t').fetchone()[0]

    worker, outcome = _in_thread(work)
    assert gate.inside.wait(5)
    pool.close()  # gives up waiting
    assert gate.closes == []

    gate.release.set()
    again.set()
    worker.join(5)
    assert outcome.get('result') == ([(1,)], 50), outcome  # the second query opened another connection
    assert gate.closes == [(False, worker.ident)]


def test_close_never_waits_for_the_callers_own_cursor(db, gate):
    pool = ThreadLocalConnection(db)
    cursor = pool.execute('SELECT id FROM t ORDER BY id')
    assert cursor.fetchone()[0] == 1
    started = time.monotonic()
    pool.close()
    assert time.monotonic() - started < 1.0
    assert gate.closes == []
    assert [row[0] for row in cursor.fetchall()] == list(range(2, 51))
    assert gate.closes == [(False, threading.get_ident())]


def test_a_dropped_cursor_frees_its_connection(db, gate):
    pool = ThreadLocalConnection(db)
    with ThreadPoolExecutor(1) as ex:
        assert ex.submit(lambda: pool.execute('SELECT id FROM t ORDER BY id').fetchone()[0]).result() == 1
        started = time.monotonic()
        pool.close()  # the half-read cursor is gone: nothing to wait for
        assert time.monotonic() - started < 1.0
        assert gate.closes == [(False, threading.get_ident())]


def test_close_closes_idle_connections_at_once_and_the_pool_opens_again(db, gate):
    pool = ThreadLocalConnection(db)
    with ThreadPoolExecutor(2) as ex:
        assert ex.submit(lambda: pool.execute('SELECT count(*) FROM t').fetchone()[0]).result() == 50
        assert pool.execute('SELECT count(*) FROM t').fetchone()[0] == 50
        pool.close()
        assert len(gate.closes) == 2 and not any(in_call for in_call, _ in gate.closes)
        assert ex.submit(lambda: pool.execute('SELECT max(id) FROM t').fetchone()[0]).result() == 50
    assert pool.execute('SELECT min(id) FROM t').fetchone()[0] == 1


def test_rows_keep_the_row_factory_and_executemany_works(tmp_path):
    path = tmp_path / 'rw.db'
    sqlite3.connect(path).close()
    pool = ThreadLocalConnection(f'file:{path.as_posix()}', row_factory=sqlite3.Row)
    pool.execute('CREATE TEMP TABLE pick (id INTEGER)')
    pool.executemany('INSERT INTO pick (id) VALUES (?)', [(3,), (1,), (2,)])
    rows = pool.execute('SELECT id FROM pick ORDER BY id').fetchall()
    assert [row['id'] for row in rows] == [1, 2, 3]
    assert [row['id'] for row in pool.execute('SELECT id FROM pick ORDER BY id DESC')] == [3, 2, 1]
    pool.close()


def test_an_ended_threads_connection_is_closed_on_the_next_call(db, gate):
    pool = ThreadLocalConnection(db)
    worker, outcome = _in_thread(lambda: pool.execute('SELECT count(*) FROM t').fetchone()[0])
    worker.join(5)
    assert outcome == {'result': 50}
    assert gate.closes == []
    assert pool.execute('SELECT 1').fetchone()[0] == 1
    assert gate.closes == [(False, threading.get_ident())]


def test_a_thread_threading_did_not_start_keeps_its_connection(db, gate):
    """Such a thread is listed in threading.enumerate() only once it has asked current_thread()."""
    pool = ThreadLocalConnection(db)
    first, second, done = threading.Event(), threading.Event(), threading.Event()
    answers = []

    def foreign():
        try:
            answers.append(pool.execute('SELECT count(*) FROM t').fetchone()[0])
            first.set()
            second.wait(5)
            answers.append(pool.execute('SELECT max(id) FROM t').fetchone()[0])
        finally:
            done.set()

    _thread.start_new_thread(foreign, ())
    assert first.wait(5)
    assert pool.execute('SELECT min(id) FROM t').fetchone()[0] == 1  # prunes ended threads' connections
    second.set()
    assert done.wait(5)
    assert answers == [50, 50]
    assert gate.closes == []  # not taken for an ended thread's


STRESS = textwrap.dedent('''
    import os, sqlite3, sys, tempfile, time
    from concurrent.futures import ThreadPoolExecutor
    sys.path.insert(0, sys.argv[1])
    from shared.thread_local_db import ThreadLocalConnection

    path = os.path.join(tempfile.mkdtemp(), 'stress.db')
    conn = sqlite3.connect(path)
    conn.execute('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)')
    conn.executemany('INSERT INTO t (v) VALUES (?)', [('x' * 50,) for _ in range(2000)])
    conn.commit()
    conn.close()

    def work(pool):
        aborted = 0
        for i in range(5):
            try:
                pool.execute('SELECT id, v FROM t WHERE id % 7 = ? ORDER BY v, id', (i,)).fetchall()
            except sqlite3.ProgrammingError:
                aborted += 1  # closed while it was being read
        return aborted

    aborted = 0
    with ThreadPoolExecutor(8) as ex:
        for r in range(int(sys.argv[2])):
            pool = ThreadLocalConnection('file:' + path + '?mode=ro', row_factory=sqlite3.Row)
            futures = [ex.submit(work, pool) for _ in range(8)]
            time.sleep(0.0005 * (r % 20))
            pool.close()
            aborted += sum(f.result() for f in futures)
    print('done, aborted reads:', aborted)
''')


def test_closing_under_running_queries_never_crashes_nor_aborts_a_read():
    """The real race, in a child process so that a crash fails this test instead of the run.
    Before the fix these 15 rounds crashed it 20 times out of 20, each within half a second
    (Windows, 2026-11-28); after it they take about two seconds."""
    proc = subprocess.run([sys.executable, '-c', STRESS, str(REPO), '15'],
                          capture_output=True, text=True, encoding='utf-8', timeout=300)
    assert proc.returncode == 0, (proc.returncode, proc.stderr[-2000:])
    assert proc.stdout.strip() == 'done, aborted reads: 0', proc.stdout
