# -*- coding: utf-8 -*-
"""
Thread-local SQLite connection pool for read-only sidecar databases.

Provides ThreadLocalConnection — a drop-in replacement for sqlite3.Connection
that creates one real connection per thread via threading.local(). This makes
concurrent access from NiceGUI's run.io_bound() thread pool safe without
requiring external locking.

Usage:
    # Instead of:
    #   conn = sqlite3.connect(uri, uri=True, check_same_thread=False, timeout=10)
    #   conn.row_factory = sqlite3.Row
    # Use:
    conn = ThreadLocalConnection(uri, row_factory=sqlite3.Row)

    # All standard methods work identically:
    cursor = conn.execute("SELECT * FROM t WHERE id = ?", (some_id,))
    rows = cursor.fetchall()
"""

import functools
import logging
import os
import sqlite3
import threading
import time

logger = logging.getLogger(__name__)


def _close_quietly(conn: sqlite3.Connection) -> None:
    try:
        conn.close()
    except Exception:
        pass  # conn.close() can raise ProgrammingError; safe to ignore during cleanup


class _PoolCursor(sqlite3.Cursor):
    """A cursor whose connection stays in use until it is read with ``fetchall()``,
    closed, or dropped. Rows are read by sqlite3 itself: no cost per row."""

    _release = None

    def _finish(self) -> None:
        release, self._release = self._release, None
        if release is not None:
            release()

    def fetchall(self):
        try:
            return super().fetchall()
        finally:
            self._finish()

    def close(self):
        try:
            super().close()
        finally:
            self._finish()

    def __del__(self):
        try:
            self._finish()
        except Exception:
            pass  # interpreter shutdown: nothing left to release


class ThreadLocalConnection:
    """Thread-safe SQLite connection pool using one connection per thread.

    Each thread lazily gets its own sqlite3.Connection. This avoids the
    SQLITE_MISUSE ("bad parameter or other API misuse") errors caused by
    concurrent cursor operations on a single shared connection — even with
    check_same_thread=False, which only disables Python's thread-identity
    assertion but does NOT make concurrent operations safe.

    All per-thread connections share the same URI, row_factory, and timeout.
    Designed for read-only sidecar databases (?mode=ro in the URI).

    A connection is never closed while it is in use: from ``execute`` /
    ``executemany`` until the cursor they return is read with ``fetchall()``,
    closed, or dropped. Closing a connection from another thread while a query
    runs on it frees the statement cache and database handle the query is still
    using, and the process dies with a segmentation fault (an access violation
    on Windows). ``close()`` closes the idle connections at once and each one
    in use when its cursor is done, waiting a little for other threads' cursors.

    Connections from dead threads are pruned (closed) whenever a thread makes a
    call, preventing unbounded growth in long-lived processes.
    """

    #: How long ``close()`` waits for other threads' cursors to be done.
    CLOSE_WAIT_SECONDS = 5.0

    def __init__(
        self,
        uri: str,
        *,
        row_factory=None,
        timeout: float = 10.0,
        is_uri: bool = True,
    ):
        """
        Args:
            uri: SQLite connection string (e.g. "file:/path/to/db?mode=ro").
            row_factory: Optional row factory (e.g. sqlite3.Row).
            timeout: Connection timeout in seconds.
            is_uri: Whether to pass uri=True to sqlite3.connect().
        """
        self._uri = uri
        self._row_factory = row_factory
        self._timeout = timeout
        self._is_uri = is_uri
        self._local = threading.local()
        # Map thread ident -> that thread's current connection.
        self._conns: dict[int, sqlite3.Connection] = {}
        # Reentrant: a cursor dropped by the garbage collector releases its connection
        # from whatever the thread was doing, which may be holding this lock.
        self._lock = threading.RLock()
        # Notified whenever a connection close() left open has been closed.
        self._idle = threading.Condition(self._lock)
        # Connection -> calls and cursors using it now.
        self._in_use: dict[sqlite3.Connection, int] = {}
        # Connection -> the thread it belonged to, for those close() could not close
        # because they were in use: the last cursor done with each one closes it.
        self._retired: dict[sqlite3.Connection, int] = {}

    # ── Under self._lock ──────────────────────────────────────────

    def _discard(self, ident: int, conn: sqlite3.Connection) -> None:
        """Close *conn* now, or when it is no longer in use."""
        if self._in_use.get(conn):
            self._retired[conn] = ident
        else:
            _close_quietly(conn)

    def _prune_dead(self):
        """Close and remove connections belonging to threads that no longer exist."""
        alive = {t.ident for t in threading.enumerate()}
        for tid in [tid for tid in self._conns if tid not in alive]:
            self._discard(tid, self._conns.pop(tid))

    # ── Per-thread connections ────────────────────────────────────

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self._uri,
            uri=self._is_uri,
            check_same_thread=False,
            timeout=self._timeout,
        )
        if self._row_factory is not None:
            conn.row_factory = self._row_factory
        return conn

    def _checkout(self) -> sqlite3.Connection:
        """The calling thread's connection, marked in use until ``_checkin``."""
        # current_thread(), not get_ident(): it lists a thread threading did not start in
        # threading.enumerate(), so _prune_dead does not take it for an ended one.
        ident = threading.current_thread().ident
        conn = getattr(self._local, "conn", None)
        with self._lock:
            self._prune_dead()
            # Not ours any more when close() has run since it was opened.
            if conn is not None and self._conns.get(ident) is conn:
                self._in_use[conn] = self._in_use.get(conn, 0) + 1
                return conn
        conn = self._connect()
        self._local.conn = conn
        with self._lock:
            # An entry under this ident belongs to a thread that has ended (idents are
            # reused); it must not be overwritten unclosed.
            stale = self._conns.get(ident)
            if stale is not None:
                self._discard(ident, stale)
            self._conns[ident] = conn
            self._in_use[conn] = self._in_use.get(conn, 0) + 1
        return conn

    def _checkin(self, conn: sqlite3.Connection) -> None:
        with self._lock:
            left = self._in_use.get(conn, 0) - 1
            if left > 0:
                self._in_use[conn] = left
                return
            self._in_use.pop(conn, None)
            if self._retired.pop(conn, None) is not None:
                _close_quietly(conn)
                self._idle.notify_all()

    def _get_conn(self) -> sqlite3.Connection:
        """Get or create the connection for the current thread."""
        conn = self._checkout()
        self._checkin(conn)
        return conn

    def _call(self, method: str, *args) -> sqlite3.Cursor:
        conn = self._checkout()
        try:
            cursor = conn.cursor(_PoolCursor)
        except BaseException:
            self._checkin(conn)
            raise
        cursor._release = functools.partial(self._checkin, conn)
        try:
            getattr(cursor, method)(*args)
        except BaseException:
            cursor._finish()
            raise
        return cursor

    # ── sqlite3.Connection interface (read-only subset) ──────────

    def execute(self, sql: str, parameters=()) -> sqlite3.Cursor:
        """Execute SQL on the current thread's connection."""
        return self._call("execute", sql, parameters)

    def executemany(self, sql: str, seq_of_parameters) -> sqlite3.Cursor:
        """Bulk-execute SQL on the current thread's connection.

        Used to populate per-thread TEMP tables (e.g. catalog browse filter
        sets) without 30k single INSERTs. TEMP writes are allowed even though the
        main database is opened ``?mode=ro`` — temp tables live in a separate
        connection-private schema.
        """
        return self._call("executemany", sql, seq_of_parameters)

    @property
    def row_factory(self):
        return self._row_factory

    @row_factory.setter
    def row_factory(self, value):
        self._row_factory = value
        # Update current thread's connection if it exists
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            conn.row_factory = value

    def close(self):
        """Close all per-thread connections and reset state.

        Idle connections close at once; one still in use closes when its last
        cursor is done. Waits (at most ``CLOSE_WAIT_SECONDS``) for other threads'
        cursors, never for the calling thread's own. New calls open new connections.
        """
        me = threading.current_thread().ident
        with self._lock:
            # Never iterate self._retired here: a dropped cursor's release may pop from it.
            others = []
            for ident, conn in self._conns.items():
                self._discard(ident, conn)
                if ident != me and conn in self._retired:
                    others.append(conn)
            self._conns.clear()
            # Reset thread-local storage so new connections can be created
            self._local = threading.local()
            deadline = time.monotonic() + self.CLOSE_WAIT_SECONDS
            while any(conn in self._retired for conn in others):
                left = deadline - time.monotonic()
                if left <= 0:
                    logger.warning("ThreadLocalConnection.close: a query is still being read; "
                                   "its connection closes when the reader is done")
                    break
                self._idle.wait(left)

    def __bool__(self):
        """Truthy — allows `if self._conn:` availability checks to pass."""
        return True


def sqlite_file_uri(path, query: str = "mode=ro") -> str:
    """The SQLite ``file:`` URI for ``path``, with ``query`` (e.g. ``"mode=ro"``) after it.

    Every run-time site that opens a sidecar with ``uri=True`` builds its URI here; never by
    hand (``tests/test_sqlite_file_uri.py`` fails a ``"file:..."`` literal elsewhere). In a URI
    ``?`` starts the query, ``#`` the fragment and ``%HH`` is decoded, so a folder named
    ``a#b`` was cut at ``#`` (the query with ``mode=ro`` in it went too, and SQLite created an
    empty database at the cut path) and ``c%41d`` was read as ``cAd``: every sidecar under such
    a folder reported "unavailable".

    Only those three are escaped, ``%`` first so the other two escapes are not escaped again.
    The path is otherwise passed exactly as the caller prepared it (raw, ``as_posix()``,
    ``resolve()``...), so every path that opened before opens the same file now. A rewrite to
    ``Path.as_uri()`` would be fuller, but it gives ``file:///C:/...`` and, for a network
    share, ``file://server/...``: different strings handed to SQLite on Windows, which no test
    here can run.
    """
    text = os.fspath(path)
    text = text.replace("%", "%25").replace("#", "%23").replace("?", "%3F")
    return f"file:{text}?{query}" if query else f"file:{text}"
