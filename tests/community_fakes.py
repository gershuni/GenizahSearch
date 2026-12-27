# -*- coding: utf-8 -*-
"""A stand-in for the community database, for the tests of the desktop's Community tab.

``Db`` answers what the program asks of the Supabase client (``table(...).select().eq()...execute()``,
``rpc``) from rows in memory, and does the writes to them. It keeps every request with the thread that made it;
``hold()`` makes requests wait until ``release()``, and a table in ``broken`` gives no answer. ``mine_only``: a
write to a row of anybody else changes nothing, as the database's own rules have it.

No test reaches the real database: ``refuse_real_clients`` makes the libraries' own client raise.
"""
from __future__ import annotations

import copy
import itertools
import threading
from types import SimpleNamespace

ME, OTHER, THIRD = 'u-reader', 'u-other', 'u-third'
MS_A, MS_B, MS_C, MS_D = (f'9900000000{n}0205171' for n in range(1, 5))
NAMES = {MS_A: 'T-S A1.1', MS_B: 'T-S B2.2', MS_C: 'ENA 3.3', MS_D: 'Ms. Heb. d. 4'}
PEOPLE = [{'id': ME, 'full_name': 'Ruth Example', 'username': 'ruth', 'affiliation': 'A Library'},
          {'id': OTHER, 'full_name': 'Dan Example', 'username': 'dan', 'affiliation': ''},
          {'id': THIRD, 'full_name': 'Noa Example', 'username': 'noa', 'affiliation': ''}]
#: The column that says whose a row is.
OWNER = {'discoveries': 'user_id', 'corrections': 'author_id', 'comments': 'author_id', 'fragment_joins': 'user_id',
         'published_joins': 'user_id'}
#: What the database puts in a new row by itself.
DEFAULTS = {'discoveries': {'is_hidden': False, 'is_pinned': False, 'status': 'active', 'upvotes': 0}}
HANG_S = 3


def refuse_real_clients(monkeypatch) -> None:
    """Nothing may make a client of the real database, nor read an address of it."""
    def refuse(*_a, **_k):
        raise AssertionError('a test asked for a real client')
    import supabase
    from desktop import supabase_corrections_client
    from shared import supabase_provider
    monkeypatch.setattr(supabase, 'create_client', refuse)
    monkeypatch.setattr(supabase_corrections_client, 'create_client', refuse, raising=False)
    for name in ('get_client', 'create_client'):
        if hasattr(supabase_provider, name):
            monkeypatch.setattr(supabase_provider, name, refuse)


class _Not:
    def __init__(self, query):
        self._query = query

    def in_(self, column, values):
        return self._query.where(lambda row: row.get(column) not in values)

    def is_(self, column, _null):
        return self._query.where(lambda row: row.get(column) is not None)


class _Query:
    def __init__(self, db, table):
        self._db, self._table, self._tests = db, table, []
        self._act, self._values, self._columns, self._minimal = 'select', None, None, False
        self._sorted, self._from, self._to = None, 0, None

    def where(self, test):
        self._tests.append(test)
        return self

    @property
    def not_(self):
        return _Not(self)

    def select(self, columns='*', count=None):
        self._columns = None if columns == '*' else [c.strip() for c in columns.split(',')]
        return self

    def eq(self, column, value): return self.where(lambda row: row.get(column) == value)
    def neq(self, column, value): return self.where(lambda row: row.get(column) != value)
    def in_(self, column, values): return self.where(lambda row: row.get(column) in values)

    def order(self, column, desc=False):
        self._sorted = self._sorted or (column, desc)
        return self

    def limit(self, most):
        self._to = most
        return self

    def range(self, start, end):
        self._from, self._to = start, end + 1
        return self

    def _write(self, act, values, returning):
        self._act, self._values, self._minimal = act, values, 'minimal' in str(returning).lower()
        return self

    def insert(self, values, returning=None): return self._write('insert', values, returning)
    def update(self, values, returning=None): return self._write('update', values, returning)
    def delete(self, returning=None): return self._write('delete', None, returning)

    def execute(self):
        self._db.answer(f'{self._act} {self._table}')
        if self._table in self._db.broken:
            raise TimeoutError('no answer')
        rows = self._db.rows.setdefault(self._table, [])
        found = [row for row in rows if all(test(row) for test in self._tests)]
        if self._act == 'insert':
            found = [{'id': next(self._db.ids), 'created_at': '2026-12-24T10:00:00+00:00', **DEFAULTS.get(self._table, {}),
                      **self._values}]
            rows.extend(found)
        elif self._act != 'select':
            owner = OWNER.get(self._table)
            if self._db.mine_only and owner:
                found = [row for row in found if row.get(owner) == self._db.mine_only]
            for row in found:
                if self._act == 'update':
                    row.update(self._values)
                else:
                    rows.remove(row)
        if self._act != 'select':
            self._db.writes.append((self._act, self._table, copy.deepcopy(self._values), [row['id'] for row in found]))
        elif self._sorted:
            found = sorted(found, key=lambda row: str(row.get(self._sorted[0]) or ''), reverse=self._sorted[1])
        total, found = len(found), found[self._from:self._to]
        if self._columns:
            found = [{column: row.get(column) for column in self._columns} for row in found]
        return SimpleNamespace(data=[] if self._minimal else copy.deepcopy(found), count=total)


class Db:
    def __init__(self, mine_only='', **rows):
        self.rows = copy.deepcopy({'profiles': PEOPLE, **rows})
        self.broken, self.mine_only = set(), mine_only
        self.calls, self.writes = [], []
        self.functions = {}                 # rpc name -> what answers it
        self.storage = SimpleNamespace(from_=lambda _bucket: SimpleNamespace(get_public_url=lambda path: f'pictures/{path}'))
        self.ids = itertools.count(1000)
        self._gate = threading.Event()
        self._gate.set()

    def hold(self): self._gate.clear()
    def release(self): self._gate.set()

    def answer(self, what):
        self.calls.append((what, threading.current_thread()))
        if not self._gate.wait(HANG_S):
            self._gate.set()                # gave up: every later request answers at once

    def table(self, name):
        return _Query(self, name)

    def rpc(self, name, values):
        def execute():
            self.answer(f'rpc {name}')
            answer = self.functions.get(name, lambda **_v: [])(**values)
            if isinstance(answer, Exception):
                raise answer
            return SimpleNamespace(data=answer, count=None)
        return SimpleNamespace(execute=execute)

    def asked(self, what):
        return [call for call in self.calls if call[0] == what]

    def on(self, thread):
        return [what for what, asked_on in self.calls if asked_on is thread]


# --- rows ------------------------------------------------------------------------------------------

def post(id_, **more):
    return {'id': id_, 'user_id': OTHER, 'type': 'discovery', 'title': f'Post {id_}', 'content': f'Text {id_}',
            'shelfmarks': [], 'is_anonymous': False, 'is_pinned': False, 'is_hidden': False, 'status': 'active', 'upvotes': 0,
            'created_at': f'2026-11-{id_:02d}T10:00:00+00:00', **more}


def correction(id_, sys_id=MS_A, page=1, **more):
    return {'id': id_, 'author_id': OTHER, 'sys_id': sys_id, 'ie_id': None, 'shelfmark': NAMES[sys_id], 'page_number': page,
            'original_text': 'אמר רבי יוחנן\nהלכה כדברי המכריע', 'corrected_text': 'אמר רבי יהודה\nהלכה כדברי המכריע',
            'status': 'approved', 'created_at': f'2026-11-{id_:02d}T11:00:00+00:00', **more}


def note(id_, sys_id=MS_A, **more):
    return {'id': id_, 'author_id': OTHER, 'sys_id': sys_id, 'ie_id': None, 'shelfmark': '', 'page_number': 1,
            'content': f'Note {id_}', 'is_public': True, 'created_at': f'2026-11-{id_:02d}T12:00:00+00:00', **more}


def join(id_, a, b, **more):
    return {'id': id_, 'user_id': OTHER, 'fragment_a_sys_id': a, 'fragment_a_shelfmark': NAMES[a], 'fragment_b_sys_id': b,
            'fragment_b_shelfmark': NAMES[b], 'join_type': 'physical', 'notes': '',
            'created_at': f'2026-11-{id_:02d}T13:00:00+00:00', **more}


def puzzle(id_, **more):
    return {'id': id_, 'user_id': OTHER, 'title': 'A puzzle', 'notes': '', 'shelfmarks': ['T-S A1.1', 'T-S B2.2'],
            'thumbnail_path': '', 'is_published': True, 'created_at': '2026-11-02T14:00:00+00:00', **more}


def answer(id_, post_id, content='An answer', author=THIRD, **more):
    return {'id': id_, 'discovery_id': post_id, 'user_id': author, 'public_user_id': author, 'content': content,
            'is_anonymous': False, 'created_at': f'2026-12-{id_ % 28 + 1:02d}T10:00:00+00:00', **more}
