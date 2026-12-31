# -*- coding: utf-8 -*-
"""The connected-fragments (joins) lookup never runs on the web event loop.

``fetch_connected_fragments`` does synchronous Supabase HTTP (fragment_joins +
profiles) and SQLite work. uvicorn runs one worker, so a call on the loop
stalls every other visitor for as long as Supabase takes. Two sites called it
directly: the /browse metadata panel's "Related Fragments" block (inside the
sync ``update_content``) and the Fragment Puzzle's "Add from joins" handler.
The Joins dialog also ran three community-puzzle PostgREST reads inline in its
``async def load_content``.

Now:
  * /browse reads the joins cache synchronously (``peek_connected_fragments``)
    and, on a miss, fills a placeholder slot later through
    ``load_connected_fragments_into`` (``run.io_bound`` + staleness guards),
    scheduled with ``background_tasks.create``;
  * the puzzle handler awaits ``run.io_bound(fetch_connected_fragments, ...)``;
  * the dialog's community reads live in a sync helper awaited via
    ``run.io_bound``.
"""

import ast
from pathlib import Path

import pytest

joins_panel = pytest.importorskip('web.components.joins_panel')

REPO_ROOT = Path(__file__).resolve().parent.parent
WEB = REPO_ROOT / 'web'
BROWSE = WEB / 'pages' / 'browse.py'
JOINS_PANEL = WEB / 'components' / 'joins_panel.py'
IO_BOUND_NAMES = {'io_bound', 'bounded_io_bound'}


# ---------------------------------------------------------------------------
# AST helpers
# ---------------------------------------------------------------------------

def _parents(tree):
    parents = {}
    for node in ast.walk(tree):
        for child in ast.iter_child_nodes(node):
            parents[child] = node
    return parents


def _nearest_function(node, parents):
    cur = parents.get(node)
    while cur is not None:
        if isinstance(cur, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            return cur
        cur = parents.get(cur)
    return None


def _name(expr):
    if isinstance(expr, ast.Name):
        return expr.id
    if isinstance(expr, ast.Attribute):
        return expr.attr
    return None


def _direct_fetch_calls(source):
    """Calls whose callee IS fetch_connected_fragments (not an io_bound argument)."""
    tree = ast.parse(source)
    return sorted(node.lineno for node in ast.walk(tree)
                  if isinstance(node, ast.Call) and _name(node.func) == 'fetch_connected_fragments')


def test_fetch_connected_fragments_is_never_called_directly_in_web():
    hits = []
    for path in sorted(WEB.rglob('*.py')):
        for line in _direct_fetch_calls(path.read_text(encoding='utf-8')):
            hits.append('%s:%d' % (path.relative_to(REPO_ROOT).as_posix(), line))
    assert hits == [], (
        "fetch_connected_fragments is called directly (blocking Supabase I/O on the "
        "event loop). Pass it to run.io_bound instead: %r" % hits)


@pytest.mark.parametrize('snippet,expected', [
    ("def f():\n    data = fetch_connected_fragments(document_id='1')\n", 1),
    ("async def f():\n    data = fetch_connected_fragments(document_id='1')\n", 1),
    ("async def f():\n    data = jp.fetch_connected_fragments(document_id='1')\n", 1),
    ("async def f():\n    data = await run.io_bound(fetch_connected_fragments, document_id='1')\n", 0),
    ("async def f():\n    data = await bounded_io_bound(sem, fetch_connected_fragments, document_id='1')\n", 0),
])
def test_direct_fetch_detector_fires_on_synthetic_code(snippet, expected):
    """Regression guard, green before and after: proves the detector can fail."""
    assert len(_direct_fetch_calls(snippet)) == expected


# ---------------------------------------------------------------------------
# Joins dialog: no blocking PostgREST call inside async code
# ---------------------------------------------------------------------------

def _async_execute_calls(source):
    tree = ast.parse(source)
    parents = _parents(tree)
    return sorted((n.lineno, _nearest_function(n, parents).name) for n in ast.walk(tree)
                  if isinstance(n, ast.Call) and _name(n.func) == 'execute'
                  and isinstance(_nearest_function(n, parents), ast.AsyncFunctionDef))


def test_joins_dialog_has_no_blocking_supabase_execute_in_async_code():
    hits = _async_execute_calls(JOINS_PANEL.read_text(encoding='utf-8'))
    assert hits == [], (
        "Blocking PostgREST .execute() inside an async def in joins_panel.py; move it "
        "into a sync helper awaited via run.io_bound: %r" % hits)


def _community_fetch_uses(source):
    """(direct calls, io_bound-argument uses) of _fetch_community_puzzle_joins.

    The execute() guard above only proves the reads left the async body; it
    cannot tell whether the sync helper is then awaited through run.io_bound
    or called inline on the loop. This pins the call site itself.
    """
    tree = ast.parse(source)
    parents = _parents(tree)
    direct, offloaded = [], []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and _name(node.func) == '_fetch_community_puzzle_joins':
            direct.append(node.lineno)
        elif isinstance(node, (ast.Name, ast.Attribute)) and _name(node) == '_fetch_community_puzzle_joins':
            parent = parents.get(node)
            if (isinstance(parent, ast.Call) and _name(parent.func) in IO_BOUND_NAMES
                    and node in parent.args
                    and isinstance(parents.get(parent), ast.Await)):
                offloaded.append(node.lineno)
    return sorted(direct), sorted(offloaded)


def test_joins_dialog_awaits_the_community_reads_through_io_bound():
    direct, offloaded = _community_fetch_uses(JOINS_PANEL.read_text(encoding='utf-8'))
    assert direct == [], (
        "_fetch_community_puzzle_joins is called inline (blocking PostgREST on the "
        "event loop) at lines %r; await run.io_bound(_fetch_community_puzzle_joins, ...)" % direct)
    assert offloaded, "the Joins dialog must await _fetch_community_puzzle_joins via run.io_bound"


@pytest.mark.parametrize('snippet,direct,offloaded', [
    ("async def f():\n    rows = _fetch_community_puzzle_joins(d) or []\n", 1, 0),
    ("async def f():\n    rows = await run.io_bound(_fetch_community_puzzle_joins, d) or []\n", 0, 1),
    # referenced but not awaited: not counted as offloaded
    ("async def f():\n    fut = run.io_bound(_fetch_community_puzzle_joins, d)\n", 0, 0),
])
def test_community_fetch_detector(snippet, direct, offloaded):
    """Regression guard, green before and after: proves the call-site pin can fail."""
    d, o = _community_fetch_uses(snippet)
    assert (len(d), len(o)) == (direct, offloaded)


@pytest.mark.parametrize('snippet,expected', [
    ("async def f():\n    c.table('x').select('*').execute()\n", 1),
    ("def f():\n    c.table('x').select('*').execute()\n", 0),
    ("async def f():\n    def g():\n        return c.table('x').select('*').execute()\n    await run.io_bound(g)\n", 0),
])
def test_execute_detector_fires_on_synthetic_code(snippet, expected):
    """Regression guard, green before and after: proves the detector can fail."""
    assert len(_async_execute_calls(snippet)) == expected
