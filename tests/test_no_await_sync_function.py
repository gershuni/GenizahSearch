# -*- coding: utf-8 -*-
"""Guard for the 2026-07-30 event-loop blocking fixes.

AST guard (mirrors tests/test_no_raw_storage_access.py):
    Forbid ``await some_function()`` where ``some_function`` is defined in the
    SAME module with a plain ``def`` (not ``async def``).

    Why this is a real bug and not a style nit: Python evaluates the call first,
    so the entire synchronous body runs -- on the event loop -- and only then
    does ``await None`` raise
    ``TypeError: object NoneType can't be used in 'await' expression``.
    Every occurrence found in production was wrapped in
    ``except Exception: pass``, so the TypeError was swallowed and the pattern
    looked like it worked: the data DID load (the body ran), while the
    "deferred" loader blocked the loop and any genuine failure was invisible.

    uvicorn runs a SINGLE worker here (``ui.run`` in web/main.py, no
    ``workers=``), so a blocked loop stalls every OTHER concurrent request too --
    unrelated static assets and ``/api/*`` routes included. That is why an
    almost idle box (load average 0.03) could still serve multi-second TTFBs.

    Five occurrences existed on 2026-07-30: web/pages/corrections.py (x2),
    web/pages/home.py, the Community page, web/components/joins_panel.py.
"""

import ast
import textwrap
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parent.parent
WEB_DIR = REPO_ROOT / "web"


# --------------------------------------------------------------------------
# AST guard
# --------------------------------------------------------------------------

def _find_awaited_sync_calls(source: str):
    """Return [(lineno, name)] for ``await name()`` where name is a local sync def."""
    tree = ast.parse(source)
    sync_defs: dict[str, int] = {}
    async_defs: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef):
            sync_defs[node.name] = node.lineno
        elif isinstance(node, ast.AsyncFunctionDef):
            async_defs.add(node.name)

    violations = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Await):
            continue
        if not isinstance(node.value, ast.Call):
            continue
        func = node.value.func
        if not isinstance(func, ast.Name):
            continue
        # A name can be BOTH (e.g. redefined); only flag when no async def shadows it.
        if func.id in sync_defs and func.id not in async_defs:
            violations.append((node.lineno, func.id))
    return violations


def test_no_awaited_sync_functions_in_web():
    """No production module under web/ may await a locally-defined sync function."""
    offenders = []
    for path in sorted(WEB_DIR.rglob("*.py")):
        try:
            source = path.read_text(encoding="utf-8")
        except OSError:  # pragma: no cover - unreadable file
            continue
        for lineno, name in _find_awaited_sync_calls(source):
            offenders.append(f"{path.relative_to(REPO_ROOT)}:{lineno} await {name}()")

    assert not offenders, (
        "Found `await <sync function>()` -- the body runs ON the event loop and then "
        "raises TypeError (usually swallowed). Call it directly, or move its blocking "
        "I/O into run.io_bound and render on the loop:\n  " + "\n  ".join(offenders)
    )


def test_detector_fires_on_synthetic_violation():
    """The detector must actually catch the pattern it claims to catch."""
    bad = textwrap.dedent(
        """
        def load_data():
            return blocking_fetch()

        async def deferred():
            try:
                await load_data()
            except Exception:
                pass
        """
    )
    found = _find_awaited_sync_calls(bad)
    assert [name for _, name in found] == ["load_data"]


def test_detector_accepts_direct_call():
    """Calling the sync function without await is the fixed form."""
    good = textwrap.dedent(
        """
        def load_data():
            return blocking_fetch()

        async def deferred():
            load_data()
        """
    )
    assert _find_awaited_sync_calls(good) == []


def test_detector_accepts_awaiting_a_real_coroutine():
    """Awaiting an async def defined locally is correct and must not be flagged."""
    good = textwrap.dedent(
        """
        async def load_data():
            return await fetch()

        async def deferred():
            await load_data()
        """
    )
    assert _find_awaited_sync_calls(good) == []


def test_detector_ignores_run_io_bound_offload():
    """The off-loop form (await run.io_bound(sync_fn, ...)) is correct, not a violation."""
    good = textwrap.dedent(
        """
        def blocking():
            return 1

        async def deferred():
            data = await run.io_bound(blocking)
            return data
        """
    )
    assert _find_awaited_sync_calls(good) == []
