# -*- coding: utf-8 -*-
"""Browse's Info, filled after a read off the event loop, leaves the UI language as it found it.

Until 2026-10-20 the UI language was a process global that every page render
set (it is now per page: tests/test_web_language_per_client.py). Info on /browse
(web/pages/browse_info.py) is filled later, after an off-loop read, when another
visitor's render may be in progress. It is filled in the language captured when
the read was scheduled; the previous value must then be put back, and never be
held over an ``await``, or the other visitor's rendering runs in this visitor's language.

``using_language`` sets the language for a synchronous block and restores the
previous value on exit (also on an exception). /browse must use it rather
than a bare ``set_language``.
"""

import ast
from pathlib import Path

import pytest

translations = pytest.importorskip('web.translations')

REPO_ROOT = Path(__file__).resolve().parent.parent
BROWSE = REPO_ROOT / 'web' / 'pages' / 'browse.py'
INFO = REPO_ROOT / 'web' / 'pages' / 'browse_info.py'


@pytest.fixture
def restore_language():
    saved = translations.get_language()
    yield
    translations.set_language(saved)


def test_using_language_sets_then_restores(restore_language):
    translations.set_language('en')
    seen = []
    with translations.using_language('he'):
        seen.append(translations.get_language())
    assert seen == ['he']
    assert translations.get_language() == 'en'


def test_using_language_restores_after_an_exception(restore_language):
    translations.set_language('he')
    with pytest.raises(RuntimeError):
        with translations.using_language('en'):
            raise RuntimeError('client deleted')
    assert translations.get_language() == 'he'


def _bare_set_language_calls(source):
    return sorted(n.lineno for n in ast.walk(ast.parse(source))
                  if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
                  and n.func.id == 'set_language')


def _language_held_over_an_await(source):
    return sorted(w.lineno for w in ast.walk(ast.parse(source)) if isinstance(w, ast.With)
                  and any(isinstance(item.context_expr, ast.Call) and getattr(item.context_expr.func, 'id', '') == 'using_language'
                          for item in w.items)
                  and any(isinstance(n, ast.Await) for n in ast.walk(w)))


@pytest.mark.parametrize('path', [BROWSE, INFO], ids=lambda p: p.name)
def test_browse_never_sets_the_language_without_restoring_it(path):
    src = path.read_text(encoding='utf-8')
    assert _bare_set_language_calls(src) == [], (
        f"{path.name} calls set_language directly; a deferred render must use "
        "'with using_language(captured):' so the previous language is restored")
    assert _language_held_over_an_await(src) == []


def test_info_is_filled_in_the_language_it_was_asked_in():
    assert INFO.read_text(encoding='utf-8').count('with using_language(wanted[1]):') == 2


@pytest.mark.parametrize('snippet,bare,held', [
    ("async def f():\n    set_language(x)\n    show()\n", 1, 0),
    ("async def f():\n    with using_language(x):\n        await read()\n", 0, 1),
    ("async def f():\n    await read()\n    with using_language(x):\n        show()\n", 0, 0),
])
def test_language_detectors(snippet, bare, held):
    """Regression guard, green before and after: proves the call-site pin can fail."""
    assert len(_bare_set_language_calls(snippet)) == bare
    assert len(_language_held_over_an_await(snippet)) == held
