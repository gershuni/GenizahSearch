# -*- coding: utf-8 -*-
"""Desktop Joins Lab "other side of the leaf" -- the REAL CrossSideWorker call site.

The worker composed the other side's query string, then handed apply_cross_side() the
SideQuery object instead. SearchEngine.execute_search runs strip_search_diacritics() on
its query, so that raised TypeError, and _DesktopSearchExecutor's `except Exception:
return []` swallowed it: on desktop, Narrow always emptied the results and Widen never
added a page. The contract tests could not see it -- their fake executor accepts any
object. The executor here rejects non-strings the way the real engine does.

When the pane starts it, stops it and drops a late answer: tests/test_desktop_joins_pane.py;
that a worker given up is kept until it has finished:
tests/test_join_workbench_worker_lifetime_qt.py.
"""
import pytest

pytestmark = pytest.mark.gui  # imports PyQt6 (QThread): gui bucket only

from shared.joins_lab import BuilderRow, SideQuery, normalize_candidate  # noqa: E402
from desktop.joins_workers import CrossSideWorker  # noqa: E402

SID = "990000000010205171"


def _res(page):
    return {
        "display": {"id": SID, "shelfmark": "T-S 1", "title": "", "library_code": "CUL",
                    "img": page},
        "uid": f"{SID}_P{page:04d}",
        "full_text": "",
    }


class _StrictExec:
    """Behaves like SearchEngine: the query must be a string."""

    def __init__(self, b_results):
        self.b_results = b_results
        self.calls = []

    def execute_search(self, query_str, mode, gap, **kwargs):
        if not isinstance(query_str, str):
            raise TypeError(f"expected string, got {type(query_str).__name__}")
        self.calls.append((query_str, kwargs))
        return list(self.b_results)

    def get_browse_page(self, sys_id, p_num=None, **kwargs):
        return {"total_pages": 10, "text": "", "p_num": p_num}


def _run(worker):
    got = []
    worker.done.connect(got.append)
    worker.run()  # synchronously, on this thread: the call site under test
    return got


def _worker(executor, combine, b_term="אבגד"):
    base = [normalize_candidate(_res(3))]
    b_side = SideQuery(rows=(BuilderRow(term=b_term),))
    return CrossSideWorker(executor, base, b_side, {}, combine, None)


def test_narrow_keeps_base_page_whose_neighbour_matches_side_b():
    ex = _StrictExec([_res(4)])            # B matches page 4; base page is 3 -> neighbours
    got = _run(_worker(ex, "AND"))
    assert ex.calls, "side B was never searched"
    assert isinstance(ex.calls[0][0], str) and "אבגד" in ex.calls[0][0]
    assert len(got) == 1
    assert [c.page for c in got[0].candidates] == [3]


def test_narrow_drops_base_page_without_matching_neighbour():
    ex = _StrictExec([_res(9)])
    got = _run(_worker(ex, "AND"))
    assert len(got) == 1 and list(got[0].candidates) == []


def test_widen_adds_the_neighbour_of_a_side_b_hit():
    ex = _StrictExec([_res(8)])
    got = _run(_worker(ex, "OR"))
    pages = sorted(c.page for c in got[0].candidates)
    assert 3 in pages and (7 in pages or 9 in pages), pages


def test_side_b_text_position_is_forwarded():
    ex = _StrictExec([])
    _run(_worker(ex, "AND"))
    assert "text_position" in ex.calls[0][1]


def test_the_missing_words_are_searched_in_the_manuscripts_asked_for():
    from types import SimpleNamespace

    from desktop.joins_workers import FillThread
    asked = []
    engine = SimpleNamespace(search_torn_lines=lambda places, **more: asked.append((places, more)) or [])
    for among in (None, {SID}):
        FillThread(engine, ["p"], {"gap": 2}, "own", [SID], among).run()
        places, more = asked[-1]
        assert (places, more["also"], more["gap"], more["restrict_sys_ids"]) == (["p"], [SID], 2, among)


def test_cancelled_worker_does_not_emit():
    ex = _StrictExec([_res(4)])
    w = _worker(ex, "AND")
    w.cancel()
    assert _run(w) == []


def test_cancel_stops_the_underlying_engine_scan():
    """P2: the engine only stops when its progress_callback raises InterruptedError."""
    ex = _StrictExec([_res(4)])
    w = _worker(ex, "AND")
    _run(w)
    cb = ex.calls[0][1].get("progress_callback")
    assert callable(cb), "no progress_callback reached the engine"
    cb(1, 10)                      # not cancelled: harmless
    w.cancel()
    with pytest.raises(InterruptedError):
        cb(2, 10)


# --- Widen synthesis stops when cancelled --------------------------------------------------------------

def test_widen_synthesis_stops_when_cancelled():
    """The OR loop honours the same callback the engine scan does."""
    from shared.joins_lab import apply_cross_side

    b_hits = [_res(p) for p in (2, 5, 8, 11)]

    class _Counting(_StrictExec):
        browse = 0

        def get_browse_page(self, sys_id, p_num=None, **kwargs):
            _Counting.browse += 1
            return super().get_browse_page(sys_id, p_num, **kwargs)

        def get_meta_for_id(self, sid):
            return ("T-S 1", "")

        def get_library_for_id(self, sid):
            return "CUL"

    state = {"calls": 0}

    def cb(i, total=None):
        state["calls"] += 1
        if state["calls"] > 1:       # let the engine scan run, stop in synthesis
            raise InterruptedError("superseded")

    ex = _Counting(b_hits)
    base = [normalize_candidate(_res(20))]
    res = apply_cross_side(ex, base, "אבגד", {}, "OR", None, progress_callback=cb)
    assert "(stopped)" in res.note
    assert len(res.candidates) < 1 + 2 * len(b_hits)


def test_keeping_a_worker_adds_no_quit_step():
    """A kept worker is neither waited for nor terminated by the keeper: a replace on the
    UI thread must not wait for the worker it gives up, and terminate() can kill a thread
    inside a lock. The exit has its own single bounded step,
    desktop.qthread_exit.settle_running_threads, pinned by
    tests/test_kept_qthreads_exit_cleanly.py."""
    import ast
    import inspect
    import textwrap
    import desktop.gui_threads as gt

    def attrs(fn):   # code only: the docstring may say why there is no quit step
        tree = ast.parse(textwrap.dedent(inspect.getsource(fn)))
        return {n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute)}

    for fn in (gt._keep_until_finished, gt._retire_worker):
        assert not {"aboutToQuit", "wait", "terminate"} & attrs(fn), fn.__name__


def test_a_refused_other_side_says_why_and_leaves_this_side():
    """A star shape the engine does not search yet is a message, not an empty side."""
    from shared.responsa_match import ResponsaQueryRefused

    class _Refusing(_StrictExec):
        def execute_search(self, *_a, **_k):
            raise ResponsaQueryRefused("one star a word")

    w = _worker(_Refusing([]), "AND")
    said = []
    w.refused.connect(said.append)
    got = _run(w)
    assert said == ["one star a word"] and [c.page for c in got[0].candidates] == [3]


@pytest.mark.parametrize("combine", ["AND", "OR"])
def test_the_other_side_is_kept_to_the_look_alikes_too(combine):
    ex = _StrictExec([_res(4)])
    side = SideQuery(rows=(BuilderRow(term="אבגד"),))
    [merged] = _run(CrossSideWorker(ex, [normalize_candidate(_res(3))], side, {}, combine, None, among={SID}))
    assert [kwargs["restrict_sys_ids"] for _query, kwargs in ex.calls] == [{SID}]
    assert (SID, 3) in [c.key for c in merged.candidates]
