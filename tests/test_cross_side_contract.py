"""Cross-side ('other side of the leaf') contract.

total_pages<=0 must be treated as UNKNOWN (None), not a hard cap of zero
        (which dropped EVERY OR neighbor); volume_ie must be forwarded to
        get_browse_page so multi-IE manuscripts resolve the right volume.
A progress_callback must reach the query-B execute_search so a superseded
        cross-side scan is cooperatively cancellable.

Candidate.key stays a 2-tuple (sys_id, page) — volume_ie is additive, NOT in the
key (documented contract relied on by the desktop merge + existing tests).
"""

from __future__ import annotations

from shared.joins_lab import apply_cross_side, normalize_candidate


def _res(sid, page, **extra):
    d = {
        "display": {"id": sid, "shelfmark": "T-S 1", "title": "", "library_code": "CUL", "img": page},
        "uid": f"{sid}_P{page:04d}",
        "full_text": "",
    }
    d.update(extra)
    return d


class _FakeExec:
    def __init__(self, results, browse_pages=None):
        self._results = results
        self._browse = browse_pages or {}
        self.exec_kwargs = None
        self.browse_calls = []  # (sid, p_num, volume_ie)

    def execute_search(self, query_str, mode, gap, **kwargs):
        self.exec_kwargs = kwargs
        return self._results

    def get_browse_page(self, sys_id, p_num=None, **kwargs):
        self.browse_calls.append((sys_id, p_num, kwargs.get("volume_ie")))
        return self._browse.get((sys_id, p_num))

    def get_meta_for_id(self, sys_id):
        return ("T-S 1", "t")

    def get_library_for_id(self, sys_id):
        return "CUL"


# ---------------------------------------------------------------------------
# Candidate.volume_ie (additive; key unchanged)
# ---------------------------------------------------------------------------

def test_normalize_reads_volume_ie():
    c = normalize_candidate(_res("A", 3, volume_ie="v1"))
    assert c.volume_ie == "v1"


def test_key_stays_two_tuple_without_volume_ie():
    c = normalize_candidate(_res("A", 3, volume_ie="v1"))
    assert c.key == ("A", 3)  # volume_ie deliberately NOT in the dedup key


# ---------------------------------------------------------------------------
# Narrow asks the other side of the manuscripts found; Widen asks the corpus
# ---------------------------------------------------------------------------

class _Capped(_FakeExec):
    """An engine that reads the first pages of its index and no more."""

    def execute_search(self, query_str, mode, gap, **kwargs):
        rows = super().execute_search(query_str, mode, gap, **kwargs)
        only = kwargs.get("restrict_sys_ids")
        return [row for row in rows if only is None or row["display"]["id"] in only][:2]


def test_narrow_finds_a_page_past_the_engines_limit():
    ex = _Capped([_res("X", 1), _res("Y", 1), _res("Z", 1), _res("A", 4)])
    base = [normalize_candidate(_res("A", 3)), normalize_candidate(_res("B", 3))]
    assert [c.key for c in apply_cross_side(ex, base, "q", {}, "AND").candidates] == [("A", 3)]
    assert ex.exec_kwargs["restrict_sys_ids"] == {"A", "B"}


def test_widen_asks_the_whole_corpus():
    ex = _FakeExec([])
    apply_cross_side(ex, [normalize_candidate(_res("A", 3))], "q", {}, "OR")
    assert ex.exec_kwargs["restrict_sys_ids"] is None


def test_narrow_of_nothing_searches_nothing():
    ex = _FakeExec([_res("A", 4)])
    assert apply_cross_side(ex, [], "q", {}, "AND").candidates == () and ex.exec_kwargs is None


# ---------------------------------------------------------------------------
# total_pages<=0 + volume_ie forwarding
# ---------------------------------------------------------------------------

def test_total_pages_zero_does_not_clamp_or_neighbors():
    ex = _FakeExec(
        [_res("B", 3)],
        browse_pages={
            ("B", 1): {"total_pages": 0},
            ("B", 2): {"text": "x", "total_pages": 0},
            ("B", 4): {"text": "y", "total_pages": 0},
        },
    )
    mr = apply_cross_side(ex, [], "q", {}, "OR")
    pages = {c.page for c in mr.candidates if c.sys_id == "B"}
    # total_pages=0 means "unknown" → both neighbors synthesized (was: all dropped)
    assert 2 in pages and 4 in pages


def test_a_neighbor_with_no_transcription_never_has_another_pages_text():
    """get_browse_page answers a page it lacks with the one below it."""
    ex = _FakeExec(
        [_res("B", 3)],
        browse_pages={
            ("B", 1): {"total_pages": 5, "p_num": 1},
            ("B", 2): {"text": "the text of page 1", "p_num": 1, "total_pages": 5},
            ("B", 4): {"text": "y", "p_num": 4, "total_pages": 5},
        },
    )
    found = {c.page: c.full_text for c in apply_cross_side(ex, [], "q", {}, "OR").candidates}
    assert found == {2: "", 4: "y"}


def test_volume_ie_forwarded_to_get_browse_page():
    ex = _FakeExec(
        [_res("B", 3, volume_ie="vol-9")],
        browse_pages={
            ("B", 1): {"total_pages": 5},
            ("B", 2): {"text": "x", "total_pages": 5},
            ("B", 4): {"text": "y", "total_pages": 5},
        },
    )
    apply_cross_side(ex, [], "q", {}, "OR")
    assert ex.browse_calls, "expected get_browse_page calls"
    assert all(v == "vol-9" for (_s, _p, v) in ex.browse_calls)


# ---------------------------------------------------------------------------
# progress_callback forwarded to the query-B scan
# ---------------------------------------------------------------------------

def test_progress_callback_forwarded_to_execute_search():
    def sentinel(*_a, **_k):
        return None

    ex = _FakeExec([])
    apply_cross_side(ex, [normalize_candidate(_res("A", 3))], "q", {}, "AND", progress_callback=sentinel)
    assert ex.exec_kwargs is not None
    assert ex.exec_kwargs.get("progress_callback") is sentinel


def test_other_side_text_position_forwarded():
    # The other side now has its OWN Text Position; apply_cross_side forwards it.
    ex = _FakeExec([])
    apply_cross_side(ex, [normalize_candidate(_res("A", 3))], "q", {}, "AND", text_position="line_start")
    assert ex.exec_kwargs.get("text_position") == "line_start"
