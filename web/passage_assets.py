# -*- coding: utf-8 -*-
"""Fail-closed asset-state source for passage-matching parallels search
Modeled on ``web/discovery_assets.py``'s flag-AND-readiness
contract -- mirror it, don't reinvent -- but simplified because
``shared/passage_index.py::open_index`` already IS the fail-closed artifact
validator (exact manifest, layout version, normalizer version, bit budgets,
byte order, CSR sanity, declared-vs-actual file sizes). This module does not
duplicate that; it gates it behind the feature flag and exposes the two
things the rest of the web app asks about the passage index:

  1. "Is passage-matching parallels search available right now?"
        -> ``passage_available()``
  2. "Give me a CompositionSearcher-shaped wrapper over it, or None."
        -> ``get_passage_searcher(text_fetcher)``

The index lives in a repo-root ``passage_index/current/`` directory by
default -- gitignored, multi-GB, machine-local (built by the Phase
141-143 build tooling, never shipped in the repo or the installer; see
``docs/specs/passage-matching-algorithm.md``). ``GENIZAH_PASSAGE_DATA_DIR``
overrides the directory (dev/CI-only), read ONCE at import -- mirrors
``web/discovery_assets.py``'s ``GENIZAH_DISCOVERY_DATA_DIR`` exactly, so a
later ``os.environ`` mutation in-process has no effect; tests instead
monkeypatch this module's ``PASSAGE_DATA_DIR`` attribute directly.

``load_passage_state()`` is called ONCE at startup from ``web/main.py``,
mirroring the ``load_discovery_state()`` / ``load_atlas_state()`` wiring
points. Fail-closed: ANY failure (directory absent, manifest missing or
malformed, a layout/normalizer/schema mismatch, a declared count that
disagrees with an actual file size -- the full list is
``shared/passage_index.py::open_index``'s own docstring) leaves the module
state unready with no traceback ever escaping this function, so
``passage_available()`` reads False and the method selector on
``web/pages/parallels.py`` (and the ``method='passage'`` branch of
``POST /api/parallels``) hide/reject cleanly.
"""
from __future__ import annotations

import logging
import os
import threading
from dataclasses import dataclass
from typing import Optional, TYPE_CHECKING

from web.feature_flags import (PASSAGE_MULTI_WITNESS_ENABLED,
                               PASSAGE_PARALLELS_ENABLED)

if TYPE_CHECKING:
    from shared.passage_parallels import PageTextFetcher

logger = logging.getLogger(__name__)

# Repo-root passage_index/current/ -- deliberately OUTSIDE web/static/ (same
# posture as discovery_data/ and atlas_data/): a multi-GB gitignored asset
# must never become reachable through the public /static mount.
_DEFAULT_PASSAGE_DATA_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "passage_index", "current",
)

# DEV/CI-ONLY directory override, read ONCE at import (mirrors
# web/discovery_assets.py::GENIZAH_DISCOVERY_DATA_DIR / DISCOVERY_DATA_DIR
# exactly). Widens no trust boundary -- it selects WHICH directory is read;
# shared.passage_index.open_index still applies its full fail-closed
# contract to whatever it finds there.
_PASSAGE_DATA_DIR_ENV = "GENIZAH_PASSAGE_DATA_DIR"
PASSAGE_DATA_DIR = (
    os.environ.get(_PASSAGE_DATA_DIR_ENV, "").strip() or _DEFAULT_PASSAGE_DATA_DIR
)


@dataclass
class _PassageState:
    ready: bool = False
    index: Optional[object] = None  # shared.passage_index.PassageIndex


_state = _PassageState()
_lock = threading.Lock()


def load_passage_state() -> bool:
    """Open + validate the passage index ONCE at startup -- but ONLY when
    ``PASSAGE_PARALLELS_ENABLED`` is on.

    The flag is checked FIRST, before anything
    else runs. A disabled deployment gets ZERO filesystem/mmap footprint
    from this module: ``shared.passage_index.open_index`` memory-maps
    multi-GB files (``gram_offsets.bin``, ``postings.bin``, ``streams.bin``,
    ``records.bin``) and reads real bytes during its own validation (CSR
    sanity checks touch the first and last CSR entries), which defeats the
    flag's entire operational purpose on a memory-constrained production
    host -- this project has a recorded precedent
    (docs/OPEN_ISSUES.md) of a 7.8 GB index getting evicted on a 15.8 GB
    host by just a 1.4 GB read/write; unconditionally mapping a similarly
    large passage index while the feature is supposed to be OFF is the same
    class of incident. Previously ``open_index`` ran regardless of the flag
    and only ``passage_available()`` (a SEPARATE, later check) ANDed it in
    -- the mapping itself, and its I/O, had already happened by then.

    When the flag is on, ``shared.passage_index.open_index`` IS the
    fail-closed validator and is documented to return ``None`` -- never
    raise -- on anything it does not fully recognise. The ``except
    Exception`` below is a defensive belt matching the discovery loader's
    posture (nothing escapes startup load), not a sign that ``open_index``
    is expected to raise.

    Safe to call more than once (a rebuild + restart, a flag flip, or a test
    re-point of ``PASSAGE_DATA_DIR``) -- it atomically replaces the module
    state under a lock, mirroring
    ``web/discovery_assets.py::load_discovery_state()``.
    """
    global _state
    if not PASSAGE_PARALLELS_ENABLED:
        with _lock:
            _state = _PassageState(ready=False, index=None)
        logger.info(
            "Passage index load skipped: PASSAGE_PARALLELS_ENABLED is off "
            "-- the index directory is never even opened."
        )
        return False

    from shared.passage_index import open_index  # local import: keep this a light web/ import
    try:
        idx = open_index(PASSAGE_DATA_DIR)
    except Exception:
        logger.info(
            "Passage index not loaded (fail-closed): unexpected exception "
            "opening the index directory (path withheld; see "
            "GENIZAH_PASSAGE_DATA_DIR / PASSAGE_DATA_DIR)."
        )
        idx = None

    new_state = _PassageState(ready=idx is not None, index=idx)
    with _lock:
        _state = new_state
    if not new_state.ready:
        logger.info(
            "Passage index not loaded (fail-closed) -- passage-matching "
            "parallels search hides cleanly."
        )
    return new_state.ready


def passage_available() -> bool:
    """The ONE predicate any future passage-matching surface must gate on.

    True only when ``PASSAGE_PARALLELS_ENABLED`` is ON AND the index loaded
    successfully at startup -- mirrors
    ``web/discovery_assets.py::discovery_available()`` exactly: the flag
    alone is necessary but NOT sufficient.
    """
    return bool(PASSAGE_PARALLELS_ENABLED and _state.ready)


def passage_multi_witness_available() -> bool:
    """The ONE predicate for multi-witness passage search.

    ANDs its own flag with ``passage_available()`` rather than replacing it:
    there is nothing to fan a witness list out over without a loaded index,
    and gating the costlier capability separately is what lets
    single-witness passage stay broadly on while the fan-out is validated.
    """
    return bool(PASSAGE_MULTI_WITNESS_ENABLED and passage_available())


def get_passage_searcher(text_fetcher: "PageTextFetcher",
                         preset: str = 'widest-40',
                         length: str = 'normal',
                         depth: str = 'normal',
                         render_cap: int | None = None,
                         stage: int = 0):
    """A fresh ``PassageSearcher``, or ``None`` when unavailable.

    `stage` picks one search of a staged length (`compose_stages`): 0, the
    default, is the search every caller has always run -- for 'very_short'
    that is the 'short' search -- and 1 is its second search
    (web/pages/parallels_stages.py). An ordinary length has only stage 0.

    Reads the flag and the loaded-index snapshot together, so there is no
    gap between "is it available" and "construct it" for a caller to get
    wrong -- the searcher is simply never constructed when the index is
    unavailable (fail-closed), matching every other passage-matching gate in
    this project.

    Construction itself does no I/O (the index is already open/mmap'd), so a
    fresh instance per request/search is intentional and cheap -- it needs
    no singleton lifecycle, no invalidation-on-rebuild story, nothing to get
    stale.
    """
    if not PASSAGE_PARALLELS_ENABLED:
        return None
    idx = _state.index
    if idx is None:
        return None
    from shared.passage_parallels import PassageSearcher  # local: shared/ stays import-light for web/
    from shared.passage_policy import compose_stages
    # widest-40 (density_scale 1.8), chosen from two
    # live GUI case studies graded row-by-row: at the old default
    # (standard-40, 1.0) the Yom Shabbaton query surfaced 13 of his 28
    # verified manuscripts; at 1.8, 26 of 28 -- one behind the incumbent's
    # recall at ~74% precision vs its 49%, in 0.6s vs minutes. 2.0 is the
    # measured cliff (265 manuscripts returned, still 26/28). The preset's
    # docstring in shared/passage_policy.py carries the full numbers. The
    # web surface opts in HERE, deliberately: DEFAULT_POLICY stays
    # standard-40 so evaluation tooling keeps choosing its policy
    # explicitly. A user-facing control for this knob is planned (146A).
    # `preset` is the page's Match-width control, `length` its
    # Passage-length control, and `depth` its Search-depth control (three
    # measured axes: how far a copy may drift, how short a
    # shared passage counts, and how much of the corpus the query may look
    # at -- the default posting budget admits <5% of a long composition's
    # postings, see DEPTH_PROFILES in shared/passage_policy.py). widest-40
    # + normal + normal stays the default. An unknown name raises inside
    # compose() -- fail loudly, never silently fall back to different
    # settings.
    # render_cap: None keeps the searcher's own default (the API's
    # 200-group envelope contract); the page passes 0 for UNCAPPED
    # (its display layer batches, its export layer has
    # its own 5,000-row bound).
    # One constructor call, not two: a second kwarg added to
    # PassageSearcher had to be remembered in both branches (workflow
    # review). render_cap is simply omitted when the caller did not
    # ask for one, so the searcher's own default still applies.
    kwargs = {} if render_cap is None else {'render_cap': render_cap}
    searcher = PassageSearcher(index=idx, text_fetcher=text_fetcher,
                               policy=compose_stages(preset, length, depth)[stage],
                               **kwargs)
    from web.research_jobs import IsolatedEngine
    if isinstance(text_fetcher, IsolatedEngine):
        return IsolatedEngine(searcher, 'passage', options={
            'path': str(PASSAGE_DATA_DIR), 'preset': preset, 'length': length,
            'depth': depth, 'render_cap': render_cap, 'stage': stage,
        })
    return searcher
