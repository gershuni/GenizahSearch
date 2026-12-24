# -*- coding: utf-8 -*-
"""Candidate filters (triage-state).

These tests are marked xfail/skip because the target production symbols (filter predicates
and apply_filters) are not yet implemented.  They form the failing seams that will
make green.

Design intent:
  - Filters live in a ui.dialog popover, opened by a "Filters" button
  - Filter predicates are pure functions (testable headlessly)
"""
from __future__ import annotations

import pytest


# The material filter is a Manuscript feature:
# tests/test_joins_lab_criteria.py.


@pytest.mark.xfail(
    reason="triage-state filter predicate not yet implemented",
    strict=False,
)
def test_triage_filter_not_triaged():
    """triage-state filter 'Not triaged' keeps only candidates with no verdict."""
    from shared.joins_lab import Candidate
    from web.components.candidate_grid import compute_filtered

    candidates = [
        Candidate(sys_id="990001", page=1, via_text=True),
        Candidate(sys_id="990002", page=1, via_text=True),
    ]
    triage = {"990001": "yes"}  # 990001 triaged; 990002 not
    filter_state = {
        "triage_states": ["Not triaged"],
        "text_q": "",
    }
    result = compute_filtered(candidates, filter_state, {}, triage=triage)
    assert len(result) == 1
    assert result[0].sys_id == "990002"
