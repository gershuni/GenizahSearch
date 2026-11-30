# -*- coding: utf-8 -*-
"""Stub: scale test (5000 files under 10 min).

Marked @pytest.mark.slow — excluded from the default test run.
Real implementation: shared/local_indexer.py.
"""
import pytest


@pytest.mark.slow
def test_5000_files_under_10_min():
    """Indexing 5000 files completes in under 10 minutes."""
    pytest.skip(
        "Stub — @pytest.mark.slow scale test"
    )
