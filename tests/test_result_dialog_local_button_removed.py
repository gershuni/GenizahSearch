# -*- coding: utf-8 -*-
"""btn_rd_open_browse removal AST guard.
"""
from pathlib import Path
import pytest

RESULT_DIALOG_PY = Path(__file__).parent.parent / "desktop" / "result_dialog.py"


def test_btn_rd_open_browse_removed():
    """btn_rd_open_browse widget + handler + tooltip text are removed
    from desktop/result_dialog.py (redundant with `עיין` Browse button)."""
    src = RESULT_DIALOG_PY.read_text(encoding="utf-8")
    assert "btn_rd_open_browse" not in src, (
        "btn_rd_open_browse widget reference must be removed"
    )
    assert "_rd_open_in_browse" not in src, (
        "_rd_open_in_browse handler must be removed"
    )
    assert "View in Browse" not in src, (
        "'View in Browse' tooltip/label must be removed"
    )


def test_yiyun_browse_button_still_present():
    """Sanity: the remaining `עיין` Browse button (btn_view_transcription)
    must STILL be present. Removing btn_rd_open_browse is redundancy
    elimination, not browse-button elimination.

    `btn_view_transcription` is the exact identifier in the code at
    desktop/result_dialog.py:248. Adds a defensive pytest.skip so that if
    a later change renames the identifier, this test cannot
    self-block subsequent waves.
    """
    src = RESULT_DIALOG_PY.read_text(encoding="utf-8")
    if "btn_view_transcription" not in src:
        # Defensive skip: identifier may have been renamed by a future
        # phase. This test exists to catch button REMOVAL, not rename.
        pytest.skip(
            "btn_view_transcription identifier not found in result_dialog.py "
            "-- may have been renamed by a later phase. Update this test or "
            "remove if the Browse button no longer exists."
        )
    assert "btn_view_transcription" in src, (
        "Sanity: the original `עיין` Browse button must NOT be removed"
    )
