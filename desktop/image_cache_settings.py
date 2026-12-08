"""The "Clear image cache" row of the Settings dialog (GS-179).

``image_cache_row(parent)`` returns a row with the button and a status label. A click removes
the cached page images on a worker thread (``desktop.image_loader.clear_image_cache``: every
file not being downloaded at that moment, and the decoded images in memory) and reports what
it removed through a queued signal. Nothing is measured when the row is built: the Settings
dialog is built once at startup, and reading the folder there would delay the window.

The cap itself (``image_cache_max_mb``, 1024 MB, 0 for none) is an app setting, applied in the
background by desktop/image_cache_prune.py. ``image_cache_limit_row`` is its control, below the
button in Settings, Data (2026-12-08).
"""
from __future__ import annotations

import threading

from PyQt6.QtCore import QObject, pyqtSignal
from PyQt6.QtWidgets import QHBoxLayout, QLabel, QPushButton

from genizah_core import CURRENT_LANG, get_logger

logger = get_logger(__name__)


def _he():
    return CURRENT_LANG == 'he'


def _button_text():
    return "ניקוי מטמון התמונות" if _he() else "Clear image cache"


def _done_text(result):
    mb = (result.removed_bytes if result else 0) / (1024 * 1024)
    held = result.held_back if result else 0
    if _he():
        text = f"נמחקו {mb:.1f} MB"
        return text + (f" ({held} קבצים בשימוש נשארו)" if held else "")
    text = f"Removed {mb:.1f} MB"
    return text + (f" ({held} files in use were kept)" if held else "")


class _Bridge(QObject):
    """Carries the worker's result to the UI thread."""
    done = pyqtSignal(object)


def image_cache_row(parent=None, *, clear=None):
    """The row (a QHBoxLayout). ``clear``: what a click runs (tests pass a fake)."""
    if clear is None:
        from desktop.image_loader import clear_image_cache as clear

    row = QHBoxLayout()
    button = QPushButton(_button_text(), parent)
    button.setToolTip(
        "מוחק את תמונות הדפים השמורות במחשב; הן יורדו שוב כשיוצגו."
        if _he() else
        "Removes the page images kept on this computer; they are downloaded again when shown.")
    status = QLabel("", parent)
    bridge = _Bridge(parent)

    def finished(result):
        status.setText(_done_text(result))
        button.setEnabled(True)

    bridge.done.connect(finished)

    def work():
        try:
            result = clear()
        except Exception:
            logger.warning("Clearing the image cache failed", exc_info=True)
            result = None
        try:
            bridge.done.emit(result)
        except RuntimeError:
            logger.debug("Settings dialog gone before the image cache was cleared")

    def clicked():
        button.setEnabled(False)
        status.setText("…")
        threading.Thread(target=work, name='image-cache-clear', daemon=True).start()

    button.clicked.connect(clicked)
    row.addWidget(button)
    row.addWidget(status)
    row.addStretch()
    row.button = button
    row.status = status
    row.bridge = bridge
    return row


LIMIT_MAX_MB = 65536       # 64 GB: the spin box's top
LIMIT_STEP_MB = 256


def _limit_label():
    return "מגבלת מטמון התמונות:" if _he() else "Image cache limit:"


def _no_limit_text():
    return "ללא מגבלה" if _he() else "No limit"


def saved_limit_mb(load=None) -> int:
    """The cap in MB as the app settings hold it (``image_cache_prune.MAX_MB_KEY``), 0 for none."""
    from desktop.image_cache_prune import DEFAULT_MAX_MB, MAX_MB_KEY
    if load is None:
        from genizah_core import load_app_config as load
    try:
        return max(0, min(LIMIT_MAX_MB, int(load().get(MAX_MB_KEY, DEFAULT_MAX_MB))))
    except Exception:
        return DEFAULT_MAX_MB


def image_cache_limit_row(parent=None, *, load=None, save=None):
    """The cap's row (a QHBoxLayout with ``row.spin``): saved as it changes, as the other settings
    are; the background pruner (desktop/image_cache_prune.py) reads it at its next pass. 0 is no
    limit. ``load`` / ``save``: the app config's (tests pass their own)."""
    from PyQt6.QtWidgets import QSpinBox
    from desktop.image_cache_prune import MAX_MB_KEY
    if save is None:
        from genizah_core import save_app_config as save

    row = QHBoxLayout()
    row.addWidget(QLabel(_limit_label(), parent))
    spin = QSpinBox(parent)
    spin.setObjectName("image_cache_limit")
    spin.setRange(0, LIMIT_MAX_MB)
    spin.setSingleStep(LIMIT_STEP_MB)
    spin.setSuffix(" MB")
    spin.setSpecialValueText(_no_limit_text())
    spin.setValue(saved_limit_mb(load))
    spin.setToolTip(
        "כשהמטמון גדל מעבר לכך, התמונות שלא הוצגו זמן רב נמחקות ברקע. 0: ללא מגבלה."
        if _he() else
        "When the cache grows past this, the images not shown for longest are removed in the "
        "background. 0: no limit.")
    spin.valueChanged.connect(lambda mb: save({MAX_MB_KEY: int(mb)}))
    row.addWidget(spin)
    row.addStretch()
    row.spin = spin

    def refresh():
        """The saved cap again, without saving it back (Settings calls it each time it opens: the
        dialog is built once, and Cancel restores the setting but not the spin box)."""
        spin.blockSignals(True)
        spin.setValue(saved_limit_mb(load))
        spin.blockSignals(False)

    row.refresh = refresh
    return row
