"""The desktop "Multiple shelfmarks found" picker (catalogue-shelfmark plan, row G).

Shared by the Puzzle's add box, the Joins dialog's fragment B and the form of a community post,
which until now either took the first match or dropped the choice. Extracted from
``GenizahGUI.browse_load``'s ``QInputDialog`` block, numbered labels included: the
number keeps otherwise identical rows (``Gaster … Ms. 1358`` x 110) apart. Browse and
the other existing picker sites keep their own copy in this step.
"""
from PyQt6.QtWidgets import QInputDialog

from genizah_core import tr
from shared.browse_map_utils import normalize_shelfmark


def option_label(opt, idx):
    base = opt['shelfmark']
    title = (opt.get('title') or "").strip()
    if title:
        base = f"{base} | {title}"
    label = f"{idx + 1}. {base}"
    if len(label) > 60:
        label = label[:57] + "..."
    return label


def record_of_shelfmark(parent, shelfmark, shelf_map, meta_mgr):
    """The record *shelfmark* names: the map's, else the lookup's, the reader choosing where it finds several (the map
    leaves out a shelfmark that is not known to be one record's, shared/shown_shelfmark.py). None: there is none;
    '': the reader chose none."""
    found = (shelf_map or {}).get(normalize_shelfmark(shelfmark))
    if found:
        return found
    answer = meta_mgr.resolve_system_by_shelfmark(shelfmark) or {}
    if answer.get('sys_id') or not answer.get('options'):
        return answer.get('sys_id') or None
    return (pick_shelfmark_option(parent, answer['options']) or {}).get('sys_id') or ''


def pick_shelfmark_option(parent, options):
    """Let the user choose one of ``options`` (dicts with ``sys_id``/``shelfmark``/``title``).

    Returns the chosen dict, or None when the user cancels -- which is not "not found":
    callers must stop without adding anything. A single option is returned without asking.
    """
    if not options:
        return None
    if len(options) == 1:
        return options[0]
    labels = [option_label(opt, idx) for idx, opt in enumerate(options)]
    choice, ok = QInputDialog.getItem(
        parent, tr("Shelfmark"), tr("Multiple shelfmarks found. Select one:"), labels, 0, False
    )
    if not ok or choice not in labels:
        return None
    return options[labels.index(choice)]
