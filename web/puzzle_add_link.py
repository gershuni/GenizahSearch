# -*- coding: utf-8 -*-
"""The ``/puzzle?add=`` value for a page shown on Browse or Search, and the Puzzle's reading of it.

The page is named by its place, ``<sys_id>,page:<index>`` (``:<suffix>`` added for a page in a
later volume, the volume's manifest), never by the search index's FL id for it: NLI renumbered
its image ids, and the index's locators carry the old ones (none of 33 sampled was in NLI's
current manifests, 2026-11-28). The Puzzle used such an id as it came (web/pages/puzzle.py
``auto_add``) and asked NLI for an image it no longer has. By place it takes the image at that
index of the volume's current list (``_resolve_folios``), as Browse's own NLI image does
(``/api/nli_image_by_sysid``).
"""
from __future__ import annotations

from typing import Optional

from web.joins_lab_storage import stage_fragments_for_puzzle

#: ``/puzzle?example=1``: the two parts of one sheet, torn from corner to corner (T-S NS 224.13 and 224.14), both
#: measured. What's New shows the Puzzle with them.
EXAMPLE = ('990051593790205171', '990051593800205171')


def hand_over_example() -> bool:
    """The Puzzle page that is being built opens with ``EXAMPLE``, as with a join handed to it: a puzzle that is on
    the canvas and not saved is asked about, and a saved one stays as it was."""
    return bool(stage_fragments_for_puzzle(EXAMPLE))


def puzzle_add_param(sys_id: str, p_num: Optional[int], volume_suffix: Optional[int] = 1) -> str:
    """``sys_id,page:<p_num - 1>``, with ``:<suffix>`` in a later volume, for a known page; the
    manuscript alone (its first image) when the page is not known."""
    try:
        page = int(p_num or 0)
        suffix = int(volume_suffix or 1)
    except (TypeError, ValueError):
        page, suffix = 0, 1
    if page <= 0:
        return str(sys_id)
    return f'{sys_id},page:{page - 1}' + (f':{suffix}' if suffix > 1 else '')


def parse_puzzle_add(value: str) -> tuple[str, str, int, int]:
    """``(sys_id, fl_id, page_index, suffix)`` of an ``?add=`` value: ``<sys_id>``,
    ``<sys_id>,page:<index>[:<suffix>]``, or ``<sys_id>,<FL id>`` (older links). page_index is
    -1 when no place is named; an index that does not read is 0, the first image, as before."""
    parts = value.split(',', 1)
    sys_id = parts[0].strip()
    rest = parts[1].strip() if len(parts) > 1 else ''
    if not rest.startswith('page:'):
        return sys_id, rest, -1, 1
    index, _, suffix = rest[5:].partition(':')
    try:
        page_index = int(index)
    except ValueError:
        page_index = 0
    try:
        volume = max(1, int(suffix)) if suffix else 1
    except ValueError:
        volume = 1
    return sys_id, '', page_index, volume
