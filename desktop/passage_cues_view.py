# -*- coding: utf-8 -*-
"""Marked words in Composition Search's letter-level results (desktop).

The desktop's letter-level search always looks for marked words
(desktop/passage_lifecycle.py::PassageSearchAdapter passes `mark_cues`): a
word or phrase marked in the composition text with an asterisk on each side
(`*השעירים*`) is taken out of the searched text, and every row returned
carries `cue_hits`, the marked words found beside its match
(shared/passage_cues.py).

This module gives the window:

- `placeholder`: the composition box's placeholder, which in letter-level
  mode adds the one line of help on marking words (`set_placeholder`, from
  the window's letter-level options switch).
- `add_filter`: among the letter-level options, the checkbox "Show only
  parallels with a marked word nearby". It is shown only after a search that
  looked for marked words, and starts off for each search (`absorb`). It is a
  page-level rule of the view filter
  (desktop/comp_view_filter.py, `FilterState.cue_only`), so the tree and the
  Manuscript Viewer follow it together, and a manuscript stays when one of its
  pages has a marked word nearby.
- `score_icon` / `tooltip`: the score cell's icon and tooltip on a row (or a
  manuscript with such a page).
- `mark_html`: the Manuscript Viewer's highlight of the words on the page.
"""
from __future__ import annotations

import html as _html
import re

from genizah_core import tr
from shared.passage_cues import parse_cues

FILTER_LABEL = 'Show only parallels with a marked word nearby'
HINT = ('Mark a word or phrase unique to the text you are searching for *with an asterisk on '
        'each side* to single out the passages that contain it')
MARK_BLUE = "#2563eb"           # the website's blue for a marked word (its icon and _CUE_STYLE)

_CUE_STYLE = f"background-color:#dbeafe; border-bottom:2px solid {MARK_BLUE};"
_TAG_RE = re.compile(r'(<[^>]*>)')


def _rows(item) -> list:
    """The row itself and, for a manuscript or part, its pages."""
    if not isinstance(item, dict):
        return []
    return [item] + [p for p in item.get('pages') or () if isinstance(p, dict)]


def words(item) -> list:
    """The marked words found beside this row's match (or its pages'), once each."""
    seen: list = []
    for row in _rows(item):
        for entry in row.get('cue_hits') or ():
            word = entry.get('cue') if isinstance(entry, dict) else None
            if word and word not in seen:
                seen.append(word)
    return seen


def score_icon(item):
    """The score cell's icon, for a row whose cell has something to say (``tooltip``, or the
    window's count of matches across paragraphs): the website's tag for a marked word beside the
    match, a link for a match across paragraphs. The two come from different methods."""
    from desktop.widgets import icons
    if item.get('has_boundary_matches') and item.get('boundary_match_count', 0) > 0:
        return icons.icon("link")
    return icons.icon("sell", colour=MARK_BLUE)


def tooltip(item) -> str:
    found = words(item)
    return tr('Marked word nearby: {words}').format(words=', '.join(found)) if found else ''


def placeholder(letter_level: bool) -> str:
    """The composition box's placeholder: the paste prompt, and in letter-level
    mode the help on marking words below it. It takes no room of its own and
    is gone once there is text."""
    text = tr('Paste source text...')
    return f'{text}\n\n{tr(HINT)}' if letter_level else text


def set_placeholder(win, letter_level) -> None:
    box = getattr(win, 'comp_text_area', None)
    if box is not None:
        box.setPlaceholderText(placeholder(bool(letter_level)))


def add_filter(win, row) -> None:
    """The checkbox, at the end of the letter-level options row."""
    from PyQt6.QtWidgets import QCheckBox
    win.chk_comp_cues = QCheckBox(tr(FILTER_LABEL))
    win.chk_comp_cues.setVisible(False)
    win.chk_comp_cues.toggled.connect(lambda _on: win._apply_comp_tree_filters())
    row.addWidget(win.chk_comp_cues)


def absorb(win, *row_lists) -> None:
    """After a run: offer the checkbox, unticked, when it looked for marked
    words; hide it otherwise."""
    box = getattr(win, 'chk_comp_cues', None)
    if box is None:
        return
    stage = [item for name in ('comp_stage_added', 'comp_stage_filtered', 'comp_stage_evidence',
                               'comp_stage_evidence_filtered')
             for item in getattr(win, name, None) or ()]
    checked = any('cue_hits' in r for rows in row_lists + (stage,) for item in rows or ()
                  for r in _rows(item))
    box.blockSignals(True)
    box.setChecked(False)
    box.blockSignals(False)
    box.setVisible(checked)


def only(win) -> bool:
    """The filter is on (and offered)."""
    box = getattr(win, 'chk_comp_cues', None)
    return bool(box is not None and box.isChecked() and not box.isHidden())


def mark_html(html_text: str, pattern) -> str:
    """The viewer's page HTML with each marked word found there highlighted.

    `pattern` is the row's `cue_pattern`, an alternation of the page's own
    letters. Applied only to the text between tags, and not at all when it
    could touch an entity; a word the match highlight cuts in two stays as it
    is.
    """
    if not html_text or not pattern or any(c in pattern for c in '<>&;'):
        return html_text
    try:
        regex = re.compile(pattern)
    except re.error:
        return html_text
    parts = _TAG_RE.split(html_text)
    for i in range(0, len(parts), 2):      # the even parts are text, the odd ones tags
        parts[i] = regex.sub(lambda m: f"<span style='{_CUE_STYLE}'>{m.group(0)}</span>", parts[i])
    return ''.join(parts)


def source_html(html_text: str, cue_hits) -> str:
    """The composition pane's HTML with the marked words found beside this
    match (the row's `cue_hits`) highlighted."""
    found = sorted({e.get('cue') for e in cue_hits or () if isinstance(e, dict) and e.get('cue')},
                   key=len, reverse=True)
    if not found:
        return html_text
    return mark_html(html_text, '|'.join(re.escape(_html.escape(w)) for w in found))


def clean_text(text: str) -> str:
    """The composition text without its marking asterisks."""
    return parse_cues(text or '')[0]
