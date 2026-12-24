"""The first search hit brought into sight when a result's text opens (Quick View, Browse).

A reader opening a search or parallels result used to land at the top of a long page and look
for the yellow mark. The text pane now scrolls itself so the first match sits a third of the
way down, whichever version of the text is shown. Desktop: ``desktop/widgets::scroll_to_first_match``.

The first mark is not always the hit. Quick View marks every match of the search's pattern,
which also matches inside a longer word, so it leaves an empty element (``place_hit_anchor``)
at the hit its snippet's words find (shared/snippet_hit.py). Browse marks the phrase, else
each of its words apart (``browse.highlight_text``), so its first mark may be a common word
lines before the hit: its anchor stands at the phrase, found by ``first_hit_offset``. The
scroll goes to the anchor first.

Pure functions only: the callers send ``reveal_first_hit_js`` with the client of the element
they drew the text into.
"""
from __future__ import annotations

import re
from typing import Optional

from web.hit_marks import LINE_BREAK_SIGN, phrase_spans, whole_word_spans, whole_words_first, with_pointed

#: The empty element that stands at the start of the first occurrence of the phrase.
HIT_ANCHOR_ATTR = 'data-first-hit'
HIT_ANCHOR = f'<span {HIT_ANCHOR_ATTR}></span>'

#: The marks the text panes draw for a search hit (common.css, browse.py).
HIT_MARK_SELECTOR = '.highlight-match, .highlight-term'

#: Where a long phrase is not on the page whole, runs of its first words only are tried.
_MAX_WORDS = 24


def first_hit_offset(text: str, phrase: Optional[str]) -> Optional[int]:
    """Where in *text* the search *phrase* first occurs, or None.

    The phrase as a whole first, its words across any whitespace (a line break included),
    a whole word where it stands so anywhere, as Browse marks it (hit_marks.whole_words_first).
    A parallel's matched words are not always one unbroken stretch of the page, so failing
    that, the earliest place holding the most of its words in a row as whole words -- marked
    there, as Browse marks each word -- and at least two: one common word of a long phrase
    says nothing (the pane's first mark is the fallback). A run starts and ends with a word
    Browse marks (letters or digits, not a mark like ``...``), so the anchor stands on a mark."""
    if not text or not phrase:
        return None
    words = phrase.replace(LINE_BREAK_SIGN, ' ').split()

    def _first(run, strict=False):
        spans = with_pointed(text, phrase_spans(text, [' '.join(run)], re.IGNORECASE), [' '.join(run)])
        kept = whole_word_spans(text, spans) if strict else whole_words_first(text, spans)
        return kept[0][0] if kept else None
    if not words:
        return None
    whole = _first(words)
    if whole is not None:
        return whole
    run = words[:_MAX_WORDS]
    for size in range(min(len(run), len(words) - 1), 1, -1):
        starts = [at for i in range(len(run) - size + 1)
                  if _marked(run[i]) and _marked(run[i + size - 1])
                  and (at := _first(run[i:i + size], strict=True)) is not None]
        if starts:
            return min(starts)
    return None


def _marked(word: str) -> bool:
    """Does Browse mark *word* on its own (hit_marks.phrase_marked_html: letters or digits)?"""
    return any(c.isalnum() for c in word)


def place_hit_anchor(marked_html: str, offset: Optional[int]) -> str:
    """*marked_html* with ``HIT_ANCHOR`` before the character at *offset* of the text it was
    made from. Tags count for nothing and an entity (``&amp;``) for one character, so the
    offset of the raw text finds its place in the escaped and marked one. Unchanged when
    *offset* is None or past the end."""
    if offset is None or offset < 0 or not marked_html:
        return marked_html
    count, i, end = 0, 0, len(marked_html)
    while i < end:
        if count == offset and marked_html[i] != '<':
            return marked_html[:i] + HIT_ANCHOR + marked_html[i:]
        char = marked_html[i]
        if char == '<':
            close = marked_html.find('>', i)
            i = end if close < 0 else close + 1
            continue
        if char == '&':
            semi = marked_html.find(';', i, i + 12)
            i = i + 1 if semi < 0 else semi + 1
        else:
            i += 1
        count += 1
    return marked_html


def reveal_first_hit_js(root_id: int) -> str:
    """JavaScript that brings the first hit inside element *root_id* into sight.

    The anchor first, else the first mark. It scrolls the nearest box around the hit that
    scrolls -- the text's own pane, or on a phone the dialog the text scrolls with -- and
    never the page itself. A hit already in the box's top two thirds is left where it is; one
    lower down, even in sight, would leave the rest of a long passage below the fold.

    The hit's place is read from the layout (``offsetTop``), not from the screen: a dialog
    opens from ``scale(0)``, and for as long as its animation runs every on-screen size in it
    is zero. The text may not be drawn or scrollable yet when this arrives, so it looks again
    for up to three seconds; once more after it scrolled, for a layout that moved meanwhile,
    unless the reader has scrolled since. A text not shown at all (a phone's Image tab) is
    looked at when it first is."""
    return f'''(() => {{
  const rootId = "c{int(root_id)}";
  const scrolls = (el) => {{
    const y = getComputedStyle(el).overflowY;
    return (y === "auto" || y === "scroll" || y === "overlay") && el.scrollHeight > el.clientHeight + 1;
  }};
  // The hit's top in the box's scrolled content, from the layout; else from the screen.
  const topIn = (hit, box) => {{
    let y = 0;
    for (let el = hit; el; el = el.offsetParent) {{
      y += el.offsetTop;
      if (el.offsetParent === box) return y;
      if (!el.offsetParent || !box.contains(el.offsetParent)) break;
    }}
    const b = box.getBoundingClientRect(), r = hit.getBoundingClientRect();
    const scale = box.offsetHeight ? b.height / box.offsetHeight : 0;
    return scale > 0 ? box.scrollTop + (r.top - b.top) / scale : null;
  }};
  // "seen": in the top two thirds already; {{box, at}}: scrolled; null: nothing scrolls yet.
  const place = (hit) => {{
    for (let box = hit.parentElement; box && box !== document.body && box !== document.documentElement;
         box = box.parentElement) {{
      if (!scrolls(box)) continue;
      const top = topIn(hit, box);
      if (top === null) return null;
      if (top >= box.scrollTop && top + hit.offsetHeight <= box.scrollTop + box.clientHeight * 2 / 3) return "seen";
      box.scrollTop = Math.max(0, top - box.clientHeight / 3);
      return {{box: box, at: box.scrollTop}};
    }}
    return null;
  }};
  let tries = 0, waiting = false;
  const look = () => {{
    const root = document.getElementById(rootId);
    if (root && root.offsetParent === null && !waiting && window.ResizeObserver) {{
      // Not shown (display: none above it): looked at again once it is.
      waiting = true;
      const shown = new ResizeObserver(() => {{
        if (!root.isConnected) return shown.disconnect();
        if (root.offsetParent === null) return;
        shown.disconnect();
        waiting = false;
        tries = 0;
        look();
      }});
      shown.observe(root);
      return;
    }}
    const hit = root && (root.querySelector("[{HIT_ANCHOR_ATTR}]") || root.querySelector("{HIT_MARK_SELECTOR}"));
    const done = hit && hit.offsetParent ? place(hit) : null;
    if (done === null) {{
      if (++tries < 50) setTimeout(look, 60);
      return;
    }}
    if (done !== "seen") setTimeout(() => {{
      if (hit.isConnected && done.box.scrollTop === done.at) place(hit);
    }}, 400);
  }};
  look();
}})();'''
