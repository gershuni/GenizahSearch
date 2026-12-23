# -*- coding: utf-8 -*-
"""The words of the search shown, in the bar that stays at the top while the results scroll.

The search form scrolls away with the page (web/pages/search.py ``search-shell``), and with it what
was searched for. The bar's last row (``results-top-row``: the page numbers, web/pages/search_results.py)
shows it from then on: the words and their mode, like a search box; a click goes back to the form with
the cursor in the box. On a phone, where only that row stays, the words take all of it.

While the form is on the screen the words are hidden: they stand in the box. Which it is, the browser
says (``WATCH_FORM_JS``) by a class on ``<html>``, not on an element the server draws: a class set
there by script goes with the element's next update. The rest is common.css (``.search-words``).
"""
from __future__ import annotations

from typing import Any, Callable, Optional, Tuple

from nicegui import ui

from web.pages.search_empty_state import MODE_NAMES, run_query_and_mode
from web.translations import tr
from web.verbatim import verbatim

#: ``search-form-away``: the form is over the top of the page (under the header, 64px).
#: ``search-count-away``: so is the count with the filters, which stay on a wider screen and scroll
#: away on a phone. An element not drawn (no results bar before a search) is not "away".
WATCH_FORM_JS = """(function () {
  var watched = [['.search-panel-container', 'search-form-away'], ['.results-header', 'search-count-away']];
  if (window._gsSearchWordsWatch) window._gsSearchWordsWatch.disconnect();
  if (!window.IntersectionObserver) return;
  var top = 64;
  var watch = window._gsSearchWordsWatch = new IntersectionObserver(function (entries) {
    entries.forEach(function (entry) {
      var box = entry.boundingClientRect;
      watched.forEach(function (pair) {
        if (entry.target.matches(pair[0])) {
          document.documentElement.classList.toggle(pair[1], box.height > 0 && box.bottom <= top + 1);
        }
      });
    });
  }, {rootMargin: '-' + top + 'px 0px 0px 0px'});
  watched.forEach(function (pair) {
    var element = document.querySelector(pair[0]);
    if (element) watch.observe(element);
  });
})();"""


def shown_words(last_run: Any, box: Optional[str], box_mode: Optional[str]) -> Tuple[str, str]:
    """The words the bar shows and their mode's name: those of the search shown (*last_run*, without a
    mode sign), whatever was typed in the box since. Results whose run is not known (an old history
    entry) are shown under the box as it was restored."""
    words, mode = run_query_and_mode(last_run)
    if not words:
        words, mode = (box or ''), box_mode
    name = MODE_NAMES.get(mode or '')
    return words.strip(), (tr(name) if name else '')


class SearchWordsBar:
    """The row and its words. ``go_back``: opens the form and puts the cursor in its box."""

    def __init__(self, go_back: Callable[[], None]):
        with ui.element('button').classes('search-words').props('type=button').on(
                'click', lambda _: go_back()) as self.button:
            ui.icon('search', size='18px').classes('search-words-icon')
            # The query as typed: a browser translating the page leaves it alone (web/verbatim.py).
            self.words = verbatim(ui.label('').classes('search-words-text').props('dir=auto'))
            self.mode = ui.label('').classes('search-words-mode')
            ui.tooltip(tr('Edit search'))
        self.button.set_visibility(False)
        ui.run_javascript(WATCH_FORM_JS)

    def show(self, words: str, mode: str) -> None:
        self.words.text = words
        self.mode.text = mode
        # Set as a value: in a props string a quote in the words would end it.
        self.button.props['aria-label'] = f"{tr('Edit search')}: {words}"
        self.button.set_visibility(bool(words))
        self.button.update()
