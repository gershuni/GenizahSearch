# -*- coding: utf-8 -*-
"""The amber mark on a new control of the website (``shared/new_controls.py`` has the rules).

A control is marked by its name in ``data-tour`` (a stop's own control) or ``data-new`` (another control of
the stop), and the button that leads to it, a phone's ⋮ or the side menu's, by ``data-tour-opener``; each
may hold several names. The mark is styles alone, written before the page is drawn, so nothing on the
page moves or is drawn twice.

What a reader used is kept in their browser (``USED_KEY``) and not on the server: a visitor's session
lasts 14 days, less than a mark. ``/reset-hints`` forgets it.
"""
from __future__ import annotations

import json
from collections.abc import Iterable
from datetime import date

from shared.new_controls import MOST, still_new
from shared.whats_new_tour import Stop

#: The names of the controls the reader used, as JSON, in the browser's own storage.
USED_KEY = 'gs-used-controls'

#: ``S`` stands for a control's selector and ``O`` for that of the button that leads to it.
_CSS = (':where(S,O){position:relative}'
        ':is(S,O)::after{content:"";position:absolute;top:0;inset-inline-end:0;width:9px;height:9px;border-radius:50%;'
        'background:#f59e0b;box-shadow:0 0 0 2px #fff;pointer-events:none}'
        # A line of a menu: the dot stands at its end.
        '.q-item:is(S)::after{top:calc(50% - 4px);inset-inline-end:10px}'
        '.q-item:is(S){padding-inline-end:30px}'
        # A switch's words reach its edge: the dot stands past them.
        '.q-toggle:is(S)::after{top:-4px;inset-inline-end:-10px}'
        # On an icon alone, the icon too: amber on the image's dark frame, darker on the page.
        '.q-btn:is(S) .q-icon{color:#b45309}'
        ':is(.browse-image-head,.compare-header,[data-theme="dark"]) .q-btn:is(S) .q-icon,'
        '.gs-on-frame:is(S) .q-icon{color:#fbbf24}'
        '@media print{:is(S,O)::after{display:none}}')

_SCRIPT = r'''(function () {
  var stops = __STOPS__, KEY = __KEY__, CSS_OF = __CSS__, styles = {}, areas = {};
  function stored() {
    try {
      var names = JSON.parse(localStorage.getItem(KEY));
      return Array.isArray(names) ? names : [];
    } catch (e) { return []; }                  // no storage: all are new
  }
  var used = stored();
  stops.forEach(function (stop) {
    var left = stop[1].filter(function (name) { return used.indexOf(name) < 0; });
    if (!left.length || (areas[stop[0]] || 0) >= __MOST__) return;
    areas[stop[0]] = (areas[stop[0]] || 0) + 1;
    left.forEach(function (name) {
      var style = styles[name] = document.createElement('style');
      style.setAttribute('data-new-control', name);
      style.textContent = CSS_OF.replace(/\bS\b/g, '[data-tour~="' + name + '"],[data-new~="' + name + '"]')
        .replace(/\bO\b/g, '[data-tour-opener~="' + name + '"]');
      document.head.appendChild(style);
    });
  });
  document.addEventListener('click', function (event) {
    var control = event.target.closest && event.target.closest('[data-tour],[data-new]');
    if (!control) return;
    ((control.getAttribute('data-tour') || '') + ' ' + (control.getAttribute('data-new') || '')).split(' ')
      .forEach(function (name) {
        if (!styles[name]) return;
        styles[name].remove();
        delete styles[name];
        // As it is now: another tab may have added to it.
        try { localStorage.setItem(KEY, JSON.stringify(stored().concat(name))); } catch (e) { /* no storage */ }
      });
  }, true);
})();'''

#: Forget what was used (``/reset-hints``).
DROP_JS = f'try{{localStorage.removeItem({json.dumps(USED_KEY)})}}catch(e){{}}'


def head_html(shown: Iterable[Stop]) -> str:
    """The marks for a page's head, of the stops *shown* to this reader; '' when none is new any more."""
    new = still_new(shown, date.today())
    if not new:
        return ''
    script = (_SCRIPT.replace('__STOPS__', json.dumps([[stop.area, list(stop.mark)] for stop in new]))
              .replace('__KEY__', json.dumps(USED_KEY)).replace('__CSS__', json.dumps(_CSS))
              .replace('__MOST__', str(MOST)))
    return f'<script>{script}</script>'
