# -*- coding: utf-8 -*-
"""NiceGUI's "Connection lost" notice, in this site's languages.

When a page's socket drops, nicegui.js shows ``#popup``, two lines its page
template writes: "Connection lost." and "Trying to reconnect...". Three things
were wrong with it here (2026-12-11):

* It was unreadable in the dark theme. nicegui.css paints it white unless
  Quasar's dark mode is on, and this site themes with ``data-theme`` and never
  turns Quasar's on, so the dark theme's light text landed on white (measured
  1.10:1). web/static/common.css now draws it in the theme's own variables.
* It was a 256 x 103 px card over the sidebar's last buttons, up 2 s after any
  drop. common.css makes it one small line at the bottom centre and shows it
  after 5 s; web/static/js/reconnect_backoff.js starts that delay over when the
  visitor comes back to the tab, and retries at once.
* It was English on a Hebrew page: NiceGUI translates it only for the language
  given to ``ui.run``, which this site does not set (web/framework_patches.py
  ::_patch_html_lang_attribute says why). This module writes the Hebrew.

The texts are in the page before any script of ours runs and are filled by the
template, so the swap is done in the browser: a few lines in ``<head>``, shared
by every page, that read ``<html lang>`` once the document is parsed and write
the lines of that language. ``NOTICES`` holds the English, exactly as NiceGUI
writes it; the Hebrew comes from the translation table like every other string.
``#too_long_message_popup`` ("Message too long") is the same element class and
gets the same treatment. tests/test_connection_notice.py
"""

from __future__ import annotations

import json

from shared.genizah_translations import TRANSLATIONS

# element id -> its two lines, in English, as nicegui/translations.py ('en-US') has them
NOTICES = {
    'popup': ('Connection lost.', 'Trying to reconnect...'),
    'too_long_message_popup': ('Message too long',
                               'The message is too large for WebSocket transmission.'),
}

_SCRIPT = """<script>
(function () {
  var T = %s;
  function write() {
    var t = T[(document.documentElement.lang || '').slice(0, 2)];
    if (!t) return;
    for (var id in t) {
      var el = document.getElementById(id);
      var lines = el ? el.getElementsByTagName('span') : [];
      for (var i = 0; i < lines.length && i < t[id].length; i++) lines[i].textContent = t[id][i];
    }
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', write);
  else write();
})();
</script>
"""


def texts() -> dict:
    """``{'he': {element id: [line, line]}}``: the languages the template does not write."""
    # .get: a line the table has lost stays English on the page; it must not stop the app starting.
    return {'he': {element_id: [TRANSLATIONS.get(line, line) for line in lines]
                   for element_id, lines in NOTICES.items()}}


def head_html() -> str:
    """The ``<head>`` snippet, for ``ui.add_head_html(..., shared=True)``."""
    # "</" must not appear inside a script element, whatever a translation says.
    return _SCRIPT % json.dumps(texts(), ensure_ascii=False).replace('</', '<\\/')
