# -*- coding: utf-8 -*-
"""The arrow keys of a window that goes through results: Quick View (web/pages/search_results.py) and the Joins
Lab's Compare (web/components/compare_modal.py). An arrow is the next or previous result, with Shift the next or
previous page. Esc closes Compare, which does not close by itself. The keys press the window's own buttons, which
carry ``RESULT_KEY_ATTR``.

A window sends ``result_keys_js`` with its dialog's ``show`` and ``RESULT_KEYS_OFF_JS`` with its ``hide``, and
names each key in its button's tooltip (``result_key_hint``). The keys are listed on the shortcuts card
(web/keyboard_shortcuts.py). Tests: tests/test_quick_view_keys_browser.py.
"""
from __future__ import annotations

#: The attribute on the buttons the arrows press: ``prev-result`` / ``next-result`` (the
#: header's), ``prev-page`` / ``next-page`` (beside the text, and in full screen), ``close``.
RESULT_KEY_ATTR = 'data-qv-key'
#: The listener the dialog's ``show`` adds, on ``window`` so that there is never more than one.
RESULT_KEYS_WINDOW = '__gsQuickViewKeys'

#: The dialog's ``show`` handler: an arrow presses the next or previous result's button, with
#: Shift the next or previous page's -- the buttons themselves, so a disabled one (the first
#: or last) does nothing. The arrows follow the page as the buttons do: in Hebrew the next one
#: is to the left (as /browse, web/pages/browse.py's key script). Left alone: Alt, Ctrl and Cmd
#: (the browser's own); a text field, an editable text or a slider with the focus; another
#: dialog or a menu over the window (the shortcuts card, a correction, a list). F is full screen and
#: Enter opens Browse in a window with buttons for them (Quick View) -- Enter unless a control of its own has the focus (a
#: button, a link, a tab: Enter presses it), the window's own key buttons excepted, the ones a
#: reader moving with the mouse leaves the focus on (on an inner part of the button, as Quasar
#: focuses it). Enter is caught before it reaches the control: Quasar's button takes Enter for
#: itself and stops it there. Esc presses the window's Close, whatever has the focus but a text field; over a
#: menu, another dialog or an image's full screen it closes that. The listeners
#: goes with the dialog's ``hide`` (``RESULT_KEYS_OFF_JS``), and takes itself off at the
#: next key if the card is no longer on the page (the page rebuilt without a hide).
_RESULT_KEYS_JS = r'''() => {
  const root = '__QV_ROOT__', rtl = __QV_RTL__, slot = '__QV_WINDOW__';
  const off = () => {
    const kept = window[slot];
    if (kept) {
      document.removeEventListener('keydown', kept[0]);
      document.removeEventListener('keydown', kept[1], true);
    }
    window[slot] = null;
  };
  if (window[slot]) off();
  // Two listeners: the arrows and F as the key comes back up (what took it first keeps it), Enter
  // on its way down (``capture``).
  const listener = (capture) => (e) => {
    const card = document.getElementById(root);
    if (!card) {           // the page rebuilt without a hide: both listeners go
      off();
      return;
    }
    // F, as on /browse: by its place on the keyboard too (a Hebrew layout types another letter there).
    const isF = e.code === 'KeyF' || e.key === 'f' || e.key === 'F';
    const isEnter = e.key === 'Enter', isEsc = e.key === 'Escape';
    if (isEnter !== capture) return;
    if (e.key !== 'ArrowLeft' && e.key !== 'ArrowRight' && !isF && !isEnter && !isEsc) return;
    if (isEsc && (document.fullscreenElement || document.webkitFullscreenElement)) return;
    if (e.ctrlKey || e.altKey || e.metaKey || e.defaultPrevented || (isEnter && e.shiftKey)) return;
    if (document.querySelector('.q-menu')) return;
    const dialogs = document.querySelectorAll('.q-dialog');
    if (!dialogs.length || !dialogs[dialogs.length - 1].contains(card)) return;
    const active = document.activeElement;
    if (active && (active.tagName === 'INPUT' || active.tagName === 'TEXTAREA'
                   || active.isContentEditable)) return;
    // A focused slider owns the arrow keys only.
    if (!isF && !isEsc && e.target.closest && e.target.closest('.q-slider, [role="slider"]')) return;
    if (isEnter && active && active !== document.body && !active.closest('[__QV_ATTR__]')
        && active.closest('button, a, select, [role="button"], [role="tab"], [role="menuitem"], '
                          + '[role="checkbox"], [role="switch"], [tabindex]:not([tabindex="-1"])')) return;
    const forward = (e.key === 'ArrowLeft') === rtl;
    const name = isF ? 'fullscreen' : isEnter ? 'browse' : isEsc ? 'close'
               : (forward ? 'next' : 'prev') + (e.shiftKey ? '-page' : '-result');
    const button = card.querySelector('[__QV_ATTR__="' + name + '"]');
    if (!button || button.disabled || button.getAttribute('aria-disabled') === 'true') return;
    e.preventDefault();
    if (isEnter) e.stopPropagation();      // the focused button does not press itself as well
    button.click();
  };
  const onKey = listener(false), onEnter = listener(true);
  window[slot] = [onKey, onEnter];
  document.addEventListener('keydown', onKey);
  document.addEventListener('keydown', onEnter, true);
}'''

RESULT_KEYS_OFF_JS = r'''() => {
  const slot = '__QV_WINDOW__', kept = window[slot];
  if (kept) {
    document.removeEventListener('keydown', kept[0]);
    document.removeEventListener('keydown', kept[1], true);
  }
  window[slot] = null;
}'''.replace('__QV_WINDOW__', RESULT_KEYS_WINDOW)


def result_keys_js(root_id: str, rtl: bool) -> str:
    """The dialog's ``show`` handler for the card ``root_id`` (its html id)."""
    return (_RESULT_KEYS_JS.replace('__QV_ROOT__', root_id)
            .replace('__QV_RTL__', 'true' if rtl else 'false')
            .replace('__QV_WINDOW__', RESULT_KEYS_WINDOW)
            .replace('__QV_ATTR__', RESULT_KEY_ATTR))


def result_key_hint(rtl: bool, forward: bool, page: bool) -> str:
    """The key an arrow button's tooltip names, as /browse's: ``←`` / ``→``, with
    ``Shift+`` for a page. In Hebrew the next one is to the left."""
    arrow = ('←' if rtl else '→') if forward else ('→' if rtl else '←')
    return f'Shift+{arrow}' if page else arrow


__all__ = ['RESULT_KEYS_OFF_JS', 'RESULT_KEYS_WINDOW', 'RESULT_KEY_ATTR', 'result_key_hint', 'result_keys_js']
