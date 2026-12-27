# -*- coding: utf-8 -*-
"""Quick View's arrow keys (web/components/result_keys.py) in a real browser: Chromium
through Python's Playwright, skipped where it is missing. The page is laid out as the dialog is -- Quasar's
``.q-dialog`` holding the card, the four buttons by name, a text field, a textarea, an editable text, a
Quasar slider and an ARIA one -- and the dialog's ``show`` handler runs as NiceGUI runs it (``eval``).

* an arrow presses the next / previous result's button, with Shift the page's; in Hebrew the next one is
  to the left (as /browse);
* Enter presses Browse, from Quick View's own key buttons too; a control of its own with the focus (a
  button, a link) keeps Enter, and so do the text fields, Shift and Ctrl;
* F (by its key on a Hebrew keyboard too, with Shift too) presses the full-screen button; a focused slider
  keeps only its arrows (as /browse), a text field types the letter, Ctrl+F stays the browser's find;
* a text field, a textarea, an editable text or a slider with the focus keeps its arrows (the caret
  moves), and so do Alt, Ctrl and Cmd;
* a disabled button (the first or last result or page) is not pressed;
* Esc presses the window's Close (Compare has one; Quick View closes by itself), whatever button has the
  focus; a text field keeps it, and an image in full screen leaves that first;
* nothing while another dialog or a menu is over Quick View;
* nothing before ``show`` or after ``hide``; a card gone from the page (rebuilt without a hide) takes the
  listener off at the next key; ``show`` twice still presses once.

The dialog's own wiring (``show`` / ``hide`` on the real dialog, the buttons' names) is pinned by
tests/render_smoke/test_quick_view_arrow_keys_render_smoke.py.
"""
from __future__ import annotations

import pytest

from web.components import result_keys
from web.pages import search_results
from web.pages.search_results import QUICK_VIEW_KEY_ATTR

ROOT = 'c42'

_PAGE = f"""<!doctype html><html><head><meta charset="utf-8"></head><body>
<div class="q-dialog"><div id="{ROOT}" class="q-card">
  <button {QUICK_VIEW_KEY_ATTR}="prev-result">previous result</button>
  <button {QUICK_VIEW_KEY_ATTR}="next-result">next result</button>
  <button {QUICK_VIEW_KEY_ATTR}="prev-page">previous page</button>
  <button {QUICK_VIEW_KEY_ATTR}="next-page">next page</button>
  <button {QUICK_VIEW_KEY_ATTR}="fullscreen">full screen</button>
  <a href="#browse" {QUICK_VIEW_KEY_ATTR}="browse">browse</a>
  <button {QUICK_VIEW_KEY_ATTR}="close">close</button>
  <button id="copy">copy</button>
  <a href="#elsewhere" id="other-link">another link</a>
  <button {QUICK_VIEW_KEY_ATTR}="quasar-next" id="qbtn"><span tabindex="-1" id="qbtn-inner"></span>Quasar's Next</button>
  <button id="qbtn-other"><span tabindex="-1" id="qbtn-other-inner"></span>Quasar's other button</button>
  <input id="field" value="abc">
  <textarea id="area">abc</textarea>
  <div id="editable" contenteditable="true">abc</div>
  <div class="q-slider" id="q-slider"><div class="q-slider__thumb" id="thumb" tabindex="0"></div></div>
  <div role="slider" id="aria-slider" tabindex="0"></div>
  <div id="text" tabindex="-1">text</div>
</div></div>
<script>
window.log = [];
// As Quasar's QBtn: Enter is the button's own -- it stops it there and presses itself.
for (const id of ['qbtn', 'qbtn-other']) {{
  document.getElementById(id).addEventListener('keydown', (e) => {{
    if (e.key === 'Enter') {{ e.preventDefault(); e.stopPropagation(); window.log.push(id + ' pressed itself'); }}
  }});
}}
document.addEventListener('click', (e) => {{
  const b = e.target.closest('[{QUICK_VIEW_KEY_ATTR}]');
  if (b) window.log.push(b.getAttribute('{QUICK_VIEW_KEY_ATTR}'));
}});
</script>
</body></html>"""


@pytest.fixture(scope='module')
def browser():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        try:
            chromium = p.chromium.launch()
        except Exception as exc:  # noqa: BLE001 - no browser installed for Playwright
            pytest.skip(f'Chromium cannot start: {exc}')
        yield chromium
        chromium.close()


def _run_handler(page, js):
    page.evaluate('src => eval(src)()', js)


def _page(browser, rtl=False, shown=True):
    page = browser.new_page()
    page.set_content(_PAGE)
    if shown:
        _run_handler(page, search_results._quick_view_keys_js(ROOT, rtl))
    return page


def _press(page, key, focus='#text'):
    """The buttons ``key`` pressed, with ``focus`` focused first."""
    page.evaluate('() => { window.log = []; }')
    page.focus(focus)
    page.keyboard.press(key)
    return page.evaluate('() => window.log')


@pytest.mark.parametrize('rtl', [False, True], ids=['ltr', 'rtl'])
def test_the_arrows_press_the_result_buttons_and_with_shift_the_page_buttons(browser, rtl):
    page = _page(browser, rtl=rtl)
    forward, back = ('ArrowLeft', 'ArrowRight') if rtl else ('ArrowRight', 'ArrowLeft')
    assert _press(page, forward) == ['next-result']
    assert _press(page, back) == ['prev-result']
    assert _press(page, f'Shift+{forward}') == ['next-page']
    assert _press(page, f'Shift+{back}') == ['prev-page']
    for other in ('ArrowUp', 'ArrowDown', 'Home', 'End', 'n'):
        assert _press(page, other) == [], other
    page.close()


@pytest.mark.parametrize('focus', ['#field', '#area', '#editable', '#thumb', '#aria-slider'])
def test_a_text_field_an_editable_text_or_a_slider_keeps_its_arrows(browser, focus):
    page = _page(browser)
    for key in ('ArrowLeft', 'ArrowRight', 'Shift+ArrowLeft', 'Shift+ArrowRight'):
        assert _press(page, key, focus=focus) == [], (focus, key)
    page.close()


@pytest.mark.parametrize('focus', ['#field', '#area'])
def test_in_a_text_field_the_arrow_still_moves_the_caret(browser, focus):
    page = _page(browser)
    page.evaluate(f"() => {{ const f = document.querySelector('{focus}'); f.focus(); f.setSelectionRange(3, 3); }}")
    assert _press(page, 'ArrowLeft', focus=focus) == []
    assert page.evaluate(f"() => document.querySelector('{focus}').selectionStart") == 2, \
        'the key was taken from the text field'
    page.close()


def test_alt_ctrl_and_cmd_are_left_to_the_browser(browser):
    page = _page(browser)
    for modifier in ('Alt', 'Control', 'Meta'):
        for arrow in ('ArrowLeft', 'ArrowRight'):
            assert _press(page, f'{modifier}+{arrow}') == [], (modifier, arrow)
    page.close()


def test_f_presses_the_full_screen_button(browser):
    """As on /browse: f, Shift+F, and the F key of a Hebrew keyboard (which types another letter)."""
    page = _page(browser)
    assert _press(page, 'f') == ['fullscreen']
    assert _press(page, 'Shift+F') == ['fullscreen']
    page.evaluate("() => { window.log = []; document.getElementById('text').dispatchEvent("
                  "new KeyboardEvent('keydown', {key: '\u05db', code: 'KeyF', bubbles: true})); }")
    assert page.evaluate('() => window.log') == ['fullscreen'], 'a Hebrew keyboard\'s F key did nothing'
    assert _press(page, 'g') == []
    page.close()


@pytest.mark.parametrize('focus', ['#thumb', '#aria-slider'])
def test_a_focused_slider_keeps_only_its_arrows(browser, focus):
    page = _page(browser)
    assert _press(page, 'f', focus=focus) == ['fullscreen']
    page.close()


@pytest.mark.parametrize('focus', ['#field', '#area', '#editable'])
def test_f_in_a_text_field_is_the_letter(browser, focus):
    page = _page(browser)
    assert _press(page, 'f', focus=focus) == []
    page.close()


def test_ctrl_f_stays_the_browser_s_find(browser):
    page = _page(browser)
    for modifier in ('Alt', 'Control', 'Meta'):
        assert _press(page, f'{modifier}+f') == [], modifier
    page.close()


def test_enter_presses_browse(browser):
    page = _page(browser)
    assert _press(page, 'Enter') == ['browse']
    page.evaluate('() => document.activeElement.blur()')
    page.evaluate('() => { window.log = []; }')
    page.keyboard.press('Enter')                 # nothing focused: the page's body
    assert page.evaluate('() => window.log') == ['browse']
    page.close()


def test_enter_on_quick_view_s_own_key_buttons_presses_browse_not_them(browser):
    """A reader who clicked Next with the mouse has the focus on Next: Enter is still Browse."""
    page = _page(browser)
    for name in ('next-result', 'prev-result', 'next-page', 'fullscreen'):
        assert _press(page, 'Enter', focus=f'[{QUICK_VIEW_KEY_ATTR}="{name}"]') == ['browse'], name
    page.close()


def test_enter_on_a_quasar_button_of_quick_view_s_own_presses_browse_not_it(browser):
    """Quasar's button stops Enter on itself, and a mouse click leaves the focus on its inner part."""
    page = _page(browser)
    assert _press(page, 'Enter', focus='#qbtn-inner') == ['browse']
    assert _press(page, 'Enter', focus='#qbtn') == ['browse']
    page.close()


def test_enter_on_another_quasar_button_presses_that_button(browser):
    page = _page(browser)
    assert _press(page, 'Enter', focus='#qbtn-other-inner') == ['qbtn-other pressed itself']
    page.close()


@pytest.mark.parametrize('focus', ['#copy', '#other-link', '#field', '#area', '#editable', '#thumb'])
def test_a_control_or_a_text_field_with_the_focus_keeps_enter(browser, focus):
    page = _page(browser)
    assert _press(page, 'Enter', focus=focus) == [], focus
    page.close()


def test_shift_ctrl_alt_and_cmd_enter_are_left_alone(browser):
    page = _page(browser)
    for modifier in ('Shift', 'Alt', 'Control', 'Meta'):
        assert _press(page, f'{modifier}+Enter') == [], modifier
    page.close()


def test_a_disabled_button_is_not_pressed(browser):
    """The first result's Previous, the last page's Next...: Quasar disables the button."""
    page = _page(browser)
    page.evaluate(f"""() => {{
        document.querySelector('[{QUICK_VIEW_KEY_ATTR}="next-result"]').disabled = true;
        document.querySelector('[{QUICK_VIEW_KEY_ATTR}="prev-page"]').setAttribute('aria-disabled', 'true');
    }}""")
    assert _press(page, 'ArrowRight') == []
    assert _press(page, 'Shift+ArrowLeft') == []
    assert _press(page, 'ArrowLeft') == ['prev-result'], 'the enabled one is still pressed'
    page.close()


@pytest.mark.parametrize('focus', ['#text', '#copy', '#qbtn', '#qbtn-inner', '#other-link', '#thumb', '#aria-slider'])
def test_esc_closes_whatever_button_was_pressed_last(browser, focus):
    page = _page(browser)
    assert _press(page, 'Escape', focus=focus) == ['close']
    page.close()


@pytest.mark.parametrize('focus', ['#field', '#area', '#editable'])
def test_esc_in_a_text_field_closes_nothing(browser, focus):
    page = _page(browser)
    assert _press(page, 'Escape', focus=focus) == []
    page.close()


def test_esc_is_the_full_screens_first(browser):
    page = _page(browser)
    page.evaluate("() => Object.defineProperty(document, 'fullscreenElement', { value: document.body, configurable: true })")
    assert _press(page, 'Escape') == []
    page.evaluate("() => { delete document.fullscreenElement; }")
    assert _press(page, 'Escape') == ['close']
    page.close()


def test_nothing_while_another_dialog_or_a_menu_is_over_quick_view(browser):
    page = _page(browser)
    page.evaluate("""() => {
        const d = document.createElement('div'); d.className = 'q-dialog'; d.id = 'over';
        d.innerHTML = '<button id="ok">OK</button>'; document.body.appendChild(d);
    }""")
    assert _press(page, 'ArrowRight') == _press(page, 'Escape') == [], 'a dialog over Quick View'
    page.evaluate("() => { document.getElementById('over').remove(); }")
    assert _press(page, 'ArrowRight') == ['next-result'], 'the dialog closed: the keys are back'
    page.evaluate("""() => {
        const m = document.createElement('div'); m.className = 'q-menu'; m.id = 'menu';
        document.body.appendChild(m);
    }""")
    assert _press(page, 'ArrowRight') == _press(page, 'Escape') == [], 'a menu open'
    page.close()


def test_nothing_before_show_or_after_hide(browser):
    page = _page(browser, shown=False)
    assert _press(page, 'ArrowRight') == [], 'listening before the dialog was shown'
    _run_handler(page, search_results._quick_view_keys_js(ROOT, False))
    assert _press(page, 'ArrowRight') == ['next-result']
    _run_handler(page, search_results._QUICK_VIEW_KEYS_OFF_JS)
    assert _press(page, 'ArrowRight') == [], 'still listening after the dialog was hidden'
    assert page.evaluate(f"() => window['{result_keys.RESULT_KEYS_WINDOW}']") is None
    page.close()


def test_a_card_gone_from_the_page_takes_the_listener_off(browser):
    page = _page(browser)
    page.evaluate(f"""() => {{
        window.saved = document.getElementById('{ROOT}').parentElement.outerHTML;
        document.querySelector('.q-dialog').remove();
    }}""")
    assert _press(page, 'ArrowRight', focus='body') == []
    assert page.evaluate(f"() => window['{result_keys.RESULT_KEYS_WINDOW}']") is None
    # The same card back (a rebuilt page draws it again): the old listener is gone for good.
    page.evaluate("() => { document.body.insertAdjacentHTML('afterbegin', window.saved); }")
    assert _press(page, 'ArrowRight') == []
    page.close()


def test_show_twice_presses_once_and_hide_takes_it_all_off(browser):
    """A second listener would press nothing (the first prevents the key's default), but it would
    stay after ``hide``, which takes off only the one on ``window``."""
    page = _page(browser)
    _run_handler(page, search_results._quick_view_keys_js(ROOT, False))
    assert _press(page, 'ArrowRight') == ['next-result']
    _run_handler(page, search_results._QUICK_VIEW_KEYS_OFF_JS)
    assert _press(page, 'ArrowRight') == [], 'a listener outlived the hide'
    page.close()
