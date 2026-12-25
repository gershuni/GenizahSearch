# -*- coding: utf-8 -*-
"""Browse's reading mode: the page's image and its text on the whole screen, under one bar.

F, or its button, turns it on and off: on a wider screen the page bar's view switch (One page, All
pages, Reading mode), on a phone the green card. The browser's own full screen is asked
for in that click (a browser grants it only within one); where it is refused (an iPhone), the
layout alone. Esc, or leaving the browser's full screen, leaves the mode; so does the bar's Exit.
Quick View's full screen (web/pages/search_results.py, ``_QUICK_VIEW_FULLSCREEN_JS``) is the model.

The bar holds the shelfmark, the page and Previous / Next page, the search's Previous / Next
result when Browse came from one (web/components/results_trail.py), the version chooser, Copy
Link and Exit, the dictionaries' switch where they are served; a phone shows one pane at a time, with a switch between the image and the text.
Everything else on the page is hidden, the site's header and sidebar too (``STYLES``).

The mode is the page's (``BrowseState.reading_mode``): a page turn draws the bar again and stays in
it. While it is on, the address carries ``reading=1``, so a reload and the search's next result
opened from the bar open in it; the browser's full screen does not survive a new page, and a tap
on the bar asks for it again (``RESUME_JS``). The version chooser is moved, not drawn again, into
the bar and back (``place_chooser``): the version the reader chose stays on screen. So are the
dictionaries' switch and its "type a word" button (``place_dictionary``), the letters alone in the
bar: the text's head, where they live, is hidden in the mode.

For a short time after the release the green card's button is new, as the dictionaries switch
was (web/components/blau_panel.py): amber and reading "New! Reading mode" (on a phone the icon
and an amber dot), until this reader first turns the mode on (``SEEN_KEY``) and never after
``NEW_UNTIL``. Nothing to dismiss; ``/reset-hints`` forgets it.
"""
from __future__ import annotations

import json
from datetime import date
from typing import Callable, Optional

from nicegui import ui

from shared.heading_shelfmark import record_heading
from web.clipboard import copy_address_on_click
from web.safe_storage import safe_user_get, safe_user_set
from web.translations import is_rtl, tr

#: On ``.browse-root`` while the mode is on; the layout is ``STYLES``'.
READING_CLASS = 'browse-reading'
#: With it, a phone shows the text, not the image.
TEXT_PANE_CLASS = 'browse-reading-text'
#: The bar's class; the layout applies only where the bar is drawn (a page with no bar, an error,
#: shows as usual).
BAR_CLASS = 'browse-reading-bar'
#: The address's parameter while the mode is on.
PARAM = 'reading'
#: The green card's button, which F presses (browse.py's key script).
ACTION = 'reading'
#: The bar's Exit, which Esc and leaving the browser's full screen press.
EXIT_ATTR = 'data-reading-exit'
#: The bar's buttons a tap on which asks for no full screen: those that leave the page, Copy Link.
NO_RESUME_ATTR = 'data-reading-no-resume'
_WINDOW = 'gsBrowseReading'

#: The button's promotion ends by itself on this day (about 30 days after the release; the release
#: moves it if it ships later).
NEW_UNTIL = date(2027, 1, 15)
#: This reader has turned the mode on: the button is plain for good.
SEEN_KEY = 'ui.reading_mode_seen'
#: The label while new (the house form: "New!" before the name).
NEW_LABEL = 'New! Reading mode'
NEW_CLASS = 'browse-reading-new'
#: An option of the page bar's view switch (browse.py): One page, All pages, Reading mode.
VIEW_OPTION_CLASS = 'browse-view-opt'


def _today() -> date:
    return date.today()


def button_is_new() -> bool:
    """Is the button still new to this reader: before ``NEW_UNTIL``, and the mode never turned on."""
    return _today() <= NEW_UNTIL and not safe_user_get(SEEN_KEY, False)


def mark_seen() -> None:
    """The reader turned the mode on: the button is plain from now on. Written once."""
    if not safe_user_get(SEEN_KEY, False):
        safe_user_set(SEEN_KEY, True)

#: The page's script (in its head): the browser's full screen for the mode. ``toggle`` is the green
#: card's button (and F), ``leave`` the bar's Exit, ``resume`` a tap on the bar. Whether a click
#: turns the mode on or off is read from the page (the root's class), which the server sets a round
#: trip after the click.
SCRIPT = r'''
(() => {
  const R = window['__WINDOW__'] || (window['__WINDOW__'] = {asked: false, listening: false});
  const on = () => {
    const root = document.querySelector('.browse-root');
    return !!root && root.classList.contains('__CLASS__');
  };
  // Leaving the browser's full screen otherwise (Esc is the browser's there) presses Exit.
  const listen = () => {
    if (R.listening) return;
    R.listening = true;
    document.addEventListener('fullscreenchange', () => {
      if (document.fullscreenElement || !R.asked) return;
      R.asked = false;
      const exit = document.querySelector('[__EXIT__]');
      if (exit && on()) exit.click();
    });
  };
  R.ask = () => {
    listen();
    try {
      if (!document.fullscreenElement && document.documentElement.requestFullscreen) {
        document.documentElement.requestFullscreen().then(() => { R.asked = true; }).catch(() => {});
      }
    } catch (e) { /* the layout works without it */ }
  };
  R.leave = () => {
    if (!R.asked) return;
    R.asked = false;
    try {
      if (document.fullscreenElement) document.exitFullscreen().catch(() => {});
    } catch (e) { /* nothing to leave */ }
  };
  R.toggle = () => { if (on()) R.leave(); else R.ask(); };
  // In the mode without the browser's full screen (a reload, the search's next result): a tap on
  // the bar asks for it again; not Exit, nor a button that leaves the page.
  R.resume = (e) => {
    if (!on() || document.fullscreenElement) return;
    const t = e && e.target;
    if (t && t.closest && t.closest('[__EXIT__], [__NO_RESUME__]')) return;
    R.ask();
  };
})();
'''.replace('__WINDOW__', _WINDOW).replace('__CLASS__', READING_CLASS).replace(
    '__EXIT__', EXIT_ATTR).replace('__NO_RESUME__', NO_RESUME_ATTR)

#: The green card's button: and its tooltip closed, which the button's going out of sight left
#: open over the mode (Quasar closes it on the mouse leaving the button).
TOGGLE_JS = (f"(e) => {{ if (window.{_WINDOW}) window.{_WINDOW}.toggle(); "
             "if (e && e.currentTarget) e.currentTarget.dispatchEvent(new MouseEvent('mouseleave')); }")
#: The button's tooltip: hidden while the mode is on, where no mouse leaves (a phone's tap).
TOGGLE_TIP_CLASS = 'browse-reading-toggle-tip'
LEAVE_JS = f"() => {{ if (window.{_WINDOW}) window.{_WINDOW}.leave(); }}"
RESUME_JS = f"(e) => {{ if (window.{_WINDOW}) window.{_WINDOW}.resume(e); }}"

# The mode is laid out where its bar is drawn (``ON``; a page drawn without it, an error, shows as
# usual), and while the first page loads, its content still empty: the spinner alone, not the whole
# page and then the mode. Never on paper (screen only).
ON = f'.{READING_CLASS}:has(.{BAR_CLASS})'
_LOADING = f'.{READING_CLASS}:has(> .browse-content:empty)'
_BODY = (f'body:has(.{READING_CLASS} .{BAR_CLASS})', f'body:has(.{READING_CLASS} > .browse-content:empty)')


def _each(selectors, tail: str = '') -> str:
    return ', '.join(s + tail for s in selectors)


STYLES = f'''<style>
.{BAR_CLASS} {{ display: none !important; }}
/* the green card's button while new: amber, its label beside the icon (a phone: the dot below) */
/* --q-primary too: Quasar's layered `.text-primary` (!important) reads it, and beats the colour here */
.browse-header-tool.{NEW_CLASS}.q-btn, .{VIEW_OPTION_CLASS}.{NEW_CLASS}.q-btn {{ color: #92400e !important;
  background: #fef3c7 !important; --q-primary: #92400e; border: 1px solid #f59e0b; border-radius: 999px;
  padding: 0 10px 0 6px; }}
.{NEW_CLASS} .q-btn__content {{ flex-wrap: nowrap; gap: 4px; white-space: nowrap; font-size: 0.8rem;
  font-weight: 600; }}
@media screen {{
  {_each(_BODY, ' .q-header')}, {_each(_BODY, ' .q-drawer-container')},
  {_each(_BODY, ' .q-footer')} {{ display: none !important; }}
  {_each(_BODY)} {{ overflow: hidden !important; }}
  {_each(_BODY, ' .' + TOGGLE_TIP_CLASS)} {{ display: none !important; }}
  /* the page's column covers the window: the bar, then the image and the text */
  {_each((ON, _LOADING))} {{
    position: fixed !important; inset: 0 !important; z-index: 2500;
    max-width: none !important; margin: 0 !important; padding: 0 !important; gap: 0 !important;
    display: flex !important; flex-direction: column !important; flex-wrap: nowrap !important;
    background: var(--bg-primary, #fff);
  }}
  {_each((ON, _LOADING), ' > :not(.browse-content):not(.browse-loading-row)')} {{ display: none !important; }}
  {_each((ON, _LOADING), ' > .browse-loading-row')} {{
    position: absolute !important; top: 35vh !important; inset-inline: 0; margin: 0 !important;
  }}
  {ON} > .browse-content {{
    flex: 1 1 0 !important; min-height: 0 !important; gap: 0 !important; flex-wrap: nowrap !important;
  }}
  /* of the page's content: the bar, the two panes and the dictionary's panel */
  {ON} .browse-content > :not(.{BAR_CLASS}):not(.viewer-panels):not(.gs-blau-popover) {{ display: none !important; }}
  {ON} .{BAR_CLASS} {{
    display: flex !important; flex: none; gap: 2px 6px; padding: 4px 8px; min-height: 44px;
    background: var(--bg-tertiary); border-bottom: 1px solid var(--border-light);
  }}
  .browse-reading-shelfmark {{ font-weight: 700; min-width: 0; overflow: hidden; text-overflow: ellipsis;
    white-space: nowrap; unicode-bidi: isolate; }}
  .browse-reading-group {{ gap: 0 2px; flex: none; }}
  .browse-reading-count {{ font-size: 0.8rem; color: var(--text-secondary); direction: ltr; unicode-bidi: isolate;
    white-space: nowrap; }}
  .browse-reading-version {{ flex: none; min-width: 0; }}
  /* the dictionaries' switch: its letters alone, a round button (common.css, .blau-switch) */
  .browse-reading-dictionary {{ flex: none; gap: 0 2px; }}
  .{BAR_CLASS} .blau-switch.q-btn {{ width: 32px; min-width: 32px; min-height: 32px; padding: 0; border-radius: 50%; }}
  {ON} .viewer-panels {{
    flex: 1 1 0 !important; min-height: 0 !important; height: auto !important;
    flex-direction: row !important; gap: 0 !important;
  }}
  {ON} .viewer-panels > .q-card {{
    flex: 1 1 50% !important; min-width: 0 !important; min-height: 0 !important; height: 100% !important;
    margin: 0 !important; border-radius: 0 !important; box-shadow: none !important;
  }}
  {ON} .viewer-panels > .browse-image-card {{ display: flex !important; flex-direction: column; }}
  {ON} .browse-image-card .image-container {{
    flex: 1 1 0 !important; height: auto !important; min-height: 0 !important; max-height: none !important;
  }}
  {ON} .browse-image-card .image-container img.zoomable-image {{ max-height: 100% !important; }}
  {ON} .browse-image-card > .browse-image-head {{ border-radius: 0 !important; }}
  /* the mode shows the image whatever its state, and Show image is in the text's head, hidden here:
     Hide image, in the image's own head, goes too (it hid nothing until the mode was left) */
  {ON} .browse-image-head .browse-image-hide {{ display: none !important; }}
  {ON} .browse-image-head[data-roomy] .q-btn.browse-image-hide {{ display: none !important; }}
  /* and from a phone's ⋮ on the image (browse_toolbars._phone_image_menu; the menu is in the body;
     not body:has({ON}): a :has() inside :has() is invalid, and the rule would be dropped) */
  {_BODY[0]} .browse-menu-item.browse-image-hide-entry {{ display: none !important; }}
  /* the text's head goes (its chooser is in the bar); the text scrolls in the rest */
  {ON} .browse-text-card .browse-text-head {{ display: none !important; }}
  {ON} .browse-text-card .blau-hint-row {{ display: none !important; }}
  {ON} .browse-text-card .browse-print-text-body {{ flex: 1 1 0; min-height: 0; }}
  {ON} .browse-text-card .q-scrollarea {{ height: 100% !important; }}
}}
/* a phone: one pane at a time, the bar's switch between them; the pane scrolls, not the page */
@media screen and (max-width: 640px) {{
  {ON}:not(.{TEXT_PANE_CLASS}) .viewer-panels:has(> .browse-image-card) > .browse-text-card,
  {ON}.{TEXT_PANE_CLASS} .viewer-panels > .browse-image-card {{ display: none !important; }}
  {ON} .viewer-panels > .q-card {{ flex: 1 1 100% !important; }}
  {ON} .browse-text-card {{ overflow-y: auto !important; }}
  {ON} .{BAR_CLASS} {{ flex-wrap: wrap !important; padding: 2px 4px; gap: 2px !important; }}
  {ON} .{BAR_CLASS} .q-btn {{ min-width: 34px; min-height: 34px; }}
  .browse-reading-count {{ display: none; }}
  /* two lines: where the reader is (the shelfmark, the page, the results), then the tools */
  .browse-reading-spacer {{ flex: 0 0 100% !important; height: 0; }}
  .browse-header-tool.{NEW_CLASS}.q-btn {{ padding: 0; width: 32px; min-width: 32px; }}
  /* out of sight (Quasar's layered .block display wins over any display here); its aria-label names it */
  .{NEW_CLASS} .q-btn__content .block {{ position: absolute; width: 1px; height: 1px; overflow: hidden;
    clip-path: inset(50%); white-space: nowrap; }}
  .{NEW_CLASS} .q-btn__content .q-icon {{ margin: 0; }}
  .{NEW_CLASS}::after {{ content: ''; position: absolute; top: -2px; inset-inline-end: -2px; width: 9px;
    height: 9px; border-radius: 50%; background: #f59e0b; box-shadow: 0 0 0 2px #ffffff; }}
  .browse-reading-shelfmark {{ flex: 1 1 auto; }}
}}
</style>'''


def head_html() -> str:
    """The mode's styles and script, once per page."""
    return f'{STYLES}\n<script>{SCRIPT}</script>'


class ReadingMode:
    """The mode over the page's ``state`` (BrowseState). ``update_address`` writes the page's address
    (browse.py's ``_update_browser_url``, which asks ``address_params``). ``trail``: the search's
    ``(trail, index)`` when Browse came from one, its bar's parameters in ``trail_kept`` while
    that bar is shown."""

    def __init__(self, state, *, embedded: bool, initially: bool, update_address: Callable[[], None],
                 trail_kept: dict):
        self.state = state
        self.embedded = embedded
        self.update_address = update_address
        self.trail_kept = trail_kept
        self.trail: Optional[tuple] = None
        self.root = None
        state.reading_mode = bool(initially) and not embedded
        self._slots = {}       # the bar's places: 'version', 'dictionary'
        self._moved = []       # what moves there: (element, its place in the text's head, index, slot)
        self._switch = None    # a phone's switch between the panes
        self._buttons = []     # the buttons drawn while new: (button, where, its plain label)

    # --- the state ---------------------------------------------------------------------------

    def available(self) -> bool:
        """The single page's view (not every page, the Reading Desk, the editor), not embedded."""
        s = self.state
        return not (self.embedded or s.view_all or s.view_joined or s.edit_mode or s.edit_loading)

    def attach(self, root) -> None:
        """The page's column (``.browse-root``), which carries the mode's classes."""
        self.root = root
        self._paint()

    def address_params(self) -> dict:
        return {PARAM: '1'} if self.state.reading_mode else {}

    def set(self, on: bool) -> None:
        self.state.reading_mode = bool(on) and not self.embedded
        if self.state.reading_mode:
            self._spend_new()
        self._paint()
        self._place_all()
        self.update_address()

    def toggle(self) -> None:
        self.set(not self.state.reading_mode)

    def show_pane(self, pane: str) -> None:
        """A phone's pane: ``'image'`` or ``'text'``."""
        self.state.reading_pane = 'text' if pane == 'text' else 'image'
        self._paint()

    def _paint(self) -> None:
        root = self.root
        if root is not None and not root.is_deleted:
            if self.state.reading_mode:
                root.classes(add=READING_CLASS)
            else:
                root.classes(remove=READING_CLASS)
            if self.state.reading_pane == 'text':
                root.classes(add=TEXT_PANE_CLASS)
            else:
                root.classes(remove=TEXT_PANE_CLASS)
        switch = self._switch
        if switch is not None and not switch.is_deleted:
            other = 'image' if self.state.reading_pane == 'text' else 'text'
            label = tr('Image') if other == 'image' else tr('Text')
            switch.text = label
            switch.props(f'icon={"image" if other == "image" else "notes"} aria-label="{label}"')

    # --- the version chooser -------------------------------------------------------------------

    def place_chooser(self, chooser, home) -> None:
        """The page's version chooser (drawn in the text's head, ``home``): in the bar while the
        mode is on."""
        self._place(chooser, home, 'version')

    def place_dictionary(self, controls) -> None:
        """The dictionaries' switch and its "type a word" button (``DictionaryLookup.switch``: the
        switch in the text's head, the button in the hint's row under it): in the bar while the mode is
        on, the same controls and the same preference, each back where it was drawn after; the hint
        stays behind, its row hidden in the mode."""
        for element in controls or ():
            if element is not None and not element.is_deleted:
                self._place(element, element.parent_slot.parent, 'dictionary')

    def _place(self, element, home, slot: str) -> None:
        if element is None or element.is_deleted:
            return
        self._moved = [m for m in self._moved if m[0] is not element and not m[0].is_deleted]
        # Everything back where it was drawn first, so the index is its place among all of them.
        self._place_all(home_only=True)
        children = home.default_slot.children
        index = children.index(element) if element in children else None
        self._moved.append((element, home, index, slot))
        self._place_all()

    def _place_all(self, home_only: bool = False) -> None:
        """Each into the bar while the mode is on, else back to where it was drawn, in its order."""
        on = self.state.reading_mode and not home_only
        moved = sorted(self._moved, key=lambda m: (m[2] is None, m[2] or 0))
        for element, home, index, slot_name in moved:
            if element.is_deleted:
                continue
            slot = self._slots.get(slot_name)
            into_bar = on and slot is not None and not slot.is_deleted
            target = slot if into_bar else home
            if target is None or target.is_deleted or element.parent_slot.parent is target:
                continue
            element.move(target, target_index=-1 if (into_bar or index is None) else index)

    # --- what is drawn -------------------------------------------------------------------------

    def toggle_button(self, where: str = 'card') -> None:
        """The mode's button (F presses it). ``where='bar'``: a wider screen's, in the page bar's view
        switch beside One page and All pages, its name in words; ``'card'``: a phone's, on the green
        card, an icon (the page bar has no room for it there)."""
        if not self.available():
            return
        if self.state.reading_mode:
            mark_seen()  # opened in the mode (its address): used
        new = not self.state.reading_mode and button_is_new()
        if where == 'bar':
            plain = tr('Reading mode')
            button = ui.button(tr(NEW_LABEL) if new else plain, icon='chrome_reader_mode', on_click=self.toggle).props(
                f'flat dense no-caps aria-label="{plain}" data-action="{ACTION}"'
            ).on('click', js_handler=TOGGLE_JS).classes(f'{VIEW_OPTION_CLASS} browse-wide-only')
        else:
            plain = ''
            button = ui.button(tr(NEW_LABEL) if new else '', icon='chrome_reader_mode', on_click=self.toggle).props(
                f'flat dense aria-label="{tr("Reading mode")}" data-action="{ACTION}"'
                + (' no-caps' if new else ' round')
            ).on('click', js_handler=TOGGLE_JS).classes('browse-header-tool browse-phone-only')
        with button:  # the tooltip itself carries the class (.tooltip() returns the button)
            ui.tooltip(f'{tr("Reading mode")} (F)').classes(TOGGLE_TIP_CLASS)
        if new:
            button.classes(NEW_CLASS)
            self._buttons.append((button, where, plain))
        elif where != 'bar':
            button.style('color: #ffffff !important;')

    def _spend_new(self) -> None:
        """The mode turned on: the button is not new any more, here and on every later page."""
        mark_seen()
        buttons, self._buttons = self._buttons, []
        for button, where, plain in buttons:
            if button.is_deleted:
                continue
            button.text = plain
            button.classes(remove=NEW_CLASS)
            if where != 'bar':
                button.props('round', remove='no-caps')
                button.style('color: #ffffff !important;')

    def bar(self, page, *, single_page: bool, load_page, has_image: bool) -> None:
        """The bar, where the page is being drawn: shown while the mode is on (``STYLES``)."""
        self._slots = {}
        self._switch = None
        if not self.available():
            return
        rtl = is_rtl()
        back, forward = ('chevron_right', 'chevron_left') if rtl else ('chevron_left', 'chevron_right')
        with ui.row(wrap=False).classes(f'{BAR_CLASS} w-full items-center print-hide').props(
                f'role=toolbar aria-label="{tr("Reading mode")}"') as bar:
            bar.on('click', js_handler=RESUME_JS)
            from web.state import state as app_state  # the catalogue: what Browse's heading names it
            named = record_heading(getattr(app_state, 'meta_mgr', None), page.sys_id, page.shelfmark or '')
            ui.label(named or page.sys_id or '').classes('browse-reading-shelfmark').props('dir=auto')
            # The page: no data-action, the arrow keys press the page's own buttons.
            with ui.row(wrap=False).classes('items-center browse-reading-group'):
                prev_off = single_page or page.current_idx <= 1
                ui.button(icon=back, on_click=lambda: load_page(direction=-1)).props(
                    f'flat round dense {"disabled" if prev_off else ""} data-ux="browse_page" '
                    f'aria-label="{tr("Previous Page")}"').tooltip(f'{tr("Previous Page")} ({"→" if rtl else "←"})')
                ui.label(f'{page.p_num} / {page.total_pages}' if page.total_pages else str(page.p_num)).classes(
                    'text-sm').style('direction: ltr; unicode-bidi: isolate; white-space: nowrap;')
                next_off = single_page or page.current_idx >= page.total_pages
                ui.button(icon=forward, on_click=lambda: load_page(direction=1)).props(
                    f'flat round dense {"disabled" if next_off else ""} data-ux="browse_page" '
                    f'aria-label="{tr("Next Page")}"').tooltip(f'{tr("Next Page")} ({"←" if rtl else "→"})')
            if self.trail and self.trail_kept:
                self._results(*self.trail, back=back, forward=forward)
            ui.element('div').classes('flex-grow browse-reading-spacer')
            self._slots['version'] = ui.row(wrap=False).classes('items-center no-wrap browse-reading-version')
            self._slots['dictionary'] = ui.row(wrap=False).classes('items-center no-wrap browse-reading-dictionary')
            copy_address_on_click(ui.button(icon='share').props(
                f'flat round dense aria-label="{tr("Copy Link")}" {NO_RESUME_ATTR}').tooltip(tr('Copy Link')),
                drop_params=(PARAM,), success_message=tr('Link copied!'))
            if has_image:
                self._switch = ui.button(on_click=lambda: self.show_pane(
                    'image' if self.state.reading_pane == 'text' else 'text')).props(
                    'flat dense no-caps data-testid="reading-pane"').classes('browse-phone-only')
            ui.button(icon='fullscreen_exit', on_click=lambda: self.set(False)).props(
                f'flat round dense aria-label="{tr("Exit reading mode")}" {EXIT_ATTR}'
            ).on('click', js_handler=LEAVE_JS).tooltip(f'{tr("Exit reading mode")} (Esc)')
        self._paint()

    def _results(self, trail, index: int, *, back: str, forward: str) -> None:
        """The search's Previous / Next result, as its bar's; the next result opens in the mode."""
        from web.components.results_trail import bar_label, count_label, item_url, step_labels

        def _go_js(i: int) -> str:
            return f'() => location.replace({json.dumps(item_url(trail, i) + f"&{PARAM}=1")})'

        last = len(trail.items) - 1
        total = f'{trail.total or len(trail.items):,}' + ('+' if trail.more else '')
        previous, following = step_labels(trail)
        with ui.row(wrap=False).classes('items-center browse-reading-group').props(
                'data-testid="reading-results"'):
            # its own sign: the page's arrows are beside it
            ui.icon('manage_search', size='sm').style('color: var(--text-secondary);').tooltip(bar_label(trail))
            prev_btn = ui.button(icon=back).props(
                f'flat round dense aria-label="{previous}" {NO_RESUME_ATTR}').tooltip(previous)
            if index > 0:
                prev_btn.on('click', js_handler=_go_js(index - 1))
            else:
                prev_btn.disable()
            ui.label(f'{trail.start + index + 1:,} / {total}').classes('browse-reading-count').tooltip(count_label(trail, index))
            next_btn = ui.button(icon=forward).props(
                f'flat round dense aria-label="{following}" {NO_RESUME_ATTR}').tooltip(following)
            if index < last:
                next_btn.on('click', js_handler=_go_js(index + 1))
            else:
                next_btn.disable()
