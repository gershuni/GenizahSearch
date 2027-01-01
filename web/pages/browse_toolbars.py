# -*- coding: utf-8 -*-
"""The manuscript page's bars on Browse (design review 2026-12, web item 7).

Four bars became three, each control beside what it acts on, nothing removed and nothing behind a
menu on a wider screen:

* the green card: the go-to box and Pick from the shelf end the shelfmark's line (``card_goto``);
  the manuscript's actions after its labelled links (``card_actions``); its last line the place on
  the shelf, then the plain record (``card_foot``);
* the page's bar: the pager, then one switch for the view (``view_switch``);
* the image's head: its sources, then its tools in three groups (``image_tools``);
* the text's head: the version, what is done with the text, how it reads, the line numbers above
  the numbers (``text_head_groups``).

A row too narrow wraps whole groups, never a lone icon (the CSS in ``web/pages/browse.py``,
``VIEWER_STYLES``). A phone keeps its own layout: the card's links and actions carry
``browse-wide-only`` and the card's ⋮ menu stands in for them; the page's bar is two lines there,
the pager and the view, then the page's tools and what is known; the image's head is one line, its
sources, zoom, full screen, and the view's tools (rotate, reset, the adjustments) and Hide image in
sight where they fit, in a ⋮ where they do not (``image_tools``); the text's head keeps every tool in
sight. A phone keeps the lookup's own card, which the go-to box stands in for on a wider screen.

Everything the page knows comes in as arguments: these only draw.
"""
from __future__ import annotations

import json
from typing import Any, Awaitable, Callable, Optional

from nicegui import ui

from shared.shelfmark_tree_view import CRUMB_SEP, is_number_in, number_at
from web.clipboard import copy_on_click
from web.components.plain_record_link import plain_record_link
from web.pages.browse_image_tools import ADJUST_TOGGLE_JS
from web.pages.browse_start import start_over_button
from web.tool_icons import RANDOM_FRAGMENT_ICON, tool_icon
from web.translations import is_rtl, tr


def card_goto(go: Callable[[str], Awaitable[None]], pick: Optional[Callable[[], Any]],
              recent: Optional[Callable[[], Any]] = None, start_over: Optional[Callable] = None,
              on_random: Optional[Callable] = None) -> None:
    """The green card's go-to box and Pick from the shelf (``pick``; None without the shelf's file),
    then Recently Viewed (``recent`` draws its clock) and Start over (``start_over``): one control, over
    the manuscript's own actions, on a wider screen (``browse-wide-only``). While it is drawn the
    lookup's own card above is hidden (``.browse-root:has(.browse-card-goto)``); with no manuscript
    shown, an error among them, that card is back, its box holding what was typed here (``go``)."""
    with ui.element('div').classes('browse-card-goto browse-wide-only print-hide'):
        with ui.element('div').classes('browse-card-goto-field'):
            box = ui.input(placeholder=tr('Go to shelfmark')).props(
                f'dense borderless input-class="browse-card-goto-input" '
                f'aria-label="{tr("Enter shelfmark or NLI system ID")}" data-testid="browse-card-goto"'
            ).classes('flex-1')

            async def _go():
                query = (box.value or '').strip()
                if query:
                    await go(query)

            box.on('keydown.enter', _go).props('enterkeyhint=go')
            ui.button(icon='search', on_click=_go).props(
                f'flat round dense size=sm aria-label="{tr("Go")}"').classes('browse-card-goto-go').tooltip(tr('Go'))
        if pick is not None:
            ui.button(tr('Pick from the shelf'), icon=tool_icon('shelf'), on_click=pick).props(
                f'flat dense no-caps aria-label="{tr("Pick from the shelf")}" data-testid="browse-card-shelf" data-tour=shelf-picker'
            ).classes('browse-card-shelf').tooltip(tr('Pick from the shelf'))
        if recent is not None:
            recent()
        if on_random is not None:
            random_label = tr('Open a random fragment')
            ui.button(icon=RANDOM_FRAGMENT_ICON, on_click=on_random).props(
                f'flat round dense aria-label="{random_label}" data-testid="browse-card-random"').tooltip(random_label)
        if start_over is not None:
            start_over_button(start_over, props='flat dense no-caps',
                              classes='browse-card-start-over')


def card_actions(star_icon: str, add_to_list: Callable, shelfmark: str) -> None:
    """The manuscript's own actions, after a rule, one group that wraps whole: a list, copy the
    shelfmark, copy the link. A phone shows the last two beside ⋮ (the group is placed by the
    phone's rule for ``.browse-header-tool``); the list and the Reading Desk are in its ⋮ menu (the
    desk, wider, is in the page bar's view switch: ``view_switch``)."""
    with ui.element('span').classes('inline-flex items-center no-wrap browse-header-tool browse-card-acts'):
        ui.button(icon=star_icon, on_click=add_to_list).props(
            f'flat round dense aria-label="{tr("Add to List")}"').tooltip(
            tr('In List') if star_icon == 'star' else tr('Add to List')).classes('browse-wide-only browse-star-filled')

        def _copy_share_link():
            ui.run_javascript('''
                navigator.clipboard.writeText(window.location.href).then(() => {
                    // Brief visual feedback via a toast-like notification
                    const t = document.createElement('div');
                    t.textContent = ''' + repr(tr('Link copied!')) + ''';
                    t.style.cssText = 'position:fixed;bottom:calc(20px + var(--phone-bar-room, 0px));left:50%;transform:translateX(-50%);background:var(--primary-ground);color:var(--text-on-masthead);padding:8px 16px;border-radius:6px;z-index:9999;font-size:14px;';
                    document.body.appendChild(t);
                    setTimeout(() => t.remove(), 2000);
                });
            ''')
        # Copy the shelfmark, then share (handy on a phone above all): both in sight on every width.
        if shelfmark:
            # through the site's copy (web/clipboard.py): exact, "copied" only when the browser
            # says so, and written in the click itself, which a phone's browser asks
            copy_on_click(ui.button(icon='content_copy').props(
                f'flat round dense aria-label="{tr("Copy shelfmark")}" data-testid="browse-copy-shelfmark"'
            ).tooltip(tr('Copy shelfmark')).classes('browse-header-tool'), shelfmark, success_message=tr('Copied'))
        ui.button(icon='share', on_click=_copy_share_link).props(
            f'flat round dense aria-label="{tr("Copy Link")}"').tooltip(tr('Copy Link')).classes('browse-header-tool')


def card_foot(on_shelf: Optional[dict], record_sys_id: Optional[str], open_at: Callable[[Any], Any],
              start_over: Optional[Callable] = None, *, heading: str = '', library_code: str = '') -> None:
    """The card's first line, over the shelfmark: the place on the shelf (``on_shelf``: its crumbs, each opening
    the shelf there, and the shelfmark as it stands there), then the plain record of ``record_sys_id``. The
    path begins with the page's own name, which starts over (``start_over``: the start page). A
    phone has both in the card's ⋮ menu. What the card's ``heading`` and ``library_code`` say and the path repeats is
    marked: the heading leaves out the library, a narrow card's path the shelfmark. At a former owner's place it is not a repetition, and stays."""
    repeats = ''
    if on_shelf and library_code and library_code in on_shelf.get('codes', ()):
        repeats += ' repeats-library'
    if on_shelf and is_number_in(number_at(on_shelf.get('leaf')), heading):
        repeats += ' repeats-number'
    with ui.element('div').classes('browse-card-foot browse-wide-only'):
        if on_shelf:
            with ui.element('nav').props(
                    f'aria-label="{tr("Place on the shelf")}" data-testid="shelf-place"').classes(
                    'browse-shelf-place' + repeats):
                if start_over is not None:
                    ui.link(tr('Browse by Shelfmark')).on('click', start_over).on(
                        'keydown.enter', start_over).on('keydown.space.prevent', start_over).props(
                        f'tabindex="0" role="button" data-testid="shelf-place-start" '
                        f'aria-label="{tr("Start over")}"').style('cursor: pointer;').tooltip(tr('Start over'))
                    ui.label(CRUMB_SEP).classes('browse-card-sep browse-on-masthead-soft')
                for i, (nid, name) in enumerate(on_shelf['crumbs']):
                    if i:
                        ui.label(CRUMB_SEP).classes('browse-card-sep browse-on-masthead-soft')
                    open_here = (lambda _e=None, n=nid: open_at(n))
                    ui.link(name).on('click', open_here).on('keydown.enter', open_here).on(
                        'keydown.space.prevent', open_here).props(
                        f'data-node="{nid}" tabindex="0" role="button"' + ('' if i else ' data-testid="shelf-place-library"')).style('cursor: pointer;')
                number = number_at(on_shelf.get('leaf'))
                if number:
                    ui.label(CRUMB_SEP).classes('browse-card-sep browse-on-masthead-soft')
                    ui.label(number).classes('browse-on-masthead-soft').props('dir="auto" aria-current="true" data-testid="shelf-place-number"')
        if record_sys_id:
            if on_shelf:
                ui.label('·').classes('browse-on-masthead-soft browse-card-foot-dot')
            plain_record_link(record_sys_id)


def card_pager(on_shelf: Optional[dict], navigate: Callable[[int], Any]) -> None:
    """Previous and next in shelf order (``navigate(-1)``, ``navigate(1)``), beside the shelfmark, the
    manuscript's place among those of its shelf ("300 of 4,084") between them. A phone has the two at the
    ends of the title's line, and the place in the card's ⋮ menu. Without the shelf's file (``on_shelf``
    None) they follow the older order, and are named without a shelfmark."""
    prev_tip, next_tip = tr('Previous manuscript'), tr('Next manuscript')
    if on_shelf is not None:
        prev_tip = (tr('Previous on the shelf: {shelfmark}').format(shelfmark=on_shelf['prev'].shelfmark)
                    if on_shelf['prev'] else tr('At the start of the shelf'))
        next_tip = (tr('Next on the shelf: {shelfmark}').format(shelfmark=on_shelf['next'].shelfmark)
                    if on_shelf['next'] else tr('At the end of the shelf'))
    back, on = ('skip_next', 'skip_previous') if is_rtl() else ('skip_previous', 'skip_next')
    with ui.element('div').classes('browse-card-pager'):
        ui.button(icon=back, on_click=lambda: navigate(-1)).props(
            'flat round aria-label="Previous manuscript" data-action="prev-manuscript" data-ux="browse_page"').tooltip(prev_tip)
        position = on_shelf['position'] if on_shelf else None
        if position is not None:
            ui.label(tr('{index} of {total}').format(index=f'{position.index:,}', total=f'{position.total:,}')).classes(
                'browse-card-position browse-wide-only').props('data-testid="shelf-place-position"')
        ui.button(icon=on, on_click=lambda: navigate(1)).props(
            'flat round aria-label="Next manuscript" data-action="next-manuscript" data-ux="browse_page"').tooltip(next_tip)


def view_switch(view_all: bool, toggle_view_all: Callable, reading: Any,
                add_to_desk: Optional[Callable] = None) -> None:
    """One page | All pages | Reading mode | Reading Desk: one switch, the view shown marked
    (``aria-pressed``). The Reading Desk adds this manuscript to the desk and opens it (``add_to_desk``;
    None: not offered). A phone has the reading mode on the green card (``reading.toggle_button``) and
    the desk in the card's ⋮."""
    with ui.element('div').classes('browse-view-switch').props('role="group"'):
        for label, all_pages, tip in ((tr('One page'), False, tr('Hide Full Manuscript')),
                                      (tr('All pages'), True, tr('Show Full Manuscript'))):
            on = view_all == all_pages
            option = ui.button(label, on_click=None if on else toggle_view_all).props(
                f'flat dense no-caps aria-pressed="{"true" if on else "false"}"'
            ).classes('browse-view-opt' + (' is-on' if on else '') + (' browse-view-all' if all_pages else ''))
            if not on:
                option.tooltip(tip)
        reading.toggle_button('bar')  # the reading mode (F), a wider screen's
        if add_to_desk is not None:
            # the manuscript beside others, a view of the page too (it was on the green card, with
            # the manuscript's actions)
            ui.button(tr('Reading Desk'), icon='auto_stories', on_click=add_to_desk).props(
                f'flat dense no-caps aria-label="{tr("Add to Reading Desk")}" data-testid="browse-view-desk"'
            ).classes('browse-view-opt browse-view-desk browse-wide-only').tooltip(tr('Add to Reading Desk'))


#: The view's tools and Hide image, which a phone's image head has in its ⋮ (``image_tools``): each entry
#: clicks its button (``data-action``), hidden there, so its own handlers run, in the browser and on the
#: server, and nothing is drawn or done twice. (words, icon, data-action)
PHONE_IMAGE_MENU = (('Rotate Left', 'rotate_left', 'rotate-left'),
                    ('Rotate Right', 'rotate_right', 'rotate-right'),
                    ('Reset View', 'restart_alt', 'zoom-reset'),
                    ('Image adjustments', 'tune', 'adjust'),
                    ('Hide image', 'hide_image', 'hide-image'))


def phone_image_entries(measure: bool, gap: bool = False) -> tuple:
    """The ⋮'s entries; the measuring tool's and the gap tool's before Hide image, where the page has them."""
    return (*PHONE_IMAGE_MENU[:-1], *([('Measure', 'straighten', 'measure')] if measure else []),
            *([('What fits in a gap', 'space_bar', 'gap')] if gap else []), PHONE_IMAGE_MENU[-1])


def _press_js(action: str) -> str:
    """Presses the image head's button marked ``data-action=<action>`` (hidden on a phone)."""
    sel = json.dumps(f'.browse-image-head .q-btn[data-action="{action}"]')
    return f'() => {{ const b = document.querySelector({sel}); if (b) b.click(); }}'


def _phone_image_menu(on_frame: str, measure: bool = False, words_on_image: Any = None, gap: bool = False) -> None:
    """A phone's ⋮ on the image's head, beside full screen: rotate, reset, the adjustments and Hide image, so the head is one line and the image
    starts higher. Only where they do not fit that line: where they do, the browser marks the head
    ``data-roomy`` (``browseFitImageHead`` in Browse's page script), they are in sight and the ⋮ goes
    (no menu where there is room). Hide image is not offered in
    full screen nor in the reading mode (Browse's CSS, browse_reading's: the image shows there whatever
    its state); the menu opens over full screen's layer (``browse-image-menu``)."""
    with ui.button(icon='more_vert').props(
            f'{on_frame} aria-label="{tr("More actions")}" data-testid="browse-image-more" data-tour-opener="measure gap word-places"').classes(
            'browse-phone-only browse-image-more').tooltip(tr('More actions')):
        with ui.menu().classes('browse-more-menu browse-image-menu'):
            for words, icon, action in phone_image_entries(measure, gap):
                if action == 'hide-image' and words_on_image is not None:
                    words_on_image.entry()
                extra = ' browse-image-hide-entry' if action == 'hide-image' else ''
                item = ui.menu_item().classes(f'browse-menu-item{extra}').props(
                    f'data-image-entry="{action}"' + (f' data-new={action}' if action in ('measure', 'gap') else ''))
                item.on('click', js_handler=_press_js(action))
                with item:
                    with ui.item_section().props('avatar').classes('browse-menu-icon'):
                        ui.icon(icon, size='20px')
                    ui.item_section(tr(words))


def image_tools(*, zoom: str, zoom_js: tuple, rotate: tuple, reset: Callable, adjust: Callable,
                fullscreen: Callable, hide: str, measure: Optional[str] = None, words_on_image: Any = None,
                gap: Optional[str] = None) -> None:
    """The image's tools in three groups, each wrapping whole when the pane is narrow (never a lone
    icon on a line): zoom (``zoom`` the level shown; ``zoom_js`` out, in, reset, run in the browser);
    the view (rotate, reset, the image adjustments' sliders, ``adjust``); the screen (full screen,
    ``hide``, run in the browser: the text then has the page's width, and Show image at the start of the
    text's head, or Image on the page's bar, brings it back). On a phone the view and Hide image are in sight
    where they fit the head's one line (full screen, one source, a wider phone), and otherwise in a ⋮
    beside full screen (``_phone_image_menu``), so the head, the sources first, is one line. ``measure``:
    the measuring tool's switch, run in the browser (``web/components/image_scale.py``); ``gap``: the gap
    tool's (``web/components/gap_tool.py``); None: not offered.
    ``words_on_image``: the page's ``word_positions.Choices``, its button beside them."""
    zoom_out_js, zoom_in_js, zoom_reset_js = zoom_js
    rotate_left, rotate_right = rotate
    on_frame = 'flat round size=sm text-color=white'
    with ui.row().classes('items-center no-wrap browse-image-group'):
        ui.button(icon='remove').props(f'{on_frame} aria-label="{tr("Zoom out")}" data-action="zoom-out"').on('click', js_handler=zoom_out_js).tooltip(f'{tr("Zoom out")} (−)')
        ui.label(zoom).classes('zoom-level-label text-white text-sm px-2')
        ui.button(icon='add').props(f'{on_frame} aria-label="{tr("Zoom in")}" data-action="zoom-in"').on('click', js_handler=zoom_in_js).tooltip(f'{tr("Zoom in")} (+)')
    with ui.row().classes('items-center no-wrap browse-image-group browse-wide-only'):
        ui.button(icon='rotate_left', on_click=rotate_left).props(
            f'{on_frame} aria-label="{tr("Rotate Left")}" data-action="rotate-left"').tooltip(tr('Rotate Left'))
        ui.button(icon='rotate_right', on_click=rotate_right).props(
            f'{on_frame} aria-label="{tr("Rotate Right")}" data-action="rotate-right"').tooltip(tr('Rotate Right'))
        ui.button(icon='restart_alt').props(f'{on_frame} aria-label="{tr("Reset View")}" data-action="zoom-reset"').on(
            'click', reset, [], js_handler=zoom_reset_js).tooltip(f'{tr("Reset View")} (0)')
        # The slider row below the image is folded behind this one button at every width; it opens in
        # the browser. Beside rotate and reset: it changes the view too.
        ui.button(icon='tune').props(f'{on_frame} aria-label="{tr("Image adjustments")}" data-action="adjust"').classes(
            'browse-adjust-toggle').on('click', adjust, js_handler=ADJUST_TOGGLE_JS).tooltip(tr('Image adjustments'))
        if measure:
            ui.button(icon='straighten').props(f'{on_frame} aria-label="{tr("Measure")}" data-action="measure" data-tour=measure').on(
                'click', js_handler=measure).tooltip(tr('Measure'))
        if gap:
            ui.button(icon='space_bar').props(f'{on_frame} aria-label="{tr("What fits in a gap")}" data-action="gap" data-tour=gap').on(
                'click', js_handler=gap).tooltip(tr('What fits in a gap'))
        if words_on_image is not None:
            words_on_image.button(on_frame, 'browse-image-word-places', 'browse-image-menu')
    with ui.row().classes('items-center no-wrap browse-image-group'):
        ui.button(icon='fullscreen', on_click=fullscreen).props(
            f'{on_frame} aria-label="{tr("Fullscreen Image")}" data-action="fullscreen"').tooltip(tr('Fullscreen Image'))
        # a phone's in the ⋮ beside it
        ui.button(icon='hide_image').on('click', js_handler=hide).props(
            f'{on_frame} aria-label="{tr("Hide image")}" data-tool="image" data-action="hide-image"'
        ).classes('browse-image-hide browse-wide-only').tooltip(tr('Hide image'))
        _phone_image_menu(on_frame, bool(measure), words_on_image, bool(gap))


def text_head_groups() -> tuple:
    """The text's head's groups, drawn in it: the version (its chooser and help, which the
    enrichment's later pass refills), a spacer, what is done with the text (copy, print, Edit, Send
    comment), how it reads (A- A+, the dictionaries), and the line numbers' button, which the CSS
    places above the numbers, on the text's own start (``.browse-text-lines``). Returns the four to
    fill: version, lines, acts, display."""
    version = ui.row().classes('items-center no-wrap gap-1 browse-text-version')
    ui.element('div').classes('flex-grow browse-text-head-grow')
    acts = ui.row().classes('items-center no-wrap gap-1 browse-text-acts')
    display = ui.row().classes('items-center no-wrap gap-1 browse-text-display')
    lines = ui.row().classes('items-center no-wrap browse-text-lines')
    return version, lines, acts, display


# -- the Reading Desk (design review 2026-12, drawn with the manuscript page's bars) ---------------
#
# One bar for the desk, in place of two: the desk's green heading (its name, how many fragments,
# Open in Puzzle, Back to Page View) and the add bar under it (the box, Pick from the shelf, Add
# from List, and the count again). Each text's version chooser is on its fragment's row.
#
# One line where it fits: every tool named; narrower, Pick from the shelf, Add
# from List and Open in Puzzle give their words up for their icons; narrower still, two lines, the
# name and the way out on the first and what adds to the desk, named again, on the second. What one
# line needs, measured 2026-12-22 at 1440px (the box 190px): (the language, whether the desk offers
# Open in Puzzle -- two or more fragments --, every tool named, the tools as icons), in px.
DESK_FIT = (
    ('html:not([dir="rtl"])', True, 1007, 719),
    ('html[dir="rtl"]', True, 891, 662),
    ('html:not([dir="rtl"])', False, 870, 670),
    ('html[dir="rtl"]', False, 788, 623),
)
_DESK_FIT_SLACK = 19  # a longer count ("12 fragments"), as the page bar's measured points have


def _desk_fit_css() -> str:
    rules = []
    hide = ('.rd-desk-label .q-btn__content > .block { font-size: 0; width: 0; overflow: hidden; }',
            '.rd-desk-label .q-btn__content > .q-icon { margin: 0; }')
    for lang, puzzle, named, icons in DESK_FIT:
        row = f'{lang} .rd-desk-row' + (':has(.rd-desk-puzzle)' if puzzle else ':not(:has(.rd-desk-puzzle))')
        two = icons + _DESK_FIT_SLACK
        rules.append(f'@container (min-width: {two + 1}px) and (max-width: {named + _DESK_FIT_SLACK}px) {{\n'
                     + ''.join(f'    {row} {rule}\n' for rule in hide) + '}')
        rules.append(f'@container (max-width: {two}px) {{\n'
                     f'    {row} > .rd-desk-sep {{ display: none; }}\n'
                     f'    {row} > .rd-desk-leave {{ order: 2; }}\n'
                     f'    {row} > .rd-desk-add {{ order: 3; flex: 1 1 100%; }}\n}}')
    return '\n'.join(rules)


DESK_FIT_CSS = _desk_fit_css()

DESK_CSS = '''
.rd-desk-bar { container-type: inline-size; padding: 6px 10px !important; gap: 0 !important; }
.rd-desk-row { gap: 6px 8px !important; flex-wrap: wrap !important; align-items: center; }
.rd-desk-name { gap: 8px !important; padding-inline: 2px; }
.rd-desk-name .q-icon { color: var(--q-primary); font-size: 22px; }
.rd-desk-title { font-size: 15px; font-weight: 700; color: var(--text-primary); white-space: nowrap; }
.rd-desk-count { font-size: 13px; color: var(--text-secondary); white-space: nowrap; }
.rd-desk-sep { height: 24px; align-self: center; }
.rd-desk-add, .rd-desk-leave { gap: 4px !important; }
.rd-desk-add .rd-add-box { width: 190px; flex: none; }
/* the page bar's tools are drawn larger: at 1440px the bar is one line in either language */
.rd-desk-bar .q-btn { font-size: 13px; }
.rd-desk-add .rd-add-go { width: 34px; min-width: 34px; min-height: 34px; padding: 0; border-radius: 8px; }
''' + DESK_FIT_CSS + '''
/* a bar narrower than its add group: the tools' words go, the icon keeps the name (aria-label, tooltip) */
@container (max-width: 600px) {
    .rd-desk-label .q-btn__content > .block { font-size: 0; width: 0; overflow: hidden; }
    .rd-desk-label .q-btn__content > .q-icon { margin: 0; }
}
/* a phone: the desk's name and the way back on the first line, the box and its tools under them */
@media (max-width: 640px) {
    .rd-desk-sep, .rd-desk-grow { display: none; }
    .rd-desk-leave { display: contents; }
    .rd-desk-name { order: 0; flex: 1 1 auto; min-width: 0; }
    .rd-desk-back { order: 1; }
    /* the first line has no room for the way back's words beside the desk's name and count */
    .rd-desk-back .q-btn__content > .block { font-size: 0; width: 0; overflow: hidden; }
    .rd-desk-back .q-btn__content > .q-icon { margin: 0; }
    .rd-desk-add { order: 2 !important; flex: 1 1 60% !important; min-width: 0; }  /* over the rules above */
    .rd-desk-add .rd-add-box { flex: 1 1 auto; width: auto; min-width: 0; }
    .rd-desk-puzzle { order: 3; }
}
/* each text's version chooser on its fragment's row; a narrow pane gives it the row's second line */
/* stretched: the scroll area's column puts its children at their own width, which a container has none of */
.rd-text-frag { container-type: inline-size; align-self: stretch; }
.rd-text-frag .rd-frag-row { flex-wrap: wrap; gap: 4px 6px !important; }
.rd-frag-tools { margin-inline-start: auto; }
.rd-text-frag .rd-frag-row { padding: 6px !important; }
.rd-frag-name { gap: 6px !important; }
/* the room the name and the buttons leave; a long edition's name is cut in its box (at its own width
   it ran past the column, and on a wide screen sent the buttons to a line of their own) */
.rd-text-frag .rd-frag-version { flex: 1 1 240px; min-width: 0; max-width: 100%; }
.rd-frag-version .q-field { flex: 0 1 auto; min-width: 0; max-width: 100%; }
.rd-frag-version .q-field__native > span { min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
/* one line needs about 540px (measured 2026-12-22, the current fragment's badge and an FGP version):
   narrower, the chooser takes the row's last line; the move and remove buttons wrap together */
@container (max-width: 539px) { .rd-text-frag .rd-frag-version { order: 9; flex-basis: 100%; } }
'''


#: The version shown in a chooser too narrow for its name: in the name's own direction, so that an
#: edition named in English is cut at its end on a Hebrew page too, not at its start.
VERSION_SHOWN = '<span dir="auto">{{ props.opt.label }}</span>'


def desk_count(count: int) -> str:
    """How many fragments are on the desk ("1 fragment", not "1 fragments")."""
    return tr('1 fragment') if count == 1 else f'{count} {tr("fragments")}'


def desk_bar(*, name: str, count: int, add: Callable[..., Awaitable[None]],
             shelf_pick: Callable[[], Any], add_from_list: Callable[[], Any],
             open_in_puzzle: Optional[Callable[[], Any]], back: Callable[[], Any], back_icon: str) -> None:
    """The desk's bar: its name and how many fragments, once; then what adds to it, the box (``add(
    value, on_added=...)``, awaited; the box is cleared once something was added), Pick from the shelf
    (``shelf_pick()`` draws it, or nothing when no shelf tree is served) and Add from List; then
    Open in Puzzle (``open_in_puzzle``, None: not offered) and Back to Page View. Each group wraps
    whole; a phone puts the name and the way back on the first line."""
    with ui.card().classes('w-full mb-2 rd-desk-bar print-hide'):
        with ui.row().classes('w-full rd-desk-row'):
            with ui.row().classes('items-center no-wrap rd-desk-name'):
                ui.icon('auto_stories')
                ui.label(name).classes('rd-desk-title')
                ui.label(desk_count(count)).classes('rd-desk-count').props('data-testid="rd-desk-count"')
            ui.separator().props('vertical').classes('rd-desk-sep')
            with ui.row().classes('items-center no-wrap rd-desk-add'):
                box = ui.input(placeholder=tr('Add by shelfmark...')).props(
                    'dense outlined clearable color=primary').classes('rd-add-box')

                async def _add():
                    # Enter and + both come here; the box is cleared only once a record is added
                    def _clear():
                        try:
                            box.value = ''
                        except RuntimeError:
                            pass  # the bar was drawn again meanwhile
                    await add(box.value, on_added=_clear)

                box.on('keydown.enter', _add).props('enterkeyhint=done')
                ui.button(icon='add', on_click=_add).props(
                    f'unelevated dense color=primary aria-label="{tr("Add")}" data-testid="rd-add"'
                ).classes('rd-add-go').tooltip(tr('Add'))
                picker = shelf_pick()
                if picker is not None:
                    picker.classes('rd-desk-label')
                ui.button(tr('Add from List'), icon='playlist_add', on_click=add_from_list).props(
                    f'flat dense no-caps color=primary aria-label="{tr("Add from List")}"'
                ).classes('rd-desk-label').tooltip(tr('Add from List'))
            ui.element('div').classes('flex-grow rd-desk-grow')
            with ui.row().classes('items-center no-wrap rd-desk-leave'):
                if open_in_puzzle is not None:
                    ui.button(tr('Open in Puzzle'), icon=tool_icon('puzzle'), on_click=open_in_puzzle).props(
                        f'flat dense no-caps color=primary aria-label="{tr("Open in Puzzle")}"'
                    ).classes('rd-desk-label rd-desk-puzzle').tooltip(tr('Open in Puzzle'))
                ui.button(tr('Back to Page View'), icon=back_icon, on_click=back).props(
                    f'flat dense no-caps color=primary aria-label="{tr("Back to Page View")}"'
                ).classes('rd-desk-back').tooltip(tr('Back to Page View'))
