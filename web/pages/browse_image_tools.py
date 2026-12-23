# -*- coding: utf-8 -*-
"""The /browse image's adjustments, Reset Image, and its page buttons in full screen.

The adjustments (brightness, contrast, gamma, invert) are applied in the browser as a slider
moves: ``window.browseAdjust`` in browse.py's page script, on both viewers at once (the
panel's and the fullscreen editor's). Each step used to go through the server, about 0.3 s
(2026-12-13). The page only hears the values and keeps them in ``BrowseState``, so the
sliders of a rebuilt page and of the other set show what the image shows. A new image (a page
turn, another library, another manuscript) starts from the defaults
(``browse_state.reset_view``); the `tune` row stays open or closed as the reader left it.
"""
from __future__ import annotations

from typing import Callable

from nicegui import ui

from web.pages.browse_state import ADJUST_DEFAULTS, ADJUST_RANGES, clamp_adjustment, reset_adjustments
from web.translations import is_rtl, tr

# A new image: both viewers back to the whole page, upright and unadjusted (their state
# outlives the image they were drawn on).
VIEW_AFRESH_JS = ('[window.manuscriptViewer, window.fsEditViewer].forEach('
                  'function(v) { if (v && v.reset) v.reset(); });')
# A slider applies its value in the browser as it moves; its own value reaches the server.
ADJUST_LIVE_JS = "(value) => {{ if (window.browseAdjust) window.browseAdjust('{kind}', value); }}"
# Invert flips in the browser and sends the new state.
INVERT_JS = "() => { if (window.browseAdjust) emit(window.browseAdjust('invert')); }"
# Reset Image: the adjustments and the rotation, the zoom kept. Its icon is not Reset View's
# (restart_alt, on the head above).
RESET_IMAGE_ICON = 'settings_backup_restore'
RESET_IMAGE_JS = "(e) => { if (window.browseAdjust) window.browseAdjust('reset'); emit(e); }"
# `tune` opens the row in the browser and sends whether it is open.
ADJUST_TOGGLE_JS = ("() => { var row = document.querySelector('.browse-image-adjust');"
                    " if (row) emit(row.classList.toggle('is-open')); }")

_ADJUSTMENTS = (('brightness', 'brightness_6', 'Brightness'),
                ('contrast', 'contrast', 'Contrast'),
                ('gamma', 'timeline', 'Gamma'))


class ImageAdjustments:
    """The page's adjustment controls over ``state`` (BrowseState) and ``slider_refs`` (the
    page's sliders by key: ``brightness``, ``fs_brightness``...). ``sync_rotation`` puts the
    page's rotation sliders back to ``state.rotation``; ``rotation_slider(key, width_class)``
    draws one."""

    def __init__(self, state, slider_refs: dict, sync_rotation: Callable[[], None],
                 rotation_slider: Callable[[str, str], None]):
        self.state = state
        self.slider_refs = slider_refs
        self.sync_rotation = sync_rotation
        self.rotation_slider = rotation_slider

    def sync(self) -> None:
        """Both sets of sliders show the page's values (a slider set here pushes nothing)."""
        for kind in ADJUST_DEFAULTS:
            value = getattr(self.state, kind)
            for key in (kind, f'fs_{kind}'):
                slider = self.slider_refs.get(key)
                if slider is not None and not slider.is_deleted and slider.value != value:
                    slider.value = value

    def slider(self, kind: str, key: str, label: str) -> ui.slider:
        """One adjustment's slider at the page's value."""
        low, high = ADJUST_RANGES[kind]

        def heard(e):
            setattr(self.state, kind, clamp_adjustment(kind, e.value))
            self.sync()  # the other set (the editor's, the panel's) follows

        slider = ui.slider(min=low, max=high, step=1, value=getattr(self.state, kind), on_change=heard).props(
            f'dark dense aria-label="{label}"').classes('w-20')
        slider.on('update:model-value', js_handler=ADJUST_LIVE_JS.format(kind=kind))
        self.slider_refs[key] = slider
        return slider

    def heard_invert(self, e) -> None:
        on = getattr(e, 'args', None)
        self.state.invert = on if isinstance(on, bool) else not self.state.invert

    def reset_image(self) -> None:
        """Reset Image, done in the browser by RESET_IMAGE_JS: recorded here and the sliders
        put back. Nothing is pushed to the viewers: a second reset a round trip later would undo
        what the reader did in between."""
        reset_adjustments(self.state)
        self.state.rotation = 0
        self.sync_rotation()
        self.sync()

    def heard_toggle(self, e, row) -> None:
        """`tune` opened or closed the row in the browser; kept for the next page."""
        opened = getattr(e, 'args', None)
        self.state.adjust_open = opened if isinstance(opened, bool) else not self.state.adjust_open
        if not row.is_deleted:
            row.classes(add='is-open') if self.state.adjust_open else row.classes(remove='is-open')

    def controls(self, *, editor: bool) -> None:
        """The rotation, the three sliders each beside its icon (they wrapped apart, gamma's icon
        at the end of one line and its slider on the next), Invert, and Reset Image, an icon of its
        own (it had Reset View's, one row up, then words alone, a third line on a phone) and its
        words where there is room. ``editor``: the fullscreen editor's set."""
        prefix = 'fs_' if editor else ''
        pair = 'items-center no-wrap' if editor else 'items-center no-wrap browse-adjust-pair'
        with ui.row().classes(pair if editor else f'{pair} browse-rotate-pair').style('gap: 4px;'):
            self.rotation_slider(f'{prefix}rotate', 'w-24')
        for kind, icon, label in _ADJUSTMENTS:
            with ui.row().classes(pair).style('gap: 4px;'):
                icon_el = ui.icon(icon)
                if editor:
                    icon_el.style('color: #ccc; font-size: 1rem;')
                else:
                    icon_el.classes('text-white text-sm')
                icon_el.tooltip(tr(label))
                self.slider(kind, f'{prefix}{kind}', tr(label))
        colour = '' if editor else ' text-color=white'
        ui.button(icon='exposure').props(f'flat round size=sm{colour} aria-label="{tr("Invert Colors")}"').on(
            'click', self.heard_invert, js_handler=INVERT_JS).tooltip(tr('Invert Colors'))
        # its words an element of their own, shown only where they add no line to the row
        # (browseFitImageHead; Quasar's label is `.block`, which its layered !important keeps in sight)
        with ui.button(icon=RESET_IMAGE_ICON).props(
                f'flat dense no-caps size=sm{colour} aria-label="{tr("Reset Image")}"').classes('browse-reset-image').on(
                'click', self.reset_image, [], js_handler=RESET_IMAGE_JS) as reset:
            ui.label(tr('Reset Image')).classes('browse-reset-words')
        reset.tooltip(tr('Reset Image'))


def fullscreen_page_nav(page, single_page: bool, load_page) -> None:
    """Previous / page / Next on the image's toolbar, shown in full screen only (the page's own
    buttons are under the card there): 21 of 157 readers who turned pages over 30 days left full
    screen to turn one and went back in, 42 times (2026-12-13). No data-action: the arrow keys
    click the page's own buttons."""
    with ui.row().classes('items-center no-wrap browse-fs-nav').style('gap: 2px;'):
        prev_off = single_page or page.current_idx <= 1
        ui.button(icon='chevron_right' if is_rtl() else 'chevron_left', on_click=lambda: load_page(direction=-1)).props(
            f'flat round size=sm text-color=white {"disabled" if prev_off else ""} '
            f'data-ux="browse_page" aria-label="{tr("Previous Page")}"').tooltip(tr('Previous Page'))
        ui.label(f'{page.p_num} / {page.total_pages}' if page.total_pages else str(page.p_num)).classes(
            'text-white text-sm browse-fs-page').style('direction: ltr; unicode-bidi: isolate;')
        next_off = single_page or page.current_idx >= page.total_pages
        ui.button(icon='chevron_left' if is_rtl() else 'chevron_right', on_click=lambda: load_page(direction=1)).props(
            f'flat round size=sm text-color=white {"disabled" if next_off else ""} '
            f'data-ux="browse_page" aria-label="{tr("Next Page")}"').tooltip(tr('Next Page'))
        ui.separator().props('vertical').classes('mx-1 h-4 bg-gray-600')
