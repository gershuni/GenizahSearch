"""Quick View's bars (design review 2026-12, web item 7): each control beside what it acts on.

- The manuscript's row: its name and title; Browse and Parallels Search; the list's star; then what
  is known of it (the bibliographies, the catalogue records, PGP, FJMS, the joins). On a phone the
  shelfmark, Browse, the star and a ⋮ (``more_menu``) on the first line, the title and what is known
  on the second.
- The page's row: previous, the page, next (they turn the image too), its words, Add to Puzzle.
- The text's head (``text_head_groups``): the version, the dictionaries, then what is done with the
  text (copy, Edit, Send comment), and the line numbers' button above the numbers.
- The image's head: zoom, turn, adjust; Hide image at its end.

Their CSS is common.css's (Quick View is the search page's dialog): ``.qv-*``.
"""
from __future__ import annotations

from typing import Callable, Iterable, Optional, Tuple

from nicegui import ui

from web.components import image_scale
from web.translations import tr

#: Shown on a phone only (under 641px) / from 641px only (common.css).
PHONE = 'qv-phone-only'
WIDE = 'qv-wide-only'
#: A labelled button's words go on a phone, its icon and its name (aria-label, tooltip) kept.
ICON_COLLAPSE = 'qv-icon-collapse'


def menu_entry(text: str, icon: str, on_click: Callable):
    """One line of the phone's ⋮ menu: its icon and its words."""
    item = ui.menu_item(on_click=on_click).classes('qv-menu-item')
    with item:
        with ui.item_section().props('avatar').classes('qv-menu-icon'):
            ui.icon(icon, size='20px')
        ui.item_section(text)
    return item


def more_menu(entries: Iterable[Tuple[str, str, Callable]]) -> Optional[ui.button]:
    """The manuscript row's ⋮, a phone's only menu: what a wider screen has in sight on the row,
    the page's row and the image's head (Parallels Search, Add to Puzzle, Hide image, the joins).
    ``entries``: (words, icon, handler). None when there is nothing to put in it: no ⋮ alone."""
    entries = list(entries)
    if not entries:
        return None
    with ui.button(icon='more_vert').props(
            f'flat round dense size=sm aria-label="{tr("More actions")}" data-testid="qv-more"').classes(
            f'qv-more {PHONE}').tooltip(tr('More actions')) as button:
        with ui.menu().classes('qv-more-menu'):
            for text, icon, on_click in entries:
                menu_entry(text, icon, on_click)
    return button


def text_head_groups() -> tuple:
    """The text's head's groups, drawn in it, as Browse's (``browse_toolbars.text_head_groups``):
    the version (the source, the chooser and its help), how it reads (the dictionaries), a spacer,
    what is done with the text (copy, Edit, Send comment), and the line numbers' button, which the
    CSS places above the numbers, on the text's own start. The last two are one group (``qv-text-tail``):
    where the numbers are at the head's end, a narrow head wraps them together, never the line numbers'
    button alone at the next line's other end (owner's UAT, 2026-12-22); where they are at its start the
    group lets go of them (``display: contents``). Returns the four to fill: version, display, acts,
    lines."""
    version = ui.row().classes('items-center no-wrap gap-1 qv-text-version')
    display = ui.row().classes('items-center no-wrap gap-1 qv-text-display')
    ui.element('div').classes('qv-text-head-grow')
    with ui.row().classes('items-center no-wrap qv-text-tail'):
        acts = ui.row().classes('items-center no-wrap gap-1 qv-text-acts')
        lines = ui.row().classes('items-center no-wrap qv-text-lines')
    return version, display, acts, lines


def drop_if_empty(element) -> None:
    """A group with nothing drawn in it goes: an empty one still takes the row's gap."""
    if not list(element.default_slot.children):
        element.delete()


# The image viewer of the window, for the head of a page that opens it (a script added when the window
# opens would not run).
_VIEWER_HEAD = '''<script src="/static/manuscript_viewer.js"></script>
<script>
// Create advanced viewer via shared factory
window.advViewer = createManuscriptViewer({
    imageSelector: '.adv-zoomable-image',
    containerSelector: '.adv-image-container',
    zoomLabelSelector: '.adv-zoom-label',
    gammaFilterId: 'gamma-adv'
});
</script>
<svg style="position:absolute;width:0;height:0"><filter id="gamma-adv"><feComponentTransfer><feFuncR type="gamma" amplitude="1" exponent="1.0"/><feFuncG type="gamma" amplitude="1" exponent="1.0"/><feFuncB type="gamma" amplitude="1" exponent="1.0"/></feComponentTransfer></filter></svg>
<style>
.adv-image-container { position: relative; background: #1a1a1a; border-radius: 8px; overflow: hidden; min-height: 400px; display: flex; align-items: center; justify-content: center; }
.adv-zoomable-image { max-width: 100%; max-height: 100%; object-fit: contain; cursor: grab; transform-origin: center center; transition: transform 0.1s ease-out; }
.adv-zoomable-image:active { cursor: grabbing; }
</style>
'''


def measure_button(root: str) -> None:
    """Measure in this image card, including when the dialog is in full screen."""
    if image_scale.image_scale_enabled():
        ui.button(icon='straighten').props(
            f'flat round size=sm text-color=white aria-label="{tr("Measure")}" aria-pressed=false '
            'data-action=measure data-testid=qv-measure').on(
                'click', js_handler=image_scale.toggle_js(root)).tooltip(tr('Measure'))


def viewer_head_html() -> str:
    """The viewer's script and styles, the script's address with its version as on /browse: an
    unversioned copy was kept 4 hours. And the word places' (web/components/word_positions.py)."""
    from web.components import word_positions
    from web.pages.browse import _viewer_js_version
    return _VIEWER_HEAD.replace('/static/manuscript_viewer.js"',
                                f'/static/manuscript_viewer.js?v={_viewer_js_version()}"', 1) + word_positions.head_html() + image_scale.head_html()
