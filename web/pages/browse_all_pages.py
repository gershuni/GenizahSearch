# -*- coding: utf-8 -*-
"""All pages (Full Manuscript View), image side: every page's image beside that page's text.

The text side stays in ``web/pages/browse.py`` (the ``state.view_all`` branch): the line-numbered
text with its highlighting, the print sheet and its credit. This module is the other pane:

* ``page_images`` -- each page's image, resolved as the single page resolves its own
  (``resolve_image_url``, from the library the reader is on), with the page's own credit.
  Blocking (Cambridge's page map is a sidecar): call it off the event loop, once, when the view
  opens.
* ``render_image_pane`` -- the pages' images in one scrolling stack, each the pane's height,
  under its page's number with the Reading Desk's controls (zoom, rotate, drag, brightness:
  ``browse_desk_images.image_toolbar``, ``web/static/reading_desk_viewer.js``).

Each image loads as it scrolls into view, at ``PANE_WIDTH`` first (the Bodleian's own
thumbnail for an Oxford page); the full image takes its place when the reader zooms in
(``data-zoom-src``). An image that fails takes the single page's fallbacks
(``handleImageError``, ``web/static/manuscript_viewer.js``) and, when none answers, a quiet
"Image not available" where it would be; its text is unchanged.

The two panes scroll in step page by page: ``rd-img-page-<n>`` here and ``rd-text-page-<n>``
on the text side (``sync_js``; ``rdSyncPanes``, ``web/static/reading_desk_place.js``).

The view's own tools, beside its text size: line numbers and the images hidden or shown on the
page as it is (``LINE_NUMBERS_CLASS``, ``TOGGLE_IMAGES_JS``: no redrawing, the reader's place
kept), and every page's text to copy (``copy_text``).
"""
from __future__ import annotations

import html as html_module
import json
import logging
from types import SimpleNamespace
from typing import Any, Callable, Dict, List, Optional, Tuple

from nicegui import ui

from shared.new_readings import page_note
from shared.synthetic_sys_id import is_synthetic_sys_id
from web.clipboard import copy_text_to_clipboard
from web.components.image_resolution import failure_label_attrs, katz_place, resolve_image_url
from web.pages.browse_desk_images import image_toolbar
from web.safe_storage import safe_user_get, safe_user_set
from web.services import bodleian_links_for_page
from web.tool_icons import tool_icon
from web.translations import tr

logger = logging.getLogger(__name__)

# The pane's first image: wide enough for a pane of half the screen, a fraction of the full
# image's 2000 px (the image routes take 100-2000).
PANE_WIDTH = 800

IMG_PREFIX = 'rd-img-page-'
TEXT_PREFIX = 'rd-text-page-'

_NLI_HE = 'הספרייה הלאומית'
_NLI_EN = 'National Library of Israel'
_BODLEIAN = 'https://hebrew.bodleian.ox.ac.uk/'


def _ktiv_url(sys_id: str) -> str:
    if not sys_id or is_synthetic_sys_id(sys_id):
        return ''
    return ('https://www.nli.org.il/he/discover/manuscripts/hebrew-manuscripts/itempage'
            f'?vid=KTIV&scope=KTIV&docId=PNX_MANUSCRIPTS{sys_id}')


def volume_suffix(full_header: str, volumes: List[Dict[str, Any]]) -> int:
    """The image list (IIIF manifest suffix) a page's photograph is in: its header's IE among the
    manuscript's volumes, as ``web.services.get_browse_page`` finds the current page's."""
    if not volumes or not full_header:
        return 1
    try:
        from shared.browse_map_utils import _extract_ie_from_header
        ie = _extract_ie_from_header(full_header)
    except Exception:
        return 1
    for volume in volumes:
        if ie and volume.get('ie_id') == ie:
            return int(volume.get('suffix') or 1)
    return 1


def page_credit(current: Any, result: Dict[str, Any], *, lang: str, oxford_link: str = '') -> Dict[str, str]:
    """The credit under one page's image, by the single page's rules (``browse.py``, the image
    credit footer): NLI's wherever NLI's image is shown and the manuscript's own credit is
    another library's; else the manuscript's, linked to the library whose image is shown.

    ``current``: the page the reader came from, whose library fields (``attribution``,
    ``attribution_nli``, ``external_provider``, ``cambridge_images``...) hold for every page of
    the manuscript. ``result``: this page's ``resolve_image_url``. ``oxford_link``: this page's
    own side at the Bodleian, where known. Returns the credit's text and link, and both
    libraries' forms of each (``switchImageCredit`` changes to NLI's when the image falls back).
    """
    shelfmark = getattr(current, 'shelfmark', '') or ''
    is_oxford = bool(getattr(current, 'is_oxford', False))
    provider = getattr(current, 'external_provider', '') or ''
    attribution = getattr(current, 'attribution', '') or ''
    nli_text = getattr(current, 'attribution_nli', '') or (_NLI_HE if lang == 'he' else _NLI_EN)
    own_text = f'{shelfmark} · {attribution}' if (is_oxford and attribution and shelfmark) else attribution

    ext = bool(getattr(current, 'cambridge_images', None))
    has_cambridge = ext and not is_oxford and provider not in ('manchester', 'jts', 'katz')
    has_manchester = ext and provider == 'manchester'
    has_jts = ext and provider == 'jts'
    has_katz = bool(result.get('has_katz_image'))
    has_oxford = bool(result.get('has_oxford_image'))
    any_ext = has_cambridge or has_manchester or has_jts or has_oxford or has_katz
    source = result.get('active_source') or 'nli'
    nli_shown = source == 'nli' or not any_ext or bool(result.get('nli_stand_in'))
    text = nli_text if (nli_shown and (is_oxford or provider == 'katz' or any_ext)) else (own_text or nli_text)

    ktiv = _ktiv_url(getattr(current, 'sys_id', '') or '')
    external = getattr(current, 'external_url', None) or ''
    oxford = oxford_link or external or _BODLEIAN
    if nli_shown:
        link = ktiv
    elif (source == 'oxford' and has_oxford) or (is_oxford and source != 'nli'):
        link = oxford
    elif (source == 'manchester' and has_manchester) or provider == 'manchester':
        link = 'https://luna.manchester.ac.uk/'
    elif source == 'katz' and has_katz:
        link = (getattr(current, 'library_viewer_url', None) or {}).get('url') or external
    elif (source == 'cambridge' and has_cambridge) or getattr(current, 'is_cambridge', False):
        link = 'https://cudl.lib.cam.ac.uk/'
    elif (source == 'jts' and has_jts) or provider == 'jts':
        link = 'https://dpul.princeton.edu/cairo_geniza'
    elif getattr(current, 'library_code', '') == 'BL':
        link = 'https://searcharchives.bl.uk/'
    else:
        link = ktiv
    return {'text': text, 'link': link or '', 'text_oxford': own_text, 'text_nli': nli_text,
            'link_oxford': oxford, 'link_nli': ktiv}


def pane_src(full_url: str) -> str:
    """The image the pane starts with: the website's routes at ``PANE_WIDTH``, the Bodleian's own
    thumbnail of that side (its files take no width), anything else as it is."""
    if full_url.startswith('/api/bodleian_image/full/'):
        return full_url.replace('/api/bodleian_image/full/', '/api/bodleian_image/thumbs/', 1)
    if full_url.startswith('/api/') and not full_url.startswith('/api/bodleian_image/'):
        return f'{full_url}{"&" if "?" in full_url else "?"}width={PANE_WIDTH}'
    return full_url


def _bodleian_catalogue(sys_id: str, catalogue: Any) -> Tuple[Any, Optional[dict]]:
    """The Oxford catalogue and the manuscript's part in it, as Browse's enrichment finds them
    for the single page (``web/pages/browse_enrichment.py``). Blocking."""
    if catalogue is None:
        from web.state import state
        catalogue = state.meta_mgr
    part_meta = None
    try:
        part_id = catalogue.get_part_for_folio(sys_id) if catalogue is not None else None
        part_meta = catalogue.get_part_metadata(part_id) if part_id else None
    except Exception:
        logger.debug('All pages: no Oxford part for %s', sys_id, exc_info=True)
    return getattr(catalogue, 'codico_mgr', None), part_meta


def page_images(pages: List[Any], current: Any, *, active_source: str = 'nli',
                source_user_override: bool = False, lang: str = 'he',
                catalogue: Any = None) -> List[Dict[str, Any]]:
    """Each page's image: its address in the pane and at full size, its fallback, its credit.

    ``pages``: ``service.get_full_manuscript`` (``DocumentPage``); ``current``: the ``BrowsePage``
    the reader came from (the same manuscript), whose library fields hold for all its pages;
    ``active_source``: the library the reader is on; ``catalogue``: the metadata manager (the
    website's own when None), for an Oxford manuscript's Bodleian sides. Blocking: run it off the
    event loop."""
    if current is None:
        return []
    sys_id = getattr(current, 'sys_id', '') or ''
    shelfmark = getattr(current, 'shelfmark', '') or ''
    is_oxford = bool(getattr(current, 'is_oxford', False))
    volumes = list(getattr(current, 'volumes', None) or [])
    current_p = getattr(current, 'p_num', None)
    current_suffix = int(getattr(current, 'volume_suffix', 1) or 1)
    total_pages = getattr(current, 'total_pages', 0) or len(pages)
    exact_current = (getattr(current, 'bodleian_links', None) or {}).get('current', '')
    if is_oxford:
        codico, part_meta = _bodleian_catalogue(sys_id, catalogue)
        folio_images = list(getattr(current, 'folio_images', None) or [])
    images: List[Dict[str, Any]] = []
    for index, doc_page in enumerate(pages):
        p_num = int(getattr(doc_page, 'p_num', 0) or 0) or (index + 1)
        page_idx = max(0, p_num - 1)
        suffix = volume_suffix(getattr(doc_page, 'full_header', '') or '', volumes)
        # Each page's Bodleian side is the one the single page would show for it: the catalogue's
        # image for that leaf and side, matched through the library's own file names where a
        # manuscript has several leaves (web/services.py::bodleian_links_for_page). None: the
        # page falls back to the NLI image, as on the single page.
        oxford_direct = ''
        if is_oxford:
            if p_num == current_p and suffix == current_suffix and exact_current:
                oxford_direct = exact_current
            else:
                leaf = SimpleNamespace(sys_id=sys_id, shelfmark=shelfmark, volume_suffix=suffix,
                                       p_num=p_num, total_pages=total_pages)
                try:
                    oxford_direct = bodleian_links_for_page(
                        leaf, codico, folio_images, part_meta).get('current', '')
                except Exception:
                    logger.debug('All pages: no Bodleian side for %s p%s', sys_id, p_num, exc_info=True)
        try:
            result = resolve_image_url(
                sys_id=sys_id,
                p_num=p_num,
                fl_id=str(getattr(doc_page, 'fl_id', None) or '').removeprefix('FL'),
                is_oxford=is_oxford,
                shelfmark=shelfmark,
                oxford_image_url=oxford_direct if is_oxford else None,
                volume_suffix=suffix,
                cambridge_images=getattr(current, 'cambridge_images', None),
                external_provider=getattr(current, 'external_provider', None),
                cambridge_alignment=getattr(current, 'cambridge_alignment', None),
                volumes=volumes,
                total_pages=total_pages,
                active_source=active_source,
                source_user_override=source_user_override,
            )
        except Exception:
            result = {'img_url': '', 'has_image': False, 'active_source': 'nli'}
        full_url = result.get('img_url') or ''
        source = result.get('active_source') or 'nli'
        # The Bodleian's side, wherever this page has one, whichever library is shown: an NLI
        # image the reader chose that fails is then tried at the Bodleian, as on the single page
        # (its handleImageError flag is the side's availability, not the source shown).
        has_oxford = bool(result.get('has_oxford_image'))
        images.append({
            'index': index,
            'p_num': p_num,
            'viewer_id': f'rd-page-viewer-{index}',
            'has_image': bool(result.get('has_image')) and bool(full_url),
            'src': pane_src(full_url) if full_url else '',
            'full': full_url,
            'oxford': has_oxford,
            'oxford_direct': oxford_direct if has_oxford else '',
            'volume_suffix': suffix,
            'fallback_page_idx': katz_place(result, page_idx),
            # A library's image that the browser replaces with NLI's on error takes NLI's credit.
            'credit_fallback': source in ('katz', 'cambridge', 'jts', 'manchester'),
            'credit': page_credit(current, result, lang=lang, oxford_link=oxford_direct),
        })
    return images


def _js_str(value: str) -> str:
    """A value for a single-quoted JavaScript string inside a double-quoted attribute."""
    return html_module.escape(json.dumps(str(value))[1:-1].replace("'", "\\'"), quote=True)


def image_html(image: Dict[str, Any], sys_id: str) -> str:
    """The page's <img>: the desk's viewer script drives it (``rd-zoomable``), the single page's
    fallbacks follow its failure (``handleImageError``), and it loads when scrolled to."""
    esc = lambda value: html_module.escape(str(value), quote=True)  # noqa: E731
    attrs = [
        f'id="{esc(image["viewer_id"])}"',
        'class="rd-zoomable rd-page-image"',
        f'src="{esc(image["src"])}"',
        'loading="lazy"',
        'draggable="false"',
        f'data-volume-suffix="{int(image["volume_suffix"] or 1)}"',
        f'data-oxford-direct="{esc(image["oxford_direct"])}"',
        failure_label_attrs(),  # its texts for an image that did not load, in the reader's language
    ]
    if image['full'] and image['full'] != image['src']:
        attrs.append(f'data-zoom-src="{esc(image["full"])}"')
    if image['credit_fallback']:
        attrs.append('data-credit-fallback="nli"')
    attrs.append(f'onerror="handleImageError(this, \'{_js_str(sys_id)}\', {int(image["fallback_page_idx"])}, '
                 f'{"true" if image["oxford"] else "false"}, \'\')"')
    return '<img ' + ' '.join(attrs) + ' />'


def _credit(image: Dict[str, Any]) -> None:
    """The page's credit, under its image: what ``switchImageCredit`` changes to NLI's when the
    image falls back to NLI's (each page's own: ``data-credit-scope``)."""
    credit = image['credit']
    if not credit['text']:
        return
    with ui.link(target=credit['link'] or '#', new_tab=bool(credit['link'])).classes('rd-page-credit-link').props(
            f'data-role="image-credit-link" data-link-oxford="{html_module.escape(credit["link_oxford"], quote=True)}" '
            f'data-link-nli="{html_module.escape(credit["link_nli"], quote=True)}"'):
        label = ui.label(credit['text']).classes('rd-page-credit text-xs').props('data-role="image-credit"')
        # Set directly, not escaped into a props string (which keeps `&quot;` as text).
        label.props['data-credit-oxford'] = credit['text_oxford']
        label.props['data-credit-nli'] = credit['text_nli']


def render_image_pane(images: List[Dict[str, Any]], sys_id: str) -> None:
    """The pages' images, one under the other, each the pane's height."""
    with ui.scroll_area().classes('rd-pages-image-pane w-full'):
        for image in images:
            with ui.element('div').classes('rd-page-block').props('data-credit-scope'):
                with ui.row().classes('rd-page-block-head items-center no-wrap w-full').props(
                        f'id="{IMG_PREFIX}{image["index"]}"'):
                    ui.label(f"{tr('Page')} {image['p_num']}").classes('rd-page-block-label')
                    ui.element('div').classes('flex-grow')
                    if image['has_image']:
                        image_toolbar(image['viewer_id'])
                with ui.element('div').classes('rd-page-image-box'):
                    if image['has_image']:
                        ui.html(image_html(image, sys_id), sanitize=False)
                    else:
                        with ui.column().classes('rd-page-no-image items-center'):
                            ui.icon('image_not_supported')
                            ui.label(tr('Image not available'))
                if image['has_image']:
                    _credit(image)


# Line numbers off: the gutters are drawn and hidden, so turning them on or off keeps the place.
LINE_NUMBERS_CLASS = 'rd-pages-no-line-numbers'
# The images hidden: the text has the width. Shown again, they come back at the page the text
# is on (rdPanesRejoin).
TOGGLE_IMAGES_JS = (
    "() => { const p = document.querySelector('.rd-pages-panels'); if (!p) return; "
    "if (!p.classList.toggle('rd-pages-text-only') && window.rdPanesRejoin) window.rdPanesRejoin(); }")


def line_numbers_js(show: bool) -> str:
    """The view's line numbers on (``show``) or off, on the page as it is."""
    return (f"document.querySelector('.rd-pages-panels')"
            f"?.classList.toggle({json.dumps(LINE_NUMBERS_CLASS)}, {'false' if show else 'true'});")


def copy_text(pages: List[Any], citation: str = '') -> str:
    """Every page's text under its number ("Page 3"), then the citation; a page without text
    is left out."""
    parts = [f"{tr('Page')} {page.p_num}{page_note(page, tr)}\n{page.text.strip()}"
             for page in pages if (getattr(page, 'text', '') or '').strip()]
    if citation:
        parts.append(citation)
    return '\n\n'.join(parts)


def toggle_line_numbers() -> None:
    """Line numbers on or off: the same setting as the single page's, the view not redrawn."""
    show = not bool(safe_user_get('ui.show_line_numbers', True))
    safe_user_set('ui.show_line_numbers', show)
    ui.run_javascript(line_numbers_js(show))


async def copy_pages(pages: List[Any], citation: Callable[[], str]) -> None:
    """Every page's text to the clipboard, under its number, then ``citation()`` (the
    manuscript's); "Text copied" once the browser says it is."""
    cite = ''
    try:
        cite = citation()
    except Exception:                                                    # noqa: BLE001
        logger.debug('All pages: no citation for the copy', exc_info=True)
    await copy_text_to_clipboard(copy_text(pages, cite), success_message=tr('Text copied'))


def render_tools(pages: List[Any], *, text_size: Callable[[], None], on_parallels: Callable,
                 has_images: bool, citation: Callable[[], str]) -> None:
    """The view's tools, those that change the view first, then those that act on its text:
    the images hidden or shown (where there are any), line numbers, the text's size
    (``text_size`` draws its buttons); copy (``pages``, then ``citation()``), print (every page's
    text, the sheet's masthead and credit), and Parallels Search on every page's text, last
    as the one that leaves the page."""
    def tool(icon: str, label: str, testid: str, **on):
        button = ui.button(icon=icon, on_click=on.get('on_click')).props(
            f'flat round dense aria-label="{label}" data-testid="all-pages-{testid}"')
        if on.get('js'):
            button.on('click', js_handler=on['js'])
        button.tooltip(label)

    with ui.row().classes('items-center rd-pages-tools'):
        if has_images:
            tool('image', tr('Toggle Image'), 'images', js=TOGGLE_IMAGES_JS)
        tool('format_list_numbered', tr('Toggle line numbers'), 'line-numbers', on_click=toggle_line_numbers)
        text_size()
        ui.element('span').classes('rd-pages-tools-rule').props('aria-hidden="true"')
        tool('content_copy', tr('Copy text'), 'copy', on_click=lambda: copy_pages(pages, citation))
        tool('print', tr('Print all manuscript pages'), 'print', js='() => window.print()')
        tool(tool_icon('parallels'), tr('Parallels Search'), 'parallels', on_click=on_parallels)


def sync_js(count: int) -> str:
    """The panes scroll in step, page by page: a page is the one being read once its heading
    reaches the top 40% of its pane (``rdSyncPanes``, following the panes' scrolling)."""
    options = {
        'imagePane': '.rd-pages-image-pane .q-scrollarea__container',
        'textPane': '.rd-pages-text-pane .q-scrollarea__container',
        'imagePrefix': IMG_PREFIX, 'textPrefix': TEXT_PREFIX,
        'band': 0.4,
    }
    return f'window.rdSyncPanes && window.rdSyncPanes({int(count)}, 500, {json.dumps(options)});'


# The two panes side by side, the image's the narrower; on a phone, the image above the text,
# both scrolling in step. Print: the text alone, as before (the image column is `print-hide`).
CSS = '''
.rd-pages-panels { display: flex; gap: 12px; align-items: stretch; width: 100%; padding: 8px 12px 12px; }
.rd-pages-image-col { flex: 0 0 44%; min-width: 0; display: flex; flex-direction: column; }
.rd-pages-text-col { flex: 1 1 auto; min-width: 0; display: flex; flex-direction: column; }
.rd-pages-text-only .rd-pages-image-col { display: none; }
.rd-pages-no-line-numbers .line-numbered-text { grid-template-columns: 1fr !important; }
.rd-pages-no-line-numbers .line-number-gutter { display: none !important; }
.rd-pages-tools { gap: 2px; flex-wrap: wrap; }
/* between the tools that change the view and those that act on its text */
.rd-pages-tools-rule { width: 1px; height: 20px; margin: 0 6px; background: var(--border-light); }
.rd-pages-image-pane { height: 70vh; background: var(--image-frame); border-radius: 6px; }
/* each page the pane's height exactly: none of the scroll area's own padding */
.rd-pages-image-pane .q-scrollarea__content { width: 100% !important; padding: 0 !important; }
.rd-pages-text-pane { height: 70vh; }
/* the pane's width, not its longest word's: a long unbroken line wraps, and the line
   numbers stay in sight */
.rd-pages-text-pane .q-scrollarea__content { width: 100% !important; overflow-wrap: anywhere; }
/* a page's id (sys_id_IE_P_FL) reads in its own order, left to right, also where it wraps */
.rd-pages-text-pane .font-mono { direction: ltr; unicode-bidi: isolate; }
[dir="rtl"] .rd-pages-text-pane .font-mono { text-align: right; }
.rd-page-block { display: flex; flex-direction: column; height: 70vh; padding: 0 8px 8px; }
.rd-page-block + .rd-page-block { border-top: 1px solid var(--image-frame-line); }
/* Quasar's .text-primary reads --q-primary: the toolbar's buttons take the frame's white */
.rd-page-block-head {
    gap: 6px; min-height: 40px; color: var(--text-on-image-frame); --q-primary: var(--text-on-image-frame);
}
.rd-page-block-head [id$="-zoom-label"] { color: var(--text-on-image-frame-muted) !important; }
.rd-page-block-label { font-weight: 600; font-size: 0.9rem; }
.rd-page-image-box {
    flex: 1 1 auto; min-height: 0; overflow: hidden; position: relative;
    display: flex; align-items: center; justify-content: center;
}
.rd-page-image-box > div { display: flex; align-items: center; justify-content: center; width: 100%; height: 100%; }
.rd-page-image { max-width: 100%; max-height: 100%; object-fit: contain; cursor: grab; transition: none; }
/* A page with no image, or one whose fallbacks all failed (handleImageError's box): quiet. */
.rd-page-no-image, .rd-page-image-box > div > div {
    color: var(--text-on-image-frame-muted) !important; gap: 4px; font-size: 0.85rem; text-align: center;
}
.rd-page-no-image .q-icon, .rd-page-image-box .material-icons { font-size: 2rem !important; }
.rd-page-image-box p { margin: 4px 0 0; }
.rd-page-credit-link { text-decoration: none; text-align: center; padding-top: 4px; }
.rd-page-credit { color: var(--text-on-image-frame-muted); font-style: italic; }
/* the image's credit goes with an image that could not be shown */
.rd-page-block:has(.rd-page-image-box img[style*="display: none"]) .rd-page-credit-link,
.rd-page-block:not(:has(.rd-page-image-box img)) .rd-page-credit-link { display: none; }
@media (max-width: 900px) {
    .rd-pages-panels { flex-direction: column; gap: 8px; padding: 6px; }
    .rd-pages-image-col, .rd-pages-text-col { flex: 0 0 auto; }
    .rd-pages-image-pane, .rd-page-block { height: 42vh; height: 42dvh; }
    .rd-pages-text-pane { height: 46vh; height: 46dvh; }
}
@media print {
    .rd-pages-panels { display: block; padding: 0; }
}
'''
