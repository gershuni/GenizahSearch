# -*- coding: utf-8 -*-
"""Render-smoke: Browse's top on a phone.

At 375x812 the image began 897px down, under a 310px green card (library and shelfmark on three
lines, the title, a row of buttons, the place on the shelf) and a 254px toolbar of unnamed icons.
Now, on a phone (the CSS: ``browse-wide-only`` hidden, ``browse-phone-only`` shown, below 641px):

* the green card is the shelfmark (the library in a span the phone hides), a ⋮ and the whole title
  on a line cut by the CSS (a tap shows it all); its links and buttons are in the ⋮, which also holds
  Add to Puzzle at every width (its button left the card);
* the page is chosen from a list (the box and its Go folded to an arrow read as forward);
* View All keeps its words, "All pages" / "One page";
* the toolbar's other buttons are in a second ⋮, each entry clicking the hidden button it stands for
  (``data-tool``), or doing the same itself; a wider screen keeps them all in sight.

Harness: ``test_browse_button_icons_render_smoke``. What the CSS does with these classes is measured
in the browser (the PR description).
"""
from __future__ import annotations

import re
from dataclasses import replace
from pathlib import Path
from unittest.mock import MagicMock, patch

from nicegui import ui

from tests.render_smoke.test_browse_button_icons_render_smoke import (
    OPEN_PAGE,
    _all_elements,
    _button,
    _buttons,
    _external_images,
    _open_browse,
    _service,
    _wait_until,
)
from tests.render_smoke.test_home_teaser_render_smoke import _run_home_smoke
from web.pages import browse
from web.tool_icons import tool_icon

# The site's drawn icons by their tool's name (web/tool_icons.py); a Material icon by its own.
_DRAWN = {tool_icon(name): name for name in ('parallels', 'puzzle', 'shelf')}


def _icon(button) -> str:
    icon = button.props.get('icon')
    return _DRAWN.get(icon, icon)


LONG_TITLE = 'A letter of the Gaon to the community of Fustat about the debts of the cantor'
PAGE = replace(OPEN_PAGE, library_name='Cambridge University Library', title=LONG_TITLE)


def _run(page, driver, svc=None, lang='en'):
    """``_run_browse`` of the icons test, with the service handed in (its calls are asserted)."""
    svc = svc or _service(page)
    crossref = MagicMock()
    crossref.is_available.return_value = False
    with patch.object(browse, 'get_service', return_value=svc), \
            patch('shared.nli_crossref_service.get_nli_crossref_service', return_value=crossref), \
            patch('web.components.image_resolution.resolve_external_images', side_effect=_external_images(page)), \
            patch.object(browse.GlobalAuthState, 'is_logged_in', return_value=True), \
            patch.object(browse.GlobalAuthState, 'get_user_id', return_value=None):
        _run_home_smoke(driver, lang=lang)


def _testid(user, testid):
    return [e for e in _all_elements(user) if e.props.get('data-testid') == testid]


def _entries(button):
    """A ⋮ button's menu entries: (text, classes, js handlers)."""
    out = []
    for item in button.descendants():
        if isinstance(item, ui.menu_item):
            text = ' '.join(d.text for d in item.descendants() if isinstance(d, ui.item_section) and d.text)
            js = [ls.js_handler for ls in item._event_listeners.values() if ls.type == 'click' and ls.js_handler]
            out.append((text, set(item.classes), js, dict(item.props)))
    return out


def _card(user):
    [card] = [e for e in _all_elements(user) if 'browse-header-card' in e.classes]
    return card


def test_the_green_card_is_the_shelfmark_and_the_whole_title_with_the_rest_in_its_menu():
    seen = {}

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        card = _card(user)
        [heading] = [d for d in card.descendants() if isinstance(d, browse._BrowseHeading)]
        seen['heading'] = heading.content
        [title] = [d for d in card.descendants() if 'browse-header-title' in d.classes]
        tips = [t.text for t in _all_elements(user) if isinstance(t, ui.tooltip)
                and t.props.get('target') == f'#{title.html_id}']
        seen['tip_bounds'] = [(t.props.get('max-width'), t.props.get('max-height')) for t in _all_elements(user)
                              if isinstance(t, ui.tooltip) and t.props.get('target') == f'#{title.html_id}']
        taps = [ls.js_handler for ls in title._event_listeners.values() if ls.type == 'click']
        seen['title'] = (title.text, tips, taps)
        # the card's inline controls: a wide screen's only
        inline = [b for b in card.descendants() if isinstance(b, ui.button) and _icon(b) in
                  ('parallels', 'info', 'star_border', 'star', 'share', 'puzzle')]
        seen['inline'] = sorted((_icon(b), 'browse-wide-only' in b.classes) for b in inline)
        links = [d for d in card.descendants() if isinstance(d, ui.link) and 'Ktiv' in
                 ' '.join(x.text for x in d.descendants() if isinstance(x, ui.label))]
        seen['ktiv_link_wide'] = all('browse-wide-only' in d.classes for d in links) and bool(links)
        [more] = _testid(user, 'browse-header-more')
        seen['more'] = ('browse-phone-only' in more.classes, more.props.get('aria-label'))
        seen['entries'] = [(text, 'browse-phone-only' in cls, props.get('href', '')) for text, cls, _js, props in
                           _entries(more)]

    _run(PAGE, driver)
    content = seen['heading']
    # the screen reader's line as before (both spans in one h2); a phone hides the library's.
    # The shelfmark is verbatim: a browser's translation leaves it as written (web/verbatim.py)
    assert re.search(r'<h2 [^>]*><span class="browse-h2-lib">Cambridge University Library, </span>'
                     r'<span class="browse-h2-sm" translate="no">T-S 12.001</span></h2>', content), content
    title, tips, taps = seen['title']
    assert title == LONG_TITLE and tips == [LONG_TITLE]                 # whole: not cut at five words
    # ... in a box of bounded size; and the title's row narrower than the title at every width
    # (at half the screen a long title stretched the card and the page to ~12,800px)
    assert seen['tip_bounds'] == [('min(640px, 90vw)', '40vh')]
    assert '\n    .browse-header-center { min-width: 0; }\n' in browse.VIEWER_STYLES
    assert taps == [browse._TITLE_TAP_JS]
    # no puzzle button on the card; every other button there is a wide screen's
    # share in sight on a phone too, copying the shelfmark before it
    assert seen['inline'] == [('parallels', True), ('share', False), ('star_border', True)]
    assert seen['ktiv_link_wide']
    assert seen['more'] == (True, 'More actions')                       # a phone's only (the puzzle is on the toolbar)
    entries = seen['entries']
    # the plain record: a wider screen has it in the card's corner
    # Start over last, after a line
    assert [t for t, _phone, _h in entries] == ['Ktiv', 'Plain record', 'Search for Parallels',
                                                'Add to List', 'Add to Reading Desk', 'Joined Fragments',
                                                'Open a random fragment', 'Start over']
    assert [t for t, phone, _h in entries if not phone] == []
    assert entries[0][2].startswith('https://www.nli.org.il/')          # a link: it opens in the browser


def test_every_piece_of_the_card_has_its_place_on_a_phone():
    """A phone puts the card on two lines (design review 2026-12: ⋮ was alone on a middle line): the
    shelfmark (an Oxford part's badge beside it), its tools and ⋮; then previous, the title and next.
    A piece the phone rules do not place takes order 0 and goes first (the Oxford badge did)."""
    seen = {}
    placed = {'browse-header-h2': 1, 'browse-header-part': 1, 'browse-header-more': 2, 'browse-header-tool': 2,
              'browse-header-titlebox': 5}
    groups = {'browse-card-main', 'browse-card-head', 'browse-card-pager', 'browse-card-side', 'browse-card-end'}

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        [center] = [d for d in _card(user).descendants() if 'browse-header-center' in d.classes]
        # what shows in the row: tooltips open out of it, and a wider screen's groups are not drawn as boxes
        def pieces(parent):
            for el in parent.default_slot.children:
                if isinstance(el, ui.tooltip):
                    continue
                if groups & set(el.classes):
                    seen.setdefault('groups', set()).update(groups & set(el.classes))
                    yield from pieces(el)
                else:
                    yield el
        seen['pieces'] = [(el.props.get('data-action') or next((c for c in placed if c in el.classes), None),
                           'browse-wide-only' in el.classes) for el in pieces(center)]
        [heading] = [el for el in center.descendants() if 'browse-header-h2' in el.classes]
        seen['tap'] = [ls.js_handler for ls in heading._event_listeners.values() if ls.type == 'click']
        # the middle's pieces are the row's own on a phone
        row = center.parent_slot.parent
        seen['row'] = 'browse-card-row' in row.classes and [
            el for el in row.default_slot.children if not isinstance(el, ui.tooltip)] == [center]

    _run(replace(PAGE, oxford_part_label='part 6'), driver)
    pieces = seen['pieces']
    assert ('browse-header-part', False) in pieces
    assert [p for p in pieces if p[0] is None and not p[1]] == [], pieces
    assert ('prev-manuscript', False) in pieces and ('next-manuscript', False) in pieces
    assert seen['row'] and seen['groups'] == groups
    assert seen['tap'] == [browse._SHELFMARK_TAP_JS]
    phone = browse.VIEWER_STYLES.split('@media (max-width: 640px) {')[1]
    for cls, order in placed.items():
        assert re.search(rf'\.browse-header-center \.{cls} \{{ order: {order};', phone), cls
    # the middle's pieces flow in the card's row; a line ends before previous when there is a title
    for rule in ('.browse-card-row > .browse-header-center { display: contents; }',
                 '.browse-header-center :is(.browse-card-main, .browse-card-head, .browse-card-pager, .browse-card-side, .browse-card-end) { display: contents; }',
                 ".browse-card-row:has(.browse-header-titlebox)::before { content: ''; order: 3; flex: 0 0 100%;",
                 '.browse-card-row:has(.browse-header-titlebox) [data-action="prev-manuscript"] { order: 4; }',
                 '.browse-card-row [data-action="next-manuscript"] { order: 6; }',
                 # a long shelfmark is cut, its tools kept on its line
                 '.browse-header-center .browse-header-h2 { order: 1; flex: 1 1 0%; max-width: max-content;',
                 # ... and a tap shows all of it (tests/test_browse_card_browser.py taps it)
                 '.browse-header-center .browse-header-h2.is-open { order: -1; flex: 1 0 100%;'):
        assert rule in phone, rule


def test_the_cards_words_are_short_and_its_names_whole():
    # "Parallels Search" on the card; CUDL for the Cambridge Digital Library, its whole name a tooltip
    seen = {}

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        card = _card(user)
        # Not the reading mode's "New! Reading mode": a label for a short time (browse_reading.NEW_UNTIL),
        # out of sight on a phone (its own rule there), pinned in test_browse_reading_mode_render_smoke.
        from web.pages.browse_reading import NEW_CLASS
        seen['buttons'] = sorted((b.text, b.props.get('aria-label')) for b in card.descendants()
                                 if isinstance(b, ui.button) and b.text and NEW_CLASS not in b.classes)

    _run(PAGE, driver)
    # Start over on the card's line: a wider screen's (``browse-wide-only``)
    assert seen['buttons'] == [('Parallels Search', 'Parallels Search'),
                               ('Start over', 'Start over')]
    assert browse._SHORT_LIBRARY_LABELS['Cambridge Digital Library'] == 'CUDL'


def test_the_page_is_chosen_from_a_list():
    svc = _service(PAGE)
    seen = {}

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        [select] = [e for e in _all_elements(user) if isinstance(e, ui.select) and 'browse-page-select' in e.classes]
        seen['options'] = (select.options, select.value, select.props.get('aria-label'))
        seen['go'] = [b for b in _buttons(user) if b.text == 'Go' and b.props.get('icon') != 'search']
        svc.get_browse_page.reset_mock()
        with user.client:
            select.value = 2
        await _wait_until(lambda: svc.get_browse_page.called)
        seen['asked'] = [c.kwargs.get('p_num') for c in svc.get_browse_page.call_args_list]

    _run(PAGE, driver, svc)
    assert seen['options'] == ({1: '1', 2: '2', 3: '3'}, 1, 'Page')
    assert seen['go'] == []                                             # the page's Go and its arrow are gone
    assert 2 in seen['asked']


def test_the_list_is_of_the_pages_there_are():
    # Page 9 of pages 1, 7 and 9 is the third of three, and the second row opens page 7.
    page = replace(PAGE, p_num=9, current_idx=3, total_pages=3, places=[(1, 'IE1'), (7, 'IE1'), (9, 'IE1')])
    svc = _service(page)
    seen = {}

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        [select] = [e for e in _all_elements(user) if isinstance(e, ui.select) and 'browse-page-select' in e.classes]
        seen['list'] = (list(select.options), select.value)
        svc.get_browse_page.reset_mock()
        with user.client:
            select.value = 2
        await _wait_until(lambda: svc.get_browse_page.called)
        seen['asked'] = [(c.kwargs.get('p_num'), c.kwargs.get('volume_ie')) for c in svc.get_browse_page.call_args_list]

    _run(page, driver, svc)
    assert seen['list'] == ([1, 2, 3], 3)
    assert (7, 'IE1') in seen['asked']


def test_view_all_keeps_its_words():
    seen = {}

    async def driver(user):
        await _open_browse(user, lambda texts: 'All pages' in texts)
        [button] = _button(user, 'All pages')
        tips = [t.text for t in _all_elements(user) if isinstance(t, ui.tooltip)
                and t.props.get('target') == f'#{button.html_id}']
        seen['all'] = (button.props.get('icon'), set(button.classes), button.text, tips)

    _run(PAGE, driver)
    icon, classes, label, tips = seen['all']
    # one of the page bar's view switch (One page, All pages, Reading mode), its words its name
    assert icon is None and label == 'All pages' and tips == ['Show Full Manuscript']
    assert {'browse-view-opt', 'browse-view-all'} <= classes and 'browse-wide-only' not in classes


def test_the_pages_tools_are_in_sight_on_a_phone_and_the_card_menu_has_the_rest():
    """Design review 2026-12: the page's bar had a ⋮ of its own, alone on a line beside the view switch,
    the bar three lines on a phone. Its tools are now in sight there (the bar two lines), each beside
    what it acts on: the page's comments, list and Puzzle on the bar, Hide image in the image's head's ⋮;
    the manuscript's Reading Desk and joins in the card's ⋮."""
    seen = {}

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        seen['bar_more'] = _testid(user, 'browse-tools-more')
        tools = {}
        for e in _all_elements(user):
            tool = e.props.get('data-tool')
            if tool:
                tools[tool] = ('browse-wide-only' in e.classes, 'browse-joins-slot' in e.classes)
        seen['tools'] = tools
        bar = [b for b in _buttons(user) if _icon(b) in ('library_add', 'star_border', 'puzzle')
               and 'browse-controls-card' in {c for a in b.ancestors() for c in a.classes}]
        seen['bar'] = sorted((_icon(b), 'browse-wide-only' in b.classes) for b in bar)
        # by the text, on every width: copy, print, edit, send a comment
        [head] = [e for e in _all_elements(user) if 'browse-text-head' in e.classes]
        seen['by_text'] = sorted((b.props.get('icon'), 'browse-wide-only' in b.classes) for b in head.descendants()
                                 if isinstance(b, ui.button) and b.props.get('icon') in
                                 ('content_copy', 'print', 'edit', 'comment', 'add_comment', 'chat'))
        [more] = _testid(user, 'browse-header-more')
        seen['card'] = [(text, js) for text, _cls, js, _props in _entries(more)]

    _run(PAGE, driver)
    assert seen['bar_more'] == []                                       # no ⋮ of the page's own
    # the page's comments: in sight at every width; Hide image a wider screen's, a phone's in the image
    # head's ⋮; the joins button a phone shows once its count says there are joins (CSS), the card's ⋮
    # opening it always
    assert seen['tools'] == {'notes': (False, False), 'image': (True, False), 'joins': (False, True)}
    # the page's list and Puzzle on the bar at every width; the Reading Desk is in the view switch, a
    # wider screen's, and in the card's ⋮
    assert seen['bar'] == [('puzzle', False), ('star_border', False)]
    assert [icon for icon, wide in seen['by_text'] if wide] == []
    assert {'content_copy', 'print', 'edit'} <= {icon for icon, _w in seen['by_text']}
    card = dict(seen['card'])
    assert card['Add to Reading Desk'] == []                            # a server handler, no click on another
    [joins] = card['Joined Fragments']
    assert re.findall(r'data-tool=\\"(\w+)\\"', joins) == ['joins', 'joins']
    # the phone's two lines: the page's name out of sight (its box shows it), still read out; what is
    # known follows the tools on their line
    styles = browse.VIEWER_STYLES
    phone = styles[styles.index('@media (max-width: 640px) {\n        .browse-wide-only'):]
    assert '.browse-page-name { position: absolute; width: 1px;' in phone
    assert ('.browse-page-facts, .browse-page-facts > span:not(.browse-discovery-slot) { display: contents; }'
            in phone)
    assert '.browse-page-bar-grow { display: none; }' in phone


def test_the_phone_rules_ship_with_the_page_and_the_header():
    styles = browse.VIEWER_STYLES
    # the computed identifications are their icon on the toolbar, "New" a dot; less room above the
    # lookup
    assert ('.browse-discovery-slot .gs-discovery .q-btn__content > .block { font-size: 0; width: 0; '
            'overflow: hidden; }') in styles
    # the screen-reader title's wrapper is visually hidden too: at its w-full it widened the page in English
    _wrap = styles.split('.browse-title-wrap {')[1].split('}')[0]
    for _prop in ('position: absolute !important;', 'width: 1px !important;', 'height: 1px !important;',
                  'overflow: hidden !important;'):
        assert _prop in _wrap, _prop
    # no credit under an image that could not be shown (manuscript_viewer.js hides it)
    assert '.browse-image-credit[hidden] { display: none !important; }' in styles
    assert '.main-content:has(> .browse-root) { padding-top: 8px !important; }' in styles
    assert '@media not all and (max-width: 640px) {\n        .browse-phone-only { display: none !important; }' in styles
    phone = styles.split('@media (max-width: 640px) {')[1]
    for rule in ('.browse-wide-only { display: none !important; }', '.browse-h2-lib { position: absolute; width: 1px; height: 1px;',
                 '.browse-shelf-place { display: none !important; }',
                 '.browse-joins-slot:not(:has(.ring-2)) { display: none !important; }'):
        assert rule in phone, rule
    # the library is hidden from sight only: display: none would drop it from the heading a screen reader
    # reads
    assert '.browse-h2-lib { display: none' not in styles
    css = Path(__file__).resolve().parents[2].joinpath('web', 'static', 'common.css').read_text(encoding='utf-8')
    block = css[css.index('@media (max-width: 640px) {\n    .app-header > .nicegui-row'):]
    block = block[:block.index('\n}\n')]
    assert '.app-header .header-search:not(.is-open) .header-search-toggle { display: inline-flex !important; }' in block
    assert '.app-header .header-search:not(.is-open) .header-search-field { display: none !important; }' in block


def test_the_hebrew_words():
    seen = {}

    async def driver(user):
        await _open_browse(user, lambda texts: 'כל העמודים' in texts)
        seen['all'] = bool(_button(user, 'כל העמודים'))

    _run(PAGE, driver, lang='he')
    assert seen['all']
