# -*- coding: utf-8 -*-
"""Render-smoke: the manuscript page's toolbars (design review 2026-12, item 7).

Four bars became three, each control beside what it acts on, nothing removed:

* the green card ends the shelfmark's line with the go-to box and Pick from the shelf (the lookup's
  own card above is then hidden, on a wider screen); its second line is the manuscript's labelled
  links, then its actions after a rule (a list, the Reading Desk, copy, share); its last line the
  place on the shelf, then the plain record;
* the page's bar: the pager, then one switch for the view (One page, All pages, Reading mode); the
  page's own tools; the facts about the page at the end;
* the image's head: the image's sources beside the image, then zoom, the view, full screen and Hide
  image; Show image waits on the page's bar while the image is hidden;
* the text's head: the version; copy, print, Edit, Send comment; line numbers, size, dictionaries.

A phone keeps its own layout: the wider screen's controls carry ``browse-wide-only``, the phone's ⋮
menus click them (``data-tool``). The browser measurements are in the PR description.
"""
from __future__ import annotations

import re
from unittest.mock import AsyncMock, MagicMock

from nicegui import ui

from tests.render_smoke.test_browse_button_icons_render_smoke import (
    _all_elements,
    _buttons,
    _click,
    _open_browse,
    _service,
    _wait_until,
)
from tests.render_smoke.test_browse_phone_top_render_smoke import PAGE, _run, _testid
from web.pages import browse
from web.pages.browse_info import HIDE_IMAGE_JS, SHOW_IMAGE_JS
from web.pages import browse_reading as reading


def _with_class(user, cls):
    return [e for e in _all_elements(user) if cls in e.classes]


def _ancestor_classes(element):
    return {c for a in element.ancestors() for c in a.classes}


def test_random_fragment_on_the_card_and_in_the_phone_menu(monkeypatch):
    navigate = MagicMock()
    monkeypatch.setattr(browse, 'navigate_random_fragment', navigate)
    keep = AsyncMock(side_effect=[(False, 'Could not save'), (True, ''), (True, '')])
    monkeypatch.setattr(browse, 'keep_all', keep)

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        [button] = _testid(user, 'browse-card-random')
        [item] = _testid(user, 'browse-menu-random')
        assert 'browse-wide-only' in _ancestor_classes(button)
        assert button.props['icon'] == 'o_casino'
        assert button.props['aria-label'] == 'Open a random fragment'
        assert 'browse-phone-only' in item.classes
        assert any(isinstance(e, ui.icon) and e.props['name'] == 'o_casino' and item in e.ancestors()
                   for e in _all_elements(user))
        _click(user, item)
        await _wait_until(lambda: keep.await_count == 1)
        assert keep.await_count == 1 and not navigate.called
        # The enrichment that finishes between clicks may replace the whole card.
        for n, testid in enumerate(('browse-card-random', 'browse-menu-random'), start=1):
            [control] = _testid(user, testid)
            _click(user, control)
            await _wait_until(lambda: navigate.call_count == n)
            assert keep.await_count == n + 1 and navigate.call_count == n

    _run(PAGE, driver)


def test_the_go_to_box_is_on_the_cards_side_and_runs_the_lookup(monkeypatch):
    monkeypatch.setattr(browse, 'shelf_tree_service', lambda: MagicMock())   # the shelf's file present
    svc = _service(PAGE)
    svc.search_by_shelfmark.return_value = ([], False)
    seen = {}

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        [box] = _testid(user, 'browse-card-goto')
        seen['box'] = (box.props.get('placeholder'), box.props.get('aria-label'), _ancestor_classes(box))
        [goto] = _with_class(user, 'browse-card-goto')
        seen['place'] = ('browse-card-side' in goto.parent_slot.parent.classes, set(goto.classes))
        seen['shelf'] = [b.props.get('aria-label') for b in _testid(user, 'browse-card-shelf')]
        [go] = [b for b in _buttons(user) if 'browse-card-goto-go' in b.classes]
        with user._client:
            box.value = 'T-S 12.002'
        _click(user, go)
        await _wait_until(lambda: svc.search_by_shelfmark.called)
        seen['asked'] = [c.args for c in svc.search_by_shelfmark.call_args_list]
        lookups = [e for e in _all_elements(user) if isinstance(e, ui.input)
                   and 'browse-lookup-card' in _ancestor_classes(e)]
        seen['lookup'] = [e.value for e in lookups]

    _run(PAGE, driver, svc)
    placeholder, label, around = seen['box']
    assert placeholder == 'Go to shelfmark' and label == 'Enter shelfmark or NLI system ID'
    assert 'browse-header-card' in around
    on_side, classes = seen['place']
    assert on_side and {'browse-wide-only', 'print-hide'} <= classes   # a phone keeps the lookup's card
    assert seen['shelf'] == ['Pick from the shelf']
    assert seen['asked'] == [('T-S 12.002',)]
    assert seen['lookup'] == ['T-S 12.002'], 'the lookup box, back if nothing is found, holds what was typed'
    # on a wider screen the lookup's own card is hidden while the card has the box; a phone keeps it
    # (the site header's box sends "T-S NS" to a text search, where the card offers shelfmarks)
    styles = browse.VIEWER_STYLES
    rule = '.browse-root:has(.browse-card-goto) .browse-lookup-card { display: none !important; }'
    assert styles.count(rule) == 1
    opened = styles.rindex('@media', 0, styles.index(rule))
    assert styles[opened:].startswith('@media not all and (max-width: 640px) {')
    block = styles[opened:styles.index(rule)]
    assert block.count('{') - block.count('}') == 1, 'the rule is in that wide-screen query, not after it'


def test_the_card_says_what_the_manuscript_is_then_what_can_be_done():
    seen = {}

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        [links] = _with_class(user, 'browse-card-links')
        [acts] = _with_class(user, 'browse-card-acts')
        end = links.parent_slot.parent
        children = list(end.default_slot.children)
        seen['order'] = children.index(links) < children.index(acts) and acts.parent_slot.parent is end
        seen['end_on_side'] = 'browse-card-side' in end.parent_slot.parent.classes
        [main] = _with_class(user, 'browse-card-main')
        lines = ('browse-card-foot', 'browse-card-head', 'browse-header-titlebox')
        seen['main'] = [next((c for c in lines if c in e.classes), None) for e in main.default_slot.children]
        [head] = _with_class(user, 'browse-card-head')
        [pager] = _with_class(user, 'browse-card-pager')
        seen['pager'] = (pager.parent_slot.parent is head,
                         [e.props.get('data-action') or e.props.get('data-testid') for e in pager.default_slot.children
                          if not isinstance(e, ui.tooltip)])
        seen['links'] = ([b.text for b in links.descendants() if isinstance(b, ui.button) and b.text],
                         'browse-wide-only' in links.classes)
        seen['acts'] = [(b.props.get('aria-label'), 'browse-wide-only' in b.classes)
                        for b in acts.descendants() if isinstance(b, ui.button)]
        [foot] = _with_class(user, 'browse-card-foot')
        seen['foot'] = [next((c for c in ('browse-shelf-place',) if c in e.classes), e.props.get('data-testid'))
                        for e in foot.default_slot.children if not isinstance(e, (ui.tooltip, ui.label))]

    _run(PAGE, driver)
    assert seen['order'] and seen['end_on_side']
    # the place on the shelf, the shelfmark with previous and next beside it, the title: from one edge
    assert seen['main'] == ['browse-card-foot', 'browse-card-head', 'browse-header-titlebox'][:len(seen['main'])]
    assert len(seen['main']) >= 2
    in_head, pager = seen['pager']
    assert in_head and [p for p in pager if p != 'shelf-place-position'] == ['prev-manuscript', 'next-manuscript']
    assert seen['links'] == (['Parallels Search'], True)
    labels = [label for label, _wide in seen['acts']]
    # the Reading Desk is in the page bar's view switch; a phone has it in the card's ⋮
    assert labels == ['Add to List', 'Copy shelfmark', 'Copy Link']
    # the plain record ends the path's line (after the place on the shelf, drawn when the shelf's file is)
    assert seen['foot'][-1] == 'browse-plain-record' and seen['foot'][:-1] in ([], ['browse-shelf-place'])


def test_the_image_hides_from_its_head_and_comes_back_where_it_was():
    """Hide image in the image's head; Show image, in words, at the start of the text's head, the
    image's side (design review 2026-12: on the page's bar above, it was hard to find). The bar has
    none while the text's head is drawn."""
    seen = {}

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        [hide] = [b for b in _buttons(user) if b.props.get('data-tool') == 'image']
        [show] = _testid(user, 'browse-text-show-image')
        seen['on_bar'] = _testid(user, 'browse-show-image')
        seen['hide'] = (hide.props.get('aria-label'), 'browse-image-head' in _ancestor_classes(hide),
                        'browse-wide-only' in hide.classes)
        seen['show'] = (show.props.get('aria-label'), show.text, 'browse-text-head' in _ancestor_classes(show),
                        'browse-text-show-image' in show.classes, 'browse-wide-only' in show.classes)
        # in the browser alone (web/static/js/browse_panes.js, tests/test_browse_panes.py)
        seen['does'] = [[ls.js_handler for ls in b._event_listeners.values() if ls.type == 'click'] for b in (hide, show)]

    _run(PAGE, driver)
    # a wider screen's; a phone's is in the image head's ⋮, which presses it
    # (test_a_phones_image_head_is_one_line_its_view_and_hide_in_its_menu)
    assert seen['hide'] == ('Hide image', True, True)
    assert seen['show'] == ('Show image', 'Show image', True, True, False)
    assert seen['on_bar'] == []
    assert seen['does'] == [[HIDE_IMAGE_JS], [SHOW_IMAGE_JS]]
    # first in the text's head, the line numbers' button before it on a Hebrew text's side
    css = browse.VIEWER_STYLES
    assert '.browse-text-show-image { order: -2; }' in css
    assert 'html[dir="rtl"] .browse-text-lines { order: -3; }' in css


def test_the_pages_tools_are_named_while_the_bars_first_line_has_room():
    """Design review 2026-12: the joins button was an icon alone among named chips. The page's tools
    are named (comments, list; joins and Puzzle beside them among the facts); the words go only where
    the bar's first line has no room, the facts' only on a phone."""
    seen = {}

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        named = _with_class(user, 'browse-bar-label') + _with_class(user, 'browse-bar-fact-label')
        seen['named'] = sorted({b.text for e in named for b in ([e] + list(e.descendants()))
                                if isinstance(b, ui.button) and b.text})

    _run(PAGE, driver)
    assert {'Comments', 'List', 'Puzzle'} <= set(seen['named']), seen['named']
    css = browse.VIEWER_STYLES
    assert '.browse-controls-card { container-type: inline-size; }' in css
    hide = '.browse-bar-label .q-btn__content > .block { font-size: 0; width: 0; overflow: hidden; }'
    # icons where the first line has room for them but not for the words; narrower, the tools wrap,
    # named; a phone's bar, icons
    assert f'@container (min-width: 655px) and (max-width: 762px) {{\n        html[dir="rtl"] {hide}' in css
    assert f'@container (min-width: 705px) and (max-width: 827px) {{\n        html:not([dir="rtl"]) {hide}' in css
    phone = css.split('@container (max-width: 640px) {')[1].split('\n    }')[0]
    assert hide in phone and '.browse-bar-fact-label .q-btn__content > .block' in phone


def test_one_switch_holds_the_three_views_and_the_reading_desk():
    seen = {}

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        [switch] = _with_class(user, 'browse-view-switch')
        seen['role'] = switch.props.get('role')
        seen['options'] = [(b.text, b.props.get('aria-pressed'), 'is-on' in b.classes)
                           for b in switch.descendants() if isinstance(b, ui.button)]
        toggles = [b for b in _buttons(user) if b.props.get('data-action') == reading.ACTION]
        seen['reading'] = sorted(('browse-view-opt' in b.classes, 'browse-wide-only' in b.classes,
                                  'browse-phone-only' in b.classes) for b in toggles)
        seen['in_switch'] = [b in switch.descendants() for b in toggles if 'browse-view-opt' in b.classes]
        seen['desk'] = [(b.text, b.props.get('aria-label'), b in switch.descendants(),
                         'browse-view-opt' in b.classes, 'browse-wide-only' in b.classes)
                        for b in _buttons(user) if b.props.get('data-testid') == 'browse-view-desk']

    _run(PAGE, driver)
    assert seen['role'] == 'group'
    options = seen['options']
    assert options[:2] == [('One page', 'true', True), ('All pages', 'false', False)]
    assert options[2][0] in ('Reading mode', f'{reading.NEW_LABEL}', 'New! Reading mode')
    # the bar's reading mode is a wider screen's, the card's a phone's
    assert seen['reading'] == [(False, False, True), (True, True, False)]
    assert seen['in_switch'] == [True]
    # the Reading Desk, the switch's last option, a wider screen's (a phone: the card's ⋮)
    assert options[3][0] == 'Reading Desk' and len(options) == 4
    assert seen['desk'] == [('Reading Desk', 'Add to Reading Desk', True, True, True)]


def test_a_phones_image_head_is_one_line_its_view_and_hide_in_its_menu(monkeypatch):
    """The image's head is one line on a phone: its
    sources, zoom, full screen and a ⋮ beside full screen with the view's tools and Hide image, each entry
    pressing its own button (hidden there), so its handlers run as on a wider screen. A wider screen has
    them all in sight and no ⋮. The measuring tools' entries are their own tests'."""
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '0')
    monkeypatch.setenv('GAP_TOOL_ENABLED', '0')
    seen = {}

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        [head] = _with_class(user, 'browse-image-head')
        buttons = [b for b in head.descendants() if isinstance(b, ui.button)]
        named = [b.props.get('data-action') for b in buttons if b.props.get('data-action')]
        seen['unique'] = sorted(a for a in set(named) if named.count(a) > 1)   # a ⋮ entry presses the first
        actions = {b.props.get('data-action'): b for b in buttons if b.props.get('data-action')}
        seen['wide_only'] = {a: 'browse-wide-only' in set(b.classes) | _ancestor_classes(b) for a, b in actions.items()}
        [more] = _testid(user, 'browse-image-more')
        seen['more'] = (set(more.classes), more.props.get('aria-label'), more.parent_slot.parent is
                        actions['fullscreen'].parent_slot.parent, more in head.descendants())
        seen['menu'] = [set(m.classes) for m in more.descendants() if isinstance(m, ui.menu)]
        seen['entries'] = []
        for item in more.descendants():
            if isinstance(item, ui.menu_item):
                text = ' '.join(d.text for d in item.descendants() if isinstance(d, ui.item_section) and d.text)
                js = [ls.js_handler for ls in item._event_listeners.values() if ls.type == 'click' and ls.js_handler]
                seen['entries'].append((text, item.props.get('data-image-entry'), js, set(item.classes)))

    _run(PAGE, driver)
    assert seen['unique'] == [], 'one button per data-action in the head (the ⋮ and the keys press the first)'
    wide_only = seen['wide_only']
    # in sight on a phone: zoom and full screen; the view and Hide image are the ⋮'s
    assert not wide_only['zoom-out'] and not wide_only['zoom-in'] and not wide_only['fullscreen']
    assert all(wide_only[a] for a in ('rotate-left', 'rotate-right', 'zoom-reset', 'adjust', 'hide-image'))
    classes, label, beside_full_screen, in_head = seen['more']
    assert 'browse-phone-only' in classes and label == 'More actions'
    assert beside_full_screen and in_head, 'the ⋮ is on the head, in full screen\'s group: never alone on a line'
    assert [(text, action) for text, action, _js, _c in seen['entries']] == [
        ('Rotate Left', 'rotate-left'), ('Rotate Right', 'rotate-right'), ('Reset View', 'zoom-reset'),
        ('Image adjustments', 'adjust'), ('Hide image', 'hide-image')]
    for _text, action, js, _classes in seen['entries']:
        assert js and f'.browse-image-head .q-btn[data-action=\\"{action}\\"]' in js[0], js
        assert action in wide_only, f'the entry presses {action}, which the head does not have'
    # it opens over full screen's layer (9999; Quasar's menus are at 6000), where it would open unseen
    [menu] = seen['menu']
    assert 'browse-image-menu' in menu
    styles = browse.VIEWER_STYLES
    layer = int(re.search(r'\.fullscreen-mode \{[^}]*z-index: (\d+)', styles).group(1))
    above = int(re.search(r'\.q-menu\.browse-image-menu \{ z-index: (\d+) !important; \}', styles).group(1))
    assert above > layer, (above, layer)
    # no Hide image in full screen, as on a wider screen
    [hide_entry] = [classes for _t, action, _js, classes in seen['entries'] if action == 'hide-image']
    assert 'browse-image-hide-entry' in hide_entry
    assert ('body:has(.browse-image-card.fullscreen-mode) .browse-menu-item.browse-image-hide-entry '
            '{ display: none; }') in browse.VIEWER_STYLES
