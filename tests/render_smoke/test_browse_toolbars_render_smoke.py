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

from unittest.mock import MagicMock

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
from web.pages import browse_reading as reading


def _with_class(user, cls):
    return [e for e in _all_elements(user) if cls in e.classes]


def _ancestor_classes(element):
    return {c for a in element.ancestors() for c in a.classes}


def test_the_go_to_box_ends_the_shelfmarks_line_and_runs_the_lookup(monkeypatch):
    monkeypatch.setattr(browse, 'shelf_tree_service', lambda: MagicMock())   # the shelf's file present
    svc = _service(PAGE)
    svc.search_by_shelfmark.return_value = ([], False)
    seen = {}

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        [box] = _testid(user, 'browse-card-goto')
        seen['box'] = (box.props.get('placeholder'), box.props.get('aria-label'), _ancestor_classes(box))
        [goto] = _with_class(user, 'browse-card-goto')
        seen['place'] = ('browse-header-center' in goto.parent_slot.parent.classes, set(goto.classes))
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
    in_center, classes = seen['place']
    assert in_center and {'browse-wide-only', 'print-hide'} <= classes   # a phone keeps the lookup's card
    assert seen['shelf'] == ['Pick from the shelf']
    assert seen['asked'] == [('T-S 12.002',)]
    assert seen['lookup'] == ['T-S 12.002'], 'the lookup box, back if nothing is found, holds what was typed'
    # on a wider screen the lookup's own card is hidden while the card has the box
    wide = browse.VIEWER_STYLES.split('@media not all and (max-width: 640px) {')
    assert any('.browse-root:has(.browse-card-goto) .browse-lookup-card { display: none !important; }' in part
               for part in wide[1:])


def test_the_cards_second_line_is_its_links_then_its_actions():
    seen = {}

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        [links] = _with_class(user, 'browse-card-links')
        [acts] = _with_class(user, 'browse-card-acts')
        center = links.parent_slot.parent
        children = list(center.default_slot.children)
        seen['order'] = children.index(links) < children.index(acts) and acts.parent_slot.parent is center
        seen['links'] = ([b.text for b in links.descendants() if isinstance(b, ui.button) and b.text],
                         'browse-wide-only' in links.classes)
        seen['acts'] = [(b.props.get('aria-label'), 'browse-wide-only' in b.classes)
                        for b in acts.descendants() if isinstance(b, ui.button)]
        [foot] = _with_class(user, 'browse-card-foot')
        seen['foot'] = [next((c for c in ('browse-shelf-place',) if c in e.classes), e.props.get('data-testid'))
                        for e in foot.default_slot.children if not isinstance(e, (ui.tooltip, ui.label))]

    _run(PAGE, driver)
    assert seen['order']
    assert seen['links'] == (['Metadata', 'Parallels Search'], True)
    labels = [label for label, _wide in seen['acts']]
    # the Reading Desk is in the page bar's view switch; a phone has it in the card's ⋮
    assert labels == ['Add to List', 'Copy shelfmark', 'Copy Link']
    # the plain record ends the last line (after the place on the shelf, drawn when the shelf's file is)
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
        [pane] = _with_class(user, 'browse-image-card')
        seen['hide'] = (hide.props.get('aria-label'), 'browse-image-head' in _ancestor_classes(hide),
                        'browse-wide-only' in hide.classes)
        seen['show'] = (show.props.get('aria-label'), show.text, 'browse-text-head' in _ancestor_classes(show),
                        'browse-text-show-image' in show.classes, 'browse-wide-only' in show.classes)
        seen['states'] = [(pane.style.get('display'), show.visible)]
        _click(user, hide)
        seen['states'].append((pane.style.get('display'), show.visible))
        _click(user, show)
        seen['states'].append((pane.style.get('display'), show.visible))

    _run(PAGE, driver)
    # at every width, a phone's too (design review 2026-12: the page's ⋮ for it is gone)
    assert seen['hide'] == ('Hide image', True, False)
    assert seen['show'] == ('Show image', 'Show image', True, True, False)
    assert seen['on_bar'] == []
    assert [shown for _display, shown in seen['states']] == [False, True, False]
    assert [display for display, _shown in seen['states']][1:] == ['none', 'block']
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
