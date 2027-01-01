# -*- coding: utf-8 -*-
"""Render-smoke: Quick View's bars (design review 2026-12, web item 7; web/pages/quick_view_bars.py).

Each control beside what it acts on, none lost from the dialog that had them in four places (the info
bar, the text's head, the row under the text and the Actions card at the foot). Drives the real dialog
(``open_advanced_dialog``) over the stubs of test_quick_view_without_automatic_text_render_smoke.py, on
the result whose hit is on page 2 of 2:

* the manuscript's row: Browse, Parallels Search, the list's star, then the joins; a phone's ⋮ holds
  what a wider screen has in sight in the bars (Parallels Search, Add to Puzzle, Hide image, the joins),
  each of those marked wide-only, the ⋮ phone-only;
* the page's row: the pager (the arrows' named buttons), the words, Puzzle; then the subjects, one
  subject once (FJMS lists Piyyut twice, with two Hebrew names);
* the text's head: the source, the version chooser, copy, Edit, Send comment, the line numbers;
  the Actions card, its Find Parallels and its labelled Copy Text gone;
* the image's head ends in Hide image; hidden, Show image comes back at the text's head's end, where
  the image was.
"""
from __future__ import annotations

from unittest.mock import patch

from nicegui import ui

from tests.render_smoke.test_quick_view_without_automatic_text_render_smoke import (
    PAGE, _button, _click, _elements, _html, _labels, _page_shown, _run, _wait_until,
)
from web.pages import quick_view_bars as qv
from web.pages.search_results import QUICK_VIEW_KEY_ATTR


def _by_class(user, cls):
    return [e for e in _elements(user) if cls in e.classes]


def _one_by_class(user, cls):
    found = _by_class(user, cls)
    assert len(found) == 1, f'{len(found)} elements with .{cls}'
    return found[0]


def _inside(element):
    return list(element.descendants())


def _buttons_in(element):
    return [e for e in _inside(element) if isinstance(e, ui.button)]


def _testid(user, testid):
    return [e for e in _elements(user) if e.props.get('data-testid') == testid]


async def _open(user):
    await user.open(f'{PAGE}?case=hit')
    await _wait_until(lambda: 'שנייה' in _html(user) and _by_class(user, 'qv-text-head')
                      and _testid(user, 'version-chooser'))
    assert _by_class(user, 'qv-text-head'), 'the text was never drawn'


def test_the_manuscript_row_holds_browse_parallels_the_star_and_the_joins():
    async def driver(user):
        await _open(user)
        row = _one_by_class(user, 'qv-ms-row')
        go = _one_by_class(user, 'qv-ms-go')
        assert go in _inside(row)
        # Browse: the link the header's Enter presses, its name in words at every width
        [browse] = [b for b in _buttons_in(go) if b.props.get(QUICK_VIEW_KEY_ATTR) == 'browse'] or \
            [e for e in _inside(go) if e.props.get(QUICK_VIEW_KEY_ATTR) == 'browse']
        assert 'Browse' in {e.text for e in _inside(browse) if isinstance(e, ui.label)} | {browse.text}
        assert not [e for e in _inside(browse) if 'gt-xs' in e.classes], 'Browse lost its name on a phone'
        [parallels] = _testid(user, 'qv-parallels')
        assert parallels.text == 'Parallels Search' and parallels in _inside(go)
        assert _button(user, 'Add to List')[0] in _inside(go)
        [joins] = _testid(user, 'qv-joins')
        assert joins in _inside(_one_by_class(user, 'qv-ms-facts')) and joins.text == 'Joins'
        # The page and the result's number are the pager's and the green bar's now, the source the
        # text's head's: no chips for them under the shelfmark
        assert not [label for label in _labels(user) if label.startswith('#')]
        assert not _by_class(user, 'qv-ms-tags')   # no subjects, not printed: no empty row

    _run(driver)


def test_a_phone_has_a_menu_for_what_a_wider_screen_has_in_sight():
    async def driver(user):
        await _open(user)
        [more] = _testid(user, 'qv-more')
        assert qv.PHONE in more.classes and more in _inside(_one_by_class(user, 'qv-ms-go'))
        entries = [e.text for item in _by_class(user, 'qv-menu-item') for e in _inside(item)
                   if isinstance(e, ui.item_section) and e.text]
        assert entries == ['Parallels Search', 'Add to Puzzle', 'Hide image', 'Joined Fragments'], entries
        # each of them is wide-only where it sits: a phone has it once, in the menu
        for testid in ('qv-parallels', 'qv-puzzle', 'qv-image-hide', 'qv-joins'):
            [element] = _testid(user, testid)
            assert qv.WIDE in element.classes, testid

    _run(driver)


def test_the_page_row_holds_the_pager_the_words_and_the_puzzle():
    async def driver(user):
        await _open(user)
        row = _one_by_class(user, 'qv-page-row')
        named = {b.props.get(QUICK_VIEW_KEY_ATTR) for b in _buttons_in(row)}
        assert {'prev-page', 'next-page'} <= named, named
        assert _page_shown(user) == 'Page 2/2', _page_shown(user)
        assert any(isinstance(e, ui.label) and e.text.endswith(' words') for e in _inside(row))
        [puzzle] = _testid(user, 'qv-puzzle')
        assert puzzle in _inside(row) and puzzle.text == 'Puzzle'
        assert puzzle.props.get('aria-label') == 'Add to Puzzle'

    _run(driver)


class _Fjms:
    """FJMS with one manuscript's subjects: Piyyut twice, under two Hebrew names (as T-S NS 140.117)."""

    def is_available(self):
        return True

    def get_domains(self, sys_id):
        return [{'domain': 'Piyyut', 'domain_heb': 'פיוט', 'parent_domain': ''},
                {'domain': 'Piyyut', 'domain_heb': 'פיוט (שירה ליטורגית)', 'parent_domain': ''},
                {'domain': 'Liturgy', 'domain_heb': 'ליטורגיה', 'parent_domain': ''}]

    def __getattr__(self, name):
        return lambda *args, **kwargs: []


def test_the_subjects_end_the_page_row_each_subject_once():
    async def driver(user):
        with patch('shared.fjms_service.get_fjms_service', return_value=_Fjms()), \
                patch('web.pages.search_results.get_language', return_value='he'):
            await _open(user)
            row = _one_by_class(user, 'qv-page-row')
            [tags] = [e for e in _inside(row) if 'qv-ms-tags' in e.classes]
            shown = [e.text for e in _inside(tags) if isinstance(e, ui.link)]
            assert shown == ['פיוט', 'ליטורגיה'], shown

    _run(driver)


def test_the_text_head_holds_the_version_and_what_is_done_with_the_text():
    async def driver(user):
        await _open(user)
        head = _one_by_class(user, 'qv-text-head')
        inside = _inside(head)
        version = _one_by_class(user, 'qv-text-version')
        assert version in inside
        [chooser] = _testid(user, 'version-chooser')
        assert chooser in _inside(version)
        chooser.text = 'PGP'        # another version on screen: the chip names where the hit is
        assert 'Source: MiDRASH-v0.8' in {e.text for e in _inside(_one_by_class(user, 'qv-source')) if isinstance(e, ui.label)}
        acts = _one_by_class(user, 'qv-text-acts')
        [copy] = _button(user, 'Copy Text')
        assert copy in _inside(acts)
        [edit] = [b for b in _buttons_in(acts) if b.text == 'Edit']
        assert qv.ICON_COLLAPSE in edit.classes
        assert [b for b in _buttons_in(acts) if b.text == 'Comment or ask']
        assert _button(user, 'Toggle line numbers')[0] in _inside(_one_by_class(user, 'qv-text-lines'))
        # one group, so a narrow head wraps them together, never the line numbers' button alone at the
        # next line's other end (owner's UAT, 2026-12-22); the CSS lets go of it where the numbers are
        # at the head's start
        tail = _one_by_class(user, 'qv-text-tail')
        assert [c for c in tail.default_slot.children if not isinstance(c, ui.tooltip)] == [
            acts, _one_by_class(user, 'qv-text-lines')]
        assert tail in list(_one_by_class(user, 'qv-text-head').default_slot.children)
        # the cards' padding and the text's, named for the CSS that tightens them
        assert _one_by_class(user, 'qv-image-card')
        assert _by_class(user, 'qv-text-pad') and _one_by_class(user, 'qv-text-body')
        # The foot's Actions card went: its Browse, Find Parallels and Copy Text are in the bars
        assert 'Actions' not in {e.text for e in _elements(user) if hasattr(e, 'text')}
        assert not [b for b in _elements(user) if isinstance(b, ui.button) and b.text in ('Find Parallels', 'Copy Text')]
        assert not _by_class(user, 'adv-actions-card')

    _run(driver)


def test_the_source_shows_only_where_the_chooser_names_another_version():
    # The version the search found the hit in, beside the chooser: the same name twice read as a doubled
    # label ("V0.8  V0.8", owner's UAT, 2026-12-22). It follows the chooser's name as it changes.
    async def driver(user):
        await _open(user)
        chip = _one_by_class(user, 'qv-source')
        [chooser] = _testid(user, 'version-chooser')
        assert chip in _inside(_one_by_class(user, 'qv-text-version'))
        assert chip.visible == (chooser.text.casefold() != 'midrash-v0.8'), (chooser.text, chip.visible)
        chooser.text = 'MiDRASH-v0.8'
        assert not chip.visible, 'the chooser names the version the hit was found in: one name, once'
        chooser.text = 'PGP'
        assert chip.visible, 'another version on screen: where the hit was found shows'
        chooser.text = 'midrash-v0.8 '
        assert not chip.visible

    _run(driver)


def test_quick_view_measurement_belongs_only_to_the_page_shown(monkeypatch):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')

    def check_card(user, number):
        card = _one_by_class(user, 'qv-image-card')
        root = f'qv-scale-{card.id}'
        assert root in card.classes
        [button] = _testid(user, 'qv-measure')
        assert button in _inside(_one_by_class(user, 'adv-image-head'))
        assert button.props['aria-label'] == 'Measure' and button.props['icon'] == 'straighten'
        assert any(ls.js_handler == qv.image_scale.toggle_js(root) for ls in button._event_listeners.values())
        assert 'image-container' in _one_by_class(user, 'adv-image-container').classes
        assert 'image-scale-row browse-frame print-hide" hidden' in _html(user)
        page, target = show.call_args.args
        assert target == root and page.p_num == number
        assert qv.image_scale.image_attr(page) in _html(user)
        return root

    async def driver(user):
        await _open(user)
        first = check_card(user, 2)
        [prev] = [b for b in _buttons_in(_one_by_class(user, 'qv-page-row'))
                  if b.props.get(QUICK_VIEW_KEY_ATTR) == 'prev-page']
        _click(user, prev)
        await _wait_until(lambda: _page_shown(user) == 'Page 1/2')
        assert check_card(user, 1) != first

    with patch.object(qv.image_scale, 'show') as show:
        _run(driver)


def test_measurement_can_be_switched_off(monkeypatch):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '0')

    async def driver(user):
        await _open(user)
        assert _by_class(user, 'adv-image-head') and not _testid(user, 'qv-measure')
        assert 'data-scale-page' not in _html(user) and 'image-scale-row' not in _html(user)

    _run(driver)


def test_hide_image_is_the_image_heads_and_show_image_comes_back_at_the_text_heads_end():
    async def driver(user):
        await _open(user)
        [hide] = _testid(user, 'qv-image-hide')
        assert hide in _inside(_one_by_class(user, 'adv-image-head'))
        assert not _testid(user, 'qv-text-show-image')
        _click(user, hide)
        await _wait_until(lambda: _testid(user, 'qv-text-show-image'))
        [show] = _testid(user, 'qv-text-show-image')
        head = _one_by_class(user, 'qv-text-head')
        drawn = [c for c in head.default_slot.children if not isinstance(c, ui.tooltip)]
        assert show.text == 'Show image' and drawn[-1] is show
        assert not _by_class(user, 'adv-image-head')
        entries = [e.text for item in _by_class(user, 'qv-menu-item') for e in _inside(item)
                   if isinstance(e, ui.item_section) and e.text]
        assert 'Show image' in entries and 'Hide image' not in entries, entries
        _click(user, show)
        await _wait_until(lambda: _testid(user, 'qv-image-hide'))
        assert _testid(user, 'qv-image-hide') and not _testid(user, 'qv-text-show-image')

    _run(driver)
