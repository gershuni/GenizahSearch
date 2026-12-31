# -*- coding: utf-8 -*-
"""Render-smoke: the Browse page's reading mode (web/pages/browse_reading.py).

The header's button (F presses it) puts the mode's class on the page's column and the version
chooser into the mode's bar; the bar's Exit takes both back. The mode stays on across a page turn
and opens from a ``reading=1`` address; a phone's switch shows one pane. The editor has neither the
button nor the bar. The browser's full screen and the keys are the headless-browser test's
(``tests/test_browse_reading_mode_browser.py``). Harness: the stubbed browse page of
``test_browse_button_icons_render_smoke``.
"""
from __future__ import annotations

from nicegui import ui

from tests.render_smoke.test_browse_button_icons_render_smoke import (
    OPEN_PAGE,
    SID,
    _buttons,
    _click,
    _open_browse,
    _run_browse,
    _wait_until,
)
from tests.render_smoke.test_home_teaser_render_smoke import _all_elements
from web.pages import browse_reading as reading
from web.pages.browse_state import BrowseState


def _with_class(user, cls):
    return [e for e in _all_elements(user) if cls in e.classes and not e.is_deleted]


def _root(user):
    [root] = _with_class(user, 'browse-root')
    return root


def _bar(user):
    bars = _with_class(user, reading.BAR_CLASS)
    return bars[0] if bars else None


def _slot(user):
    [slot] = _with_class(user, 'browse-reading-version')
    return slot


def _chooser_place(user):
    """Where the version chooser is: 'bar', 'text head', or None while it is not drawn."""
    if _slot(user).default_slot.children:
        return 'bar'
    # the text head's first group, the version's (design review 2026-12: the head is in three groups)
    homes = _with_class(user, 'browse-text-version')
    if homes and homes[0].default_slot.children:
        return 'text head'
    return None


def _toggle(user):
    found = [b for b in _buttons(user) if b.props.get('data-action') == reading.ACTION]
    return found[0] if found else None


def _exit(user):
    [button] = [b for b in _buttons(user) if reading.EXIT_ATTR in b.props]
    return button


def _switch(user):
    [button] = [b for b in _buttons(user) if b.props.get('data-testid') == 'reading-pane']
    return button


def _page_ready(user):
    return 'Parallels Search' in [b.text for b in _buttons(user)]


def test_the_button_turns_the_mode_on_and_exit_turns_it_off():
    async def driver(user):
        await _open_browse(user, lambda texts: 'Parallels Search' in texts)
        await _wait_until(lambda: _chooser_place(user) is not None)
        root = _root(user)
        assert reading.READING_CLASS not in root.classes
        assert _bar(user) is not None, 'the bar is drawn, hidden by the styles while the mode is off'
        assert _chooser_place(user) == 'text head'
        assert _toggle(user).props.get('aria-label') == 'Reading mode'
        # Its tooltip, hidden while the mode is on (the card goes, under the pointer or a tap).
        [tip] = [e for e in _toggle(user).default_slot.children if isinstance(e, ui.tooltip)]
        assert reading.TOGGLE_TIP_CLASS in tip.classes and tip.text == 'Reading mode (F)'
        assert f'.{reading.TOGGLE_TIP_CLASS}' in reading.STYLES

        _click(user, _toggle(user))
        assert reading.READING_CLASS in root.classes
        assert _chooser_place(user) == 'bar', 'the chooser moves into the bar, the one the reader chose kept'

        _click(user, _exit(user))
        assert reading.READING_CLASS not in root.classes
        assert _chooser_place(user) == 'text head'

        # The header's button again turns it on, and off.
        _click(user, _toggle(user))
        assert reading.READING_CLASS in root.classes
        _click(user, _toggle(user))
        assert reading.READING_CLASS not in root.classes

    _run_browse(OPEN_PAGE, driver)


def test_a_reading_address_opens_in_the_mode_and_a_page_turn_keeps_it():
    async def driver(user):
        await user.open(f'/browse?sys_id={SID}&{reading.PARAM}=1')
        await _wait_until(lambda: _page_ready(user) and _chooser_place(user) == 'bar')
        root = _root(user)
        assert reading.READING_CLASS in root.classes
        assert _chooser_place(user) == 'bar'
        bar = _bar(user)
        [page_next] = [b for b in _buttons(user) if b.props.get('data-action') == 'next']

        _click(user, page_next)
        await _wait_until(lambda: _bar(user) is not bar and _page_ready(user) and _chooser_place(user) == 'bar')
        assert _bar(user) is not bar, 'the page was not drawn again'
        assert reading.READING_CLASS in _root(user).classes
        assert _chooser_place(user) == 'bar'

    _run_browse(OPEN_PAGE, driver)


def test_a_phones_switch_shows_one_pane_at_a_time():
    async def driver(user):
        await user.open(f'/browse?sys_id={SID}&{reading.PARAM}=1')
        await _wait_until(lambda: _page_ready(user))
        root = _root(user)
        switch = _switch(user)
        assert 'browse-phone-only' in switch.classes
        assert reading.TEXT_PANE_CLASS not in root.classes
        assert (switch.text, switch.props.get('icon')) == ('Text', 'notes')

        _click(user, switch)
        assert reading.TEXT_PANE_CLASS in root.classes
        assert (switch.text, switch.props.get('icon')) == ('Image', 'image')

        _click(user, switch)
        assert reading.TEXT_PANE_CLASS not in root.classes
        assert switch.text == 'Text'

    _run_browse(OPEN_PAGE, driver)


def test_the_editor_has_neither_the_button_nor_the_bar():
    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        assert _toggle(user) is not None and _bar(user) is not None
        [edit] = [b for b in _buttons(user) if b.text == 'Edit']
        _click(user, edit)
        await _wait_until(lambda: 'Submit' in [b.text for b in _buttons(user)])
        assert 'Submit' in [b.text for b in _buttons(user)], 'the editor did not open'
        assert _toggle(user) is None
        assert _bar(user) is None

    _run_browse(OPEN_PAGE, driver)


def test_the_bar_holds_the_page_its_copy_link_and_exit():
    async def driver(user):
        await user.open(f'/browse?sys_id={SID}&{reading.PARAM}=1')
        await _wait_until(lambda: _page_ready(user))
        bar = _bar(user)
        inside = []
        stack = [bar]
        while stack:
            element = stack.pop()
            inside.append(element)
            stack.extend(element.default_slot.children)
        labels = {e.text for e in inside if isinstance(e, ui.label)}
        assert 'T-S 12.001' in labels and '1 / 3' in labels, labels
        names = {b.props.get('aria-label') for b in inside if isinstance(b, ui.button)}
        assert {'Previous Page', 'Next Page', 'Copy Link', 'Exit reading mode'} <= names, names
        # The page's own buttons stay what the arrow keys press: none of the bar's carries an action.
        assert not [b for b in inside if isinstance(b, ui.button) and 'data-action' in b.props]
        assert bar.props.get('role') == 'toolbar'

    _run_browse(OPEN_PAGE, driver)


def test_the_address_names_the_mode_only_while_it_is_on():
    said = []
    state = BrowseState()
    mode = reading.ReadingMode(state, embedded=False, initially=True, trail_kept={},
                               update_address=lambda: said.append(dict(mode.address_params())))
    assert mode.address_params() == {reading.PARAM: '1'}
    mode.set(False)
    assert said == [{}]
    mode.toggle()
    assert said[-1] == {reading.PARAM: '1'}

    # Embedded, and in the views it does not serve, there is no mode.
    embedded = reading.ReadingMode(BrowseState(), embedded=True, initially=True, trail_kept={},
                                   update_address=lambda: None)
    assert embedded.address_params() == {} and not embedded.available()
    for view in ('view_all', 'view_joined', 'edit_mode', 'edit_loading'):
        other = BrowseState()
        setattr(other, view, True)
        assert not reading.ReadingMode(other, embedded=False, initially=False, trail_kept={},
                                       update_address=lambda: None).available(), view


def test_the_styles_apply_only_while_the_bar_is_drawn():
    """An error page or the editor (no bar) is never laid out as the mode, whatever the state."""
    css = reading.STYLES
    assert f'.{reading.READING_CLASS}:has(.{reading.BAR_CLASS})' in css
    assert '@media screen' in css, 'printing is the page as it is'


# --- the button's promotion, for a short time after the release ---------------------------------

def _is_new(button):
    return reading.NEW_CLASS in button.classes


def test_the_button_is_new_until_the_reader_first_turns_the_mode_on():
    async def driver(user):
        await _open_browse(user, lambda texts: 'Parallels Search' in texts)
        button = _toggle(user)
        assert _is_new(button) and button.text == 'New! Reading mode'
        assert 'round' not in button.props and 'no-caps' in button.props
        assert 'color: #ffffff' not in str(button.style), 'the white icon colour would hide the amber'

        _click(user, button)
        assert reading.READING_CLASS in _root(user).classes
        assert not _is_new(button) and button.text == '', 'spent at once, on this page'
        assert 'round' in button.props

        # Out of the mode and on the next page: plain for good.
        _click(user, _exit(user))
        bar = _bar(user)
        [page_next] = [b for b in _buttons(user) if b.props.get('data-action') == 'next']
        _click(user, page_next)
        await _wait_until(lambda: _bar(user) is not bar and _page_ready(user))
        assert not _is_new(_toggle(user)) and _toggle(user).text == ''

    _run_browse(OPEN_PAGE, driver)


def test_opening_in_the_mode_spends_it():
    async def driver(user):
        await user.open(f'/browse?sys_id={SID}&{reading.PARAM}=1')
        await _wait_until(lambda: _page_ready(user))
        _click(user, _exit(user))
        assert not _is_new(_toggle(user))
        await user.open(f'/browse?sys_id={SID}')
        await _wait_until(lambda: _page_ready(user))
        assert not _is_new(_toggle(user)), 'the reader has used the mode'

    _run_browse(OPEN_PAGE, driver)


def test_the_promotion_ends_by_itself_after_its_date():
    from datetime import timedelta
    from unittest.mock import patch

    async def driver(user):
        await _open_browse(user, lambda texts: 'Parallels Search' in texts)
        assert not _is_new(_toggle(user)) and _toggle(user).text == ''

    with patch.object(reading, '_today', return_value=reading.NEW_UNTIL + timedelta(days=1)):
        _run_browse(OPEN_PAGE, driver)


def test_reset_hints_forgets_it_and_hebrew_names_it():
    import inspect

    from shared.genizah_translations import TRANSLATIONS
    from web import main

    assert 'reading_mode_seen' in inspect.getsource(main.reset_hints_route)
    assert TRANSLATIONS.get(reading.NEW_LABEL)
    css = reading.STYLES
    assert f'.browse-header-tool.{reading.NEW_CLASS}.q-btn' in css
    assert f'.{reading.NEW_CLASS}::after' in css, 'a phone shows the icon with an amber dot'


def test_the_image_is_not_hidden_from_inside_the_mode():
    """The mode shows the image whatever its state (display: flex !important), and Show image is in
    the text's head, which the mode hides: Hide image, in the image's own head since the three bars,
    is hidden in the mode too, or it would hide nothing until the mode was left."""
    css = reading.STYLES
    assert '.browse-image-head .browse-image-hide { display: none !important; }' in css
    assert '.viewer-panels > .browse-image-card { display: flex !important;' in css


# --- the dictionaries in the mode: the text's head is hidden, so its switch moves to the bar ------

def _head(user):
    """The text head's reading group (line numbers, text size, the dictionaries), the switch's home."""
    [head] = _with_class(user, 'browse-text-display')
    return head


def _signature(element):
    """What an element of the text's head is, apart from the dictionaries' state (on, new, its hint
    and "type a word" shown)."""
    return type(element).__name__, tuple(sorted(set(element.classes) - {'active', 'new', 'hidden'}))


def test_the_dictionaries_switch_and_type_a_word_move_into_the_bar_and_back():
    from tests.render_smoke.test_blau_panel_render_smoke import (
        _dictionary,
        _marked_panes,
        _opener_shown,
        _turn_on,
    )
    from tests.render_smoke.test_blau_panel_render_smoke import _open as _open_enriched
    from tests.render_smoke.test_blau_panel_render_smoke import _run as _run_with_dictionary
    from tests.render_smoke.test_blau_panel_render_smoke import _switch as _dictionary_switch
    from web.components import blau_panel

    def _slot_of(user, name):
        [slot] = _with_class(user, f'browse-reading-{name}')
        return slot.default_slot.children

    def _hint_row(user):
        """The row under the text's head with the hint and "type a word" (2026-12-22)."""
        [row] = _with_class(user, blau_panel.HINT_ROW_CLASS)
        return row

    async def driver(user):
        await _open_enriched(user)
        switch = _dictionary_switch(user)
        [opener] = _with_class(user, blau_panel.OPEN_CLASS)
        before = list(_head(user).default_slot.children)
        row_before = list(_hint_row(user).default_slot.children)
        assert switch in before and opener in row_before and not _slot_of(user, 'dictionary')
        ordinary = [_signature(e) for e in before]
        ordinary_row = [_signature(e) for e in row_before]

        _click(user, _toggle(user))
        assert _slot_of(user, 'dictionary') == [switch, opener], 'the same controls, not new ones'
        assert switch not in _head(user).default_slot.children
        assert [e for e in _hint_row(user).default_slot.children if blau_panel.HINT_CLASS in e.classes], \
            'the hint stays behind'
        assert not _opener_shown(user), 'with the lookup off, no "type a word", in the bar too'

        # The bar's switch is the reader's switch: it marks the pane and shows "type a word".
        await _turn_on(user)
        assert _marked_panes(user) and _opener_shown(user)

        _click(user, _exit(user))
        assert list(_head(user).default_slot.children) == before, 'back where they were, in their order'
        assert list(_hint_row(user).default_slot.children) == row_before, '"type a word" back in its row'

        # Opened in the mode, everything is in the bar from the start; Exit gives the ordinary order.
        await user.open(f'/browse?sys_id={SID}&{reading.PARAM}=1')
        await _wait_until(lambda: _page_ready(user) and _chooser_place(user) == 'bar'
                          and len(_slot_of(user, 'dictionary')) == 2)
        assert len(_slot_of(user, 'dictionary')) == 2 and _chooser_place(user) == 'bar'
        _click(user, _exit(user))
        after = [_signature(e) for e in _head(user).default_slot.children]
        assert after == ordinary, 'the same order as an ordinary page'
        assert [_signature(e) for e in _hint_row(user).default_slot.children] == ordinary_row

    _run_with_dictionary(driver, _dictionary(), lang='en')
