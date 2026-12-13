"""Server-render smoke coverage for the "What's New" toast.

The toast lives in `create_layout`, so it renders on nearly every page — which is
exactly why it needs its own guard.

The toast used to advertise three surfaces: the guided
introduction, the atlas, and computed identifications. All three keep
their own nav entry, and the toast's contents were replaced with the two new
parallels features. These tests pinned the old contract exactly as they
should have, and failed the moment it changed.

What is pinned now:

1. Every line in it carries an end date (2026-12-12): the release lines
   (web/release_announcement.py), and the AI-listing launch line while its launch
   is announced. The undated lines -- 11.6.0's "Also very short passages", 11.2.0's
   Quick look, 11.0.0's Pick from the shelf, 10.1.0's catalogue line -- were
   dropped, as v12.0.0 dropped the lines before 10.1.0. /whats-new keeps every
   version, and the Help Center links to it.
2. It can be EMPTY, and that is correct. The old list opened with `/start`,
   which is registered unconditionally, so the toast always had something to
   say; `web/main.py`'s own comment called the empty-list guard "not currently
   reachable". Once the dated lines end the menu is empty and there is no
   button at all. That is also the state these tests start in (the autouse
   fixture turns the dated lines off), which is how the previous version of this
   suite would have gone on passing vacuously once every assertion became
   `banner is None`: the tests that need the button turn one dated line on.
3. It suppresses itself on `/parallels` and `/help` — the pages that already
   present this — and NOT on `/`, because the toast exists for the reader
   arriving at the site and that arrival is normally the homepage.
4. Its strings are translated. Hebrew is the DEFAULT language here, so an
   unregistered string leaks English to most of the site's readers. This is the
   failure that actually shipped once: the wording was revised, the `tr()` calls
   kept asking for the old keys, and `tr()` answers a miss by returning its
   argument, so nothing raised anywhere.

Absence is asserted against the container's own `whats-new-banner` mark rather
than against body text. An earlier revision checked for a lead-in sentence; when
that sentence was removed from the implementation those assertions kept passing
while testing nothing.
"""

from __future__ import annotations

import os
from contextlib import AsyncExitStack, asynccontextmanager
from unittest.mock import patch

import httpx
import pytest
from nicegui import core
from nicegui.context import context as nicegui_context
from nicegui.testing.general import prepare_simulation
from nicegui.testing.user import User
from nicegui.ui_run import set_storage_secret
from tests.render_smoke._bounded_run import run_user_driver


@pytest.fixture(autouse=True)
def _release_lines_off():
    """12.0.0's two lines and the 12.1.0, 12.2.0, 12.3.0 and 12.4.0 lines
    (web/release_announcement.py) are dated, and their suffixes are in the key for good. The tests
    here are about the gated lines and the key, so they run without them; the 12.0.0, 12.1.0,
    12.2.0, 12.3.0 and 12.4.0 tests at the end put them back."""
    with (patch('web.main.release_lines_shown', return_value=False),
          patch('web.main.parallels_bar_line_shown', return_value=False),
          patch('web.main.video_tour_line_shown', return_value=False),
          patch('web.main.settings_line_shown', return_value=False),
          patch('web.main.reading_line_shown', return_value=False),
          patch('web.main.release_whats_new_suffix', return_value='')):
        yield


@asynccontextmanager
async def _user(lang: str, *, passage_on: bool):
    saved_handlers = list(core.app._startup_handlers)
    core.app._startup_handlers.clear()
    try:
        prepare_simulation()
        set_storage_secret('whats-new-render-smoke-secret', {})
        async with AsyncExitStack() as stack:
            # `web.main` binds the predicate at import (`from ... import f`),
            # so the toast reads THIS name, not the source module's.
            stack.enter_context(
                patch('web.main.passage_available', return_value=passage_on))
            stack.enter_context(
                patch('web.main._resolve_ui_language', return_value=lang))
            os.environ['NICEGUI_USER_SIMULATION'] = 'true'
            try:
                await stack.enter_async_context(
                    core.app.router.lifespan_context(core.app))
                client = await stack.enter_async_context(httpx.AsyncClient(
                    transport=httpx.ASGITransport(core.app),
                    base_url='http://test',
                ))
                yield User(client)
            finally:
                os.environ.pop('NICEGUI_USER_SIMULATION', None)
    finally:
        core.app._startup_handlers.clear()
        core.app._startup_handlers.extend(saved_handlers)


def _run(driver, *, lang='en', passage_on=True):
    saved_slots = list(nicegui_context.slot_stack)

    try:
        run_user_driver(lambda: _user(lang, passage_on=passage_on), driver)
    finally:
        nicegui_context.slot_stack.clear()
        nicegui_context.slot_stack.extend(saved_slots)


def _elements(user):
    with user._client:
        return list(user._client.elements.values())


def _banner(elements):
    """The toast container, or None. Keyed to its mark, never to body text."""
    for element in elements:
        if 'whats-new-banner' in (getattr(element, '_markers', None) or []):
            return element
    return None


# The layout's own links (the sidebar's pages, the header's logo and Help button) are
# <a href> (web/client_nav.py); these tests are about the page's links.
_LAYOUT_LINK_CLASSES = {'nav-item', 'header-logo-link', 'help-btn-header'}


def _is_layout_link(element):
    return bool(_LAYOUT_LINK_CLASSES & set(getattr(element, '_classes', None) or []))


def _hrefs(elements):
    return {
        (getattr(element, '_props', None) or {}).get('href')
        for element in elements if not _is_layout_link(element)
    } - {None}


def _texts(elements):
    return ' '.join(
        str((getattr(element, '_props', None) or {}).get('label') or '')
        + ' ' + str(getattr(element, 'text', '') or '')
        for element in elements
    )


def _menu_text(elements):
    """The text inside the menu alone, not the page's (the home page's AI strip names the
    listings too)."""
    banner = _banner(elements)
    return _texts(list(banner.descendants())) if banner is not None else ''


# Every line in the menu carries a date (2026-12-12), and the autouse fixture turns every dated
# line off. The tests about what the menu is, how it is drawn and where it hides turn one on:
# 12.3.0's line (web/release_announcement.py).
_DATED_LINE = 'New: choose how a new search starts, on the rebuilt Settings page'
_DATED_LINE_HE = 'חדש: בחירה איך חיפוש חדש נפתח, בדף ההגדרות החדש'


def _a_dated_line():
    return patch('web.main.settings_line_shown', return_value=True)


# The lines 2026-12-12 dropped because they had no end date, each in both languages.
_UNDATED = ('"Also very short passages"', 'גם קטעים קצרים מאוד',                      # 11.6.0
            'New: Quick look in Pick from the shelf', 'לחצו על W כדי לפתוח את הבחירה מהמדף',  # 11.2.0
            'New: Pick from the shelf', 'חדש: בחירה מהמדף',                               # 11.0.0
            'New: search the catalogue information about the manuscripts',                # 10.1.0
            'חדש: חפשו במידע הקטלוגי על כתבי היד')
# The lines v12.0.0 dropped: the ones before 10.1.0, and the GPT line.
_BEFORE_10_1 = ('"Only long passages" in letter-level parallels search',      # v9.16.0
                'Letter-level parallels search',
                'corrected and added links to the Cambridge Digital Library',      # v9.11.1
                'about 14,600 more Friedberg Genizah Project transcriptions',      # v9.11.0
                'Better wildcard search in Responsa style',      # v9.9.0
                'The Joins Lab and Personal Lists now fit a phone',      # v9.9.0
                'find manuscripts by their features',      # v9.13.0
                'New: search the scholarly transcriptions (FGP and PGP)',      # v10.0.0
                'New: Judeo-Arabic dictionaries (Blau and Friedman)',
                'A Hebrew keyboard on screen',
                'ChatGPT')      # the GPT line


def test_the_undated_lines_are_gone_whatever_is_served():
    """2026-12-12 dropped every line with no end date (11.6.0's "Also very short passages",
    11.2.0's Quick look, 11.0.0's Pick from the shelf, 10.1.0's catalogue line), as v12.0.0
    dropped the lines before 10.1.0: not shown in either language, with everything they were
    gated on served. /whats-new keeps every version. The dated line is the control."""
    async def driver(user):
        await user.open('/search')
        text = _menu_text(_elements(user))
        seen.append((_DATED_LINE in text or _DATED_LINE_HE in text,
                     [line for line in _UNDATED + _BEFORE_10_1 if line in text]))

    seen = []
    with (_a_dated_line(),
          patch.dict(os.environ, {'AI_CHATGPT_PLUGIN_URL': '', 'AI_CLAUDE_CONNECTOR_URL': ''}),
          patch('web.main.catalog_available', return_value=True),
          patch('web.main.shelf_tree_available', return_value=True),
          patch('web.editions_assets.served_to', side_effect=lambda editor: not editor),
          patch('web.keyboard_shortcuts.served_dictionaries',
                return_value=dict(_EVERY_DICTIONARY))):
        _run(driver, passage_on=True)
        _run(driver, lang='he', passage_on=True)
    assert seen == [(True, []), (True, [])], seen


def test_toast_shows_on_the_homepage_because_that_is_where_readers_arrive():
    async def driver(user):
        await user.open('/')
        assert _banner(_elements(user)) is not None

    with _a_dated_line():
        _run(driver)


def test_toast_suppresses_itself_where_the_page_already_presents_this():
    """Suppression follows the CONTENT. It named `/start` while `/start` was
    what the toast advertised; it now names the page the toast points at.

    The third case is a control, and it is the point of the test. With the
    feature off the banner is absent everywhere, so the two suppression
    assertions would both pass while proving nothing — which is precisely the
    trap the old suite fell into once its subject changed.
    """
    async def on_parallels(user):
        await user.open('/parallels')
        assert _banner(_elements(user)) is None

    async def on_help(user):
        await user.open('/help')
        assert _banner(_elements(user)) is None

    async def on_search(user):
        await user.open('/search')
        assert _banner(_elements(user)) is not None, (
            'the control failed: if the toast is absent HERE too, the two '
            'assertions above prove nothing about suppression')

    with _a_dated_line():
        _run(on_parallels)
        _run(on_help)
        _run(on_search)


def test_toast_is_translated_rather_than_leaking_english_into_the_hebrew_ui():
    """Hebrew is the DEFAULT language, so an unregistered string reaches most
    readers. This has shipped once: the wording was revised and the `tr()` calls
    were left asking for the old keys, which `tr()` answers by handing back the
    key itself."""
    async def driver(user):
        await user.open('/search')
        text = _texts(_elements(user))
        assert 'תכונות חדשות!' in text
        assert _DATED_LINE_HE in text      # v12.3.0
        assert 'מה חדש בכל גרסה' in text      # the link to /whats-new
        assert _DATED_LINE not in text and "What's New in every version" not in text
        assert 'New Features!' not in text

    with _a_dated_line():
        _run(driver, lang='he')


# ---------------------------------------------------------------------------
# The SHAPE of the announcement
#
# Everything above pins WHAT is announced and WHERE it is suppressed. These pin
# HOW it is drawn, which changed: it used to be a fixed-position
# card floating over the page with its own close button and a 30-second
# self-destruct. On a first visit the homepage stacked four such overlays at
# once, which is the popup overload that was reported.
#
# It is now a header button with an unread dot. The tests above still pass
# unchanged — deliberately, because the announcement's CONTENT contract did not
# change — so on their own they would go on passing if someone reinstated the
# toast. These are what make that a red test.
# ---------------------------------------------------------------------------


def _classes(element):
    return set(getattr(element, '_classes', None) or [])


def _by_class(elements, name):
    return [e for e in elements if name in _classes(e)]


def test_the_announcement_is_a_header_button_not_a_floating_overlay():
    async def driver(user):
        await user.open('/')
        elements = _elements(user)

        buttons = _by_class(elements, 'whats-new-btn-header')
        assert len(buttons) == 1, (
            'expected exactly one What\'s New header button, got %d' % len(buttons))

        # The panel is a Quasar menu anchored to that button. A menu is opened
        # by the reader; a toast opens itself over the page.
        banner = _banner(elements)
        assert banner is not None
        assert banner.tag == 'q-menu', (
            'the panel is a %r, not a menu — has the toast come back?'
            % banner.tag)

        # Nothing in the announcement may be position:fixed. That is the whole
        # defect being fixed, and it is the one an accidental revert reproduces.
        for element in (banner, buttons[0]):
            style = ' '.join((getattr(element, '_style', None) or {}).values())
            assert 'fixed' not in style, (
                'the announcement is position:fixed again: %r' % style)

    with _a_dated_line():
        _run(driver)


def test_the_button_is_reachable_on_a_phone():
    """`.help-btn-header` is `display: none !important` under 768px in
    common.css. This site skews mobile, so borrowing that class for the
    announcement would hide it from most of the readers it is written for."""
    async def driver(user):
        await user.open('/')
        button = _by_class(_elements(user), 'whats-new-btn-header')[0]
        assert 'help-btn-header' not in _classes(button)

    with _a_dated_line():
        _run(driver)


def test_an_unread_announcement_carries_a_dot():
    """The dot is what makes a header button discoverable at all. Without it
    the announcement is present but silent, which is worse than the toast."""
    async def driver(user):
        await user.open('/')
        assert _by_class(_elements(user), 'whats-new-dot'), (
            'no unread dot: a fresh reader gets no signal that there is news')

    with _a_dated_line():
        _run(driver)


def test_the_dot_follows_the_key_from_the_gates():
    """The key is whats_new_content_key()'s, from the gates, not from the menu's lines, so
    v12.0.0 dropping the lines before 10.1.0, and 2026-12-12 dropping every undated line, changed
    no key and lit no dot. Each key still follows its gate: 11.6.0's the letter-level index,
    11.2.0's and 11.0.0's (one key) the shelf tree, 10.1.0's the catalogue text search, 10.0.0's
    the scholarly transcriptions served to every reader, 9.16.0's the letter-level index. While a
    dated line draws the button, a reader who dismissed the content as it was before a gate came
    on gets the dot, and one who dismissed it as it is gets none. 11.6.0's and 9.16.0's keys
    share their gate, so the older keys are checked with the letter-level index off. With no
    dated line there is no button, so no dot, whatever was dismissed."""
    from web.main import (WHATS_NEW_EARLIEST_VERSION, WHATS_NEW_OLDER_VERSION,
                          WHATS_NEW_VERSION, WHATS_NEW_VERY_SHORT_VERSION)

    def dot_after_dismissing(key):
        async def driver(user):
            from nicegui import app
            await user.open('/')
            with user._client:
                app.storage.user['whats_new_dismissed'] = key
            await user.open('/')
            found.append(bool(_by_class(_elements(user), 'whats-new-dot')))
        return driver

    def check(served, before, now):
        """With `served` (the gates of _key_with), dismissing the content as it was before the
        newest shown line (`before`) lights the dot; dismissing what is shown now does not."""
        found.clear()
        with (_a_dated_line(),
              patch('web.main.shelf_tree_available', return_value=served['shelf']),
              patch('web.main.catalog_available', return_value=served['catalogue']),
              patch('web.editions_assets.served_to',
                    side_effect=lambda editor: served['editions'] and not editor)):
            _run(dot_after_dismissing(before), passage_on=served['passages'])
            _run(dot_after_dismissing(now), passage_on=served['passages'])
        assert found == [True, False], (served, before, now, found)

    def gates(**off):
        served = dict(shelf=True, catalogue=True, editions=True, passages=True)
        served.update(off)
        return served

    from datetime import date
    found = []
    with (patch('web.ai_listings._today', return_value=date(2026, 11, 1)),
          patch.dict(os.environ, {'AI_CHATGPT_PLUGIN_URL': '', 'AI_CLAUDE_CONNECTOR_URL': ''}),
          patch('web.keyboard_shortcuts.served_dictionaries', return_value=dict(_EVERY_DICTIONARY))):
        # 11.6.0: everything served.
        check(gates(), WHATS_NEW_VERSION, WHATS_NEW_VERY_SHORT_VERSION)
        # The letter-level index off: each older line against the content before it.
        check(gates(passages=False),
              _key_with(shelf=False, passages=False), _key_with(passages=False))
        check(gates(shelf=False, passages=False),
              _key_with(shelf=False, catalogue=False, passages=False),
              _key_with(shelf=False, passages=False))
        # Only the letter-level index: 9.16.0's key, then 11.6.0's under the same gate.
        check(gates(shelf=False, catalogue=False, editions=False),
              WHATS_NEW_OLDER_VERSION, _key_with(shelf=False, catalogue=False, editions=False))
        # No dated line: every gate on, yet no button and no dot, whatever was dismissed.
        found.clear()
        with (patch('web.main.shelf_tree_available', return_value=True),
              patch('web.main.catalog_available', return_value=True),
              patch('web.editions_assets.served_to', side_effect=lambda editor: not editor)):
            _run(dot_after_dismissing(WHATS_NEW_EARLIEST_VERSION), passage_on=True)
        assert found == [False], found


_EVERY_DICTIONARY = {'blau': True, 'friedman': True, 'lane': True}


def _key_with(*, shelf=True, catalogue=True, editions=True, dictionaries=True, passages=True):
    from web.main import whats_new_content_key
    served = dict(_EVERY_DICTIONARY) if dictionaries else dict.fromkeys(_EVERY_DICTIONARY, False)
    with (patch('web.main.shelf_tree_available', return_value=shelf),
          patch('web.main.catalog_available', return_value=catalogue),
          patch('web.editions_assets.served_to', side_effect=lambda editor: editions and not editor),
          patch('web.keyboard_shortcuts.served_dictionaries', return_value=served),
          patch('web.main.passage_available', return_value=passages)):
        return whats_new_content_key()


def test_the_key_names_every_older_line_that_is_not_shown():
    """With the catalogue line shown, the key named only it, so a reader who
    dismissed What's New while the scholarly transcriptions' line was off (a sidecar that
    failed its check) got no dot when that line came back. Every older gated line that is not
    shown is now in the key; with all of them shown the keys are the plain ones, so readers
    who dismissed before this change are not shown the dot again for nothing."""
    from web.main import (WHATS_NEW_EARLIER_VERSION, WHATS_NEW_EARLIEST_VERSION,
                          WHATS_NEW_OLDER_VERSION, WHATS_NEW_PREVIOUS_VERSION, WHATS_NEW_VERSION,
                          WHATS_NEW_VERY_SHORT_VERSION)

    # 11.6.0's line is shown wherever the letter-level index is.
    assert _key_with() == WHATS_NEW_VERY_SHORT_VERSION
    assert _key_with(editions=False) == WHATS_NEW_VERY_SHORT_VERSION + '-no-editions'
    assert _key_with(catalogue=False) == WHATS_NEW_VERY_SHORT_VERSION + '-no-catalogue'
    assert _key_with(shelf=False) == WHATS_NEW_VERY_SHORT_VERSION + '-no-shelf'
    assert _key_with(shelf=False, catalogue=False, editions=False, dictionaries=False) == (
        WHATS_NEW_VERY_SHORT_VERSION + '-no-shelf-no-catalogue-no-editions-no-dictionaries')
    # Without the letter-level index, as before 11.6.0.
    assert _key_with(passages=False) == WHATS_NEW_VERSION + '-no-passages'
    assert _key_with(dictionaries=False, passages=False) == (
        WHATS_NEW_VERSION + '-no-dictionaries-no-passages')
    # Before the shelf tree is served (the code goes to the server first): as before.
    assert _key_with(shelf=False, passages=False) == WHATS_NEW_PREVIOUS_VERSION + '-no-passages'
    assert _key_with(shelf=False, catalogue=False, passages=False) == (
        WHATS_NEW_EARLIER_VERSION + '-no-passages')
    assert _key_with(shelf=False, catalogue=False, editions=False,
                     passages=False) == WHATS_NEW_EARLIEST_VERSION
    # 9.16.0's key is reached only through 11.6.0's gate now, so it is never the key.
    assert WHATS_NEW_OLDER_VERSION not in {
        _key_with(shelf=s, catalogue=c, editions=e, dictionaries=d, passages=p)
        for s in (True, False) for c in (True, False) for e in (True, False)
        for d in (True, False) for p in (True, False)}
    # Every state has its own key wherever the lines shown differ under the same newest line.
    states = [dict(catalogue=c, editions=e, dictionaries=d, passages=p)
              for c in (True, False) for e in (True, False)
              for d in (True, False) for p in (True, False)]
    assert len({_key_with(**s) for s in states}) == len(states)


def test_a_line_that_comes_back_lights_the_dot_again():
    """The page, not only the key: dismissed while the scholarly transcriptions were not
    served to every reader, the dot lights once they are again, and not before (their line
    left the menu with v12.0.0; their key's part did not). A dated line draws the button."""
    def dot_after_dismissing(key, found):
        async def driver(user):
            from nicegui import app
            await user.open('/')
            with user._client:
                app.storage.user['whats_new_dismissed'] = key
            await user.open('/')
            found.append(bool(_by_class(_elements(user), 'whats-new-dot')))
        return driver

    from datetime import date
    dismissed = 'unset'
    found = []
    with (_a_dated_line(),
          patch('web.ai_listings._today', return_value=date(2026, 11, 1)),
          patch.dict(os.environ, {'AI_CHATGPT_PLUGIN_URL': '', 'AI_CLAUDE_CONNECTOR_URL': ''}),
          patch('web.keyboard_shortcuts.served_dictionaries', return_value=dict(_EVERY_DICTIONARY)),
          patch('web.main.shelf_tree_available', return_value=True),
          patch('web.main.catalog_available', return_value=True)):
        with patch('web.editions_assets.served_to', return_value=False):
            from web.main import whats_new_content_key
            with patch('web.main.passage_available', return_value=True):
                dismissed = whats_new_content_key()
            _run(dot_after_dismissing(dismissed, found), passage_on=True)
        with patch('web.editions_assets.served_to', side_effect=lambda editor: not editor):
            _run(dot_after_dismissing(dismissed, found), passage_on=True)
    assert dismissed.endswith('-no-editions'), dismissed
    assert found == [False, True], found


def test_the_gpt_line_is_gone_and_the_ai_launch_line_runs_until_its_date():
    """v12.0.0 dropped the GPT line ("New: ask the Genizah in ChatGPT"). The AI-listing launch
    line is shown, on its own, while a live listing's launch is announced
    (AI_LAUNCH_ANNOUNCE_UNTIL), and leaves after that date: 2026-12-12, every line in the menu
    carries a date (it was shown for as long as a listing was live)."""
    async def driver(user):
        await user.open('/search')
        text = _menu_text(_elements(user))
        seen.append(('GenizahSearch GPT' in text, 'GenizahSearch in Claude' in text))

    from datetime import date
    claude = {'AI_CHATGPT_PLUGIN_URL': '',
              'AI_CLAUDE_CONNECTOR_URL': 'https://claude.ai/directory/genizahsearch'}
    seen = []
    with patch('web.ai_listings._today', return_value=date(2026, 11, 1)):
        with patch.dict(os.environ, {'AI_CHATGPT_PLUGIN_URL': '', 'AI_CLAUDE_CONNECTOR_URL': '',
                                     'AI_LAUNCH_ANNOUNCE_UNTIL': '2026-11-30'}):
            _run(driver, passage_on=False)          # no listing live: nothing to announce
        with patch.dict(os.environ, {**claude, 'AI_LAUNCH_ANNOUNCE_UNTIL': '2026-11-30'}):
            _run(driver, passage_on=False)          # announced
        with patch.dict(os.environ, {**claude, 'AI_LAUNCH_ANNOUNCE_UNTIL': '2026-10-31'}):
            _run(driver, passage_on=False)          # live, its announcement over
        with patch.dict(os.environ, {**claude, 'AI_LAUNCH_ANNOUNCE_UNTIL': ''}):
            _run(driver, passage_on=False)          # live, never announced
    assert seen == [(False, False), (False, True), (False, False), (False, False)], seen


def test_the_button_is_drawn_only_when_there_IS_something_to_announce():
    """The companion to the tests above, and the CONTROL for them. RE-AIMED three times:
    read the history before changing it.

    While an ungated entry existed the button was always drawn, and the `bool(_new_surfaces)`
    guard "was a formality"; gating every entry is what made it load-bearing. The v9.2.0 entry
    (and later the GPT line and others) were ungated, so the empty menu became unreachable.
    v12.0.0 dropped every ungated line, so a box that served nothing drew no button, and one
    line served drew it. 2026-12-12 dropped every undated line, so what a box serves adds no
    line at all: with every gate on and no dated line there is no button (not a heading over no
    links), and with one dated line the button is drawn WITH its unread dot, which is what makes
    it findable at all.
    """
    async def driver(user):
        await user.open('/')
        elements = _elements(user)
        seen.append((bool(_by_class(elements, 'whats-new-btn-header')),
                     bool(_by_class(elements, 'whats-new-dot'))))

    from datetime import date
    seen = []
    with (patch('web.ai_listings._today', return_value=date(2026, 11, 1)),
          patch.dict(os.environ, {'AI_CHATGPT_PLUGIN_URL': '', 'AI_CLAUDE_CONNECTOR_URL': ''}),
          patch('web.main.catalog_available', return_value=True),
          patch('web.main.shelf_tree_available', return_value=True),
          patch('web.editions_assets.served_to', side_effect=lambda editor: not editor)):
        _run(driver, passage_on=False)
        _run(driver, passage_on=True)
        with _a_dated_line():
            _run(driver, passage_on=True)
    assert seen == [(False, False), (False, False), (True, True)], seen


# --- v12.0.0's two lines (web/release_announcement.py): dated, newest on top ---------------

_INSTALLER_LINE = 'New in the desktop app (version 12.0): a lean, simple installer'
_MODES_LINE = 'The search modes are simpler: Fuzzy is now an option inside Variants'


def test_the_12_0_lines_lead_the_menu_while_they_are_shown():
    async def driver(user):
        await user.open('/search')
        elements = _elements(user)
        text = _texts(elements)
        assert text.index(_INSTALLER_LINE) < text.index(_MODES_LINE), text
        assert {'/download', '/search'} <= _hrefs(elements)

    with patch('web.main.release_lines_shown', return_value=True):
        _run(driver)


def test_the_12_0_lines_are_translated():
    async def driver(user):
        await user.open('/search')
        text = _texts(_elements(user))
        assert 'חדש בתוכנה למחשב (גרסה 12.0)' in text and 'מצבי החיפוש עברו פישוט' in text
        assert _INSTALLER_LINE not in text and _MODES_LINE not in text

    with patch('web.main.release_lines_shown', return_value=True):
        _run(driver, lang='he')


def test_the_12_0_lines_leave_the_menu_by_themselves():
    """With every gated line off, the 12.0.0 lines alone draw the button; once their days are
    over (the module's date, not a deploy) the menu is empty again and the button goes."""
    async def driver(user):
        await user.open('/')
        elements = _elements(user)
        seen.append((bool(_by_class(elements, 'whats-new-btn-header')),
                     _INSTALLER_LINE in _texts(elements)))

    from datetime import date, timedelta

    from web import release_announcement
    seen = []
    with (patch('web.ai_listings._today', return_value=date(2026, 11, 1)),
          patch.dict(os.environ, {'AI_CHATGPT_PLUGIN_URL': '', 'AI_CLAUDE_CONNECTOR_URL': ''}),
          patch('web.main.catalog_available', return_value=False),
          patch('web.main.shelf_tree_available', return_value=False)):
        for day in (release_announcement.SHOWN_UNTIL,
                    release_announcement.SHOWN_UNTIL + timedelta(days=1)):
            with (patch('web.main.release_lines_shown', side_effect=release_announcement.shown),
                  patch('web.release_announcement._today', return_value=day)):
                _run(driver, passage_on=False)
    assert seen == [(True, True), (False, False)], seen


def test_the_dot_lights_once_for_12_0_and_not_again_when_its_lines_leave():
    def dot_after_dismissing(key, found):
        async def driver(user):
            from nicegui import app
            await user.open('/')
            with user._client:
                app.storage.user['whats_new_dismissed'] = key
            await user.open('/')
            found.append(bool(_by_class(_elements(user), 'whats-new-dot')))
        return driver

    from datetime import date

    from web.release_announcement import KEY_SUFFIX
    found = []
    with (patch('web.ai_listings._today', return_value=date(2026, 11, 1)),
          patch.dict(os.environ, {'AI_CHATGPT_PLUGIN_URL': '', 'AI_CLAUDE_CONNECTOR_URL': ''}),
          patch('web.keyboard_shortcuts.served_dictionaries', return_value=dict(_EVERY_DICTIONARY)),
          patch('web.editions_assets.served_to', side_effect=lambda editor: not editor),
          patch('web.main.shelf_tree_available', return_value=True),
          patch('web.main.catalog_available', return_value=True),
          patch('web.main.release_whats_new_suffix', return_value=KEY_SUFFIX)):
        from web.main import whats_new_content_key
        with patch('web.main.passage_available', return_value=True):
            before = whats_new_content_key()      # what a reader dismissed before 12.0.0
        with patch('web.main.release_lines_shown', return_value=True):
            _run(dot_after_dismissing(before, found))
            _run(dot_after_dismissing(before + KEY_SUFFIX, found))
        with patch('web.main.release_lines_shown', return_value=False):
            _run(dot_after_dismissing(before + KEY_SUFFIX, found))
    assert found == [True, False, False], found


# --- v12.1.0's line (web/release_announcement.py): dated, on top of 12.0.0's ----------------

_BAR_LINE = 'New: a navigation bar between results opened in Browse from Parallels Search'


def test_the_12_1_line_leads_the_menu_while_it_is_shown():
    async def driver(user):
        await user.open('/search')
        elements = _elements(user)
        text = _texts(elements)
        assert text.index(_BAR_LINE) < text.index(_INSTALLER_LINE), text
        assert '/parallels' in _hrefs(elements)

    with (patch('web.main.release_lines_shown', return_value=True),
          patch('web.main.parallels_bar_line_shown', return_value=True)):
        _run(driver)


def test_the_12_1_line_is_translated():
    async def driver(user):
        await user.open('/search')
        text = _texts(_elements(user))
        assert 'חדש: סרגל ניווט בין תוצאות שנפתחו ב"עיון" מתוך חיפוש המקבילות' in text
        assert _BAR_LINE not in text

    with patch('web.main.parallels_bar_line_shown', return_value=True):
        _run(driver, lang='he')


def test_the_12_1_line_leaves_the_menu_by_itself():
    """With every other line off, 12.1.0's line alone draws the button; after its date the
    menu is empty again and the button goes."""
    async def driver(user):
        await user.open('/')
        elements = _elements(user)
        seen.append((bool(_by_class(elements, 'whats-new-btn-header')), _BAR_LINE in _texts(elements)))

    from datetime import date, timedelta

    from web import release_announcement
    seen = []
    with (patch('web.ai_listings._today', return_value=date(2026, 11, 1)),
          patch.dict(os.environ, {'AI_CHATGPT_PLUGIN_URL': '', 'AI_CLAUDE_CONNECTOR_URL': ''}),
          patch('web.main.catalog_available', return_value=False),
          patch('web.main.shelf_tree_available', return_value=False)):
        for day in (release_announcement.BAR_SHOWN_UNTIL,
                    release_announcement.BAR_SHOWN_UNTIL + timedelta(days=1)):
            with (patch('web.main.parallels_bar_line_shown', side_effect=release_announcement.bar_shown),
                  patch('web.release_announcement._today', return_value=day)):
                _run(driver, passage_on=False)
    assert seen == [(True, True), (False, False)], seen


def test_the_dot_lights_once_for_12_1():
    """A reader who dismissed the menu with 12.0.0's lines in it sees the dot again for 12.1.0's
    line, once; with the new key stored it stays off."""
    def dot_after_dismissing(key, found):
        async def driver(user):
            from nicegui import app
            await user.open('/')
            with user._client:
                app.storage.user['whats_new_dismissed'] = key
            await user.open('/')
            found.append(bool(_by_class(_elements(user), 'whats-new-dot')))
        return driver

    from datetime import date

    from web.release_announcement import BAR_KEY_SUFFIX, KEY_SUFFIX
    found = []
    with (patch('web.ai_listings._today', return_value=date(2026, 11, 1)),
          patch.dict(os.environ, {'AI_CHATGPT_PLUGIN_URL': '', 'AI_CLAUDE_CONNECTOR_URL': ''}),
          patch('web.keyboard_shortcuts.served_dictionaries', return_value=dict(_EVERY_DICTIONARY)),
          patch('web.editions_assets.served_to', side_effect=lambda editor: not editor),
          patch('web.main.shelf_tree_available', return_value=True),
          patch('web.main.catalog_available', return_value=True),
          patch('web.main.release_lines_shown', return_value=True),
          patch('web.main.parallels_bar_line_shown', return_value=True),
          patch('web.main.release_whats_new_suffix', return_value=KEY_SUFFIX + BAR_KEY_SUFFIX)):
        from web.main import whats_new_content_key
        with patch('web.main.passage_available', return_value=True):
            before = whats_new_content_key() + KEY_SUFFIX     # dismissed while 12.0.0 was new
            _run(dot_after_dismissing(before, found))
            _run(dot_after_dismissing(before + BAR_KEY_SUFFIX, found))
    assert found == [True, False], found


# --- v12.2.0's line (web/release_announcement.py): dated, on top of 12.1.0's ----------------

_TOUR_LINE = 'New: a video tour of the site (25 min), chapter by chapter'


def test_the_12_2_line_leads_the_menu_while_it_is_shown():
    async def driver(user):
        await user.open('/search')
        elements = _elements(user)
        text = _texts(elements)
        assert text.index(_TOUR_LINE) < text.index(_BAR_LINE), text
        assert '/start#tour' in _hrefs(elements)

    with (patch('web.main.parallels_bar_line_shown', return_value=True),
          patch('web.main.video_tour_line_shown', return_value=True)):
        _run(driver)


def test_the_12_2_line_is_translated():
    async def driver(user):
        await user.open('/search')
        text = _texts(_elements(user))
        assert 'חדש: סיור מודרך בווידאו באתר (25 דקות), פרק אחר פרק' in text
        assert _TOUR_LINE not in text

    with patch('web.main.video_tour_line_shown', return_value=True):
        _run(driver, lang='he')


def test_the_12_2_line_leaves_the_menu_by_itself():
    """With every other line off, 12.2.0's line alone draws the button; after its date the
    menu is empty again and the button goes."""
    async def driver(user):
        await user.open('/')
        elements = _elements(user)
        seen.append((bool(_by_class(elements, 'whats-new-btn-header')), _TOUR_LINE in _texts(elements)))

    from datetime import date, timedelta

    from web import release_announcement
    seen = []
    with (patch('web.ai_listings._today', return_value=date(2026, 11, 1)),
          patch.dict(os.environ, {'AI_CHATGPT_PLUGIN_URL': '', 'AI_CLAUDE_CONNECTOR_URL': ''}),
          patch('web.main.catalog_available', return_value=False),
          patch('web.main.shelf_tree_available', return_value=False)):
        for day in (release_announcement.TOUR_SHOWN_UNTIL,
                    release_announcement.TOUR_SHOWN_UNTIL + timedelta(days=1)):
            with (patch('web.main.video_tour_line_shown', side_effect=release_announcement.tour_shown),
                  patch('web.release_announcement._today', return_value=day)):
                _run(driver, passage_on=False)
    assert seen == [(True, True), (False, False)], seen


def test_the_dot_lights_once_for_12_2():
    """A reader who dismissed the menu with 12.1.0's line in it sees the dot again for 12.2.0's
    line, once; with the new key stored it stays off."""
    def dot_after_dismissing(key, found):
        async def driver(user):
            from nicegui import app
            await user.open('/')
            with user._client:
                app.storage.user['whats_new_dismissed'] = key
            await user.open('/')
            found.append(bool(_by_class(_elements(user), 'whats-new-dot')))
        return driver

    from datetime import date

    from web.release_announcement import BAR_KEY_SUFFIX, KEY_SUFFIX, TOUR_KEY_SUFFIX
    found = []
    with (patch('web.ai_listings._today', return_value=date(2026, 11, 1)),
          patch.dict(os.environ, {'AI_CHATGPT_PLUGIN_URL': '', 'AI_CLAUDE_CONNECTOR_URL': ''}),
          patch('web.keyboard_shortcuts.served_dictionaries', return_value=dict(_EVERY_DICTIONARY)),
          patch('web.editions_assets.served_to', side_effect=lambda editor: not editor),
          patch('web.main.shelf_tree_available', return_value=True),
          patch('web.main.catalog_available', return_value=True),
          patch('web.main.release_lines_shown', return_value=True),
          patch('web.main.parallels_bar_line_shown', return_value=True),
          patch('web.main.video_tour_line_shown', return_value=True),
          patch('web.main.release_whats_new_suffix',
                return_value=KEY_SUFFIX + BAR_KEY_SUFFIX + TOUR_KEY_SUFFIX)):
        from web.main import whats_new_content_key
        with patch('web.main.passage_available', return_value=True):
            before = whats_new_content_key() + KEY_SUFFIX + BAR_KEY_SUFFIX   # dismissed while 12.1.0 was new
            _run(dot_after_dismissing(before, found))
            _run(dot_after_dismissing(before + TOUR_KEY_SUFFIX, found))
    assert found == [True, False], found


# --- v12.3.0's line (web/release_announcement.py): dated, on top of 12.2.0's ----------------

_SETTINGS_LINE = 'New: choose how a new search starts, on the rebuilt Settings page'


def test_the_12_3_line_leads_the_menu_while_it_is_shown():
    async def driver(user):
        await user.open('/search')
        elements = _elements(user)
        text = _texts(elements)
        assert text.index(_SETTINGS_LINE) < text.index(_TOUR_LINE), text
        assert '/settings' in _hrefs(elements)

    with (patch('web.main.video_tour_line_shown', return_value=True),
          patch('web.main.settings_line_shown', return_value=True)):
        _run(driver)


def test_the_12_3_line_is_translated():
    async def driver(user):
        await user.open('/search')
        text = _texts(_elements(user))
        assert 'חדש: בחירה איך חיפוש חדש נפתח, בדף ההגדרות החדש' in text
        assert _SETTINGS_LINE not in text

    with patch('web.main.settings_line_shown', return_value=True):
        _run(driver, lang='he')


def test_the_12_3_line_leaves_the_menu_by_itself():
    """With every other line off, 12.3.0's line alone draws the button; after its date the
    menu is empty again and the button goes."""
    async def driver(user):
        await user.open('/')
        elements = _elements(user)
        seen.append((bool(_by_class(elements, 'whats-new-btn-header')), _SETTINGS_LINE in _texts(elements)))

    from datetime import date, timedelta

    from web import release_announcement
    seen = []
    with (patch('web.ai_listings._today', return_value=date(2026, 11, 1)),
          patch.dict(os.environ, {'AI_CHATGPT_PLUGIN_URL': '', 'AI_CLAUDE_CONNECTOR_URL': ''}),
          patch('web.main.catalog_available', return_value=False),
          patch('web.main.shelf_tree_available', return_value=False)):
        for day in (release_announcement.SETTINGS_SHOWN_UNTIL,
                    release_announcement.SETTINGS_SHOWN_UNTIL + timedelta(days=1)):
            with (patch('web.main.settings_line_shown', side_effect=release_announcement.settings_shown),
                  patch('web.release_announcement._today', return_value=day)):
                _run(driver, passage_on=False)
    assert seen == [(True, True), (False, False)], seen


def test_the_dot_lights_once_for_12_3():
    """A reader who dismissed the menu with 12.2.0's line in it sees the dot again for 12.3.0's
    line, once; with the new key stored it stays off."""
    def dot_after_dismissing(key, found):
        async def driver(user):
            from nicegui import app
            await user.open('/')
            with user._client:
                app.storage.user['whats_new_dismissed'] = key
            await user.open('/')
            found.append(bool(_by_class(_elements(user), 'whats-new-dot')))
        return driver

    from datetime import date

    from web.release_announcement import BAR_KEY_SUFFIX, KEY_SUFFIX, SETTINGS_KEY_SUFFIX, TOUR_KEY_SUFFIX
    found = []
    with (patch('web.ai_listings._today', return_value=date(2026, 11, 1)),
          patch.dict(os.environ, {'AI_CHATGPT_PLUGIN_URL': '', 'AI_CLAUDE_CONNECTOR_URL': ''}),
          patch('web.keyboard_shortcuts.served_dictionaries', return_value=dict(_EVERY_DICTIONARY)),
          patch('web.editions_assets.served_to', side_effect=lambda editor: not editor),
          patch('web.main.shelf_tree_available', return_value=True),
          patch('web.main.catalog_available', return_value=True),
          patch('web.main.release_lines_shown', return_value=True),
          patch('web.main.parallels_bar_line_shown', return_value=True),
          patch('web.main.video_tour_line_shown', return_value=True),
          patch('web.main.settings_line_shown', return_value=True),
          patch('web.main.release_whats_new_suffix',
                return_value=KEY_SUFFIX + BAR_KEY_SUFFIX + TOUR_KEY_SUFFIX + SETTINGS_KEY_SUFFIX)):
        from web.main import whats_new_content_key
        with patch('web.main.passage_available', return_value=True):
            before = (whats_new_content_key() + KEY_SUFFIX + BAR_KEY_SUFFIX
                      + TOUR_KEY_SUFFIX)   # dismissed while 12.2.0 was new
            _run(dot_after_dismissing(before, found))
            _run(dot_after_dismissing(before + SETTINGS_KEY_SUFFIX, found))
    assert found == [True, False], found


# --- v12.4.0's line (web/release_announcement.py): dated, on top of 12.3.0's ----------------

_READING_LINE = ('New: a reading mode when browsing a manuscript, and Quick View improvements - '
                 'a better full screen, faster navigation, and moving between Browse and Quick View')


def test_the_12_4_line_leads_the_menu_while_it_is_shown():
    async def driver(user):
        await user.open('/search')
        elements = _elements(user)
        text = _texts(elements)
        assert text.index(_READING_LINE) < text.index(_SETTINGS_LINE), text
        assert '/help#help-browse' in _hrefs(elements)

    with (patch('web.main.settings_line_shown', return_value=True),
          patch('web.main.reading_line_shown', return_value=True)):
        _run(driver)


def test_the_12_4_line_is_translated():
    async def driver(user):
        await user.open('/search')
        text = _texts(_elements(user))
        assert ('חדש: מצב קריאה בעיון בכתב יד, ושיפורים במבט המהיר - מסך מלא משופר, '
                'ניווט מהיר יותר, ומעבר בין עיון למבט מהיר') in text
        assert _READING_LINE not in text

    with patch('web.main.reading_line_shown', return_value=True):
        _run(driver, lang='he')


def test_the_12_4_line_leaves_the_menu_by_itself():
    """With every other line off, 12.4.0's line alone draws the button; after its date the
    menu is empty again and the button goes."""
    async def driver(user):
        await user.open('/')
        elements = _elements(user)
        seen.append((bool(_by_class(elements, 'whats-new-btn-header')), _READING_LINE in _texts(elements)))

    from datetime import date, timedelta

    from web import release_announcement
    seen = []
    with (patch('web.ai_listings._today', return_value=date(2026, 11, 1)),
          patch.dict(os.environ, {'AI_CHATGPT_PLUGIN_URL': '', 'AI_CLAUDE_CONNECTOR_URL': ''}),
          patch('web.main.catalog_available', return_value=False),
          patch('web.main.shelf_tree_available', return_value=False)):
        for day in (release_announcement.READING_SHOWN_UNTIL,
                    release_announcement.READING_SHOWN_UNTIL + timedelta(days=1)):
            with (patch('web.main.reading_line_shown', side_effect=release_announcement.reading_shown),
                  patch('web.release_announcement._today', return_value=day)):
                _run(driver, passage_on=False)
    assert seen == [(True, True), (False, False)], seen


def test_the_dot_lights_once_for_12_4():
    """A reader who dismissed the menu with 12.3.0's line in it sees the dot again for 12.4.0's
    line, once; with the new key stored it stays off."""
    def dot_after_dismissing(key, found):
        async def driver(user):
            from nicegui import app
            await user.open('/')
            with user._client:
                app.storage.user['whats_new_dismissed'] = key
            await user.open('/')
            found.append(bool(_by_class(_elements(user), 'whats-new-dot')))
        return driver

    from datetime import date

    from web.release_announcement import (BAR_KEY_SUFFIX, KEY_SUFFIX, READING_KEY_SUFFIX,
                                          SETTINGS_KEY_SUFFIX, TOUR_KEY_SUFFIX)
    found = []
    with (patch('web.ai_listings._today', return_value=date(2026, 11, 1)),
          patch.dict(os.environ, {'AI_CHATGPT_PLUGIN_URL': '', 'AI_CLAUDE_CONNECTOR_URL': ''}),
          patch('web.keyboard_shortcuts.served_dictionaries', return_value=dict(_EVERY_DICTIONARY)),
          patch('web.editions_assets.served_to', side_effect=lambda editor: not editor),
          patch('web.main.shelf_tree_available', return_value=True),
          patch('web.main.catalog_available', return_value=True),
          patch('web.main.release_lines_shown', return_value=True),
          patch('web.main.parallels_bar_line_shown', return_value=True),
          patch('web.main.video_tour_line_shown', return_value=True),
          patch('web.main.settings_line_shown', return_value=True),
          patch('web.main.reading_line_shown', return_value=True),
          patch('web.main.release_whats_new_suffix',
                return_value=(KEY_SUFFIX + BAR_KEY_SUFFIX + TOUR_KEY_SUFFIX + SETTINGS_KEY_SUFFIX
                              + READING_KEY_SUFFIX))):
        from web.main import whats_new_content_key
        with patch('web.main.passage_available', return_value=True):
            before = (whats_new_content_key() + KEY_SUFFIX + BAR_KEY_SUFFIX + TOUR_KEY_SUFFIX
                      + SETTINGS_KEY_SUFFIX)   # dismissed while 12.3.0 was new
            _run(dot_after_dismissing(before, found))
            _run(dot_after_dismissing(before + READING_KEY_SUFFIX, found))
    assert found == [True, False], found
