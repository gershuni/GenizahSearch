# -*- coding: utf-8 -*-
"""Render-smoke: Blau's dictionary on /browse.

Drives the real ``/browse`` over a stubbed browse service (harness: test_browse_button_icons_render_smoke.py)
and a stubbed dictionary service, and fires the events the click script (web/static/js/blau_lookup.js) would
dispatch on the popover. Pinned: a served dictionary gives the page the popover (hidden) and the reader's
switch, OFF by default (the page never guesses the text's language) -- no marked pane, no
hint; the switch marks the pane and shows the hint and the "type a word" button, and the choice holds on the
next page; the switch is the letters עع with a label, which says "New!" until the visitor first turns it on
and PostHog counts the switch, the lookups and the tabs, never the word; a lookup draws one card per entry with its senses, the matched one marked, the example entries,
the site links, the close control and the credit line -- the site's Hebrew line in both UI languages, the English
rendering beside it only in the English UI -- and shows the popover, with the word in the box at its top; the
box looks up what is typed; the close hides it; an empty answer says what the dictionary covers and what was looked for; a result without a credit
line is not shown; a service that is not available leaves the page without any of it; a payload without a word
asks the dictionary nothing. With Lane's Lexicon served too, each dictionary has its own tab:
a new word opens on the first tab that has an answer (no tab is remembered), an
action inside a tab stays on it, and a tab chosen opens at its top; a tab with nothing is greyed; Lane alone
gives the page the panel without a tab row. A card shows its first senses and the rest in place on a click.
"""
from __future__ import annotations

import json
import re
import time
from dataclasses import replace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from nicegui import events, ui

from shared import arabic_service
from shared.arabic_service import LaneEntry, LaneLookup, LaneReading, LaneRoot, empty_lane
from shared.blau_service import SITE_URL, BlauCard, BlauExample, BlauLookup, BlauSense, empty_lookup
from shared.genizah_translations import TRANSLATIONS
from shared.ja_roots import BORROW_LANE, BorrowedRoot
from tests.render_smoke.test_browse_button_icons_render_smoke import (
    OPEN_PAGE, SID, _all_elements, _click, _run_home_smoke, _service, _wait_until,
)
from web.components import blau_panel, lane_panel, show_more
from web.pages import browse

CREDIT_HE = 'יהושע בלאו, מילון לטקסטים ערביים־יהודיים מימי הביניים (שורת קרדיט לבדיקה)'
CREDIT_EN = 'Joshua Blau, A Dictionary of Mediaeval Judaeo-Arabic Texts (a credit line for the test)'
ENTRY_URL = 'https://blau-dict.netlify.app/entry/blau-e-002260'
EXAMPLE_URL = 'https://blau-dict.netlify.app/entry/blau-e-002925'


def _sense(form_id, gloss_he, gloss_en, *, ja_text='', binyan='', matched=False, classical=False):
    return BlauSense(form_id=form_id, ja_text=ja_text, arabic='', binyan=binyan, gloss_he=gloss_he,
                     gloss_en=gloss_en, cross_reference='', see=(), page=587, is_classical=classical,
                     is_reconstructed=False, is_erroneous=False, matched=matched)


def _lookup(word='כתאב'):
    card = BlauCard(
        root_id='blau-e-002260', name='כתב', arabic='كتب', page=587, url=ENTRY_URL,
        candidate='כתאב', matched_key='כתאב', matched_kind='sub_entry', sub_entry='כתאב', via='',
        senses=(_sense('f1', "'מכתב, איגרת'", "'letter'", classical=True),
                _sense('f2', "'מסמך, שטר'", "'document, deed'", ja_text='אלכתאב', binyan='I', matched=True)),
        more_senses=3)
    example = BlauExample(root_id='blau-e-002925', name='וג̇ה', url=EXAMPLE_URL, phrase='... כתאב')
    return BlauLookup(word=word, key='כתאב', candidates=('כתאב', 'תאב'), cards=(card,), more_cards=0,
                      examples=(example,), more_examples=2)


def _dictionary(available=True, credit_he=CREDIT_HE, result=None):
    svc = MagicMock()
    svc.is_available.return_value = available
    svc.credit_he = credit_he
    svc.credit_en = CREDIT_EN
    svc.lookup.side_effect = lambda word: result if result is not None else _lookup(word)
    # The page asks ``answer`` (one word a lookup, several an expression search); the double
    # routes it to ``lookup`` so a test that replaces the lookup, or counts its calls, still holds.
    svc.answer.side_effect = lambda word, gap=None, stems=True, before=(), after=(), ordered=True: svc.lookup(word)
    # The page then asks ``borrow`` for the roots Friedman and Lane give; the double adds none
    # (test_blau_s_tab_shows_the_entries_of_the_roots_lane_gives_after_its_own replaces it).
    svc.borrow.side_effect = lambda result, borrowed: result
    return svc


PERSEUS = arabic_service.PERSEUS_CREDIT
LANE_ENTRY_URL = arabic_service.entry_url('lane:t:ذا')
LANE_ROOT_URL = arabic_service.root_url('ذا')


def _lane_result(word):
    entries = (
        LaneEntry(entry_id='lane:t:ذا', headword='ذَا', page=948, text='ذَا is said to be originally ذَىْ …',
                  cut=True, url=LANE_ENTRY_URL, matched=True),
        LaneEntry(entry_id='lane:t:ذو', headword='ذُو', page=984, text='ذُو meaning صَاحِب.', cut=False,
                  url=arabic_service.entry_url('lane:t:ذو'), matched=False),
    )
    root = LaneRoot(root_key='ذWW', name='ذا', page=948, url=LANE_ROOT_URL, entries=entries, more_entries=15)
    return LaneLookup(word=word, script='ja', readings=(LaneReading('ذلك', 'ذلك', 1227282),
                                                        LaneReading('دلك', 'دلك', 595)), roots=(root,))


def _lane(result=None, credit=PERSEUS, available=True):
    """The Lane service: by default NOT available, so the Blau tests see Blau only."""
    svc = MagicMock()
    svc.credit = credit
    svc.is_available.return_value = available
    if available:
        svc.lookup.side_effect = lambda word: result(word) if callable(result) else (result or _lane_result(word))
    else:
        svc.lookup.side_effect = lambda word: empty_lane(word)
    svc.borrow.side_effect = lambda answer, roots: answer   # ArabicService.borrow: nothing to add here
    return svc


def _run(driver, dictionary, lang='en', lane=None):
    crossref = MagicMock()
    crossref.is_available.return_value = False
    with patch.object(browse, 'get_service', return_value=_service(OPEN_PAGE)), \
            patch.object(browse, 'get_blau_service', return_value=dictionary), \
            patch.object(browse, 'get_arabic_service', return_value=lane or _lane(available=False)), \
            patch('shared.nli_crossref_service.get_nli_crossref_service', return_value=crossref), \
            patch.object(browse, 'load_connected_fragments_into', AsyncMock()), \
            patch.object(browse.GlobalAuthState, 'is_logged_in', return_value=False):
        _run_home_smoke(driver, lang=lang)


def _with_class(user, cls):
    return [e for e in _all_elements(user) if cls in e.classes]


def _popover(user):
    found = _with_class(user, blau_panel.POPOVER_CLASS)
    assert len(found) <= 1, 'one popover per page'
    return found[0] if found else None


def _marked_panes(user):
    return [e for e in _all_elements(user) if blau_panel.PANE_ATTR in e.props]


def _texts(user):
    return [e.text for e in _all_elements(user) if isinstance(e, (ui.label, ui.link)) and e.text]


def _links(user):
    return {e.props.get('href') for e in _all_elements(user) if isinstance(e, ui.link)}


def _fire(user, element, event, payload):
    """Dispatch ``event`` on ``element`` the way the browser would after the
    script's ``CustomEvent`` (``detail`` is a JSON string)."""
    args = {'detail': json.dumps(payload)} if payload is not None else {}
    # NiceGUI registers `on('blau-lookup')` under the camel-case name Vue
    # listens with ('blauLookup'); the DOM event the script dispatches keeps
    # its kebab-case name.
    names = {event, re.sub(r'-(\w)', lambda m: m.group(1).upper(), event)}
    fired = 0
    with user._client:
        for listener in list(element._event_listeners.values()):
            if listener.element_id == element.id and listener.type in names:
                events.handle_event(listener.handler, events.GenericEventArguments(
                    sender=element, client=user._client, args=args))
                fired += 1
    assert fired == 1, f'{event}: {fired} listeners'


def _enriched(user):
    """Phase B has run: the version chooser is up. `update_content()` rebuilds
    the whole content container then, the popover with it, so an event fired
    at the popover of the first render reaches an element the page has
    already deleted (which the handler ignores, by design)."""
    return any(isinstance(e, ui.button) and e.props.get('data-testid') == 'version-chooser' for e in _all_elements(user))


async def _open(user):
    await user.open(f'/browse?sys_id={SID}')
    await _wait_until(lambda: _enriched(user))
    assert _enriched(user), 'the browse page did not finish its enrichment'


def _switch(user):
    found = _with_class(user, blau_panel.SWITCH_CLASS)
    assert len(found) <= 1, 'one switch per page'
    return found[0] if found else None


def _visible_texts(user):
    """Label and link texts of elements that are shown (themselves and every ancestor)."""
    def shown(element):
        while element is not None:
            if not element.visible:
                return False
            element = element.parent_slot.parent if element.parent_slot else None
        return True
    return [e.text for e in _all_elements(user)
            if isinstance(e, (ui.label, ui.link)) and e.text and shown(e)]


def _hint_shown(user):
    return any(e.visible for e in _with_class(user, blau_panel.HINT_CLASS))


def _switch_label(user):
    """The switch's name: its aria-label, the letters alone on screen (2026-12-22)."""
    assert not _with_class(user, 'blau-switch-label'), 'no label beside the letters'
    return _switch(user).props.get('aria-label')


def _has_letters(switch):
    """The switch carries the letters עع, drawn (no icon, no font)."""
    return [e.content for e in switch.descendants()
            if isinstance(e, ui.html) and blau_panel.GLYPH_CLASS in e.classes] == [blau_panel.GLYPH_SVG]


def _opener_shown(user):
    return any(e.visible for e in _with_class(user, blau_panel.OPEN_CLASS))


async def _turn_on(user):
    switch = _switch(user)
    _click(user, switch)
    await _wait_until(lambda: _marked_panes(user))
    assert _marked_panes(user), 'the switch did not mark the pane'



def _switch_tip(user) -> list[str]:
    """The switch's tooltip, line by line: what pressing it does, then the M key."""
    [tip] = [e for e in _all_elements(user) if isinstance(e, ui.tooltip) and blau_panel.TIP_CLASS in e.classes]
    return [e.text for e in tip.descendants() if isinstance(e, ui.label)]


def test_the_switch_is_off_by_default_and_turns_the_lookup_on_and_off():
    async def driver(user):
        await _open(user)
        switch = _switch(user)
        assert switch is not None and not switch.props.get('icon') and _has_letters(switch)
        assert 'color' not in switch.props, "Quasar's !important text-primary would beat the state colours"
        assert switch.props.get('aria-pressed') == 'false' and 'active' not in switch.classes
        assert 'new' not in switch.classes, 'never highlighted as new: the promotion has ended'
        assert _switch_label(user) == 'Judeo-Arabic dictionaries'
        assert switch.props.get('aria-label') == 'Judeo-Arabic dictionaries', 'named on a phone too'
        assert not _marked_panes(user), 'off by default: a click on a word looks nothing up'
        assert not _hint_shown(user) and not _opener_shown(user)
        assert _popover(user)._style.get('display') == 'none'

        await _turn_on(user)
        assert len(_marked_panes(user)) == 1
        assert switch.props.get('aria-pressed') == 'true' and 'active' in switch.classes
        assert _switch_label(user) == 'Judeo-Arabic dictionaries'
        assert switch.props.get('aria-label') == 'Judeo-Arabic dictionaries'
        assert _hint_shown(user) and _opener_shown(user)
        assert 'Click a word to look it up in the dictionaries' in _visible_texts(user)
        tips = _switch_tip(user)
        assert tips == ['Turn off the dictionaries', blau_panel.KEY_HINT], tips

        # Off again, with the panel up: the pane is unmarked and the panel hides.
        popover = _popover(user)
        _fire(user, popover, blau_panel.LOOKUP_EVENT, {'word': 'כתאב'})
        await _wait_until(lambda: popover._style.get('display') == 'flex')
        _click(user, switch)
        await _wait_until(lambda: not _marked_panes(user))
        assert not _marked_panes(user) and popover._style.get('display') == 'none'
        assert not _hint_shown(user) and switch.props.get('aria-pressed') == 'false'
        assert _switch_tip(user) == ['Turn on the dictionaries (Judeo-Arabic)', blau_panel.KEY_HINT]

    _run(driver, _dictionary(), lang='en')


def test_the_hint_and_type_a_word_sit_in_a_row_under_the_text_s_head():
    """2026-12-22: the switch is its letters alone in the head; while the lookup is on, what a click
    does and "type a word" are a small row under the head's line, above the text."""
    async def driver(user):
        await _open(user)
        [row] = _with_class(user, blau_panel.HINT_ROW_CLASS)
        [head] = _with_class(user, 'browse-text-head')
        siblings = head.parent_slot.children
        assert siblings.index(row) == siblings.index(head) + 1, 'right under the head'
        [hint] = _with_class(user, blau_panel.HINT_CLASS)
        [opener] = _with_class(user, blau_panel.OPEN_CLASS)
        assert hint.parent_slot.parent is row and opener.parent_slot.parent is row
        assert _switch(user) not in row.descendants(), 'the switch stays in the head'
        assert not row.visible, 'off: no row'
        await _turn_on(user)
        assert row.visible and hint.visible and opener.visible

    _run(driver, _dictionary(), lang='en')


def test_the_reader_s_choice_holds_on_the_next_page():
    async def driver(user):
        await _open(user)
        await _turn_on(user)
        await _open(user)
        assert len(_marked_panes(user)) == 1 and _hint_shown(user)
        assert _switch(user).props.get('aria-pressed') == 'true'

    _run(driver, _dictionary(), lang='en')


def test_the_switch_reads_its_plain_label_in_hebrew_from_the_first_visit():
    """The "New!" promotion has ended (2026-12-22): from the first visit the switch's label is
    "מילונים לערבית־יהודית" (with the maqaf), on every page, turned on, off or never."""
    async def driver(user):
        await _open(user)
        assert 'new' not in _switch(user).classes
        assert _switch_label(user) == 'מילונים לערבית־יהודית'
        await _open(user)
        assert 'new' not in _switch(user).classes
        await _turn_on(user)
        assert _switch_label(user) == 'מילונים לערבית־יהודית'
        assert _switch(user).props.get('aria-label') == 'מילונים לערבית־יהודית'
        _click(user, _switch(user))
        await _wait_until(lambda: not _marked_panes(user))
        await _open(user)
        assert 'new' not in _switch(user).classes and not _marked_panes(user)
        assert _switch_label(user) == 'מילונים לערבית־יהודית'

    _run(driver, _dictionary(), lang='he')


def test_the_switch_the_lookups_and_the_tabs_are_counted_without_the_word():
    """PostHog: is the switch found, and used? The switch says whether it was turned on;
    a lookup says how it was asked and which dictionary had something; a tab says which the reader
    chose. The word itself is never sent."""
    dictionary, lane = _dictionary(), _lane()

    def sent(captured, name):
        return [c.args[1] for c in captured.call_args_list if c.args and c.args[0] == name]

    with patch.object(browse, 'posthog_capture') as captured:
        async def driver(user):
            await _open(user)
            await _turn_on(user)
            assert sent(captured, blau_panel.POSTHOG_SWITCH) == [{'on': True}]
            await _look_up(user, 'דלך', lane, 1)
            await _wait_until(lambda: sent(captured, blau_panel.POSTHOG_LOOKUP))
            assert sent(captured, blau_panel.POSTHOG_LOOKUP) == [{'how': 'word', 'blau': True, 'lane': True}]
            _choose(user, 'lane')
            await _wait_until(lambda: sent(captured, blau_panel.POSTHOG_TAB))
            assert sent(captured, blau_panel.POSTHOG_TAB) == [{'tab': 'lane'}]
            _click(user, _switch(user))
            await _wait_until(lambda: len(sent(captured, blau_panel.POSTHOG_SWITCH)) == 2)
            assert sent(captured, blau_panel.POSTHOG_SWITCH)[1] == {'on': False}
            assert all('דלך' not in json.dumps(c.args, ensure_ascii=False) for c in captured.call_args_list)
            assert all(c.kwargs.get('client') is not None for c in captured.call_args_list), \
                "through the page's client: a lookup answers from a background task"

        _run(driver, dictionary, lane=lane)


def test_a_lookup_draws_the_cards_and_the_credit_line_and_the_close_hides_them():
    dictionary = _dictionary()

    async def driver(user):
        await _open(user)
        popover = _popover(user)
        assert popover is not None and popover._style.get('display') == 'none'
        assert popover.props.get('role') == 'dialog'
        await _turn_on(user)
        assert len(_marked_panes(user)) == 1
        assert 'Click a word to look it up in the dictionaries' in _visible_texts(user)
        assert not _with_class(user, blau_panel.CARD_CLASS)

        _fire(user, popover, blau_panel.LOOKUP_EVENT, {'word': 'כתאב'})
        await _wait_until(lambda: popover._style.get('display') == 'flex')
        assert popover._style.get('display') == 'flex', popover._style
        dictionary.lookup.assert_called_once_with('כתאב')

        texts = _texts(user)
        assert len(_with_class(user, blau_panel.CARD_CLASS)) == 1
        assert "Blau's dictionary" in texts and _shown_word(user) == ['כתאב']
        assert 'כתב' in texts and 'كتب' in texts and 'p. 587' in texts
        senses = _with_class(user, blau_panel.SENSE_CLASS)
        assert len(senses) == 2 and [('matched' in s.classes) for s in senses] == [False, True]
        assert "'letter'" in texts and "'מכתב, איגרת'" in texts and 'classical' in texts
        assert 'אלכתאב' in texts and 'I' in texts and "'document, deed'" in texts
        assert '+3 more senses on the site' in texts
        assert 'Also in the examples under' in texts and 'וג̇ה' in texts and '+2' in texts
        assert {ENTRY_URL, EXAMPLE_URL, SITE_URL} <= _links(user)
        assert CREDIT_HE in texts and CREDIT_EN in texts
        assert blau_panel.DISCLAIMER in texts, 'the disclaimer is on every panel'
        site_links = [e for e in _all_elements(user) if isinstance(e, ui.link) and e.props.get('href') == SITE_URL]
        credit_links = [e for e in site_links if blau_panel.SOURCE_CLASS not in e.classes]
        assert sorted(e.text for e in credit_links) == sorted([CREDIT_HE, CREDIT_EN])
        sources = [e.text for e in site_links if blau_panel.SOURCE_CLASS in e.classes]
        assert sources == [blau_panel.SOURCES[blau_panel.BLAU_TAB][1]], 'the tab opens on author and title'
        midrash = [e for e in _all_elements(user) if isinstance(e, ui.link) and e.props.get('href') == blau_panel.ABOUT_URL]
        assert [e.text for e in midrash] == [blau_panel.MIDRASH_CREDIT], 'the digital edition is credited, linked'
        [close] = [e for e in _all_elements(user) if isinstance(e, ui.button) and blau_panel.CLOSE_CLASS in e.classes]
        assert close.props.get('aria-label') == 'Close'

        _fire(user, popover, blau_panel.CLOSE_EVENT, {})
        await _wait_until(lambda: popover._style.get('display') == 'none')
        assert popover._style.get('display') == 'none'
        # The cards stay drawn under the hidden popover; the next lookup replaces them.
        _fire(user, popover, blau_panel.LOOKUP_EVENT, {'word': 'אלכתאב'})
        await _wait_until(lambda: dictionary.lookup.call_count == 2 and popover._style.get('display') == 'flex')
        assert len(_with_class(user, blau_panel.CARD_CLASS)) == 1

    _run(driver, dictionary, lang='en')


def test_the_hebrew_ui_shows_the_site_s_line_only_and_its_own_words():
    async def driver(user):
        await _open(user)
        await _turn_on(user)
        popover = _popover(user)
        _fire(user, popover, blau_panel.LOOKUP_EVENT, {'word': 'כתאב'})
        await _wait_until(lambda: popover._style.get('display') == 'flex')
        texts = _texts(user)
        assert CREDIT_HE in texts and CREDIT_EN not in texts
        assert any(t.startswith('מילון בלאו מתעד') for t in texts), 'the disclaimer in Hebrew'
        # The credit's own Hebrew, whatever its wording (it named the project team from #121 on).
        assert TRANSLATIONS[blau_panel.MIDRASH_CREDIT] in texts, 'MiDRASH, in Hebrew'
        assert blau_panel.MIDRASH_CREDIT not in texts, 'MiDRASH, not in English'
        assert 'מילון בלאו' in texts and 'עמ׳ 587' in texts and 'קלאסי' in texts
        assert 'לחיצה על מילה מחפשת אותה במילונים' in _visible_texts(user)
        assert _switch_tip(user) == ['כיבוי המילונים', 'לחצו על D או M (או מ) ואז על מילה (או לחצו עליה כש-Alt לחוץ), או בחרו מילים ולחצו על D או M']
        # The Hebrew gloss comes first in a sense, the English after it.
        glosses = [e for e in _all_elements(user) if isinstance(e, ui.label) and 'gloss' in e.classes]
        assert [('he' in g.classes) for g in glosses[:2]] == [True, False]

    _run(driver, _dictionary(), lang='he')


def test_an_empty_answer_says_what_was_looked_for():
    result = empty_lookup('וזזז', 'וזזז', ('וזזז', 'זזז'))

    async def driver(user):
        await _open(user)
        popover = _popover(user)
        _fire(user, popover, blau_panel.LOOKUP_EVENT, {'word': 'וזזז'})
        await _wait_until(lambda: popover._style.get('display') == 'flex')
        texts = _texts(user)
        assert _with_class(user, blau_panel.EMPTY_CLASS) and not _with_class(user, blau_panel.CARD_CLASS)
        # Step B of the dictionary lookup plan: what was checked, and the root.
        assert blau_panel.NOTHING in texts and blau_panel.DISCLAIMER in texts
        assert 'Nothing in the dictionary for this word.' not in texts, 'the old empty-answer line, which no tab says any more'
        assert 'Looked for' in texts and 'וזזז' in texts and 'זזז' in texts
        assert CREDIT_HE in texts and blau_panel.MIDRASH_CREDIT in texts
        assert SITE_URL in _links(user), 'an empty answer still links the credited site'

    _run(driver, _dictionary(result=result), lang='en')


def test_a_result_without_a_credit_line_is_not_shown():
    async def driver(user):
        await _open(user)
        popover = _popover(user)
        _fire(user, popover, blau_panel.LOOKUP_EVENT, {'word': 'כתאב'})
        await _wait_until(lambda: dictionary.lookup.called)
        await _wait_until(lambda: False, timeout=0.5)  # give a wrong render its chance
        assert popover._style.get('display') == 'none'
        assert not _with_class(user, blau_panel.CARD_CLASS) and not _with_class(user, blau_panel.CREDIT_CLASS)

    dictionary = _dictionary(credit_he='')
    _run(driver, dictionary, lang='en')


def _slow_dictionary(slow_word, seconds=0.6):
    """A dictionary whose lookup of ``slow_word`` takes ``seconds`` (in the
    worker thread, as the real one would on a slow disk)."""
    dictionary = _dictionary()

    def lookup(word):
        if word == slow_word:
            time.sleep(seconds)
        return _lookup(word)

    dictionary.lookup.side_effect = lookup
    return dictionary


def _shown_word(user):
    """The word the panel shows: the value of the box at its top."""
    return [e.value for e in _all_elements(user) if isinstance(e, ui.input) and blau_panel.INPUT_CLASS in e.classes]


def test_the_type_a_word_button_opens_an_empty_box_and_the_box_looks_up_what_is_typed():
    dictionary = _dictionary()

    async def driver(user):
        await _open(user)
        await _turn_on(user)
        popover = _popover(user)
        [opener] = _with_class(user, blau_panel.OPEN_CLASS)
        assert not [li for li in opener._event_listeners.values() if li.type == 'click'], \
            'the script handles this click; a server handler would race its close'
        _fire(user, popover, blau_panel.OPEN_EVENT, {})
        await _wait_until(lambda: popover._style.get('display') == 'flex')
        assert _shown_word(user) == [''] and not dictionary.lookup.called
        [box] = [e for e in _all_elements(user) if isinstance(e, ui.input) and blau_panel.INPUT_CLASS in e.classes]
        assert 'autofocus' in box.props
        assert 'Type a Judeo-Arabic word in Hebrew letters, or an Arabic word.' in _texts(user)
        assert blau_panel.DISCLAIMER in _texts(user)
        assert CREDIT_HE in _texts(user)

        box.value = ' أخذ '
        [search] = [e for e in _all_elements(user) if isinstance(e, ui.button) and blau_panel.SEARCH_CLASS in e.classes]
        _click(user, search)
        await _wait_until(lambda: dictionary.lookup.called)
        dictionary.lookup.assert_called_once_with('أخذ')
        await _wait_until(lambda: _with_class(user, blau_panel.CARD_CLASS))
        assert _shown_word(user) == ['أخذ'] and len(_with_class(user, blau_panel.CARD_CLASS)) == 1

        # An empty box asks nothing.
        [box] = [e for e in _all_elements(user) if isinstance(e, ui.input) and blau_panel.INPUT_CLASS in e.classes]
        box.value = '   '
        [search] = [e for e in _all_elements(user) if isinstance(e, ui.button) and blau_panel.SEARCH_CLASS in e.classes]
        _click(user, search)
        await _wait_until(lambda: False, timeout=0.3)
        assert dictionary.lookup.call_count == 1

    _run(driver, dictionary, lang='en')


def test_an_entry_spelled_without_the_word_s_dot_is_marked():
    exact = _lookup('ד\'לך')
    dotted = replace(exact.cards[0], name='ד̇לך ו', matched_key='ד̇לך ו')
    undotted = replace(exact.cards[0], name='דלך', matched_key='דלך', dot_mismatch=True)
    result = replace(exact, cards=(dotted, undotted), examples=(), more_examples=0)

    async def driver(user):
        await _open(user)
        popover = _popover(user)
        _fire(user, popover, blau_panel.LOOKUP_EVENT, {'word': 'ד\'לך'})
        await _wait_until(lambda: popover._style.get('display') == 'flex')
        cards = _with_class(user, blau_panel.CARD_CLASS)
        flags = [e for e in _all_elements(user) if isinstance(e, ui.label) and 'dot-mismatch' in e.classes]
        assert len(cards) == 2 and [f.text for f in flags] == ['spelled without the dot']
        assert cards[1].id in {a.id for a in flags[0].ancestors()}, 'the flag sits on the undotted entry'

    _run(driver, _dictionary(result=result), lang='en')


@pytest.mark.parametrize('lang', ['en', 'he'])
def test_blau_s_tab_shows_the_entries_of_the_roots_lane_gives_after_its_own(lang):
    """Blau has no list of inflected forms; the page hands Blau the roots Friedman
    and Lane give for the word (Lane's first root here, ذا, in Hebrew letters as Blau spells a root),
    and Blau's tab shows those entries after its own. No line names the dictionary that gave the root
    (redundant)."""
    dictionary, lane = _dictionary(), _lane()
    asked = []

    def borrow(result, borrowed):
        asked.append(borrowed)
        card = replace(result.cards[0], root_id='blau-e-000300', name='ד̇א', arabic='ذا', sub_entry='', candidate='ד̇א',
                       matched_key='ד̇א', borrowed=tuple((b.source, b.evidence) for b in borrowed))
        return replace(result, cards=result.cards + (card,))
    dictionary.borrow.side_effect = borrow

    def sent(captured):
        return [c.args[1] for c in captured.call_args_list if c.args and c.args[0] == blau_panel.POSTHOG_LOOKUP]

    with patch.object(browse, 'posthog_capture') as captured:
        async def driver(user):
            await _open(user)
            await _turn_on(user)
            _fire(user, _popover(user), blau_panel.LOOKUP_EVENT, {'word': 'כתאב'})
            await _wait_until(lambda: len(_with_class(user, blau_panel.CARD_CLASS)) == 2)
            assert asked == [(BorrowedRoot('ד̇א', BORROW_LANE, 'ذا', ('script_reading', 'root')),)]
            cards = _with_class(user, blau_panel.CARD_CLASS)
            texts = [e.text for e in cards[1].descendants() if isinstance(e, ui.label)]
            assert any('ד̇א' in t for t in texts), "the borrowed card is shown"
            assert not any(t in texts for t in ("Root from Lane's Lexicon", 'השורש לפי הלקסיקון של ליין')), \
                "no line names the dictionary that gave the root"
            assert not [e for e in cards[1].descendants() if 'via' in e.classes], "no via line on the card at all"
            await _wait_until(lambda: sent(captured))
            assert sent(captured)[-1] == {'how': 'word', 'blau': True, 'lane': True, 'borrowed': 1}

        _run(driver, dictionary, lang=lang, lane=lane)


@pytest.mark.parametrize('lang, label', [('en', 'found by its verb form'), ('he', 'נמצא לפי צורת הפועל')])
def test_a_card_found_by_verb_form_says_so_with_the_form_the_root_and_the_stem(lang, label):
    """PR 3: a card the word's verb form reached (BlauCard.verb_form)
    comes with a line naming the way and the evidence, the form, the root and the stem; the word's
    own card has none. PostHog counts such cards, never the word."""
    own = _lookup('אסתדלו')
    verb = replace(own.cards[0], root_id='blau-e-000400', name='דלל', arabic='دلل', candidate='אסתדלו',
                   matched_key='', matched_kind='verb_form', sub_entry='', root_label='דלל', stems=(1, 10),
                   verb_form='אסתדלו (דלל X)', kind='A')
    result = replace(own, cards=own.cards + (verb,))

    def sent(captured):
        return [c.args[1] for c in captured.call_args_list if c.args and c.args[0] == blau_panel.POSTHOG_LOOKUP]

    with patch.object(browse, 'posthog_capture') as captured:
        async def driver(user):
            await _open(user)
            await _turn_on(user)
            _fire(user, _popover(user), blau_panel.LOOKUP_EVENT, {'word': 'אסתדלו'})
            await _wait_until(lambda: len(_with_class(user, blau_panel.CARD_CLASS)) == 2)
            cards = _with_class(user, blau_panel.CARD_CLASS)
            [line] = _with_class(user, blau_panel.VERB_FORM_CLASS)
            assert cards[1].id in {a.id for a in line.ancestors()}, 'the line sits on the card found by verb form'
            assert [e.text for e in line.descendants() if isinstance(e, ui.label)] == [label, 'אסתדלו (דלל X)']
            await _wait_until(lambda: sent(captured))
            assert sent(captured)[-1] == {'how': 'word', 'blau': True, 'lane': None, 'verb_forms': 1}

        _run(driver, _dictionary(result=result), lang=lang)


def test_a_slow_earlier_lookup_does_not_overwrite_the_newer_word():
    # The reader clicks a second word while the first lookup runs.
    dictionary = _slow_dictionary('slow')

    async def driver(user):
        await _open(user)
        popover = _popover(user)
        _fire(user, popover, blau_panel.LOOKUP_EVENT, {'word': 'slow'})
        _fire(user, popover, blau_panel.LOOKUP_EVENT, {'word': 'כתאב'})
        await _wait_until(lambda: popover._style.get('display') == 'flex')
        assert _shown_word(user) == ['כתאב']
        await _wait_until(lambda: False, timeout=1.0)  # the slow lookup finishes meanwhile
        assert dictionary.lookup.call_count == 2
        assert _shown_word(user) == ['כתאב'], 'the stale lookup redrew the panel'
        assert len(_with_class(user, blau_panel.CARD_CLASS)) == 1

    _run(driver, dictionary, lang='en')


def test_a_close_during_a_lookup_keeps_the_panel_closed():
    dictionary = _slow_dictionary('slow')

    async def driver(user):
        await _open(user)
        popover = _popover(user)
        _fire(user, popover, blau_panel.LOOKUP_EVENT, {'word': 'slow'})
        _fire(user, popover, blau_panel.CLOSE_EVENT, {})
        await _wait_until(lambda: dictionary.lookup.called)
        await _wait_until(lambda: False, timeout=1.0)
        assert popover._style.get('display') == 'none', 'the stale lookup reopened the panel'
        assert not _with_class(user, blau_panel.CARD_CLASS)

    _run(driver, dictionary, lang='en')


def test_a_payload_without_a_word_asks_the_dictionary_nothing():
    dictionary = _dictionary()

    async def driver(user):
        await _open(user)
        popover = _popover(user)
        for payload in ({'word': 7}, {'word': '   '}, {}, None):
            _fire(user, popover, blau_panel.LOOKUP_EVENT, payload)
        await _wait_until(lambda: False, timeout=0.5)
        assert not dictionary.lookup.called
        assert popover._style.get('display') == 'none'

    _run(driver, dictionary, lang='en')


def test_an_unavailable_dictionary_leaves_the_page_as_it_was():
    dictionary = _dictionary(available=False)

    async def driver(user):
        await _open(user)
        assert _popover(user) is None and _switch(user) is None
        assert not _with_class(user, blau_panel.OPEN_CLASS)
        assert not _marked_panes(user)
        assert 'Click a word to look it up in the dictionaries' not in _texts(user)
        assert not _with_class(user, blau_panel.PANEL_CLASS)
        assert not dictionary.lookup.called

    _run(driver, dictionary, lang='en')


def _lane_sections(user):
    return _with_class(user, lane_panel.SECTION_CLASS)


def _tab_row(user):
    found = _with_class(user, blau_panel.TABS_CLASS)
    assert len(found) <= 1, 'one tab row per panel'
    return found[0] if found else None


def _tabs(user):
    """(name, label, has an answer) of each tab, in order."""
    return [(e.props.get('name'), e.props.get('label'), 'found' in e.classes)
            for e in _with_class(user, blau_panel.TAB_CLASS)]


def _tab_of(element):
    """The name of the tab panel ``element`` is drawn in (None outside the tabs)."""
    return next((a.props.get('name') for a in element.ancestors() if isinstance(a, ui.tab_panel)), None)


def _head_title(user):
    return [e.text for e in _all_elements(user)
            if isinstance(e, ui.label) and 'title' in e.classes and 'panel-head' in e.parent_slot.parent.classes]


def _choose(user, name):
    """The reader clicks a tab: Quasar sets the tab row's value."""
    with user._client:
        _tab_row(user).set_value(name)


async def _look_up(user, word, lane, calls):
    _fire(user, _popover(user), blau_panel.LOOKUP_EVENT, {'word': word})
    await _wait_until(lambda: lane.lookup.call_count == calls and _shown_word(user) == [word] and _tab_row(user))
    assert _shown_word(user) == [word]


def test_lane_has_its_own_tab_beside_blau_s_with_the_perseus_line():
    """Lane in a tab, not under Blau's cards. Lane's tab holds the readings as
    chips (the commonest first, marked), the root card with Lane's entries, the matched one marked, each
    linked to its entry on the source site, the rest counted and linked, and the Perseus line verbatim;
    Blau's tab holds Blau's cards and credit. Both have an answer: the panel opens on Blau's."""
    dictionary, lane = _dictionary(), _lane()

    async def driver(user):
        await _open(user)
        await _turn_on(user)
        popover = _popover(user)
        _fire(user, popover, blau_panel.LOOKUP_EVENT, {'word': 'דלך'})
        await _wait_until(lambda: _lane_sections(user))
        lane.lookup.assert_called_once_with('דלך')
        dictionary.lookup.assert_called_once_with('דלך')
        assert _head_title(user) == ['Dictionaries'], 'the head names no one dictionary'
        assert _tabs(user) == [('blau', 'Blau', True), ('lane', 'Lane', True)]
        assert _tab_row(user).value == 'blau'
        [card] = _with_class(user, blau_panel.CARD_CLASS)
        [section] = _lane_sections(user)
        assert _tab_of(card) == 'blau' and _tab_of(section) == 'lane'
        [blau_credit] = _with_class(user, blau_panel.CREDIT_CLASS)
        [lane_credit] = _with_class(user, lane_panel.CREDIT_CLASS)
        assert _tab_of(blau_credit) == 'blau' and _tab_of(lane_credit) == 'lane', 'each credit in its own tab'
        texts = _texts(user)
        assert lane_panel.READINGS_LABEL in texts
        assert lane_panel.TITLE not in texts, 'under tabs the source line names Lane, not a second title'
        assert {_tab_of(e): e.text for e in _with_class(user, blau_panel.SOURCE_CLASS)} == {
            'blau': blau_panel.SOURCES[blau_panel.BLAU_TAB][1], 'lane': blau_panel.SOURCES[blau_panel.LANE_TAB][1]}
        chips = [e for e in _all_elements(user) if isinstance(e, ui.button) and lane_panel.CHIP_CLASS in e.classes]
        assert [c.text for c in chips] == ['ذلك', 'دلك']
        assert ['active' in c.classes for c in chips] == [True, False]
        assert 'ذا' in texts and 'ذَا' in texts and 'p. 948' in texts and 'p. 984' in texts
        entries = _with_class(user, lane_panel.ENTRY_CLASS)
        assert [('matched' in e.classes) for e in entries] == [True, False]
        assert '+15 more entries under this root' in texts
        links = _links(user)
        assert {LANE_ENTRY_URL, LANE_ROOT_URL, lane_panel.PERSEUS_URL, arabic_service.SITE_URL,
                lane_panel.OPENITI_URL} <= links
        full = [e for e in _all_elements(user) if isinstance(e, ui.link) and e.text == 'full entry']
        assert [e.props.get('href') for e in full] == [LANE_ENTRY_URL], 'only the cut entry links to its full text'
        perseus = [e for e in _all_elements(user) if isinstance(e, ui.link)
                   and e.props.get('href') == lane_panel.PERSEUS_URL]
        assert [e.text for e in perseus] == [PERSEUS], 'the Perseus line, verbatim'

    _run(driver, dictionary, lane=lane)


def test_a_browser_translating_the_page_leaves_the_forms_the_text_and_the_shelfmark_alone():
    """A browser translating the page (Chrome's Google Translate and the like) skips what is marked
    translate="no" (web/verbatim.py). Marked: Blau's headword and its Arabic, a sense's
    Judeo-Arabic form, Lane's readings and headwords, the page's transcription and its shelfmark.
    Not marked: the glosses, which a reader may want in their own language."""
    dictionary, lane = _dictionary(), _lane()

    async def driver(user):
        await _open(user)
        await _turn_on(user)
        popover = _popover(user)
        _fire(user, popover, blau_panel.LOOKUP_EVENT, {'word': 'כתאב'})
        await _wait_until(lambda: _lane_sections(user) and _with_class(user, blau_panel.CARD_CLASS))
        shown: dict = {}
        for e in _all_elements(user):
            if isinstance(e, (ui.label, ui.button)) and e.text:
                shown.setdefault(e.text, set()).add(e.props.get('translate'))
        for form in ('כתב', 'كتب', 'אלכתאב', 'ذلك', 'دلك', 'ذَا', 'ذُو'):
            assert shown.get(form) == {'no'}, (form, shown.get(form))
        for gloss in ("'letter'", "'מכתב, איגרת'", "'document, deed'"):
            assert shown.get(gloss) == {None}, (gloss, shown.get(gloss))
        html = [e.content for e in _all_elements(user) if isinstance(e, ui.html)]
        texts = [c for c in html if 'line-numbered-text' in c or 'transcription-text' in c]
        assert texts and all('translate="no"' in c for c in texts), texts
        headings = [c for c in html if 'browse-h2-sm' in c]
        assert headings and all('class="browse-h2-sm" translate="no"' in c for c in headings), headings

    _run(driver, dictionary, lane=lane)


def test_a_word_blau_lacks_opens_on_lane_s_tab_and_greys_blau_s():
    dictionary = _dictionary(result=empty_lookup('דלך', 'דלך', ('דלך',)))
    lane = _lane()

    async def driver(user):
        await _open(user)
        await _turn_on(user)
        _fire(user, _popover(user), blau_panel.LOOKUP_EVENT, {'word': 'דלך'})
        await _wait_until(lambda: _lane_sections(user))
        assert _tabs(user) == [('blau', 'Blau', False), ('lane', 'Lane', True)]
        assert _tab_row(user).value == 'lane'
        [blau_tab] = [e for e in _with_class(user, blau_panel.TAB_CLASS) if e.props.get('name') == 'blau']
        assert 'not-found' in blau_tab.classes, 'greyed, not hidden'
        [empty] = _with_class(user, blau_panel.EMPTY_CLASS)
        assert _tab_of(empty) == 'blau', "Blau's tab says it has nothing, when opened"

    _run(driver, dictionary, lane=lane)


def test_a_new_word_opens_on_the_first_tab_with_an_answer_and_a_tab_chosen_opens_at_its_top():
    """No tab is remembered from an earlier word (a new word opens on the first
    dictionary that has something for it), and a tab chosen opens at its top: the body that scrolls is
    one for all the tabs, and choosing a tab puts it back to the top in the browser."""
    dictionary, lane = _dictionary(), _lane()

    async def driver(user):
        await _open(user)
        await _turn_on(user)
        await _look_up(user, 'דלך', lane, 1)
        assert _tab_row(user).value == 'blau'
        _choose(user, 'lane')
        await _look_up(user, 'הדא', lane, 2)
        assert _tab_row(user).value == 'blau', 'a new word: the first tab with an answer, not the one last chosen'
        [body] = _with_class(user, blau_panel.BODY_CLASS)
        # NiceGUI stores a kebab-case event name camel-cased (update:modelValue).
        handlers = [li.js_handler for li in _tab_row(user)._event_listeners.values()
                    if li.type.lower().replace('-', '') == 'update:modelvalue']
        assert blau_panel.scroll_to_top_js(body.id) in handlers, 'a tab chosen puts the body back to its top'
        assert f'getHtmlElement({body.id})' in blau_panel.scroll_to_top_js(body.id)
        assert 'scrollTop = 0' in blau_panel.scroll_to_top_js(body.id)

    _run(driver, dictionary, lane=lane)


def test_one_dictionary_has_no_tab_row_and_no_scroll_handler():
    dictionary = _dictionary()

    async def driver(user):
        await _open(user)
        await _turn_on(user)
        _fire(user, _popover(user), blau_panel.LOOKUP_EVENT, {'word': 'כתאב'})
        await _wait_until(lambda: _with_class(user, blau_panel.CARD_CLASS))
        assert _tab_row(user) is None and len(_with_class(user, blau_panel.BODY_CLASS)) == 1

    _run(driver, dictionary)


def test_one_sense_beyond_the_first_is_shown_without_a_button():
    """A button would hide no more than it takes, and "Show 1 more senses" reads badly."""
    exact = _lookup()
    senses = tuple(_sense(f's{i}', f"'משמעות {i}'", f"'sense {i}'") for i in range(1, blau_panel.SENSES_SHOWN + 2))
    result = replace(exact, cards=(replace(exact.cards[0], senses=senses, more_senses=0),), examples=(),
                     more_examples=0)

    async def driver(user):
        await _open(user)
        await _turn_on(user)
        _fire(user, _popover(user), blau_panel.LOOKUP_EVENT, {'word': 'כתאב'})
        await _wait_until(lambda: _with_class(user, blau_panel.CARD_CLASS))
        assert len(_with_class(user, blau_panel.SENSE_CLASS)) == blau_panel.SENSES_SHOWN + 1
        assert not [e for e in _all_elements(user) if isinstance(e, ui.button) and show_more.BUTTON_CLASS in e.classes]

    _run(driver, _dictionary(result=result), lang='en')


def test_a_card_shows_its_first_senses_and_the_rest_in_place_on_a_click():
    """No sense only behind a link to the site; the first SENSES_SHOWN, then one button
    ("Show N more senses", in Hebrew "הצג N משמעויות נוספות") that draws the rest in its place."""
    exact = _lookup()
    senses = tuple(_sense(f's{i}', f"'משמעות {i}'", f"'sense {i}'") for i in range(1, 7))
    result = replace(exact, cards=(replace(exact.cards[0], senses=senses, more_senses=0),), examples=(),
                     more_examples=0)

    for lang, label in (('en', 'Show 2 more senses'), ('he', 'הצג 2 משמעויות נוספות')):
        async def driver(user, label=label):
            await _open(user)
            await _turn_on(user)
            _fire(user, _popover(user), blau_panel.LOOKUP_EVENT, {'word': 'כתאב'})
            await _wait_until(lambda: _with_class(user, blau_panel.CARD_CLASS))
            assert len(_with_class(user, blau_panel.SENSE_CLASS)) == blau_panel.SENSES_SHOWN == 4
            [button] = [e for e in _all_elements(user) if isinstance(e, ui.button) and show_more.BUTTON_CLASS in e.classes]
            assert button.text == label
            assert not [t for t in _texts(user) if 'on the site' in t or 'באתר' in t and 'משמעויות' in t]
            _click(user, button)
            await _wait_until(lambda: len(_with_class(user, blau_panel.SENSE_CLASS)) == 6)
            assert "'sense 6'" in _texts(user) or "'משמעות 6'" in _texts(user)
            assert not [e for e in _all_elements(user) if isinstance(e, ui.button) and show_more.BUTTON_CLASS in e.classes]
            [card] = _with_class(user, blau_panel.CARD_CLASS)
            assert all(card.id in {a.id for a in s.ancestors()} for s in _with_class(user, blau_panel.SENSE_CLASS))

        _run(driver, _dictionary(result=result), lang=lang)


def test_a_reading_chip_looks_that_reading_up_in_the_box():
    dictionary, lane = _dictionary(), _lane()

    async def driver(user):
        await _open(user)
        await _turn_on(user)
        _fire(user, _popover(user), blau_panel.LOOKUP_EVENT, {'word': 'דלך'})
        await _wait_until(lambda: _lane_sections(user))
        [first, second] = [e for e in _all_elements(user)
                           if isinstance(e, ui.button) and lane_panel.CHIP_CLASS in e.classes]
        assert not [li for li in first._event_listeners.values() if li.type == 'click'], \
            'the reading shown is not a link to itself'
        _choose(user, 'lane')
        _click(user, second)
        await _wait_until(lambda: lane.lookup.call_count == 2)
        assert [c.args[0] for c in lane.lookup.call_args_list] == ['דלך', 'دلك']
        assert dictionary.lookup.call_args_list[-1].args[0] == 'دلك'
        await _wait_until(lambda: _shown_word(user) == ['دلك'])
        assert _shown_word(user) == ['دلك'], 'the box holds the reading looked up'
        assert _tab_row(user).value == 'lane', "a reading chosen in Lane's tab stays on it, though Blau has an answer"

    _run(driver, dictionary, lane=lane)


@pytest.mark.parametrize('lang, more, full', [('en', 'Show 2 more entries', 'Show the full entry'),
                                              ('he', 'הצג 2 ערכים נוספים', 'הצג את הערך המלא')])
def test_lane_s_other_entries_and_a_cut_entry_s_whole_text_open_in_place(lang, more, full):
    """"+N more entries under this root" and "full entry" went to the site. The root
    card shows its first ENTRIES_SHOWN entries, "Show N more entries" draws the rest in place, and a cut
    entry's "Show the full entry" puts its whole text in place; nothing points away."""
    def entry(n, cut=False):
        return LaneEntry(entry_id=f'lane:t:{n}', headword=f'ذَا{n}', page=948, text=f'text {n} …' if cut else f'text {n}',
                         cut=cut, url=arabic_service.entry_url(f'lane:t:{n}'), matched=n == 1,
                         full=f'text {n} and the rest of it' if cut else '')

    def result(word):
        root = LaneRoot(root_key='ذWW', name='ذا', page=948, url=LANE_ROOT_URL,
                        entries=(entry(1, cut=True), *(entry(n) for n in range(2, 6))), more_entries=0)
        return LaneLookup(word=word, script='ja', readings=(LaneReading('ذلك', 'ذلك', 1),), roots=(root,))

    dictionary, lane = _dictionary(), _lane(result=result)

    def buttons(user):
        return [e for e in _all_elements(user) if isinstance(e, ui.button) and show_more.BUTTON_CLASS in e.classes]

    async def driver(user):
        await _open(user)
        await _turn_on(user)
        await _look_up(user, 'דלך', lane, 1)
        assert len(_with_class(user, lane_panel.ENTRY_CLASS)) == lane_panel.ENTRIES_SHOWN == 3
        assert sorted(b.text for b in buttons(user)) == sorted([full, more])
        assert not [e for e in _all_elements(user) if isinstance(e, ui.link)
                    and (e.text == 'full entry' or 'more entries under this root' in e.text)]
        [show_rest] = [b for b in buttons(user) if b.text == more]
        _click(user, show_rest)
        await _wait_until(lambda: len(_with_class(user, lane_panel.ENTRY_CLASS)) == 5)
        [show_full] = [b for b in buttons(user) if b.text == full]
        _click(user, show_full)
        await _wait_until(lambda: 'text 1 and the rest of it' in _texts(user))
        assert 'text 1 …' not in _texts(user) and not buttons(user)

    _run(driver, dictionary, lang=lang, lane=lane)


def test_lane_without_its_credit_line_has_no_tab():
    dictionary, lane = _dictionary(), _lane(credit='')

    async def driver(user):
        await _open(user)
        await _turn_on(user)
        popover = _popover(user)
        _fire(user, popover, blau_panel.LOOKUP_EVENT, {'word': 'כתאב'})
        await _wait_until(lambda: popover._style.get('display') == 'flex' and lane.lookup.called)
        assert len(_with_class(user, blau_panel.CARD_CLASS)) == 1
        assert not _lane_sections(user) and _tab_row(user) is None and not _with_class(user, blau_panel.TAB_CLASS)
        assert _head_title(user) == ["Blau's dictionary"], 'one dictionary: the head names it'

    _run(driver, dictionary, lane=lane)


def test_lane_s_tab_says_when_it_has_no_reading():
    dictionary = _dictionary()
    lane = _lane(result=lambda word: LaneLookup(word=word, script='ja', readings=(), roots=()))

    async def driver(user):
        await _open(user)
        await _turn_on(user)
        popover = _popover(user)
        _fire(user, popover, blau_panel.LOOKUP_EVENT, {'word': 'כתאב'})
        await _wait_until(lambda: popover._style.get('display') == 'flex' and lane.lookup.called)
        assert not _lane_sections(user)
        assert _tabs(user) == [('blau', 'Blau', True), ('lane', 'Lane', False)]
        assert _tab_row(user).value == 'blau'
        [none] = _with_class(user, lane_panel.EMPTY_SECTION_CLASS)
        assert _tab_of(none) == 'lane'
        said = [e.text for e in _all_elements(user) if isinstance(e, ui.label) and none.id in {a.id for a in e.ancestors()}]
        assert said == [blau_panel.NOTHING], 'the tab is named by its source line, not a second title'
        assert [e.text for e in _with_class(user, blau_panel.SOURCE_CLASS) if _tab_of(e) == 'lane'] == [
            blau_panel.SOURCES[blau_panel.LANE_TAB][1]]

    _run(driver, dictionary, lane=lane)


def test_lane_s_tab_shows_a_root_another_dictionary_gave_for_a_word_it_has_no_reading_of():
    """``ArabicService.borrow``: a root alone, no reading. The tab is found, the card says the root is
    another dictionary's, no readings row is drawn, and the Perseus line still stands."""
    dictionary = _dictionary()
    lane = _lane(result=lambda word: LaneLookup(word=word, script='ja', readings=(), roots=()))
    entry = LaneEntry(entry_id='lane:t:ذا', headword='ذَا', page=948, text='ذَا …', cut=False, url=LANE_ENTRY_URL,
                      matched=False)
    lent = LaneRoot(root_key='ذWW', name='ذا', page=948, url=LANE_ROOT_URL, entries=(entry,), more_entries=0,
                    borrowed=(('blau', 'ד̇א'),))
    lane.borrow.side_effect = lambda answer, roots: LaneLookup(word=answer.word, script='ja', readings=(), roots=(lent,))

    async def driver(user):
        await _open(user)
        await _turn_on(user)
        popover = _popover(user)
        _fire(user, popover, blau_panel.LOOKUP_EVENT, {'word': 'כתאב'})
        await _wait_until(lambda: popover._style.get('display') == 'flex' and lane.borrow.called)
        [section] = _lane_sections(user)
        assert _tabs(user) == [('blau', 'Blau', True), ('lane', 'Lane', True)]
        said = [e.text for e in _all_elements(user) if isinstance(e, ui.label) and section.id in {a.id for a in e.ancestors()}]
        assert 'Possible root from another dictionary' in said and 'ذا' in said
        assert lane_panel.READINGS_LABEL not in said and lane_panel.NO_ROOT not in said
        assert not _with_class(user, lane_panel.EMPTY_SECTION_CLASS)
        assert [e.text for e in _with_class(user, lane_panel.CREDIT_CLASS)[0].descendants()
                if isinstance(e, ui.link) and e.props.get('href') == lane_panel.PERSEUS_URL] == [PERSEUS]

    _run(driver, dictionary, lane=lane)


def test_the_type_a_word_panel_has_both_tabs():
    dictionary, lane = _dictionary(), _lane()

    async def driver(user):
        await _open(user)
        await _turn_on(user)
        popover = _popover(user)
        _fire(user, popover, blau_panel.OPEN_EVENT, {})
        await _wait_until(lambda: popover._style.get('display') == 'flex')
        assert _shown_word(user) == [''] and not dictionary.lookup.called and not lane.lookup.called
        assert _tabs(user) == [('blau', 'Blau', False), ('lane', 'Lane', False)]
        texts = _texts(user)
        assert 'Type a Judeo-Arabic word in Hebrew letters, or an Arabic word.' in texts
        assert blau_panel.DISCLAIMER in texts and CREDIT_HE in texts
        assert 'Nothing in the dictionary for this word.' not in texts, 'no word yet: nothing to say was not found'

    _run(driver, dictionary, lane=lane)


def test_an_unavailable_lane_leaves_blau_s_panel_as_it_was():
    dictionary = _dictionary()

    async def driver(user):
        await _open(user)
        await _turn_on(user)
        popover = _popover(user)
        _fire(user, popover, blau_panel.LOOKUP_EVENT, {'word': 'כתאב'})
        await _wait_until(lambda: popover._style.get('display') == 'flex')
        assert len(_with_class(user, blau_panel.CARD_CLASS)) == 1 and not _lane_sections(user)
        assert _tab_row(user) is None and _head_title(user) == ["Blau's dictionary"]

    _run(driver, dictionary)


def test_lane_alone_gives_the_page_the_panel():
    """Blau not served, Lane served: the switch, the hint and the panel are there, with Lane's
    answer, no tab row, and the head titled with Lane's name (not repeated in the section)."""
    dictionary, lane = _dictionary(available=False), _lane()

    async def driver(user):
        await _open(user)
        assert _switch(user) is not None and _popover(user) is not None
        await _turn_on(user)
        assert 'Click a word to look it up in the dictionaries' in _visible_texts(user)
        popover = _popover(user)
        _fire(user, popover, blau_panel.LOOKUP_EVENT, {'word': 'דלך'})
        await _wait_until(lambda: _lane_sections(user))
        assert not dictionary.lookup.called, 'a dictionary not served is not asked'
        assert _tab_row(user) is None and _head_title(user) == [lane_panel.TITLE]
        assert lane_panel.TITLE not in [e.text for e in _all_elements(user)
                                        if isinstance(e, ui.label) and 'lane-title' in e.classes]
        assert not _with_class(user, blau_panel.CARD_CLASS) and not _with_class(user, blau_panel.CREDIT_CLASS)
        assert PERSEUS in _texts(user)

    _run(driver, dictionary, lane=lane)


def test_additional_entries_append_in_pages_without_duplicates():
    first = _lookup()
    cards = tuple(replace(first.cards[0], root_id=f'entry-{i}', name=f'entry {i}') for i in range(23))
    dictionary = _dictionary(result=replace(first, cards=cards[:10], more_cards=13))
    dictionary.lookup.side_effect = lambda word, limit=10: replace(
        first, cards=cards[:limit], more_cards=max(0, len(cards) - limit))
    dictionary.borrow.side_effect = lambda result, borrowed, **kwargs: result

    async def driver(user):
        await _open(user)
        await _turn_on(user)
        _fire(user, _popover(user), blau_panel.LOOKUP_EVENT, {'word': 'כתאב'})
        await _wait_until(lambda: len(_with_class(user, blau_panel.CARD_CLASS)) == 10)
        [button] = _with_class(user, 'dict-more-entries-button')
        assert button.text == '+13 more entries'
        _click(user, button)
        await _wait_until(lambda: len(_with_class(user, blau_panel.CARD_CLASS)) == 20)
        assert button.text == '+3 more entries'
        _click(user, button)
        await _wait_until(lambda: len(_with_class(user, blau_panel.CARD_CLASS)) == 23)
        assert not button.visible
        assert _shown_word(user) == ['כתאב']
        assert all(_texts(user).count(f'entry {i}') == 1 for i in range(23))
        assert [call.kwargs.get('limit') for call in dictionary.lookup.call_args_list] == [None, 20, 30]

    _run(driver, dictionary)
