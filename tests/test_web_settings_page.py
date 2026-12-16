# -*- coding: utf-8 -*-
"""The rebuilt web Settings page (web/pages/settings.py), driven through the real /settings,
/search and /parallels handlers (NiceGUI User simulation, the harness of
tests/test_web_variant_settings_per_visitor.py): its sections, the defaults it keeps and the pages
that open with them, the theme list following the header, and Restore default settings."""
import asyncio

from tests.test_web_variant_settings_per_visitor import (
    WORD, _element, _fire, run, store, stored, wait_for_payloads,
)
import pytest
from tests.test_web_variant_settings_per_visitor import server  # noqa: F401  (the harness's fixture)


@pytest.fixture
def site(server):  # noqa: F811
    """The harness's fake engines and job queue (tests/test_web_variant_settings_per_visitor.py)."""
    return server

SECTIONS = ('settings-display', 'settings-search', 'settings-parallels', 'settings-saved-work')


def _marked(user, marker):
    with user._client:
        return [e for e in user._client.elements.values() if marker in e._markers]


def _inside(element, container):
    slot = element.parent_slot
    while slot is not None:
        if slot.parent is container:
            return True
        slot = slot.parent.parent_slot
    return False


def _open_dialog(user, marker):
    """Click the page's own button, as a reader does: it opens its dialog and changes nothing."""
    from nicegui import ui
    _fire(user, _marked(user, marker)[0], 'click')
    with user._client:
        opened = [e for e in user._client.elements.values() if isinstance(e, ui.dialog) and e.value]
    assert len(opened) == 1, opened
    return opened[0]


def _press(user, dialog, text):
    from nicegui import ui
    _fire(user, _element(user, ui.button, lambda e: e.text == text and _inside(e, dialog)), 'click')


def test_one_page_four_sections_and_no_status_for_a_visitor(site):
    from nicegui import ui

    async def driver(a):
        await a.open('/settings')
        for marker in SECTIONS:
            assert _marked(a, marker), marker
        assert not _marked(a, 'settings-status')        # admins only
        with a._client:
            assert not [e for e in a._client.elements.values() if isinstance(e, ui.tabs)]
        assert _marked(a, 'settings-variants')          # the variant settings, folded

    run(driver, count=1)


def test_the_default_mode_opens_a_new_search_and_new_search_returns_to_it(site):
    from nicegui import ui

    async def driver(a):
        await a.open('/settings')
        mode = _marked(a, 'settings-default-mode')[0]
        _fire(a, mode, 'update:modelValue', 'variants_extended')
        await asyncio.sleep(0.05)
        assert stored(a, 'default_search_mode') == 'variants_extended'
        assert stored(a, 'search_mode') in (None, 'exact')   # the last-used key is not written

        # A fresh /search with nothing to restore.
        await a.open('/search')
        select = _element(a, ui.select, lambda e: 'variants_extended' in e.options and 'Title' in e.options)
        assert select.value == 'variants_extended'

        # The go-to boxes' q= link, without mode=, searches in it.
        await a.open(f'/search?q={WORD}')
        await wait_for_payloads(site.queue, 1)
        assert site.queue.payloads[-1]['settings']['variant_pairs_count'] == 70

        # A link with its own mode keeps it.
        await a.open(f'/search?q={WORD}&mode=Title')
        select = _element(a, ui.select, lambda e: 'variants_extended' in e.options and 'Title' in e.options)
        assert select.value == 'Title'

        # New Search returns to the default.
        reset = _element(a, ui.button, lambda e: e._props.get('icon') == 'restart_alt'
                         and 'New Search' in str(e._props.get('aria-label', '')))
        _fire(a, reset, 'click')
        await asyncio.sleep(0.05)
        assert select.value == 'variants_extended'
        assert stored(a, 'search_mode') == 'variants_extended'

    run(driver, count=1)


def test_without_defaults_the_search_page_opens_as_before(site):
    from nicegui import ui

    async def driver(a):
        await a.open('/settings')
        store(a, search_mode='fuzzy')
        await a.open('/search')
        select = _element(a, ui.select, lambda e: 'Title' in e.options and 'exact' in e.options)
        # Nothing to restore and no default: the stored mode, as before Settings had defaults.
        assert select.value == 'fuzzy'
        await a.open(f'/search?q={WORD}')
        select = _element(a, ui.select, lambda e: 'Title' in e.options and 'exact' in e.options)
        assert select.value == 'exact'

    run(driver, count=1)


def test_parallels_defaults_open_the_page_where_letter_level_is_offered(site, monkeypatch):
    import web.pages.parallels as parallels_page
    import web.passage_assets as passage_assets
    monkeypatch.setattr(passage_assets, 'passage_available', lambda: True)
    monkeypatch.setattr(parallels_page, 'passage_available', lambda: True)

    async def driver(a):
        await a.open('/settings')
        width = _marked(a, 'settings-passage-width')[0]
        assert width.value == 'widest-40'                   # the page's own start
        _fire(a, width, 'update:modelValue', 'wide-40')
        method = _marked(a, 'settings-parallels-method')[0]
        _fire(a, method, 'update:modelValue', 'passage')     # the page's start: sets nothing
        await asyncio.sleep(0.05)
        assert stored(a, 'default_passage_width') == 'wide-40'
        assert stored(a, 'default_parallels_method') is None

        await a.open('/parallels')
        from nicegui import ui
        page_width = _element(a, ui.select, lambda e: 'wide-40' in e.options and 'max-40' in e.options)
        assert page_width.value == 'wide-40'

        # Chunk search as the default.
        await a.open('/settings')
        method = _marked(a, 'settings-parallels-method')[0]
        _fire(a, method, 'update:modelValue', 'chunk')
        await asyncio.sleep(0.05)
        await a.open('/parallels')
        radio = _element(a, ui.radio, lambda e: set(e.options) == {'passage', 'chunk'})
        assert radio.value == 'chunk'

    run(driver, count=1)


def test_the_theme_list_follows_the_header_button(site):
    async def driver(a):
        await a.open('/settings')
        theme = _marked(a, 'settings-theme')[0]
        assert theme.value == 'light'
        from web.header_theme import sync_header_theme_button
        with a._client:
            sync_header_theme_button('dark')
        assert theme.value == 'dark'

    run(driver, count=1)


def test_restore_default_settings_keeps_language_pairs_and_work(site):
    from shared.variants import max_changes_by_preset
    from web.variant_preferences import WEBSITE_DEFAULTS
    pair = {'ש=ס': True}

    async def driver(a):
        await a.open('/settings')
        store(a, theme='dark', show_translations=True, default_search_mode='fuzzy',
              default_passage_depth='deep', variant_pref_variant_aggressive=True,
              variant_pref_comp_min_score=55, variant_pref_custom_variants=pair,
              search_max_changes_by_level={'basic': 3, 'extended': 3, 'maximum': 3},
              session_persistence_enabled=False, search_history_limit=50,
              ui_language='en', search_history=[{'query': 'x'}], midrash_links_hidden=True)
        work = {'search_query': 'שמור', 'search_results': [{'sys_id': '990001'}],
                'search_last_run': {'url_stamp': 'run-kept-1', 'query': 'שמור'},
                'composition_history': [{'text': 'y'}], 'parallels_results': [{'sys_id': '990002'}]}
        store(a, **work)
        await a.open('/settings')
        dialog = _open_dialog(a, 'settings-restore-defaults')
        assert stored(a, 'theme') == 'dark'                  # asked first: nothing changed yet
        _press(a, dialog, 'Cancel')
        await asyncio.sleep(0.05)
        assert not dialog.value and stored(a, 'theme') == 'dark' \
            and stored(a, 'default_search_mode') == 'fuzzy'  # Cancel keeps everything
        dialog = _open_dialog(a, 'settings-restore-defaults')
        _press(a, dialog, 'Restore')
        await asyncio.sleep(0.05)
        assert stored(a, 'theme') == 'light'
        assert stored(a, 'show_translations') is False
        assert stored(a, 'default_search_mode') is None and stored(a, 'default_passage_depth') is None
        assert stored(a, 'variant_pref_variant_aggressive') is False
        assert stored(a, 'variant_pref_comp_min_score') == WEBSITE_DEFAULTS['comp_min_score']
        assert stored(a, 'search_max_changes_by_level') == max_changes_by_preset(None)
        assert stored(a, 'session_persistence_enabled') is True
        assert stored(a, 'search_history_limit') == 20
        assert stored(a, 'midrash_links_hidden') is False   # MiDRASH's notes shown again
        # Kept: the language, the additional pairs, the history, the saved work.
        assert {key: stored(a, key) for key in work} == work
        assert stored(a, 'ui_language') == 'en'
        assert stored(a, 'variant_pref_custom_variants') == pair
        assert stored(a, 'search_history') == [{'query': 'x'}]

    run(driver, count=1)


def test_clear_search_history_clears_both_lists(site):
    async def driver(a):
        await a.open('/settings')
        store(a, search_history=[{'query': 'x'}], composition_history=[{'text': 'y'}])
        dialog = _open_dialog(a, 'settings-clear-history')
        _press(a, dialog, 'Cancel')
        await asyncio.sleep(0.05)
        assert stored(a, 'search_history') == [{'query': 'x'}]
        dialog = _open_dialog(a, 'settings-clear-history')
        _press(a, dialog, 'Clear History')
        await asyncio.sleep(0.05)
        assert stored(a, 'search_history') == [] and stored(a, 'composition_history') == []

    run(driver, count=1)


def test_the_transcriptions_default_where_they_are_served(site, monkeypatch):
    import web.editions_assets as editions_assets
    monkeypatch.setattr(editions_assets, 'served_to', lambda is_editor=False: True)
    monkeypatch.setattr(editions_assets, 'translations_served_to', lambda is_editor=False: False)
    from nicegui import ui

    async def driver(a):
        await a.open('/settings')
        sources = _marked(a, 'settings-default-sources')[0]
        assert sources.value == 'all' and set(sources.options) == {'all', 'editions', 'automatic'}
        _fire(a, sources, 'update:modelValue', 'automatic')
        await asyncio.sleep(0.05)
        assert stored(a, 'default_search_sources') == 'automatic'
        def page_sources():
            return _element(a, ui.select, lambda e: set(e.options) == {'all', 'editions', 'automatic'})

        await a.open('/search')
        assert page_sources().value == 'automatic'
        assert stored(a, 'search_sources') in (None, 'all')   # the remembered choice is not written
        await a.open('/search?q=x')                            # a go-to box: a new search
        assert page_sources().value == 'automatic'
        # A link that names its own settings keeps All: mode=, a domain link, a search from Browse.
        for address in ('/search?q=x&mode=exact', '/search?q=x&domain=Letters',
                        '/search?q=x&from_browse=1'):
            await a.open(address)
            assert page_sources().value == 'all', address

    run(driver, count=1)


def test_back_to_an_empty_search_shows_its_own_transcriptions(site, monkeypatch):
    """A search that found nothing, then a new default: Back to its address shows the texts it
    searched, not the default (a search again would otherwise search other texts)."""
    import web.editions_assets as editions_assets
    monkeypatch.setattr(editions_assets, 'served_to', lambda is_editor=False: True)
    monkeypatch.setattr(editions_assets, 'translations_served_to', lambda is_editor=False: False)
    from nicegui import ui

    def sources(user):
        return _element(user, ui.select, lambda e: set(e.options) == {'all', 'editions', 'automatic'})

    async def driver(a):
        await a.open('/search')
        assert sources(a).value == 'all'
        # The run an earlier visit kept: it searched the scholarly transcriptions and found nothing.
        store(a, search_query=WORD, search_mode='exact', search_results=[], search_last_run={
            'url_stamp': 'run-empty-1', 'query': WORD, 'page_mode': 'exact', 'mode': 'exact',
            'sources': 'editions', 'pre_search_filters': {}})
        store(a, default_search_sources='automatic')
        await a.open(f'/search?q={WORD}&mode=exact&run=run-empty-1')
        assert sources(a).value == 'editions'
        await a.open('/search')                   # the Search link: the last search, restored
        assert sources(a).value == 'editions'
        store(a, search_query='typed, never searched')
        await a.open('/search')                   # not that run's query: the default
        assert sources(a).value == 'automatic'
        await a.open('/search?q=x')               # a new search: the default
        assert sources(a).value == 'automatic'

    run(driver, count=1)


def test_the_slider_switch_rebuilds_the_default_mode_list(site):
    async def driver(a):
        await a.open('/settings')
        store(a, default_search_mode='variants_extended')
        await a.open('/settings')
        mode = _marked(a, 'settings-default-mode')[0]
        assert mode.value == 'variants_extended' and 'variants_maximum' in mode.options
        from nicegui import ui
        slider = _element(a, ui.switch, lambda e: e.text.startswith('A slider'))
        _fire(a, slider, 'update:modelValue', True)
        await asyncio.sleep(0.05)
        # With the slider the three levels are one Variants: the list and the default follow.
        assert 'variants_maximum' not in mode.options and mode.value == 'variants'
        assert stored(a, 'default_search_mode') == 'variants'

    run(driver, count=1)


def test_the_language_list_switches_the_language(site):
    async def driver(a):
        await a.open('/settings')
        from nicegui import ui
        language = _element(a, ui.select, lambda e: set(e.options) == {'he', 'en'})
        _fire(a, language, 'update:modelValue', 'he')
        await asyncio.sleep(0.05)
        assert stored(a, 'ui_language') == 'he'

    run(driver, count=1)


def test_a_restored_parallels_search_keeps_its_own_options(site, monkeypatch):
    """The defaults are for a new Parallels search: a page that shows a search again shows the
    options that search ran with."""
    import web.pages.parallels as parallels_page
    import web.passage_assets as passage_assets
    monkeypatch.setattr(passage_assets, 'passage_available', lambda: True)
    monkeypatch.setattr(parallels_page, 'passage_available', lambda: True)
    from nicegui import ui

    async def driver(a):
        await a.open('/settings')
        store(a, default_passage_width='wide-40', default_passage_depth='deep',
              parallels_results=[], parallels_search_config={
                  'engine': 'passage', 'width': 'standard-40', 'length': 'normal', 'depth': 'normal'})
        await a.open('/parallels')
        width = _element(a, ui.select, lambda e: 'wide-40' in e.options and 'max-40' in e.options)
        depth = _element(a, ui.select, lambda e: set(e.options) == {'normal', 'deep', 'deepest'})
        assert width.value == 'standard-40' and depth.value == 'normal'

    run(driver, count=1)
