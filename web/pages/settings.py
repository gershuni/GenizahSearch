# -*- coding: utf-8 -*-
"""
Settings Page - Dicta Genizah Search

One page in four sections (2026-12-11; it had four tabs):

* **Display**: language, theme, the manuscript text's size, the catalogue translations, the links
  to MiDRASH's site (their X hides them; this shows them again).
* **Search**: what a new search opens with (``web/search_defaults.py``), and the variant
  settings, folded.
* **Parallels Search**: the method and letter-level options a page opens with, where letter-level
  search is offered, and Lab Mode's minimum score.
* **Saved work and search history**: keeping the state of one's work, the history's length,
  clearing it, and restoring the default settings.

Every choice is kept for this visitor (``web/safe_storage.py``) the moment it changes; nothing here
writes the server's settings, which every visitor shares. Admins also see the indexes' status.
"""

import logging
from contextlib import contextmanager

from nicegui import ui

from web.state import state
from web.translations import get_language, tr
from web.components.typography import h1, h2, h3

logger = logging.getLogger(__name__)

#: A control's width: the page's width on a phone, at most this on a wide screen.
_CONTROL = 'width: 100%; max-width: 20rem;'
#: The sample the text size changes: the Judeo-Arabic blessing that opens Genizah letters ("may
#: God prolong your life and make your honour last"), word for word in 264 PGP and FGP
#: transcriptions, its first half in 1,277 (counted 2026-12-12).
_SAMPLE = 'אטאל אללה בקאך ואדאם עזך'


def _hint(text: str):
    return ui.label(text).classes('text-xs').style('color: var(--text-muted); max-width: 36rem;')


@contextmanager
def _section(title: str, icon: str, marker: str):
    with ui.card().classes('w-full gs-settings-section').props('flat bordered').mark(marker):
        # A heading is w-full (web/components/typography.py): beside its icon it takes the rest.
        with ui.row().classes('items-center gap-2 no-wrap'):
            ui.icon(icon).classes('text-xl').style('color: var(--primary-600);')
            h2(title, classes='text-lg font-semibold', style='color: var(--text-primary);').classes(
                remove='w-full')
        with ui.column().classes('w-full gap-4'):
            yield


@contextmanager
def _field(label: str, hint: str = None):
    """A label above its control (one column on a phone too), and a line under it."""
    with ui.column().classes('w-full gap-1'):
        ui.label(label).classes('text-sm font-medium').style('color: var(--text-secondary);')
        yield
        if hint:
            _hint(hint)


def _translated(choices) -> dict:
    """value -> label, each part of a 'Variants · Basic' label translated."""
    return {value: ' · '.join(tr(part) for part in label.split(' · ')) for value, label in choices}


def create_settings_page():
    """Create the Settings page."""

    # Route page-render storage reads through
    # safe_user_get so a prune_user_storage race doesn't 500 /settings.
    # Writes also go through safe_user_set.
    from web.safe_storage import safe_user_get as _safe_get, safe_user_set as _safe_set
    from web import search_defaults as defaults, variant_preferences
    from web.components import option_help, text_size

    ui.add_head_html(text_size.head_style(text_size.current()))   # the sample's size

    with ui.column().classes('w-full max-w-3xl mx-auto gap-4 fade-in p-4'):

        with ui.row().classes('items-center gap-2 no-wrap'):
            ui.icon('settings').classes('text-2xl').style('color: var(--primary-600);')
            h1(tr('Settings'), classes='text-xl font-bold', style='color: var(--text-primary);').classes(
                remove='w-full')

        _display_section(_safe_get, _safe_set, text_size)
        _search_section(defaults, variant_preferences, option_help)
        _parallels_section(defaults, variant_preferences, option_help)
        _saved_work_section(_safe_get, _safe_set, defaults, variant_preferences, text_size)

        from web.auth_state import GlobalAuthState
        if GlobalAuthState.is_admin():
            _status_section()

        from version import APP_VERSION
        with ui.row().classes('items-center gap-2 text-xs').style('color: var(--text-muted);'):
            ui.label(f"{tr('Version')} {APP_VERSION}")
            ui.label('·')
            from web.language_address import localized_href
            ui.link(tr('About'), localized_href('/about')).style('color: var(--text-muted);')


def _display_section(_safe_get, _safe_set, text_size):
    with _section(tr('Display'), 'palette', 'settings-display'):
        # Language: as the header's switch does, the page opens again in the language chosen.
        with _field(tr('Language')):
            lang_select = ui.select({'he': 'עברית', 'en': 'English'}, value=get_language()).style(
                _CONTROL).props('outlined dense translate=no')

            def change_language():
                from web.language_address import switch_language_js
                lang = lang_select.value if lang_select.value in ('he', 'en') else 'en'
                _safe_set('ui_language', lang)
                ui.run_javascript(switch_language_js(lang))
            lang_select.on('update:model-value', change_language)

        # Theme: the header's button and the sidebar's switcher show what is chosen here, and
        # this list shows what they choose (web/header_theme.py::sync_header_theme_button).
        from web.header_theme import SETTINGS_THEME_MARKER, sync_header_theme_button
        with _field(tr('Theme')):
            current_theme = _safe_get('theme', 'light')
            theme_select = ui.select(
                {'light': tr('Light'), 'parchment': tr('Parchment'), 'dark': tr('Dark')},
                value=current_theme if current_theme in ('light', 'parchment', 'dark') else 'light',
            ).style(_CONTROL).props('outlined dense').mark(SETTINGS_THEME_MARKER)

            def change_theme():
                theme = theme_select.value
                if theme not in ('light', 'parchment', 'dark'):
                    return
                _safe_set('theme', theme)
                ui.run_javascript(f'''
                    document.documentElement.setAttribute("data-theme", "{theme}");
                    document.body.setAttribute("data-theme", "{theme}");
                    document.querySelectorAll(".theme-btn").forEach(b => b.classList.remove("active"));
                    const sb = document.querySelector(".theme-btn-{theme}");
                    if (sb) sb.classList.add("active");
                ''')
                sync_header_theme_button(theme)
            theme_select.on('update:model-value', change_theme)

        # The manuscript text's size, as A- and A+ beside the text set it (web/components/text_size.py).
        with _field(tr("Size of the manuscripts' text")):
            with ui.row().classes('items-center gap-4 flex-wrap'):
                text_size.text_size_buttons()
                ui.label(_SAMPLE).props('dir=rtl lang=he translate=no').style(
                    f'font-size: {text_size.scaled("19px")}; color: var(--text-primary);')

        # The translations of the catalogues' descriptions (the sidebar's switch).
        show = bool(_safe_get('show_translations', False))
        translations_switch = ui.switch(tr('Show translations'), value=show)
        _hint(tr('Translations are machine-generated scholarly aids and may contain errors. '
                 'Always verify against the original text.'))

        def toggle_translations():
            _safe_set('show_translations', bool(translations_switch.value))
            ui.navigate.reload()   # the sidebar's switch shows it too
        translations_switch.on('update:model-value', toggle_translations)

        # The small notes leading to MiDRASH's site (web/components/midrash_link.py): the X on one
        # hides them all; this shows them again. Not offered while the website draws none.
        from shared import midrash_mss
        from web.components import midrash_link
        if midrash_mss.links_enabled():
            midrash_switch = ui.switch(tr(midrash_link.SETTING), value=not midrash_link.hidden()).mark(
                'settings-midrash-links')
            _hint(tr(midrash_link.SETTING_HINT))
            midrash_switch.on('update:model-value',
                              lambda: midrash_link.set_hidden(not midrash_switch.value))


def _search_section(defaults, variant_preferences, option_help):
    # tr('Search') is the verb (the button); the section is the noun, as the desktop's tab.
    title = 'חיפוש' if get_language() == 'he' else 'Search'
    with _section(title, 'search', 'settings-search'):
        _hint(tr('A new search opens with these. A link, a search you go back to and one from '
                 'your history keep their own.'))
        use_slider = bool(variant_preferences.get('variant_use_slider'))
        from web.safe_storage import safe_user_get
        with _field(tr('Search mode')):
            stored = defaults.checked_mode(safe_user_get(defaults.MODE_KEY, None), use_slider=use_slider)
            mode_select = ui.select(_translated(defaults.mode_choices(use_slider).items()),
                                    value=stored or defaults.LAST).style(_CONTROL).props(
                                        'outlined dense data-tour=search-defaults').mark('settings-default-mode')
            mode_select.on('update:model-value',
                           lambda: defaults.set_default(defaults.MODE_KEY, mode_select.value))

        # Which transcriptions, where the scholarly ones are served to this reader: the Search
        # page's own selector and its name.
        from web.auth_state import GlobalAuthState
        from web.editions_assets import served_to, translations_served_to
        if served_to(GlobalAuthState.is_editor()):
            from web.pages.search_editions import source_choices, sources_tooltip
            translations = translations_served_to(GlobalAuthState.is_editor())
            offered = source_choices(translations)
            with _field(tr('Transcriptions'), sources_tooltip(translations)):
                sources_select = ui.select({k: tr(v) for k, v in offered.items()},
                                           value=defaults.default_sources(offered)).style(
                                               _CONTROL).props('outlined dense').mark('settings-default-sources')
                sources_select.on('update:model-value',
                                  lambda: defaults.set_default(defaults.SOURCES_KEY, sources_select.value))

        # Kept per visitor (web.variant_preferences) and sent with that visitor's searches; the
        # server's settings object is shared by every visitor, so nothing here writes it.
        with ui.expansion(tr('Variant settings'), icon='spellcheck').classes('w-full').mark(
                'settings-variants'):
            _variant_settings(variant_preferences, defaults, mode_select)


def _variant_settings(variant_preferences, defaults, mode_select):
    with ui.column().classes('w-full gap-4 pt-2'):
        with _field(tr('Short word length (letters)'),
                    tr('Words of up to this many letters get at most one change')):
            variant_min_len = ui.number(
                value=variant_preferences.get('variant_min_word_len'), min=1, max=5
            ).props('outlined dense').classes('w-24')

            def apply_min_len():
                if variant_min_len.value is not None:
                    variant_preferences.set('variant_min_word_len', int(variant_min_len.value))
            variant_min_len.on('update:model-value', apply_min_len)

        # Max changes per level: the same preference as the search bar's × box.
        with _field(tr('Max changes per word, at each level'),
                    tr('The same setting as the × box beside the variant levels in the search bar')):
            with ui.row().classes('items-center gap-x-4 gap-y-2 flex-wrap'):
                for _level, _label in (('basic', tr('Basic')), ('extended', tr('Extended')),
                                       ('maximum', tr('Maximum'))):
                    with ui.row().classes('items-center gap-2 no-wrap'):
                        ui.label(_label).classes('text-xs').style('color: var(--text-muted);')
                        _changes = ui.number(
                            value=variant_preferences.max_changes(_level), min=1, max=3
                        ).props('outlined dense').classes('w-16').mark(f'max-changes-{_level}')

                    def apply_max_changes(_e=None, _lvl=_level, _input=_changes):
                        if _input.value is not None:
                            variant_preferences.set_max_changes(_lvl, int(_input.value))
                    _changes.on('update:model-value', apply_max_changes)

        variant_aggressive = ui.switch(tr('Apply the max changes to short words too'),
                                       value=variant_preferences.get('variant_aggressive'))
        _hint(tr('More results, but also more noise'))

        def apply_aggressive():
            variant_preferences.set('variant_aggressive', bool(variant_aggressive.value))
        variant_aggressive.on('update:model-value', apply_aggressive)

        variant_use_slider = ui.switch(tr('A slider instead of fixed levels (Basic, Extended, Maximum)'),
                                       value=variant_preferences.get('variant_use_slider'))
        _hint(tr('The search bar shows a slider for the number of letter pairs instead of the level buttons'))

        def apply_use_slider():
            use_slider = bool(variant_use_slider.value)
            variant_preferences.set('variant_use_slider', use_slider)
            # The default mode's list follows: with the slider, the three levels are one Variants.
            mode_select.options = _translated(defaults.mode_choices(use_slider).items())
            mode_select.value = defaults.checked_mode(mode_select.value, use_slider=use_slider) or defaults.LAST
            mode_select.update()
            defaults.set_default(defaults.MODE_KEY, mode_select.value)
            ui.notify(tr('Applies the next time a search page opens'), type='info')
        variant_use_slider.on('update:model-value', apply_use_slider)

        with _field(tr('Additional pairs of letters or letter groups'),
                    tr('One pair per line, e.g. ק=א or כו=מ. The list starts with the pairs the website adds.')):
            custom_variants = variant_preferences.get('custom_variants')
            custom_textarea = ui.textarea(
                placeholder='ק=א\nכו=מ\nב=פ',
                value='\n'.join(custom_variants.keys()) if custom_variants else '',
            ).classes('w-full').props('outlined rows=4').mark('settings-custom-pairs')

            def apply_custom_variants():
                try:
                    custom = {}
                    for line in (custom_textarea.value or '').strip().split('\n'):
                        line = line.strip()
                        if '=' in line:
                            custom[line] = True
                    variant_preferences.set('custom_variants', custom)
                except Exception as e:
                    logger.error("Custom variants error: %s", e)
            custom_textarea.on('blur', apply_custom_variants)


def _parallels_section(defaults, variant_preferences, option_help):
    from web.passage_assets import passage_available
    with _section(tr('Parallels Search'), 'compare_arrows', 'settings-parallels'):
        if passage_available():
            found = defaults.parallels_defaults()
            with _field(tr('Search method')):
                method = ui.select(_translated(defaults.PARALLELS_METHODS),
                                   value=found.get('method', defaults.PAGE_START['method'])).style(
                                       _CONTROL).props('outlined dense').mark('settings-parallels-method')
            with ui.column().classes('w-full gap-4') as letter_level:
                for axis, label, help_key, choices in defaults.PASSAGE_AXES:
                    select = ui.select(_translated(choices), label=tr(label),
                                       value=found.get(axis, defaults.PAGE_START[axis])).style(
                                           _CONTROL).props('outlined dense').mark(f'settings-passage-{axis}')
                    option_help.for_select(select, help_key)
                    select.on('update:model-value', lambda _e=None, a=axis, s=select:
                              defaults.set_default(defaults.AXIS_KEYS[a], s.value))
            letter_level.set_visibility(method.value == 'passage')

            def change_method():
                defaults.set_default(defaults.METHOD_KEY, method.value)
                letter_level.set_visibility(method.value == 'passage')
            method.on('update:model-value', change_method)
            _hint(tr('A Parallels Search page opens with these, unless it shows a search of its own.'))

        # Only the minimum score is read by the website's Lab searches.
        h3(tr('Lab Mode (experimental)'), classes='text-sm font-semibold mt-2',
           style='color: var(--text-primary);')
        with _field(tr('Minimum match score'),
                    tr('Used only by Parallels Search with "Lab Mode (experimental)" ticked '
                       '(the Shmidman-Koppel-Porat algorithm).')):
            min_score = ui.number(
                value=variant_preferences.get('comp_min_score'), min=10, max=100
            ).props('outlined dense').classes('w-24')

            def apply_min_score():
                if min_score.value is not None:
                    variant_preferences.set('comp_min_score', int(min_score.value))
            min_score.on('update:model-value', apply_min_score)


def _saved_work_section(_safe_get, _safe_set, defaults, variant_preferences, text_size):
    with _section(tr('Saved work and search history'), 'history', 'settings-saved-work'):
        persist_switch = ui.switch(tr('Keep the state of your work for later'),
                                   value=_safe_get('session_persistence_enabled', True))
        _hint(tr('Keeps searches, filters and where you are reading for your next visit'))
        persist_switch.on('update:model-value',
                          lambda: _safe_set('session_persistence_enabled', bool(persist_switch.value)))

        with _field(tr('Recent searches kept'), tr('Search and Parallels Search each keep their own list')):
            history_limit_input = ui.number(
                value=_safe_get('search_history_limit', 20), min=5, max=100
            ).classes('w-24').props('outlined dense')

            def change_history_limit():
                _safe_set('search_history_limit',
                          int(history_limit_input.value) if history_limit_input.value else 20)
            history_limit_input.on('update:model-value', change_history_limit)

        def clear_history():
            _safe_set('search_history', [])
            _safe_set('composition_history', [])
            ui.notify(tr('Search history cleared'), type='positive')

        def restore_defaults():
            """Everything on this page but the language and the additional pairs; the saved work
            and the history are not touched."""
            from shared.variants import max_changes_by_preset
            _safe_set('theme', 'light')
            _safe_set(text_size.KEY, text_size.DEFAULT)
            _safe_set('show_translations', False)
            from web.components import midrash_link
            midrash_link.set_hidden(False)
            defaults.clear_defaults()
            for name in ('variant_min_word_len', 'variant_aggressive', 'comp_min_score',
                         'variant_use_slider'):
                variant_preferences.set(name, variant_preferences.default(name))
            _safe_set('search_max_changes_by_level', max_changes_by_preset(None))
            _safe_set('session_persistence_enabled', True)
            _safe_set('search_history_limit', 20)
            ui.navigate.reload()

        with ui.row().classes('gap-2 flex-wrap mt-2'):
            _confirm_button(tr('Clear search history'), 'delete_sweep',
                            tr('Clear the recent searches of Search and of Parallels Search?'),
                            tr('Clear History'), clear_history, 'settings-clear-history')
            _confirm_button(tr('Restore default settings'), 'restart_alt',
                            tr('The display, search and Parallels Search settings go back to the '
                               "website's. Your language, your additional pairs, your saved work and "
                               'your search history are kept.'),
                            tr('Restore'), restore_defaults, 'settings-restore-defaults')


def _confirm_button(label, icon, question, confirm, action, marker):
    with ui.dialog() as dialog, ui.card().classes('gap-4').style('max-width: 28rem;'):
        ui.label(question)
        with ui.row().classes('w-full justify-end gap-2'):
            ui.button(tr('Cancel'), on_click=dialog.close).props('flat')
            ui.button(confirm, on_click=lambda: (dialog.close(), action())).props('color=primary')
    ui.button(label, icon=icon, on_click=dialog.open).props('outline no-caps').mark(marker)


def _status_section():
    """The indexes the server has loaded (admins only)."""
    with ui.expansion(tr('Status'), icon='info').classes('w-full').mark('settings-status'):
        with ui.column().classes('w-full gap-4'):
            with ui.row().classes('gap-6 flex-wrap'):
                index_active = state.searcher and state.searcher.index
                with ui.row().classes('items-center gap-2'):
                    ui.label(tr('Search Index')).classes('text-sm font-medium').style('color: var(--text-secondary);')
                    ui.badge(tr('Active') if index_active else tr('Not loaded'),
                             color='green' if index_active else 'red')

                lab_active = state.lab_engine and getattr(state.lab_engine, 'lab_index', None)
                with ui.row().classes('items-center gap-2'):
                    ui.label(tr('Lab Index')).classes('text-sm font-medium').style('color: var(--text-secondary);')
                    ui.badge(tr('Active') if lab_active else tr('Not loaded'),
                             color='green' if lab_active else 'gray')

                if state.searcher:
                    try:
                        searcher = getattr(state.searcher, 'searcher', None)
                        if searcher:
                            with ui.row().classes('items-center gap-2'):
                                ui.label(tr('Documents')).classes('text-sm font-medium').style('color: var(--text-secondary);')
                                ui.label(f'{searcher.num_docs:,}').style('color: var(--text-primary);')
                    except Exception:
                        pass  # Doc count display failed; settings page still usable

            with ui.row().classes('items-center gap-4'):
                ui.label(tr('Visual Similarity Database')).classes('text-sm font-medium').style('color: var(--text-secondary);')
                try:
                    from shared.visual_similarity_service import get_vs_service
                    vs_svc = get_vs_service(thread_safe=True)
                    if vs_svc.is_available():
                        vs_meta = vs_svc.get_db_version()
                        ui.badge(f"{vs_meta.get('pair_count', '?')} pairs / "
                                 f"{vs_meta.get('manuscript_count', '?')} manuscripts", color='green')
                    else:
                        ui.badge(tr('Not loaded'), color='gray')
                except Exception:
                    ui.badge(tr('Not loaded'), color='gray')  # Visual similarity lookup failed; continue
