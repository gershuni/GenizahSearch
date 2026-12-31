# -*- coding: utf-8 -*-
"""
Version Selector Component

Allows users to switch between different versions of a transcription:
- PGP transcription (curated, when available)
- V0.7 (original transcription)
- V0.8 (updated transcription)
- User corrections (approved)
"""

import asyncio
import logging
from nicegui import run, ui
from web.translations import tr, get_language
from web.supabase_client import get_corrections
from web.auth_state import GlobalAuthState
from shared.transcription_credits import MIDRASH_V08_NAME, shown_source_name
from shared.corrections_service import get_pending_corrections_for_page
from web.supabase_client import get_user_client
from shared.fgp_service import (
    group_transcription_sources, source_relation_kind, pick_fgp_credit,
    choose_default_source, number_repeated_labels,
)
from shared.fgp_marks_legend import labels as marks_labels, legend_html, uses_genuzot_marks
from typing import Optional, Callable, List, Dict, Any

logger = logging.getLogger(__name__)

# FGP group accent — a distinct violet so FGP never reads as the PGP green group.
_FGP_COLOR = '#7c3aed'


def fetch_page_versions(sys_id: str, page_num: int = 1, *, client=None) -> dict:
    """Fetch all versions for a page from Supabase corrections."""
    default_response = {'all_versions': [], 'current_default': None, 'total': 0}
    try:
        # Get approved corrections for this document/page
        corrections = get_corrections(
            sys_id=sys_id, status='approved', client=client
        )
        if page_num:
            corrections = [c for c in corrections if c.get('page_number') == page_num]

        # Format as versions
        versions = []
        for c in corrections:
            profile = c.get('profiles', {}) or {}
            versions.append({
                'id': c.get('id'),
                'source': 'user',
                'user_name': profile.get('full_name') or profile.get('username') or 'Unknown',
                'content': c.get('corrected_text', ''),
                'created_at': c.get('created_at'),
                'is_current_default': False,
                'user': {
                    'full_name': profile.get('full_name'),
                    'username': profile.get('username')
                }
            })

        # Set most recent as default if exists
        current_default = versions[0] if versions else None
        if current_default:
            current_default['is_current_default'] = True

        return {
            'all_versions': versions,
            'current_default': current_default,
            'total': len(versions)
        }
    except Exception as e:
        logger.error("Error fetching versions: %s", e)
        return default_response


def fetch_document_corrections(
    document_id: str, page_number: int = None, *, client=None
) -> List[dict]:
    """Fetch approved corrections for a document from Supabase."""
    try:
        corrections = get_corrections(
            sys_id=document_id, status='approved', client=client
        )
        if page_number is not None:
            corrections = [c for c in corrections if c.get('page_number') == page_number]

        # Format for display
        formatted = []
        for c in corrections:
            profile = c.get('profiles', {}) or {}
            formatted.append({
                'id': c.get('id'),
                'corrected_text': c.get('corrected_text', ''),
                'created_at': c.get('created_at'),
                'author': {
                    'full_name': profile.get('full_name'),
                    'username': profile.get('username')
                }
            })
        return formatted
    except Exception as e:
        logger.error("Error fetching corrections: %s", e)
        return []


async def fetch_page_versions_async(sys_id: str, page_num: int = 1) -> dict:
    """Fetch approved versions off-loop with a client captured on-loop."""
    reader_client = get_user_client()
    return await run.io_bound(
        lambda: fetch_page_versions(sys_id, page_num, client=reader_client)
    )


async def fetch_version_menu_data_async(
    document_id: str, page_number: int
) -> tuple[List[dict], List[dict]]:
    """Fetch approved and current-user pending corrections off the event loop."""
    is_authenticated = GlobalAuthState.is_logged_in()
    user_id = GlobalAuthState.get_user_id() if is_authenticated else None
    reader_client = get_user_client()

    def _read():
        corrections = fetch_document_corrections(
            document_id, page_number, client=reader_client
        )
        pending_corrections = []
        if is_authenticated and user_id:
            try:
                pending_corrections = get_pending_corrections_for_page(
                    client=reader_client,
                    sys_id=document_id,
                    page_number=page_number,
                    user_id=user_id,
                )
            except Exception as e:
                logger.error("Error fetching pending corrections: %s", e)
        return corrections, pending_corrections

    return await run.io_bound(_read)


def decision_for_version(sources, version):
    """choose_default_source's decision for the source named by *version* (a search hit in
    that scholarly transcription), or None when it is not among *sources*."""
    if not version:
        return None
    from web.pages.browse_editions import source_version
    from shared.fgp_service import source_provider
    for src in sources or []:
        if source_version(src) == version and (src.get('content') or src.get('sections')):
            return {'source': src, 'reason': 'search_hit', 'eligible': True,
                    'provider': source_provider(src), 'must_contain_matched': True}
    return None


def reading_leads(reading, original_text, decision, pgp_transcription, must_contain) -> bool:
    """Does the page open on its second automatic transcription (shared/new_readings.py)?
    *decision*: choose_default_source's, or None where the page has no scholarly sources."""
    if not reading:
        return False
    from shared.new_readings import is_default, only_inside_words
    decision = decision or {}
    edition = bool(decision.get('eligible') and decision.get('source'))
    if not edition and not decision:
        edition = bool((pgp_transcription or {}).get('content'))
    has_phrase = bool(decision.get('must_contain_matched')) and (
        decision.get('reason') == 'search_hit'      # that edition's own result was opened
        or not only_inside_words((decision.get('source') or {}).get('content'), reading, must_contain))
    return is_default(reading, original_text or '', edition_leads=edition,
                      edition_has_phrase=has_phrase, phrase=must_contain)


def create_version_selector(
    document_id: str,
    page_number: int,
    original_text: str,
    on_version_change: Optional[Callable[[str, dict], None]] = None,
    size: str = "sm",
    pgp_transcription: Optional[Dict[str, Any]] = None,
    all_sources: Optional[List[Dict[str, Any]]] = None,
    full_original_text: Optional[str] = None,
    must_contain: Optional[str] = None,
    prefer_version: Optional[str] = None,
    reader_choice: Optional[Dict[str, Any]] = None,
    reading: Optional[Dict[str, Any]] = None,
    published: Optional[str] = None,
):
    """Create a version selector dropdown.

    Args:
        document_id: The sys_id of the document
        page_number: The page number
        original_text: The original V0.8 transcription text
        on_version_change: Callback when version is selected (text, version_info)
        size: Button size ('sm', 'md', etc.)
        pgp_transcription: Optional dict with PGP transcription data (for backward compat):
            - content: The transcription text
            - attribution: Scholar/source name
            - pgp_url: URL to PGP document
            - pgpid: PGP document ID
        all_sources: Optional list of all sources from document_sources table.
            If provided, enables multi-source display with multiple scholars and translations.
        must_contain: The phrase the user actually searched for, when known (a
            search-result -> /browse deep link; ordinary browsing omits it).
            When set, the default cascade below prefers
            whichever source (PGP edition -> FGP edition -> V0.8) actually
            CONTAINS it, so the reading view never silently shows a
            transcription that does not contain what was searched.
        prefer_version: a scholarly transcription's search hit (``fgp:<id>`` /
            ``pgp:<id>``, editions plan section 3.4): that source is the default, ahead of
            every rule above, when it is among *all_sources*.
        reader_choice: the version the reader chose on this page, which the caller shows already
            (``{'text', 'info'}``, *info* as ``on_version_change`` gave it, with its ``label`` and
            ``label_color``): a redraw of the same page (Quick View's full screen, a late page count)
            names it, and applies no default over it.
        reading: the page's second automatic transcription (``{'text', 'batch', 'added'}``,
            shared/new_readings.py): the default ahead of V0.8, after a scholarly edition.
        published: a corrected page's text as MiDRASH published it (shared/text_corrections.py): one
            more version, never the default.
    """
    container = ui.row().classes('items-center gap-2').props('data-tour=improved-transcriptions')
    # The default is applied from a task started below, which has no page of
    # its own (NiceGUI keeps the current page per asyncio task): without this
    # client the caller's callback could not update the citation chip or
    # notify, and the chip kept the citation of the text it replaced.
    page_client = ui.context.client

    # Helper functions to separate editions and translations from all_sources.
    # PGP and FGP are split by the shared source-kind classifier so FGP editions
    # never fold into the green PGP group (they share 'Digital Edition'); FGP
    # renders as its own additive group below.
    def get_editions(sources: List[Dict]) -> List[Dict]:
        """PGP Digital Editions with content (FGP excluded — own group)."""
        return group_transcription_sources(sources)['pgp_editions']

    def get_translations(sources: List[Dict]) -> List[Dict]:
        """PGP Digital Translations with content (shown when editions exist)."""
        return group_transcription_sources(sources)['pgp_translations']

    def get_fgp_sources(sources: List[Dict]) -> List[Dict]:
        """FGP transcription sources with content (editions + any translations)."""
        groups = group_transcription_sources(sources)
        return groups['fgp_editions'] + groups['fgp_translations']

    def has_editions_for_page(sources: List[Dict]) -> bool:
        """Check if there are any PGP editions with content for current page."""
        return len(get_editions(sources)) > 0

    # GS-274 option A: the Genuzot team types its marks into the text (`?ב?`,
    # `@...@`, `<...>`), so a "?" beside one of its transcriptions opens their
    # legend. It follows WHATEVER is on screen: every branch below reports the
    # shown source through `on_version_change`, so the check wraps that.
    _marks_uids = {s.get('uid') for s in (all_sources or []) if uses_genuzot_marks(s)}
    _notify_caller = on_version_change
    marks_button = None

    def on_version_change(text, info):  # wraps the caller's callback
        if marks_button is not None:
            marks_button.set_visibility((info or {}).get('uid') in _marks_uids)
        if _notify_caller:
            # What the chooser names it by now, for a redraw that keeps it (reader_choice).
            info = dict(info or {})
            info.setdefault('label', version_label.text)
            info.setdefault('label_color', version_label._style.get('color', ''))
            _notify_caller(text, info)

    with container:
        # The version shown, and the chooser: its name opens the list of versions (a separate "Version History" button beside a plain name was
        # misleading). ``.text`` and
        # ``.style`` below name and colour the version shown, as they did the label.
        v08_name = f"{MIDRASH_V08_NAME} ({tr('Corrected')})" if published else MIDRASH_V08_NAME
        version_label = ui.button(v08_name).props(
            f'flat dense no-caps size={size} icon-right=arrow_drop_down data-testid="version-chooser"'
        ).classes('text-xs font-medium gs-version-chooser').style(
            'color: var(--text-secondary);'
        )
        # Its one tooltip (its name is the version shown, so no aria-label over it). A search's
        # deep link that showed the version holding the phrase rewrites this text: another
        # ``.tooltip()`` would add a second tooltip competing with it.
        with version_label:
            chooser_tip = ui.tooltip(tr('Version'))

        def _note_search():
            chooser_tip.set_text(tr('showing the version containing your search'))
        if _marks_uids:
            _marks_lab = marks_labels(get_language())
            with ui.dialog() as marks_dialog, ui.card().style('max-width: 640px;'):
                ui.label(_marks_lab['title']).classes('text-lg font-semibold')
                ui.html(legend_html(get_language()), sanitize=False)
                ui.button(tr('Close'), on_click=marks_dialog.close).props('flat')
            marks_button = ui.button(icon='help_outline', on_click=marks_dialog.open).props(
                'flat round dense size=sm'
            ).style(f'color: {_FGP_COLOR};').tooltip(_marks_lab['button_tooltip'])
            marks_button.set_visibility(False)

        def _show_correction(version):
            user_info = version.get('user', {})
            user_name = user_info.get('full_name') or user_info.get('username') or 'User'
            version_label.text = f"{tr('by')} {user_name}"
            if on_version_change:
                on_version_change(version.get('content', original_text), {
                    'source': 'user', 'version_id': version.get('id'), 'author': user_name, 'is_default': True
                })

        def show_reading(default=False):
            from shared.new_readings import name_of, version_info
            version_label.text = name_of(reading)
            version_label.style('color: var(--text-secondary);')
            if on_version_change:
                on_version_change(reading['text'], version_info(reading, default))

        async def load_and_apply_latest():
            """Load versions and apply the latest/default one.

            RENDER-ONLY (no per-surface precedence logic): the single decision
            of which source — a PGP edition, an FGP edition, or V0.8 — defaults
            for this folio is made entirely by
            ``shared.fgp_service.choose_default_source`` (PGP-first
            unconditionally; then FGP-vs-V0.8 coverage/text-match,
            with the optional
            ``must_contain`` search-scoped override). This
            function only renders the returned decision.
            """
            decision = None
            if all_sources:
                decision = decision_for_version(all_sources, prefer_version) or choose_default_source(
                    all_sources, original_text,
                    full_htr_getter=lambda: full_original_text,
                    must_contain=must_contain,
                )
                _note = bool(decision.get('must_contain_matched'))
            if reading_leads(reading, original_text, decision, pgp_transcription, must_contain):
                if not must_contain:
                    # A reader's approved correction still comes first, as it does before V0.8.
                    corrected = await fetch_page_versions_async(document_id, page_number)
                    if corrected is None or container.is_deleted:
                        return
                    if corrected.get('current_default'):
                        _show_correction(corrected['current_default'])
                        return
                show_reading(default=True)
                return
            if all_sources:
                if decision['eligible'] and decision.get('source') is not None:
                    src = decision['source']
                    if decision.get('provider') == 'pgp':
                        if source_relation_kind(src) == 'translation':
                            # decision_for_version (prefer_version: a search hit, translations
                            # plan section 3.4) can resolve to a PGP translation -- named and
                            # coloured as the menu's translation entries, never "PGP": a
                            # translation is not a transcription (decision 3).
                            _lang = src.get('language') or ''
                            version_label.text = f"{_lang} {tr('Translation')}".replace('  ', ' ').strip()
                            version_label.style('color: var(--q-primary);')
                            if _note:
                                _note_search()
                            if on_version_change:
                                on_version_change(src.get('content', ''), {
                                    'source': 'translation',
                                    'attribution': src.get('source_scholar', 'PGP'),
                                    'language': src.get('language'),
                                    'pgpid': src.get('pgpid'),
                                    'is_translation': True,
                                    'is_default': True,
                                    'source_id': src.get('id'),
                                })
                            return
                        attribution = src.get('source_scholar', 'PGP')
                        version_label.text = 'PGP'
                        version_label.style('color: var(--q-positive);')  # Green for verified
                        if _note:
                            _note_search()
                        if on_version_change:
                            on_version_change(src.get('content', ''), {
                                'source': 'pgp',
                                'attribution': attribution,
                                'pgp_url': pgp_transcription.get('pgp_url') if pgp_transcription else None,
                                'pgpid': src.get('pgpid'),
                                'is_pgp': True,
                                'is_default': True,
                                'source_id': src.get('id')
                            })
                        return
                    # provider == 'fgp'
                    _fgp_is_translation = source_relation_kind(src) == 'translation'
                    if _fgp_is_translation:
                        _fgp_lang = src.get('language') or ''
                        version_label.text = f"FGP {_fgp_lang} {tr('Translation')}".replace('  ', ' ').strip()
                    else:
                        version_label.text = 'FGP'
                    version_label.style(f'color: {_FGP_COLOR};')
                    if _note:
                        _note_search()
                    # Same bilingual credit + translation labelling as the menu
                    # path, so the initial auto-loaded FGP source shows the same
                    # metadata it would after the user reselects it.
                    _attr = src.get('attribution') or src.get('source_scholar', 'FGP')
                    _credit = pick_fgp_credit(src, get_language()) or _attr
                    if on_version_change:
                        on_version_change(src.get('content', ''), {
                            'source': 'fgp',
                            'attribution': _attr,
                            'source_credit': _credit,
                            'is_fgp': True,
                            'is_translation': _fgp_is_translation,
                            'is_default': True,
                            'source_id': src.get('id'),
                            'uid': src.get('uid'),
                        })
                    return

                if decision['reason'] == 'no_fgp_edition':
                    # No PGP/FGP EDITION at all — an FGP TRANSLATION-only
                    # manuscript still defaults to it (choose_default_source
                    # never weighs translations; preserve that here).
                    fgp_sources = get_fgp_sources(all_sources)
                    if fgp_sources:
                        first_fgp = fgp_sources[0]
                        version_label.text = 'FGP'
                        version_label.style(f'color: {_FGP_COLOR};')
                        _attr = first_fgp.get('attribution') or first_fgp.get('source_scholar', 'FGP')
                        _credit = pick_fgp_credit(first_fgp, get_language()) or _attr
                        if on_version_change:
                            on_version_change(first_fgp.get('content', ''), {
                                'source': 'fgp',
                                'attribution': _attr,
                                'source_credit': _credit,
                                'is_fgp': True,
                                'is_translation': source_relation_kind(first_fgp) == 'translation',
                                'is_default': True,
                                'source_id': first_fgp.get('id'),
                                'uid': first_fgp.get('uid'),
                            })
                        return
                elif decision.get('provider') == 'v08':
                    # must_contain matched V0.8 specifically:
                    # the shared policy says the reading view must show V0.8.
                    # Re-render the original text explicitly and RETURN — the
                    # legacy ``pgp_transcription`` fallback below would otherwise
                    # re-apply the PGP edition on top of this decision (the
                    # live check on Heid. Hebr. 18 fol. 1v showed the
                    # Arabic PGP text under a V0.8 badge for exactly that reason).
                    version_label.text = v08_name
                    if _note:
                        _note_search()
                    if on_version_change:
                        on_version_change(original_text, {'source': 'original', 'is_default': True})
                    return
                # else: demoted (low coverage / no text match) — fall through to
                # the HTR/V0.8 default below (PGP/FGP stay selectable in the menu).

            # Fallback to pgp_transcription for backward compatibility
            if pgp_transcription and pgp_transcription.get('content'):
                attribution = pgp_transcription.get('attribution', 'PGP')
                version_label.text = 'PGP'
                version_label.style('color: var(--q-positive);')  # Green for verified
                if on_version_change:
                    on_version_change(pgp_transcription['content'], {
                        'source': 'pgp',
                        'attribution': attribution,
                        'pgp_url': pgp_transcription.get('pgp_url'),
                        'pgpid': pgp_transcription.get('pgpid'),
                        'is_pgp': True,
                        'is_default': True
                    })
                return

            # Fall back to user corrections or V0.8
            versions_data = await fetch_page_versions_async(
                document_id, page_number
            )
            if versions_data is None:
                return  # cancelled or app stopping (run.io_bound returned None)
            if container.is_deleted:
                return  # its page was redrawn meanwhile (another page or result, a dialog closed)
            current_default = versions_data.get('current_default')

            if current_default:
                _show_correction(current_default)
            else:
                version_label.text = v08_name

        async def _safe_load():
            if container.is_deleted:
                return  # redrawn before the default was applied: the new chooser applies its own
            try:
                with page_client:
                    await load_and_apply_latest()
            except RuntimeError:
                pass  # Parent element was deleted (NiceGUI timer lifecycle)

        if reader_choice:
            # The reader's choice, on screen already: named, and no default applied over it.
            _chosen = reader_choice.get('info') or {}
            version_label.text = _chosen.get('label') or version_label.text
            if _chosen.get('label_color'):
                version_label.style(f"color: {_chosen['label_color']};")
            if marks_button is not None:
                marks_button.set_visibility(_chosen.get('uid') in _marks_uids)
        else:
            # Use call_later instead of ui.timer to avoid parent_slot RuntimeError
            # when content_container.clear() destroys the timer's parent element
            asyncio.get_event_loop().call_later(
                0.1, lambda: asyncio.create_task(_safe_load())
            )

        with version_label as btn:
            menu = ui.menu()
            with menu:
                ui.menu_item(tr('Loading...')).props('disable')

            async def load_versions():
                menu_data = await fetch_version_menu_data_async(
                    document_id, page_number
                )
                if menu.is_deleted:
                    return  # its page was redrawn while the menu loaded
                if menu_data is None:
                    # Cancelled or app stopping: close the "Loading..." menu; the
                    # next click loads it again.
                    menu.close()
                    return
                corrections, pending_corrections = menu_data

                # Rebuild the menu
                menu.clear()
                with menu:
                    # Check if we have multi-source data
                    editions = get_editions(all_sources) if all_sources else []
                    translations = get_translations(all_sources) if all_sources else []
                    has_multi_source = len(editions) > 0 or len(translations) > 0

                    # PGP Transcriptions section (multi-source mode)
                    if has_multi_source and editions:
                        # Section header for multiple editions
                        if len(editions) > 1:
                            ui.label(tr('PGP Transcriptions')).classes('text-xs px-4 py-1 font-semibold').style('color: var(--q-positive);')

                        for idx, edition in enumerate(editions):
                            scholar = edition.get('source_scholar', 'Unknown')

                            def make_select_edition(ed=edition, scholar_name=scholar):
                                def select_edition():
                                    version_label.text = 'PGP'
                                    version_label.style('color: var(--q-positive);')
                                    menu.close()
                                    if on_version_change:
                                        on_version_change(ed.get('content', ''), {
                                            'source': 'pgp',
                                            'attribution': scholar_name,
                                            'pgp_url': pgp_transcription.get('pgp_url') if pgp_transcription else None,
                                            'pgpid': ed.get('pgpid'),
                                            'is_pgp': True,
                                            'source_id': ed.get('id')
                                        })
                                return select_edition

                            with ui.menu_item(on_click=make_select_edition()).classes('text-sm'):
                                with ui.row().classes('items-center gap-2'):
                                    ui.icon('verified', size='xs').classes('text-green-600')
                                    with ui.column().classes('gap-0'):
                                        if len(editions) == 1:
                                            ui.label(tr('PGP Transcription')).classes('font-medium text-green-700')
                                        ui.label(f"{tr('by')} {scholar}").classes('text-xs' if len(editions) == 1 else 'text-sm').style('color: var(--text-muted);' if len(editions) == 1 else '')
                                        # External link to PGP website (only for first edition or single)
                                        if idx == 0 and pgp_transcription and pgp_transcription.get('pgp_url'):
                                            with ui.row().classes('items-center gap-1'):
                                                # Stop propagation CLIENT-side so the external link doesn't
                                                # trigger the parent menu_item's select_edition.
                                                with ui.link(target=pgp_transcription.get('pgp_url'), new_tab=True).classes('ml-1').on('click', js_handler='(e) => e.stopPropagation()'):
                                                    ui.icon('open_in_new', size='xs').classes('text-green-600')
                                                    ui.tooltip(tr('View on PGP'))

                        ui.separator()

                        # Translations section
                        if translations:
                            ui.label(tr('Translations')).classes('text-xs px-4 py-1 font-semibold').style('color: var(--q-primary);')

                            # Group by language
                            hebrew_trans = [t for t in translations if t.get('language') == 'Hebrew']
                            english_trans = [t for t in translations if t.get('language') == 'English']
                            other_trans = [t for t in translations if t.get('language') not in ('Hebrew', 'English')]

                            for lang_group, lang_name, lang_key in [
                                (hebrew_trans, 'Hebrew', 'Hebrew Translation'),
                                (english_trans, 'English', 'English Translation'),
                                (other_trans, 'Other', 'Translation')
                            ]:
                                for trans in lang_group:
                                    scholar = trans.get('source_scholar', 'Unknown')
                                    language = trans.get('language', lang_name)

                                    def make_select_translation(tr_data=trans, scholar_name=scholar, lang=language):
                                        def select_translation():
                                            version_label.text = f"{lang} {tr('Translation')}"
                                            version_label.style('color: var(--q-primary);')
                                            menu.close()
                                            if on_version_change:
                                                on_version_change(tr_data.get('content', ''), {
                                                    'source': 'translation',
                                                    'attribution': scholar_name,
                                                    'language': lang,
                                                    'pgpid': tr_data.get('pgpid'),
                                                    'is_translation': True,
                                                    'source_id': tr_data.get('id')
                                                })
                                        return select_translation

                                    with ui.menu_item(on_click=make_select_translation()).classes('text-sm'):
                                        with ui.row().classes('items-center gap-2'):
                                            ui.icon('translate', size='xs').classes('text-blue-600')
                                            with ui.column().classes('gap-0'):
                                                ui.label(f"{tr(lang_key)}").classes('text-sm')
                                                ui.label(f"{tr('by')} {scholar}").classes('text-xs').style('color: var(--text-muted);')

                            ui.separator()

                    # Fallback: Single PGP transcription (backward compatibility mode)
                    elif pgp_transcription and pgp_transcription.get('content'):
                        def select_pgp():
                            version_label.text = 'PGP'
                            version_label.style('color: var(--q-positive);')
                            menu.close()
                            if on_version_change:
                                on_version_change(pgp_transcription['content'], {
                                    'source': 'pgp',
                                    'attribution': pgp_transcription.get('attribution', 'PGP'),
                                    'pgp_url': pgp_transcription.get('pgp_url'),
                                    'pgpid': pgp_transcription.get('pgpid'),
                                    'is_pgp': True
                                })

                        with ui.menu_item(on_click=select_pgp).classes('text-sm'):
                            with ui.row().classes('items-center gap-2'):
                                ui.icon('verified', size='xs').classes('text-green-600')
                                with ui.column().classes('gap-0'):
                                    ui.label(tr('PGP Transcription')).classes('font-medium text-green-700')
                                    attribution = pgp_transcription.get('attribution', '')
                                    if attribution:
                                        with ui.row().classes('items-center gap-1'):
                                            ui.label(f"{tr('Transcription by')} {attribution}").classes('text-xs').style('color: var(--text-muted);')
                                            # External link to PGP website
                                            pgp_url = pgp_transcription.get('pgp_url')
                                            if pgp_url:
                                                # Stop propagation CLIENT-side so the external link doesn't
                                                # trigger the parent menu_item's select_pgp; server-side
                                                # GenericEventArguments has no stop_propagation.
                                                with ui.link(target=pgp_url, new_tab=True).classes('ml-1').on('click', js_handler='(e) => e.stopPropagation()'):
                                                    ui.icon('open_in_new', size='xs').classes('text-green-600')
                                                    ui.tooltip(tr('View on PGP'))

                        ui.separator()

                    # FGP Transcriptions group — its own violet group/badge so it
                    # is never mistaken for the green PGP group. Additive:
                    # rendered after the PGP section, before V0.8.
                    fgp_sources = get_fgp_sources(all_sources) if all_sources else []
                    if fgp_sources:
                        # If the FGP edition was demoted below V0.8 for low folio
                        # coverage, tag it so the reader knows why it is
                        # not the default (phrased "shorter than V0.8" — the HTR
                        # baseline is imperfect, so we do not overclaim "partial").
                        # Scored on FGP-only sources (never all_sources) so a PGP
                        # edition elsewhere on the manuscript can never
                        # short-circuit this into the unrelated PGP-first decision
                        # (choose_default_source now ALSO arbitrates PGP).
                        _fgp_dec = choose_default_source(fgp_sources, original_text, full_htr_getter=lambda: full_original_text)
                        _fgp_demoted = (not _fgp_dec['eligible']
                                        and _fgp_dec['reason'] == 'demote_low_coverage')
                        if len(fgp_sources) > 1 or editions:
                            ui.label(tr('FGP Transcriptions')).classes(
                                'text-xs px-4 py-1 font-semibold'
                            ).style(f'color: {_FGP_COLOR};')
                        # Several FGP entries on one page (MS heb. g.2: ~10)
                        # are told apart by a number, never by text of the
                        # transcription (the desktop does the same).
                        def _fgp_kind_label(src):
                            if source_relation_kind(src) == 'translation':
                                return f"FGP {src.get('language') or ''} {tr('Translation')}".replace('  ', ' ').strip()
                            return tr('FGP Transcription')

                        _fgp_mains = number_repeated_labels([_fgp_kind_label(s) for s in fgp_sources])
                        for fed, _fgp_main in zip(fgp_sources, _fgp_mains):
                            attribution = fed.get('attribution') or fed.get('source_scholar') or 'FGP'
                            # Specific FGP team credit (e.g. "יעקב זוסמן, ראש צוות
                            # FGP…"), in the UI language (HE/EN bilingual split,
                            # falling back across languages then to the generic
                            # attribution).
                            credit = pick_fgp_credit(fed, get_language()) or attribution
                            # An FGP source can be a transcription OR a translation
                            # (e.g. a Hebrew translation of a Judeo-Arabic letter).
                            # Label it by its actual kind — never call a translation
                            # a "transcription" (matches desktop + reading desk).
                            _is_trans = source_relation_kind(fed) == 'translation'
                            _fgp_icon = 'translate' if _is_trans else 'menu_book'

                            def make_select_fgp(ed=fed, attr=attribution, cr=credit, is_tr=_is_trans):
                                def select_fgp():
                                    version_label.text = 'FGP'
                                    version_label.style(f'color: {_FGP_COLOR};')
                                    menu.close()
                                    if on_version_change:
                                        on_version_change(ed.get('content', ''), {
                                            'source': 'fgp',
                                            'attribution': attr,
                                            'source_credit': cr,
                                            'is_fgp': True,
                                            'is_translation': is_tr,
                                            'source_id': ed.get('id'),
                                            'uid': ed.get('uid'),
                                        })
                                return select_fgp

                            with ui.menu_item(on_click=make_select_fgp()).classes('text-sm'):
                                with ui.row().classes('items-center gap-2'):
                                    ui.icon(_fgp_icon, size='xs').style(f'color: {_FGP_COLOR};')
                                    with ui.column().classes('gap-0'):
                                        # No folio suffix: the chooser is already
                                        # filtered to the displayed image's folio,
                                        # so the folio only routes placement.
                                        ui.label(_fgp_main).classes(
                                            'font-medium'
                                        ).style(f'color: {_FGP_COLOR};')
                                        ui.label(credit).classes('text-xs').style(
                                            'color: var(--text-muted);'
                                        )
                                        # Demoted (partial) FGP edition.
                                        if _fgp_demoted and not _is_trans:
                                            ui.label(tr('shorter than MiDRASH-v0.8')).classes(
                                                'text-xs italic'
                                            ).style('color: var(--text-muted);')
                        ui.separator()

                    if reading:
                        from shared.new_readings import month_name, name_of
                        _added = month_name(reading['added'], get_language())

                        def select_reading():
                            menu.close()
                            show_reading()
                        ui.menu_item(f'{name_of(reading)} ({_added})', on_click=select_reading).classes('text-sm')

                    # V0.8; a corrected page's also as it was published
                    def select_v08(text=original_text, name=v08_name, **more):
                        version_label.text = name
                        version_label.style('color: var(--text-secondary);')
                        menu.close()
                        if on_version_change:
                            on_version_change(text, {'source': 'V0.8', 'is_original': True, **more})
                    _as_published = f"{MIDRASH_V08_NAME} ({tr('Original')})"
                    if reading and reading.get('only'):         # there is no such text (shared/new_pages.py)
                        ui.menu_item(tr('No MiDRASH-v0.8 text for this page')).props('disable').classes('text-sm')
                    else:
                        ui.menu_item(v08_name if published else _as_published,
                                     on_click=lambda: select_v08()).classes('text-sm')
                    if published:
                        ui.menu_item(_as_published, on_click=lambda: select_v08(
                            published, _as_published, published=True)).classes('text-sm').props(
                            'data-testid="version-published"')

                    # User corrections
                    if corrections:
                        ui.separator()
                        ui.label(tr('User Corrections')).classes('text-xs px-4 py-1').style('color: var(--text-muted);')

                        for corr in corrections:
                            author = corr.get('author', {})
                            author_name = author.get('full_name') or author.get('username') or 'Unknown'
                            date = corr.get('created_at', '')

                            def make_select_correction(c=corr, name=author_name):
                                def select_correction():
                                    version_label.text = f"{tr('by')} {name}"
                                    version_label.style('color: var(--text-secondary);')
                                    menu.close()
                                    if on_version_change:
                                        on_version_change(c.get('corrected_text', ''), {
                                            'source': 'user', 'correction_id': c.get('id'), 'author': name
                                        })
                                return select_correction

                            with ui.menu_item(on_click=make_select_correction()).classes('text-sm'):
                                with ui.column().classes('gap-0'):
                                    ui.label(author_name).classes('font-medium')
                                    if date:
                                        ui.label(str(date)[:10]).classes('text-xs').style('color: var(--text-muted);')

                    # Pending corrections (only for logged-in user)
                    if pending_corrections:
                        ui.separator()
                        ui.label(tr('My Pending Corrections')).classes(
                            'text-xs px-4 py-1 font-semibold'
                        ).style('color: var(--q-warning);')

                        for pc in pending_corrections:
                            status_label = pc.get('status', 'pending').replace('_', ' ').title()
                            date = pc.get('created_at', '')

                            def make_select_pending(c=pc, status=status_label):
                                def select_pending():
                                    version_label.text = f"{tr('Pending')} ({status})"
                                    version_label.style('color: var(--q-warning);')
                                    menu.close()
                                    if on_version_change:
                                        on_version_change(c.get('corrected_text', ''), {
                                            'source': 'pending',
                                            'correction_id': c.get('id'),
                                            'status': c.get('status'),
                                            'is_pending': True
                                        })
                                return select_pending

                            with ui.menu_item(on_click=make_select_pending()).classes('text-sm'):
                                with ui.row().classes('items-center gap-2'):
                                    ui.icon('schedule', size='xs').classes('text-amber-600')
                                    with ui.column().classes('gap-0'):
                                        ui.label(f"{tr('Pending')} ({status_label})").classes(
                                            'text-sm text-amber-700'
                                        )
                                        if date:
                                            ui.label(str(date)[:10]).classes(
                                                'text-xs'
                                            ).style('color: var(--text-muted);')

                    if not corrections and not pending_corrections and not reading and not published:
                        ui.separator()
                        ui.menu_item(tr('No other versions')).props('disable').classes('text-sm')

            btn.on('click', load_versions)

    return container


def create_version_badge(source: str = 'original', author: str = None):
    """Create a badge showing the current version source."""
    if source == 'pgp':
        return ui.badge('PGP').props('color=positive').classes('text-xs')
    elif source == 'fgp':
        return ui.badge('FGP').props('color=deep-purple').classes('text-xs')
    elif source in ('original', 'V0.8'):
        return ui.badge(MIDRASH_V08_NAME).props('color=grey').classes('text-xs')
    elif source == 'V0.7':
        return ui.badge(shown_source_name('V0.7')).props('color=grey-7').classes('text-xs')
    else:
        label = f"{tr('by')} {author}" if author else tr('User correction')
        return ui.badge(label).props('color=blue').classes('text-xs')
