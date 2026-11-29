# -*- coding: utf-8 -*-
"""The scholarly transcriptions (FGP and PGP editions) on the search page (editions plan
section 3.4): the source choice, what a result card says matched, and the count line.

A search with them returns one result per page (shared/editions_search.py::group_results):
``members`` (each matching text of the page, each with its ``edition`` record or None for the
automatic transcription), ``sources``, ``edition_match`` and ``page_identified``. Rows without
``members`` (no choice shown, or the automatic transcriptions only) are today's and get nothing
from here.
"""
from typing import Any, Dict, List, Optional, Tuple

from web.translations import get_language, tr

#: The Transcriptions selector beside the mode, in English (translated where it is shown): the
#: three choices a reader gets while the open editions generation holds no translations.
SOURCE_CHOICES = {
    'all': 'All',
    'editions': 'Scholarly',
    'automatic': 'Automatic only',
}

#: The five choices, in the order the owner picked (2026-11-29), once the editions index holds
#: the translations too (translations plan, decision 1).
SOURCE_CHOICES_WITH_TRANSLATIONS = {
    'all': 'All',
    'editions': 'Scholarly',
    'editions_translations': 'Scholarly and translations',
    'translations': 'Translations only',
    'automatic': 'Automatic only',
}


def source_choices(translations_ready: bool) -> Dict[str, str]:
    """The Transcriptions selector's options for this reader: the five above where the open
    editions generation holds the translations (``web/editions_assets.py::translations_served_to``),
    else the three (decision 1). A saved or restored choice that is a translation choice while
    this is False is not among these keys, so callers that validate against it fall back as an
    unknown choice does today."""
    return dict(SOURCE_CHOICES_WITH_TRANSLATIONS if translations_ready else SOURCE_CHOICES)


def sources_tooltip(translations_ready: bool) -> str:
    """The Transcriptions selector's tooltip, matching what it offers (source_choices)."""
    if translations_ready:
        return tr('Search the automatic transcriptions, the scholarly transcriptions '
                  '(FGP and PGP), their translations, or some of them')
    return tr('Search the automatic transcriptions, the scholarly transcriptions '
              '(FGP and PGP), or both')


def english_query_route(query: str, mode: str, *, as_text: bool, catalog_served: bool,
                        current_sources: Optional[str], translations_ready: bool,
                        english_choice: Optional[str] = None) -> str:
    """Where a query typed into a text mode goes (the owner, 2026-11-29). ``'none'``: search it
    as typed -- not a Latin-script query, not a text mode, *as_text* (a notice's own "instead"
    link), the catalogue not served here, or the Transcriptions choice already reading the
    translations (``shared.editions_search.TRANSLATION_SOURCES``). ``'prompt'``: ask the reader
    -- the catalogue records or the translations -- never while *english_choice* already
    answers it. ``'catalog'``: routed to the catalogue, as before the translations existed
    (catalogue plan D6). ``'translations'``: searched as typed, with ``sources`` forced to
    ``translations`` for this run alone. *english_choice*: ``'catalog'`` / ``'translations'``,
    the prompt's own answer -- never asked twice for the same click."""
    from shared.search_box_input import TEXT_MODES, asks_where_to_search_english, is_latin_script_query
    if as_text or mode not in TEXT_MODES or not catalog_served or not is_latin_script_query(query):
        return 'none'
    from shared.editions_search import TRANSLATION_SOURCES
    reads_translations = current_sources in TRANSLATION_SOURCES
    if english_choice == 'translations':
        return 'translations'
    if english_choice == 'catalog':
        return 'catalog'
    if reads_translations:
        return 'none'
    if asks_where_to_search_english(query, text_mode=True, sources=current_sources,
                                    translations_ready=translations_ready, catalog_ready=catalog_served):
        return 'prompt'
    return 'catalog'


#: Modes that read no transcription text: no choice is shown or sent.
NO_SOURCES_MODES = frozenset({'Shelfmark', 'Title', 'Catalog', 'pgp_tags'})

#: What the results say above them when the search read one kind of transcription only (owner,
#: 2026-11-18: a search limited to one kind was easy to mistake for a search of all; 2026-11-29:
#: the two translation choices).
SOURCES_NOTICES = {
    'editions': 'Search restricted to the scholarly transcriptions (FGP and PGP)',
    'editions_translations': 'Search restricted to the scholarly transcriptions and their translations',
    'translations': 'Search restricted to the translations (FGP and PGP)',
    'automatic': 'Search restricted to the automatic transcriptions',
}
#: The notice's button: the same search again, in every transcription.
SEARCH_ALL_SOURCES = 'Search all transcriptions'
#: The class of the Transcriptions selector while it is not on All (web/static/common.css).
NARROWED_CLASS = 'sources-narrowed'


def sources_notice(last_run: Any) -> Optional[str]:
    """The notice over the results of *last_run* (``search_state.last_run``), translated, when
    it read the scholarly or the automatic transcriptions only; None for a search of all of
    them, one that took no choice (a mode reading no text, Lab Mode, a reader they are not
    served to) or no search."""
    if not isinstance(last_run, dict):
        return None
    notice = SOURCES_NOTICES.get(last_run.get('sources'))
    return tr(notice) if notice else None

_SOURCE_NAMES = {
    'automatic': 'Automatic transcription',
    'fgp_edition': 'FGP edition',
    'pgp_edition': 'PGP edition',
    'local': 'My Library',
}

#: A translation's name by its ``edition`` record's ``language`` (editions_search.edition_record):
#: "English Translation" / "Hebrew Translation"; "Translation" for another language or none --
#: never "transcription" (translations plan, decision 3).
_TRANSLATION_LANGUAGE_NAMES = {'English': 'English Translation', 'Hebrew': 'Hebrew Translation'}

#: A credit longer than this is cut on the card (the full credit is in the reading view).
_CREDIT_CHARS = 40


def _credit(edition: Optional[Dict[str, Any]]) -> Optional[str]:
    credit = (edition or {}).get('credit') or {}
    name = credit.get(get_language()) or credit.get('en') or credit.get('he')
    if not name:
        return None
    name = ' '.join(str(name).split())
    return name if len(name) <= _CREDIT_CHARS else name[:_CREDIT_CHARS - 1].rstrip() + '…'


def member_label(member: Dict[str, Any]) -> str:
    """A member's source as the card names it: "PGP edition (Ben-Sasson)", or a translation's,
    by its language: "English Translation (Cohen)" -- never "transcription" (decision 3)."""
    from shared.editions_search import is_translation, source_label
    edition = member.get('edition')
    if is_translation(edition):
        name = tr(_TRANSLATION_LANGUAGE_NAMES.get((edition or {}).get('language'), 'Translation'))
    else:
        name = tr(_SOURCE_NAMES.get(source_label(member), 'Edition'))
    credit = _credit(edition)
    return f'{name} ({credit})' if credit else name


def matched_in(result: Dict[str, Any]) -> Optional[str]:
    """The card's line naming every text of the page that matched -- "Matched in: Automatic
    transcription, PGP edition (Ben-Sasson)" -- for a result found with the scholarly
    transcriptions; None for a today's row, or a page found in its automatic transcription
    alone."""
    members: List[Dict[str, Any]] = result.get('members') or []
    if not members or not any(m.get('edition') for m in members):
        return None
    labels = list(dict.fromkeys(member_label(m) for m in members))
    return f"{tr('Matched in')}: {', '.join(labels)}"


def page_not_identified(result: Dict[str, Any]) -> bool:
    """A scholarly transcription's hit whose page could not be named: its own result, opened
    as the manuscript (never page zero)."""
    return result.get('page_identified') is False


def snippet_is_ltr(result: Dict[str, Any]) -> bool:
    """Does *result*'s card show its snippet left-to-right? A result led by a translation that
    is not Hebrew (English, or a language the record does not name): the page's own text, in
    whatever language, stays right-to-left (translations plan, decision 3)."""
    from shared.editions_search import is_translation
    edition = result.get('edition')
    return bool(is_translation(edition)) and (edition or {}).get('language') != 'Hebrew'


def edition_text(row: Dict[str, Any]) -> Optional[str]:
    """The text of the edition leading *row* (a result or a member) as the sidecar holds it,
    whole -- what the reader sees for that hit, never the page's automatic transcription -- or
    None for automatic text. An edition gone from the sidecar, or changed under the match
    since the search (a restored search after a rebuild: editions_search.edition_unchanged),
    gives the text the row was found in, as far as it kept it, never another text under the
    same version (Codex review of PR #18). Blocking (a sidecar read)."""
    edition = row.get('edition') or {}
    version = edition.get('version')
    if not version:
        return None
    from shared.editions_search import edition_unchanged
    from web.editions_assets import resolver
    resolved = resolver().resolve(version)
    if resolved and resolved.get('original') and edition_unchanged(edition, resolved):
        return resolved['original']
    return row.get('full_text') or row.get('full_text_excerpt') or None


def browse_url(row: Dict[str, Any], meta_mgr) -> Optional[str]:
    """The /browse address of a scholarly transcription's hit (a result led by one, or a
    member): its page when it was identified (sys_id, fl_id, volume_ie, page), else the
    manuscript, never page zero; ``version`` (that edition, chosen before any page or coverage
    filter) and ``span`` (the match in the edition's search text, which the browse page maps
    onto the edition's own characters -- never a phrase guessed again). None without a
    manuscript."""
    from urllib.parse import urlencode
    edition = row.get('edition') or {}
    sys_id = (row.get('display') or {}).get('id') or edition.get('sys_id')
    if not sys_id:
        return None
    params = {'sys_id': sys_id}
    parsed = {}
    if meta_mgr is not None and row.get('page_identified', True) is not False:
        for source in (edition.get('page_uid'), row.get('raw_header')):
            if source:
                try:
                    parsed = meta_mgr.parse_full_id_components(source) or {}
                except Exception:
                    parsed = {}
                if parsed.get('p_num'):
                    break
    if parsed.get('fl_id'):
        params['fl_id'] = parsed['fl_id']
    if parsed.get('ie_id'):
        params['volume_ie'] = parsed['ie_id']
    if parsed.get('p_num'):
        params['page'] = parsed['p_num']
    if edition.get('version'):
        params['version'] = edition['version']
        span = edition.get('span')
        if isinstance(span, (list, tuple)) and len(span) == 2:
            params['span'] = f'{int(span[0])}-{int(span[1])}'
            if edition.get('span_fp'):
                # What the span held when the search read it: the reading page marks it
                # only while it holds the same (a rebuilt edition, same version).
                params['fp'] = edition['span_fp']
    return '/browse?' + urlencode(params)


def other_source_choices(mode: str, run_sources: Optional[str],
                         translations_ready: bool) -> List[Tuple[str, str]]:
    """The reader's other Transcriptions choices, to offer under a narrowed text search
    (*run_sources* not 'all'/None) that found nothing (the owner, 2026-11-29): every choice of
    ``source_choices(translations_ready)`` besides *run_sources* itself, in that dict's order
    ('all' first). None for a *mode* that reads no transcriptions (NO_SOURCES_MODES), a run
    that already read 'all', or a *run_sources* not among today's choices (Lab Mode, or an
    editor's preview no longer served to this reader)."""
    if mode in NO_SOURCES_MODES or not run_sources or run_sources == 'all':
        return []
    choices = source_choices(translations_ready)
    if run_sources not in choices:
        return []
    return [(value, label) for value, label in choices.items() if value != run_sources]


def drop_source_choice(search_state) -> None:
    """Forget the source choice of a restored search -- its last run and every search-within
    step -- for a reader the editions are not served to: what they replay or complete then
    reads the automatic transcriptions only (an editor's preview stays an editor's)."""
    run = getattr(search_state, 'last_run', None)
    if isinstance(run, dict):
        run.pop('sources', None)
    for step in getattr(search_state, 'refinement_chain', None) or []:
        if getattr(step, 'sources', None) is not None:
            step.sources = None


#: The "Matched in" result filter (the owner, 2026-11-29): which kind of text a result's page
#: matched in (shared.editions_search.MATCH_KINDS), a chip beside the other result filters.
#: Shown only over grouped results (shared.editions_search.offers_matched_in) -- no enrichment
#: check needed, unlike the scholarly-transcription filter: the data it reads (sources/members)
#: is on the row already.
MATCHED_IN_FILTER_LABELS = {
    'automatic': 'Automatic transcription',
    'scholarly': 'Scholarly transcription',
    'translation': 'Translation',
}


def matched_in_filter_options() -> List[Tuple[str, str]]:
    """The "Matched in" menu's (value, translated label) pairs: All first, then
    shared.editions_search.MATCH_KINDS' order."""
    from shared.editions_search import MATCH_KINDS
    return [('all', tr('All'))] + [(k, tr(MATCHED_IN_FILTER_LABELS[k])) for k in MATCH_KINDS]


def matched_in_filter_chip_text(mode: Optional[str]) -> str:
    """The chip's text: "Matched in" while off ('all', None, or an unrecognized value),
    "Matched in: <kind>" once a kind is chosen."""
    label = MATCHED_IN_FILTER_LABELS.get(mode)
    return f"{tr('Matched in')}: {tr(label)}" if label else tr('Matched in')


def matched_in_filter_count_note(mode: Optional[str]) -> str:
    """' (Automatic transcription)' / ' (Scholarly transcription)' / ' (Translation)' for the
    count line, where the "Matched in" filter picked a kind; '' for 'all' or an unrecognized
    value (as _scholarly_count_note shows "(Has/No scholarly transcription)")."""
    label = MATCHED_IN_FILTER_LABELS.get(mode)
    return f" ({tr(label)})" if label else ''


def apply_matched_in_filter(results_list, mode: Optional[str]):
    """*results_list* kept to the rows that matched in *mode* (shared.editions_search.matched_in):
    unchanged for 'all', None, or anything not in MATCHED_IN_FILTER_LABELS, and for a list the
    filter is not offered over (a search without editions: its chip is hidden, and a choice kept
    from an earlier search must not hide its rows)."""
    from shared.editions_search import matched_in, offers_matched_in
    if mode not in MATCHED_IN_FILTER_LABELS or not offers_matched_in(results_list):
        return results_list
    return [r for r in results_list if matched_in(r, mode)]


def editions_count_suffix(search_state) -> str:
    """What the count line adds when the scholarly transcriptions were searched: how many
    results matched in one (never "only in one": a capped automatic search cannot know), how
    many matched in a translation (decision 4), and a note when they could not be searched
    this time."""
    from shared.editions_search import results_summary
    rows = search_state.results or []
    parts = []
    if any(isinstance(r, dict) and 'members' in r for r in rows):
        summary = results_summary(rows)
        if summary['with_edition']:
            parts.append(f"{summary['with_edition']} {tr('in scholarly transcriptions')}")
        if summary['with_translation']:
            parts.append(f"{summary['with_translation']} {tr('in translations')}")
    if getattr(search_state, 'editions_skipped', False):
        parts.append(tr('The scholarly transcriptions could not be searched this time'))
    return ''.join(' · ' + p for p in parts)
