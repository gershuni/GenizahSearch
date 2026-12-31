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

#: The five choices, in their display order, once the editions index holds
#: the translations too.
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


#: Modes that read no transcription text: no choice is shown or sent.
NO_SOURCES_MODES = frozenset({'Shelfmark', 'Title', 'Catalog', 'pgp_tags'})

#: What the results say above them when the search read one kind of transcription only (a search
#: limited to one kind was easy to mistake for a search of all; includes the two translation
#: choices).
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
    if not edition and names_automatic_texts(member):
        from shared.new_readings import matched_texts
        return ', '.join(matched_texts(member))
    if is_translation(edition):
        name = tr(_TRANSLATION_LANGUAGE_NAMES.get((edition or {}).get('language'), 'Translation'))
    else:
        name = tr(_SOURCE_NAMES.get(source_label(member), 'Edition'))
    credit = _credit(edition)
    return f'{name} ({credit})' if credit else name


def names_automatic_texts(row: Dict[str, Any]) -> bool:
    """Is this automatic row's own transcription named (MiDRASH-Dicta, MiDRASH-v0.8), there being
    two: while the second is searched (shared/new_readings.py), or on a row that knows."""
    from shared.new_readings import open_readings
    if 'reading' in row:
        return True
    return ((row.get('display') or {}).get('source') in ('V0.8', 'V0.7') and 'metadata_only' not in row
            and not row.get('catalogue') and open_readings() is not None)


def matched_members(result: Dict[str, Any]) -> List[Dict[str, Any]]:
    """The texts of the page that matched: a grouped result's members, else the row itself."""
    return result.get('members') or [result]


def matched_source_names(result: Dict[str, Any]) -> List[str]:
    """Every text the result matched in, named as the version chooser names it."""
    from shared.editions_search import is_translation
    from shared.new_readings import matched_texts
    from shared.transcription_credits import shown_source_name
    names: List[str] = []
    for m in matched_members(result):
        edition = m.get('edition')
        if edition and is_translation(edition):
            fgp = 'FGP ' if str(edition.get('kind')).lower() == 'fgp' else ''
            names.append(' '.join(f"{fgp}{edition.get('language') or ''} {tr('Translation')}".split()))
        elif edition:
            names.append(str(edition.get('kind') or '').upper())
        elif names_automatic_texts(m):
            names += matched_texts(m)
        else:
            names.append(shown_source_name((m.get('display') or {}).get('source')))
    return [n for n in dict.fromkeys(names) if n]


def shown_text_name(result: Dict[str, Any]) -> str:
    """The text a result's own card and copy are from: "FGP edition (credit)", "MiDRASH-Dicta";
    '' for a catalogue row."""
    from shared.transcription_credits import READING_SOURCES, shown_source_name
    if result.get('edition'):
        return member_label(result)
    source = (result.get('display') or {}).get('source')
    return shown_source_name(source) if source in ('V0.7', 'V0.8', *READING_SOURCES) else ''


def matched_in(result: Dict[str, Any]) -> Optional[str]:
    """The card's line naming every text of the page that matched -- "Matched in: Automatic
    transcription, PGP edition (Ben-Sasson)" -- for a result found with the scholarly
    transcriptions, or while there are two automatic ones; None for any other row, or a page
    found in its automatic transcription alone."""
    members = matched_members(result)
    if not any(m.get('edition') or names_automatic_texts(m) for m in members):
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
    same version. Blocking (a sidecar read)."""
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


def browse_url(row: Dict[str, Any], meta_mgr, result: Optional[Dict[str, Any]] = None) -> Optional[str]:
    """The /browse address of a scholarly transcription's hit (a result led by one, or a
    member): its page when it was identified (sys_id, fl_id, volume_ie, page), else the
    manuscript, never page zero; ``version`` (that edition, chosen before any page or coverage
    filter) and ``span`` (the match in the edition's search text, which the browse page maps
    onto the edition's own characters -- never a phrase guessed again). None without a
    manuscript. A member of *result* from the manuscript's other record (shared/same_manuscript.py: it has no
    pages, so the hit has none) opens on the result's page, where the automatic text has the words too."""
    from urllib.parse import urlencode
    from shared.same_manuscript import listed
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
    found_on = (result or {}).get('display') or {}
    if (meta_mgr is not None and found_on.get('id') and listed().get(str(sys_id)) == str(found_on['id'])
            and not result.get('edition') and result.get('raw_header')):
        params['sys_id'] = found_on['id']
        try:
            parsed = meta_mgr.parse_full_id_components(result['raw_header']) or {}
        except Exception:
            parsed = {}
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
    (*run_sources* not 'all'/None) that found nothing: every choice of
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


#: The "Matched in" result filter: which kind of text a result's page
#: matched in (shared.editions_search.MATCH_KINDS), a chip beside the other result filters.
#: Shown only over grouped results (shared.editions_search.offers_matched_in) -- no enrichment
#: check needed, unlike the scholarly-transcription filter: the data it reads (sources/members)
#: is on the row already.
MATCHED_IN_FILTER_LABELS = {
    'automatic': 'Automatic transcription',
    'scholarly': 'Scholarly transcription',
    'translation': 'Translation',
}


def matched_in_filter_label(mode: Optional[str]) -> str:
    """A filter value's name in the page's language; '' for 'all' or an unrecognized one."""
    if mode in MATCHED_IN_FILTER_LABELS:
        return tr(MATCHED_IN_FILTER_LABELS[mode])
    from shared import new_readings
    if mode not in new_readings.filter_values():
        return ''
    since = new_readings.filter_since(mode)
    if since is None:
        return tr('New results only')
    return tr('New results since {month}').format(month=new_readings.month_name(since, get_language()))


def _matched_in_values() -> Tuple[str, ...]:
    """The menu's values: the kinds of text where the scholarly transcriptions are searched, and
    the new results where a second automatic transcription is (shared/new_readings.py)."""
    from shared.editions_search import MATCH_KINDS
    from shared.new_readings import filter_values
    return filter_values() + tuple(MATCH_KINDS)


def matched_in_filter_name() -> str:
    """The chip's name while off, by what it chooses."""
    from shared.new_readings import filter_values
    return tr('Matched in') + (' / ' + tr("What's new") if filter_values() else '')


def render_reading_note(result: Dict[str, Any]) -> None:
    """The card's line on a new result (shared/new_readings.py::is_new), with the month its text
    was added."""
    from nicegui import ui
    from shared.new_readings import is_new, month_name, row_reading
    if is_new(result):
        reading = row_reading(result)
        ui.label(f"{tr('New result')} · {month_name(reading['added'], get_language())}").classes(
            'text-xs font-semibold result-new-reading').style('color: var(--q-positive);')


def matched_in_filter_options() -> List[Tuple[str, str]]:
    """The "Matched in" menu's (value, translated label) pairs: All first, then
    shared.editions_search.MATCH_KINDS' order."""
    return [('all', tr('All'))] + [(k, matched_in_filter_label(k)) for k in _matched_in_values()]


def matched_in_filter_chip_text(mode: Optional[str]) -> str:
    """The chip's text: "Matched in" while off ('all', None, or an unrecognized value),
    "Matched in: <kind>" once a kind is chosen."""
    label = matched_in_filter_label(mode)
    return f'{matched_in_filter_name()}: {label}' if label else matched_in_filter_name()


def matched_in_filter_count_note(mode: Optional[str]) -> str:
    """' (Automatic transcription)' / ' (Scholarly transcription)' / ' (Translation)' for the
    count line, where the "Matched in" filter picked a kind; '' for 'all' or an unrecognized
    value (as _scholarly_count_note shows "(Has/No scholarly transcription)")."""
    label = matched_in_filter_label(mode)
    return f' ({label})' if label else ''


def apply_matched_in_filter(results_list, mode: Optional[str]):
    """*results_list* kept to the rows that matched in *mode* (shared.editions_search.matched_in):
    unchanged for 'all', None, or anything not in MATCHED_IN_FILTER_LABELS, and for a list the
    filter is not offered over (a search without editions: its chip is hidden, and a choice kept
    from an earlier search must not hide its rows)."""
    from shared.editions_search import matched_in, offers_matched_in
    if not matched_in_filter_label(mode) or not offers_matched_in(results_list):
        return results_list
    return [r for r in results_list if matched_in(r, mode)]


def editions_count_suffix(search_state) -> str:
    """What the count line adds when the scholarly transcriptions were searched: how many
    results matched in one (never "only in one": a capped automatic search cannot know), how
    many matched in a translation (decision 4), and a note when they could not be searched
    this time."""
    from shared.editions_search import results_summary
    from shared.new_readings import is_new
    rows = search_state.results or []
    parts = []
    new = sum(1 for r in rows if isinstance(r, dict) and is_new(r))
    if new:
        parts.append(f"{new} {tr('new')}")
    if any(isinstance(r, dict) and 'members' in r for r in rows):
        summary = results_summary(rows)
        if summary['with_edition']:
            parts.append(f"{summary['with_edition']} {tr('in scholarly transcriptions')}")
        if summary['with_translation']:
            parts.append(f"{summary['with_translation']} {tr('in translations')}")
    if getattr(search_state, 'editions_skipped', False):
        parts.append(tr('The scholarly transcriptions could not be searched this time'))
    return ''.join(' · ' + p for p in parts)
