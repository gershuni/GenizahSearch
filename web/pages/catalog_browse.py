# -*- coding: utf-8 -*-
"""
Browse by Identification (/catalog-browse): the catalogue's manuscripts by what they are.

An address with nothing chosen is the start page (``web/pages/catalog_start.py``): the card of
filters, and what to begin with. Whatever is chosen there goes to a list, an address of its own.

A list has the card over it, which narrows it (the words of the description, library, PGP, scholarly
transcription, manuscript features), and beside it the column: the domain, author and work
(``catalog_filters.py``). The manuscripts themselves, in three views, with a box to tick each, are
``catalog_rows.py``; which are ticked ``catalog_selection.py`` and what is done with them
``catalog_chosen.py``; the window that goes through them ``catalog_window.py``. Here are the filters, the address they live in, and what is read.
A list whose last filter is taken away goes back to the start page; ``?all=1`` is the whole list.

Browse opened from a list has a bar to the manuscripts beside it and back to it (``results_trail.py``);
the list is then at the manuscript the reader was at, with the same ones ticked.
"""

from nicegui import ui, run
from web.safe_storage import get_persisted_session_uuid, opened_by_tour, safe_user_get, safe_user_set
from web.language_address import PARAM as LANGUAGE_PARAM
from web.whats_new import ALL_PARAM, LOOK_PARAM, SINCE_PARAM, TOUR_PARAM
from web.translations import tr, is_rtl, get_language
from web.components.option_help import help_link
from web.components.typography import h1
from shared.catalog_criteria import clean_criteria, criteria_from_params, criteria_to_params
from shared.fjms_service import get_fjms_service, resolve_library_sys_ids
from web.components.choice import Choice, choice_button, say
from web.components.criteria_panel import CriteriaControl, drop_unsupported
from web.components.results_trail import keep_trail
from web.feature_flags import WEB_PUZZLE_ENABLED
from web.pages import catalog_chosen, catalog_row_menu, catalog_selection, catalog_start, catalog_window
from web.pages.browse_start import START_OVER
from web.pages.catalog_filters import (
    CARD_JS, Chip, EDITION_STATES, PGP_STATES, TEXT_MODES, DomainTree, ResultsLine, add_words, domains_now,
    draw_chips, library_chip, library_words, list_name, list_title, named_chip, state_chip, word_chips,
)
from web.pages.catalog_rows import (
    BROWSE_ICON, COUNTED, ManuscriptList, ViewSwitch, name_domains, read_counts, read_rows, trail_items,
)
from shared.title_filter import PHRASE, WORD_MODES_HINT
from shared.browse_map_utils import LIBRARY_CODES, get_library_display, sanitize_library_codes, library_codes_with_manuscripts

import asyncio
import logging
import threading

logger = logging.getLogger(__name__)

PAGE_SIZE = 50
# How much of the list Browse's bar goes through: this many before the page shown, and this many from
# its first on.
TRAIL_BEFORE, TRAIL_ON = 200, 300
# How much of each text the Excel file has.
EXCEL_TEXT_CHARS = 1_000

# The page's own address parameters; every other one is a criterion
# (shared/catalog_criteria.py) or is reported as not understood.
_PAGE_PARAMS = frozenset({'domain', 'author', 'work', 'page', 'text_phrase', 'text_all', 'text_any',
                          'text_not', 'library', 'pgp', 'editions', 'all', LANGUAGE_PARAM, TOUR_PARAM, SINCE_PARAM,
                          ALL_PARAM, LOOK_PARAM})
# Parameters that links from elsewhere add (analytics), never reported.
_IGNORED_PARAM_PREFIXES = ('utm_', 'fbclid', 'gclid', 'ref', '_')


def criteria_from_address(params) -> tuple[dict, list]:
    """The criteria a /catalog-browse address carries, and the names of the
    parameters dropped: unknown ones and malformed values (§6.4, "dropped
    and the page says so")."""
    params = {str(k): str(v) for k, v in dict(params or {}).items()}
    criteria, problems = criteria_from_params(params)
    dropped = [key for key, _msg in problems]
    from shared.catalog_criteria import CRITERIA_KEYS
    for name in params:
        if (name not in _PAGE_PARAMS and name not in CRITERIA_KEYS
                and not name.startswith(_IGNORED_PARAM_PREFIXES)):
            dropped.append(name)
    return criteria, list(dict.fromkeys(dropped))


# The address's words for the two "has it" filters, and the states they set.
_PGP_WORDS = {'yes': 'has_pgp', 'no': 'no_pgp'}
_EDITION_WORDS = {'yes': 'has_edition', 'no': 'no_edition'}


def availability_from_address(params) -> tuple[dict, list]:
    """The library, PGP and scholarly transcription filters a /catalog-browse address carries
    (``library=CUL,JTS`` shows only those libraries; ``pgp=yes|no``; ``editions=yes|no``), and
    the names of those it could not read. A filter the address does not name is not in the
    dict: the reader's own saved choice then stands."""
    params = {str(k): str(v) for k, v in dict(params or {}).items()}
    found, dropped = {}, []
    if 'library' in params:
        asked = [code.strip() for code in params['library'].split(',') if code.strip()]
        known = sanitize_library_codes(asked)
        if known:
            found['library'] = known
        if not known or len(known) != len(asked):
            dropped.append('library')
    for name, words in (('pgp', _PGP_WORDS), ('editions', _EDITION_WORDS)):
        if name in params:
            state = words.get(params[name].strip().lower())
            if state:
                found[name] = state
            else:
                dropped.append(name)
    return found, dropped


def availability_to_query(libraries, library_mode, pgp_state, editions_state) -> list:
    """The address parameters for those filters. Hidden libraries are not in the address: they
    are the reader's own saved choice, and stay it."""
    from urllib.parse import quote
    query = []
    if library_mode == 'show_only' and libraries:
        query.append(f"library={quote(','.join(libraries), safe=',')}")
    for name, words, state in (('pgp', _PGP_WORDS, pgp_state), ('editions', _EDITION_WORDS, editions_state)):
        query.extend(f'{name}={word}' for word, meant in words.items() if meant == state)
    return query


def words_to_query(words, phrases) -> list:
    """The address parameters of the description's words: ``text_phrase`` once for each phrase, which
    may hold a comma; ``text_all``, ``text_any`` and ``text_not`` with commas between the words."""
    from urllib.parse import quote
    query = [f"text_phrase={quote(phrase, safe='')}" for phrase in phrases]
    for name, terms in (('text_all', [t for t in words['all'] if t not in phrases]),
                        ('text_any', words['any']), ('text_not', words['not'])):
        if terms:
            query.append(f"{name}={quote(','.join(terms), safe='')}")
    return query


def criteria_to_query(criteria) -> list:
    """The address parameters ('name=value', values quoted) for *criteria*."""
    from urllib.parse import quote
    return [f"{name}={quote(value, safe=',:!.')}"
            for name, value in criteria_to_params(criteria).items()]

# ── Corpus-wide PGP / scholarly-transcription membership sets ──────
# Static per process (refresh on restart after a data update). Computed once,
# lazily, under a lock, then shared read-only across all users / requests so the
# catalog filters can intersect them against the full result set before
# pagination. Heavy DB reads — NEVER recompute per request.
#
# Both sets are published as ONE tuple sentinel: a second worker
# must never observe ``pgp`` set while ``edition`` is still ``None`` (that would
# silently drop an active Editions filter). A single-slot publish has no partial
# window.
_FILTER_SETS = {'value': None}  # None or (pgp_link_sys_ids, edition_sys_ids)
_FILTER_SETS_LOCK = threading.Lock()


def _get_filter_sets():
    """Return ``(pgp_link_sys_ids, edition_sys_ids)`` (both sets).

    ``pgp_link_sys_ids`` = "has PGP info" link presence (same signal as the PGP
    badge). ``edition_sys_ids`` = PGP ``%Edition%`` ∪ FGP ``Digital Edition``
    (editions only; honors the ``WEB_FGP_ENABLED`` kill switch). Must be called
    from a worker thread (``run.io_bound``) — the first call runs DB queries.
    """
    cached = _FILTER_SETS['value']
    if cached is not None:
        return cached
    with _FILTER_SETS_LOCK:
        cached = _FILTER_SETS['value']
        if cached is None:
            from shared.document_service import (
                get_all_pgp_link_sys_ids,
                get_sys_ids_with_editions,
            )
            from shared.fgp_service import get_sys_ids_with_fgp_editions
            from web.feature_flags import web_fgp_enabled
            pgp = get_all_pgp_link_sys_ids()
            edition = set(get_sys_ids_with_editions())  # PGP %Edition%
            if web_fgp_enabled():
                edition |= get_sys_ids_with_fgp_editions()  # FGP Digital Edition
            cached = (pgp, edition)
            _FILTER_SETS['value'] = cached  # single atomic publish
            logger.info(
                "catalog_browse filter sets: pgp=%d edition=%d",
                len(pgp), len(edition),
            )
    return cached


def _corpus_sys_ids(app_state):
    """The corpus for Catalog Browse, as a callable the service calls:
    MetadataManager.corpus_sys_ids waits for libraries.csv and raises
    FilterUnavailable rather than return part of it. None (no metadata
    manager yet) lists the catalogued manuscripts only, as before."""
    return getattr(getattr(app_state, 'meta_mgr', None), 'corpus_sys_ids', None)


def _app_state_for_universe():
    from web.state import state as _state
    return _state


def create_catalog_browse_page(
    initial_domain: str = None,
    initial_author: str = None,
    initial_work: str = None,
    initial_page: int = None,
    initial_text_phrases: list = None,
    initial_text_all: str = None,
    initial_text_any: str = None,
    initial_text_not: str = None,
    initial_criteria: dict = None,
    address_problems: list = None,
    initial_availability: dict = None,
    whole_list: bool = False,
):
    """Create the page: the start page when the address chooses nothing, else the list it describes
    (``whole_list``: every manuscript, the address's ``all=1``).

    ``initial_criteria``: the catalogue criteria of the address
    (``criteria_from_address``); ``address_problems`` the parameters it
    dropped, which the page names in a notice. ``initial_availability``: its library, PGP and
    scholarly transcription filters (``availability_from_address``), which for this page come
    before the reader's saved ones and are not saved over them. ``initial_text_phrases``: its
    ``text_phrase`` parameters, each a phrase of the catalogue's description."""

    fjms = get_fjms_service(thread_safe=True)
    lang = get_language()
    rtl = is_rtl()
    # update_url runs at the end of a refresh, and a refresh started by a chip's
    # remove button runs in that button's context -- which render_chips() has
    # just deleted, so ui.run_javascript raised there and the address and the
    # saved filters kept the removed filter. The page's own client never goes.
    page_client = ui.context.client

    # Nothing chosen: the start page. Parameters that were not understood choose nothing.
    starting = not (whole_list or (initial_page or 1) > 1 or any([
        initial_domain, initial_author, initial_work, initial_text_phrases, initial_text_all, initial_text_any,
        initial_text_not, initial_criteria, initial_availability]))

    # ── State ──────────────────────────────────────────────────────
    current_domain = {'value': initial_domain}
    current_author = {'value': initial_author}
    current_work = {'value': initial_work}
    # Parse comma-separated text filter URL params
    _parse_csv = lambda s: [t.strip() for t in s.split(',') if t.strip()] if s else []
    current_text_phrases = {'value': [p.strip() for p in initial_text_phrases or [] if p.strip()]}
    # AND terms, the phrases among them (catalog_filters.add_words)
    current_text_all = {'value': list(dict.fromkeys(current_text_phrases['value'] + _parse_csv(initial_text_all)))}
    current_text_any = {'value': _parse_csv(initial_text_any)}  # OR terms
    current_text_not = {'value': _parse_csv(initial_text_not)}  # NOT terms
    description_words = {'all': current_text_all['value'], 'any': current_text_any['value'],
                         'not': current_text_not['value']}
    current_page = {'value': (initial_page or 1)}
    # Catalogue criteria (shared/catalog_criteria.py): the "Manuscript
    # features" panel, the period of copy among them.
    current_criteria = {'value': clean_criteria(initial_criteria, strict=False)[0]}
    # Availability filters — 3-state, persisted via safe_storage.
    # Clamp persisted values to the known set so a stale/corrupted entry degrades
    # to 'all' instead of crashing or filtering unexpectedly.
    _pgp0 = safe_user_get('catalog_pgp_filter', 'all')
    _ed0 = safe_user_get('catalog_editions_filter', 'all')
    current_pgp_filter = {'value': _pgp0 if _pgp0 in ('all', 'has_pgp', 'no_pgp') else 'all'}
    current_editions_filter = {'value': _ed0 if _ed0 in ('all', 'has_edition', 'no_edition') else 'all'}
    # Library filter — dual-mode (Show-only / Hide).
    # Persisted as {'mode','codes'} dict; legacy plain-list migrates to Show-only.
    # Three-branch migration matching search.py restore path.
    _lib_raw = safe_user_get('catalog_library_filter', [])
    if isinstance(_lib_raw, list):
        # Legacy migration: plain list -> Show-only (v8.3.0 plain-list values).
        _lib_codes0 = sanitize_library_codes(_lib_raw)
        if _lib_codes0:
            _cat_library_mode = 'show_only'
        else:
            _cat_library_mode = 'hide'
            _lib_codes0 = []
    elif isinstance(_lib_raw, dict):
        # New dict shape: read mode + codes, validate mode.
        _cat_library_mode = _lib_raw.get('mode', 'hide')
        if _cat_library_mode not in ('show_only', 'hide'):
            _cat_library_mode = 'hide'
        _lib_codes0 = sanitize_library_codes(_lib_raw.get('codes'))
        # Normalize show_only+empty to hide.
        if _cat_library_mode == 'show_only' and not _lib_codes0:
            _cat_library_mode = 'hide'
    else:
        # Fresh/absent/garbage: default Hide, empty set (show all).
        _cat_library_mode = 'hide'
        _lib_codes0 = []
    _asked = initial_availability or {}
    if _asked.get('library'):
        _cat_library_mode, _lib_codes0 = 'show_only', list(_asked['library'])
    current_pgp_filter['value'] = _asked.get('pgp', current_pgp_filter['value'])
    current_editions_filter['value'] = _asked.get('editions', current_editions_filter['value'])
    current_library_filter = {'value': _lib_codes0}
    current_library_mode = {'value': _cat_library_mode}
    # True full-set facet counts: refreshed alongside fetch_results.
    # Always from fjms.get_browse_library_facets(...) — NEVER page-local counts.
    current_library_facets = {'value': {}}

    # Programmatic select updates during bootstrap can emit the same change
    # events as a visitor selection. Until the initial URL/session state has
    # produced its first result set, ignore those synthetic events. A serial
    # also prevents a slower, older request from repainting over newer filters.
    initial_load_complete = {'value': False}
    is_tours_load = opened_by_tour()
    refresh_serial = {'value': 0}

    # Cached lists for cross-filtering
    authors_list = {'data': []}
    works_list = {'data': []}

    # UI element references (assigned during layout build)
    listed = {'ref': None}          # the manuscripts (catalog_rows.ManuscriptList); None on the start page
    list_total = {'value': 0}
    window = {'ref': None}          # the window over the list (catalog_window.WindowHost), while it is open
    tab = {'id': None}              # this tab's code, which its selection is kept under
    titles = {}                     # sys_id -> what it is, for the panel of the selected (read_titles)
    start_page = {'ref': None}      # catalog_start.StartPage; None on a list
    chips_container = {'ref': None}
    pagination_container = {'ref': None}
    author_select_ref = {'ref': None}
    work_select_ref = {'ref': None}
    results_line = {'ref': None}
    domain_tree = {'ref': None}
    text_mode_ref = {'ref': None}
    text_input_ref = {'ref': None}
    availability_choices = []       # the PGP and the transcription button (web/components/choice.py)
    library_filter_btn_ref = {'ref': None}  # opens _open_library_filter_dialog()
    criteria_control = {'ref': None}
    uncatalogued_label_ref = {'ref': None}

    def _drop_unavailable_criteria(criteria: dict) -> dict:
        """*criteria* without those the open file is KNOWN not to answer (a
        5.0.0 file, rule 9), with a notice when that drops something."""
        kept, dropped = drop_unsupported(criteria, fjms)
        if dropped:
            ui.notify(tr('Some criteria were removed: this catalogue data is not available '
                         'on this site yet.'), type='warning')
        return kept

    current_criteria['value'] = _drop_unavailable_criteria(current_criteria['value'])
    if address_problems:
        ui.notify(tr('Some parts of the address were not understood and were ignored: {names}')
                  .format(names=', '.join(address_problems)), type='warning')

    # ── The address ────────────────────────────────────────────────
    def list_query(*, paged: bool = True) -> str:
        """The list of these filters, as its address after the path; ``paged``: at the page shown."""
        from urllib.parse import quote
        params = [f"{name}={quote(str(chosen['value']), safe='')}" for name, chosen in (
            ('domain', current_domain), ('author', current_author), ('work', current_work)) if chosen['value']]
        params.extend(words_to_query(description_words, current_text_phrases['value']))
        params.extend(availability_to_query(current_library_filter['value'], current_library_mode['value'],
                                            current_pgp_filter['value'], current_editions_filter['value']))
        params.extend(criteria_to_query(current_criteria['value']))
        if paged and current_page['value'] > 1:
            params.append(f"page={current_page['value']}")
        return '?' + ('&'.join(params) or catalog_start.WHOLE_LIST)

    def update_url(of_tour: bool = False):
        """The browser's address says the list shown (no reload). The tab keeps it, to open here again,
        and the browser keeps the start page's way back to it: not of one that a tour of What's New opened."""
        query = list_query()
        script = f"history.replaceState(null, '', '{catalog_start.PATH}{query}');"
        keeps = not of_tour
        if keeps:
            script += catalog_start.here_js(query)
        chips = _chips()
        if chips and keeps:
            script += catalog_start.remember_js(query, list_name(chips), lang)
        page_client.run_javascript(script)

    def _anything_on() -> bool:
        return _has_active_filters() or current_pgp_filter['value'] != 'all' or current_editions_filter['value'] != 'all'

    async def filters_changed(*, chose: bool = True):
        """A choice made (``chose``) or taken back. A list is read again from its first page, and
        the authors and the works it can still be narrowed to; with nothing left on, the start page.
        The start page goes to the list of what was chosen, and counts again what a choice taken
        back leaves."""
        current_page['value'] = 1
        if starting:
            if chose:
                ui.navigate.to(catalog_start.PATH + list_query())
                return
            show_filters()
            await show_numbers()
        elif not _anything_on():
            page_client.run_javascript(catalog_start.FORGET_JS)
            ui.navigate.to(catalog_start.PATH)
            return
        else:
            await refresh_results()
        await fetch_authors()
        await fetch_works()

    # ── Data fetch helpers ─────────────────────────────────────────
    def _narrowing() -> dict:
        """The filters that are on, but for the domain, the author and the work. Copies: a chip's
        removal changes the lists while a thread reads them."""
        return {
            'text_all': list(current_text_all['value']) or None,
            'text_any': list(current_text_any['value']) or None,
            'text_not': list(current_text_not['value']) or None,
            'pgp_state': current_pgp_filter['value'], 'ed_state': current_editions_filter['value'],
            'library_codes': list(current_library_filter['value']) or None,
            'library_mode': current_library_mode['value'],
            'criteria': dict(current_criteria['value']) or None,
        }

    def _narrowing_blocking(pgp_state, ed_state, library_codes, library_mode, **filters) -> dict:
        """``_narrowing()`` as the catalogue's service takes it. The whole corpus is with it, the
        manuscripts with no catalogue record too: waits for libraries.csv, and raises
        FilterUnavailable rather than list part of it."""
        from web.state import state as _state
        return {**filters, **_availability_blocking(pgp_state, ed_state, library_codes, library_mode),
                'universe': _corpus_sys_ids(_state)}

    async def _names_of(kept: dict, read, *chosen):
        """The authors or the works that the filters leave, each with the number that choosing it
        lists: into *kept*, and True, when they are other than those it has. ``read(*chosen,
        **filters)``; *chosen*: the choices that they follow, and last the one made among them."""
        *follow, own = chosen
        kept['asking'] = asked = (follow, _narrowing())
        if asked == kept.get('asked'):
            return False

        def names_blocking():
            return read(*follow, chosen=own, **_narrowing_blocking(**asked[1]))

        try:
            data = await run.io_bound(names_blocking)
        except Exception:
            logger.warning('catalog_browse: the names to choose from were not read', exc_info=True)
            return False
        if data is None or kept['asking'] != asked:
            return False    # cancelled, app stopping, or asked again since: keep the list
        kept.update(data=data, asked=asked)
        return True

    async def fetch_authors():
        """The authors to choose from, under the filters that are on."""
        if await _names_of(authors_list, fjms.get_browse_authors, current_domain['value'], current_author['value']):
            _update_author_options()

    async def fetch_works():
        """The works to choose from, under the filters that are on and the author chosen."""
        if await _names_of(works_list, fjms.get_browse_works, current_domain['value'], current_author['value'],
                           current_work['value']):
            _update_work_options()

    def _update_author_options():
        """Update the author select options from cached data."""
        sel = author_select_ref['ref']
        if not sel:
            return
        options = {}
        for a in authors_list['data']:
            # v5+: person_id based; legacy: eng_desc is AuthorText
            key = str(a.get('person_id')) if a.get('person_id') is not None else a.get('eng_desc', '')
            if lang == 'he':
                display = a.get('heb_desc', '') or a.get('eng_desc', '')
            else:
                display = a.get('eng_desc', '') or a.get('heb_desc', '')
            if key and display:
                options[key] = f"{display}  ({a['count']:,})"
        sel.options = options
        sel.update()

    def _update_work_options():
        """Update the work select options from cached data."""
        sel = work_select_ref['ref']
        if not sel:
            return
        options = {}
        for w in works_list['data']:
            # v5+: title_id based; legacy: org_title is Title
            key = str(w.get('title_id')) if w.get('title_id') is not None else w.get('org_title', '')
            if lang == 'he':
                display = w.get('org_title', '') or w.get('eng_title', '')
            else:
                display = w.get('eng_title', '') or w.get('org_title', '')
            if key and display:
                options[key] = f"{display}  ({w['count']:,})"
        sel.options = options
        sel.update()

    def _fetch_results_blocking(offset, domain, author, work, narrowing):
        """Blocking browse fetch (runs in io_bound), so the count and the pages are of the FULL
        filtered set, the manuscripts with no catalogue record after the catalogued ones. With the
        page (``results``), the part of the list around it that Browse's bar goes through (``around``,
        from the place ``start`` on): reading ten pages takes no longer than reading one."""
        start = max(0, offset - TRAIL_BEFORE)
        data = fjms.get_browse_results(domain, author, work, start, offset - start + TRAIL_ON,
                                       **_narrowing_blocking(**narrowing))
        around = data['results']
        return {**data, 'around': around, 'start': start, 'results': around[offset - start:][:PAGE_SIZE]}

    def _ids_blocking(domain, author, work, narrowing) -> list:
        """Every manuscript of the list."""
        return fjms.get_browse_sys_ids(domain=domain, author=author, work=work, **_narrowing_blocking(**narrowing))

    def _availability_blocking(pgp_state, ed_state, library_codes, library_mode) -> dict:
        """What get_browse_results is asked for the PGP, transcription and library filters. Resolves
        the corpus-wide PGP/edition sets (cached) and the selected libraries' sys_ids (O(255K)) only
        for a filter that is on: call it off the event loop."""
        from web.state import state as _state
        pgp_on, ed_on = pgp_state in ('has_pgp', 'no_pgp'), ed_state in ('has_edition', 'no_edition')
        pgp_ids, ed_ids = _get_filter_sets() if pgp_on or ed_on else (None, None)
        # An empty set passes None (fail-open), never set().
        lib_sys_ids = (resolve_library_sys_ids(library_codes, _state.meta_mgr) or None) if library_codes else None
        return {
            'pgp_filter': pgp_state if pgp_on else None, 'pgp_sys_ids': pgp_ids if pgp_on else None,
            'editions_filter': ed_state if ed_on else None, 'edition_sys_ids': ed_ids if ed_on else None,
            'library_codes': library_codes or None, 'library_sys_ids': lib_sys_ids, 'library_mode': library_mode,
        }

    async def fetch_results():
        """Fetch paginated browse results for current filters."""
        offset = (current_page['value'] - 1) * PAGE_SIZE
        data = await run.io_bound(
            _fetch_results_blocking,
            offset,
            current_domain['value'],
            current_author['value'],
            current_work['value'],
            _narrowing(),
        )
        return data

    def _fetch_library_facets_blocking(
        domain, author, work,
        text_all, text_any, text_not, pgp_state, ed_state, criteria=None,
    ):
        """Fetch TRUE full-set library facet counts. Runs in io_bound.

        ALWAYS from fjms.get_browse_library_facets — NEVER page-local counts.
        The library filter is intentionally excluded so ALL library options show their
        full-corpus counts (not the post-library-filter counts).
        Falls back to {} on any error; the dialog renders without counts in that case.
        """
        pgp_ids = ed_ids = None
        if pgp_state in ('has_pgp', 'no_pgp') or ed_state in ('has_edition', 'no_edition'):
            pgp_ids, ed_ids = _get_filter_sets()
        try:
            from web.state import state as _state
            return fjms.get_browse_library_facets(
                domain=domain,
                author=author,
                work=work,
                text_all=text_all,
                text_any=text_any,
                text_not=text_not,
                pgp_filter=(pgp_state if pgp_state in ('has_pgp', 'no_pgp') else None),
                pgp_sys_ids=(pgp_ids if pgp_state in ('has_pgp', 'no_pgp') else None),
                editions_filter=(ed_state if ed_state in ('has_edition', 'no_edition') else None),
                edition_sys_ids=(ed_ids if ed_state in ('has_edition', 'no_edition') else None),
                # Pass the FULL-CORPUS callable (a bound method) — NOT a page-local dict.
                # This ensures off-page libraries are counted correctly.
                # Guard: if meta_mgr is None (startup race before MetadataManager is ready),
                # pass None so get_browse_library_facets returns {} gracefully.
                sys_id_to_library=(_state.meta_mgr.get_library_for_id
                                   if _state.meta_mgr else None),
                criteria=criteria,
                universe=_corpus_sys_ids(_state),
            )
        except Exception as e:
            logger.warning("catalog_browse: facet fetch failed: %s", e)
            return {}

    def _read_rows_blocking(results, chosen_domain='', kept=None, **detail):
        """What the list says of each of *results* (catalog_rows.read_rows, *detail* too). ``kept``: what
        Browse's bar is to have (``_trail_of``). Runs in io_bound."""
        from web.components.shelfmark_tree_picker import _best_texts, _page_count, _page_texts
        from web.state import state
        trail = None
        if kept:
            around, first, of_the_list = kept
            token = keep_trail(trail_items(around, lang, state.meta_mgr), source='catalog', **of_the_list)
            trail = token and (token, first)
        name_domains(results, fjms)
        return read_rows(results, lang, domain_name=domain_tree['ref'].name, chosen_domain=chosen_domain,
                         meta_mgr=state.meta_mgr, page_count=_page_count(), page_texts=_page_texts(),
                         counts=read_counts([r['sys_id'] for r in results], fjms), trail=trail, **{'best': _best_texts(), **detail})

    def _trail_of(data) -> tuple:
        """What Browse's bar has of the list read: the manuscripts around this page, the place of the page
        among them, and what the list is."""
        first = (current_page['value'] - 1) * PAGE_SIZE
        return data.get('around') or [], first - data.get('start', first), dict(
            owner=get_persisted_session_uuid(), name=title_of_list(), start=data.get('start', first),
            total=data.get('total', 0), back=catalog_start.PATH + list_query(paged=False), page_size=PAGE_SIZE)

    # ── Refresh results table ──────────────────────────────────────
    async def refresh_results():
        """Refresh the results table and pagination based on current filters."""
        refresh_serial['value'] += 1
        this_refresh = refresh_serial['value']
        of_tour = is_tours_load()     # also if the reader acts while the list is read
        ui.run_javascript('window.__showLoadingBar && window.__showLoadingBar()')
        results_line['ref'].busy(True)
        show_filters()     # the choice is on its button and its chip at once, before the list is read

        try:
            data = await fetch_results()
        except Exception as e:
            # Rule 9: a list that could not be read is an error, never
            # "no manuscripts match".
            logger.error(f"catalog_browse fetch_results error: {e}")
            data = {"results": [], "total": 0,
                    "error": tr("The catalog could not be listed. Try again in a moment.")}

        if this_refresh != refresh_serial['value']:
            return  # superseded: the newer refresh owns the indicators

        def loaded():
            results_line['ref'].busy(False)
            ui.run_javascript('window.__hideLoadingBar && window.__hideLoadingBar()')

        if data is None:
            loaded()
            return  # cancelled or app stopping: the table keeps its rows

        results = data.get('results', [])
        total = data.get('total', 0)

        # Fetch TRUE full-set library facet counts alongside the results.
        # ALWAYS via fjms.get_browse_library_facets (the page's fjms instance method),
        # honoring the active non-library filters. Never a page-local fallback.
        try:
            new_facets = await run.io_bound(
                _fetch_library_facets_blocking,
                current_domain['value'],
                current_author['value'],
                current_work['value'],
                list(current_text_all['value']) or None,
                list(current_text_any['value']) or None,
                list(current_text_not['value']) or None,
                current_pgp_filter['value'],
                current_editions_filter['value'],
                dict(current_criteria['value']),
            )
            # None (cancelled or app stopping): no counts, as when the lookup fails.
            current_library_facets['value'] = new_facets if new_facets is not None else {}
        except Exception as e:
            logger.warning("catalog_browse: facet refresh failed: %s", e)
            current_library_facets['value'] = {}

        if this_refresh != refresh_serial['value']:
            return

        rows = await run.io_bound(_read_rows_blocking, results, current_domain['value'], _trail_of(data))
        if this_refresh != refresh_serial['value']:
            return  # superseded
        if rows is None:
            # Cancelled or app stopping: these results still replace the previous
            # ones, by what they say themselves (the rows show their sys_id).
            rows = read_rows(results, lang, domain_name=domain_tree['ref'].name, bare=True)

        loaded()   # the shelfmarks and the counts are read too: the list is drawn now
        list_total['value'] = total
        first = (current_page['value'] - 1) * PAGE_SIZE + 1
        results_line['ref'].found(first, min(first + PAGE_SIZE - 1, total), 0 if data.get('error') else total)
        if data.get('error'):
            listed['ref'].say('error_outline', data['error'], retry=refresh_results)
        elif not rows:
            listed['ref'].say('search_off', tr('No shelfmarks match the current filters'))
        else:
            listed['ref'].show(rows, total)
        render_pagination(total)
        update_url(of_tour)

    # ── The rows pressed, and the window that goes through them ────
    def row_pressed(act, row, value):
        if act == 'star':
            from web.components.add_to_list_dialog import show_add_to_list_dialog
            from web.state import state
            show_add_to_list_dialog(row['sys_id'], row['shelfmark'], state.lists_mgr,
                                    on_success=lambda: listed['ref'].starred(row['sys_id']))
        elif act == 'library':
            if (current_library_filter['value'], current_library_mode['value']) != ([value], 'show_only'):
                current_library_filter['value'], current_library_mode['value'] = [value], 'show_only'
                return filters_changed()
        elif act == 'domain':
            if value != current_domain['value']:
                return on_domain_selected(value)
        elif act in COUNTED:
            if row[act]:
                show = catalog_row_menu.show_catalog if act == 'catalog' else catalog_row_menu.show_bibliography
                return show(row, fjms, page_root)
        else:
            open_window(row)
        return None

    def open_window(row):
        """The window on *row*, going through the whole list."""
        rows = listed['ref'].rows

        def place(idx):
            at = (current_page['value'] - 1) * PAGE_SIZE + idx + 1
            return tr('{n} of {total} shelfmarks').format(n=f'{at:,}', total=f"{list_total['value']:,}")

        def more(direction):
            return current_page['value'] > 1 if direction < 0 else current_page['value'] * PAGE_SIZE < list_total['value']

        async def turn_list(direction):
            await _in_page(turn(direction))
            return listed['ref'].rows

        open_host(rows, rows.index(row), place=place, title=title_of_list(), more=more, turn=turn_list)

    # ── The ones selected ──────────────────────────────────────────
    def list_of() -> tuple:
        """What the list is of, whole and in a few words, and the address it is known by (the libraries
        left out, which are not in the address, with it)."""
        return title_of_list(), list_name(_chips()) or tr('All the shelfmarks'), list_query(paged=False) + (
            f" -{','.join(current_library_filter['value'])}" if current_library_mode['value'] == 'hide' else '')

    async def ids_of_list():
        results_line['ref'].busy(True)
        try:
            return await run.io_bound(_ids_blocking, current_domain['value'], current_author['value'],
                                      current_work['value'], _narrowing())
        except Exception:
            logger.warning('catalog_browse: the whole list was not read', exc_info=True)
            return None
        finally:
            results_line['ref'].busy(False)

    def shelfmark_of(sys_id) -> str:
        from web.state import state
        return (state.meta_mgr.get_meta_for_id(sys_id)[0] if state.meta_mgr else '') or sys_id

    async def read_titles(ids) -> None:
        """What each of *ids* is, as its card says it."""
        try:
            for row in await run.io_bound(_chosen_rows_blocking, ids, best=None):
                titles[row['sys_id']] = ' · '.join(dict.fromkeys(filter(None, (row['identification'], row['about']))))
        except Exception:
            logger.warning('catalog_browse: the titles of the selected ones were not read', exc_info=True)

    def _chosen_rows_blocking(ids, around=None, of_the_list=None, **detail) -> list:
        """The rows of *ids*; ``around``: the ones with them in Browse's bar, which *of_the_list* names."""
        kept = around and (fjms.get_browse_records(around), around.index(ids[0]), of_the_list)
        return _read_rows_blocking(fjms.get_browse_records(ids), kept=kept, **detail)

    def selection_changed():
        marked = listed['ref'].marked()
        selection.show(len(listed['ref'].chosen), marked['shelfmark'] if marked else '')
        if window['ref'] is not None:
            window['ref'].say_chosen()
        catalog_selection.keep(tab['id'], get_persisted_session_uuid(), listed['ref'].chosen)

    async def selection_again():
        """What this tab had selected, before Browse or another page."""
        try:
            await page_client.connected(timeout=10)
        except TimeoutError:
            return
        tab['id'] = page_client.tab_id
        kept, since = catalog_selection.kept_for(tab['id'], get_persisted_session_uuid()), listed['ref'].chosen
        if kept is not None and kept is not since:
            for name, ids in since.lists.items():
                kept.add(ids, name, since.short[name])
            listed['ref'].chosen = kept
            listed['ref'].set_boxes()
        if len(listed['ref'].chosen):
            selection_changed()

    def chosen_button(actions=(), on_open=None) -> catalog_selection.ChosenButton:
        return catalog_selection.ChosenButton(
            lambda: listed['ref'].chosen, shelfmark_of=shelfmark_of, titles=titles, read_titles=read_titles,
            on_drop=listed['ref'].drop, on_open=on_open or go_through_chosen, actions=actions)

    def browse_chosen():
        marked = listed['ref'].marked()
        ui.navigate.to(marked['url'] if marked else f"/browse?sys_id={next(iter(listed['ref'].chosen))}")

    def search_in_chosen():
        marked = listed['ref'].marked()
        if marked:                              # the search takes a selection
            listed['ref'].tick(marked, True)
        ui.navigate.to(f"/search?from_browse=1&chosen={listed['ref'].chosen.code}")

    async def go_through_chosen(first=None):
        """The window on the ones selected alone, as they are listed in the panel, from *first* on."""
        ids = list(listed['ref'].chosen)
        if not ids:
            return
        at = ids.index(first) if first in listed['ref'].chosen else 0
        part = {'first': at - at % PAGE_SIZE}
        of_the_list = dict(owner=get_persisted_session_uuid(), name=tr('The shelfmarks you selected'),
                           back=catalog_start.PATH + list_query())

        async def read_part():
            first, start = part['first'], max(0, part['first'] - TRAIL_BEFORE)
            return await run.io_bound(_chosen_rows_blocking, ids[first:first + PAGE_SIZE], ids[start:first + TRAIL_ON],
                                      dict(of_the_list, start=start, total=len(ids)))

        async def turn_part(direction):
            part['first'] += direction * PAGE_SIZE
            return await read_part()

        def place(idx):
            return tr('{n} of {total} selected').format(n=f"{part['first'] + idx + 1:,}", total=f'{len(ids):,}')

        rows = await read_part()
        if rows:
            open_host(rows, at - part['first'], place=place, title=tr('The shelfmarks you selected'), turn=turn_part,
                      more=lambda direction: 0 <= part['first'] + direction * PAGE_SIZE < len(ids))

    def open_host(rows, index, **of_the_list):
        with page_root:
            window['ref'] = catalog_window.WindowHost(
                listed['ref'], rows, dictionaries=dictionaries, draw_chosen=lambda **on: chosen_button(
                    [action for action in chosen_actions if action.name != 'window'], **on),
                open_chosen=go_through_chosen, on_closed=lambda: window.update(ref=None), **of_the_list)
            window['ref'].open(index)

    # ── Render: Pagination ─────────────────────────────────────────
    def render_pagination(total):
        """Render pagination controls."""
        container = pagination_container['ref']
        if not container:
            return
        container.clear()

        if total <= PAGE_SIZE:
            return

        total_pages = (total + PAGE_SIZE - 1) // PAGE_SIZE
        page_num = current_page['value']

        with container:
            with ui.row().classes('w-full items-center justify-center gap-4 py-4'):
                # In RTL, "Previous" (older page) has right arrow, "Next" has left arrow
                prev_icon = 'chevron_right' if rtl else 'chevron_left'
                next_icon = 'chevron_left' if rtl else 'chevron_right'

                prev_btn = ui.button(
                    tr('Previous'),
                    icon=prev_icon,
                    on_click=lambda: _in_page(turn_from_foot(-1)),
                ).props('flat')
                if page_num <= 1:
                    prev_btn.props('disable')

                ui.label(f"{tr('Page')} {page_num} / {total_pages}").classes(
                    'text-sm'
                ).style('color: var(--text-secondary)')

                next_btn = ui.button(
                    tr('Next'),
                    icon=next_icon,
                    on_click=lambda: _in_page(turn_from_foot(1)),
                ).props('flat')
                if page_num >= total_pages:
                    next_btn.props('disable')

    async def turn(by):
        """Show the page *by* pages from this one."""
        current_page['value'] = max(1, current_page['value'] + by)
        await refresh_results()

    async def turn_from_foot(by):
        """The same from the buttons under the list, which then begins at its top."""
        await turn(by)
        page_client.run_javascript("document.querySelector('.cat-line')?.scrollIntoView({block: 'start'})")

    async def _in_page(work):
        """Await *work* in the page's own place: the button pressed (a chip, a page button under the
        list) is drawn again meanwhile, and a ui call made in a deleted button's place raises."""
        with page_client:
            await work

    def _resolve_author_display(author_val):
        """Resolve author value to display name from cached authors list."""
        for a in authors_list['data']:
            key = str(a.get('person_id')) if a.get('person_id') is not None else a.get('eng_desc', '')
            if key == author_val:
                if lang == 'he':
                    return a.get('heb_desc', '') or a.get('eng_desc', '')
                return a.get('eng_desc', '') or a.get('heb_desc', '')
        return author_val

    def _resolve_work_display(work_val):
        """Resolve work value to display name from cached works list."""
        for w in works_list['data']:
            key = str(w.get('title_id')) if w.get('title_id') is not None else w.get('org_title', '')
            if key == work_val:
                if lang == 'he':
                    return w.get('org_title', '') or w.get('eng_title', '')
                return w.get('eng_title', '') or w.get('org_title', '')
        return work_val

    # ── The filters that are on ────────────────────────────────────
    def _chips() -> list:
        """A chip for each filter that is on, in the order of the page."""
        def clear(kind):
            return lambda: _in_page(clear_filter(kind))

        chips = []
        if current_domain['value']:
            chips.append(named_chip(tr('Domain'), domain_tree['ref'].name(current_domain['value']), clear('domain')))
        if current_author['value']:
            chips.append(named_chip(tr('Author'), _resolve_author_display(current_author['value']), clear('author')))
        if current_work['value']:
            chips.append(named_chip(tr('Work / Title'), _resolve_work_display(current_work['value']), clear('work')))
        chips += word_chips(description_words, current_text_phrases['value'],
                            lambda kept_in, term: _in_page(remove_text_term(kept_in, term)))
        if current_library_filter['value']:
            chips.append(library_chip(current_library_filter['value'], current_library_mode['value'], clear('library')))
        return chips + _chips_of_what_it_has()

    def _chips_of_what_it_has() -> list:
        """The chips of what a manuscript has: a PGP record, a transcription, its features."""
        def clear(kind):
            return lambda: _in_page(clear_filter(kind))

        chips = []
        if current_pgp_filter['value'] != 'all':
            chips.append(state_chip(PGP_STATES, current_pgp_filter['value'], clear('pgp')))
        if current_editions_filter['value'] != 'all':
            chips.append(state_chip(EDITION_STATES, current_editions_filter['value'], clear('editions')))
        control = criteria_control['ref']
        for key, text in control.chips if control is not None else ():
            chips.append(Chip(text, lambda k=key: _in_page(control.remove(k))))
        return chips

    def title_of_list() -> str:
        """What the list is of, as the window over it says."""
        domain, author, work = current_domain['value'], current_author['value'], current_work['value']
        return list_title(
            domain_tree['ref'].name(domain) if domain else '', _resolve_author_display(author) if author else '',
            _resolve_work_display(work) if work else '', description_words, current_library_filter['value'],
            current_library_mode['value'], [chip.text for chip in _chips_of_what_it_has()])

    def show_filters():
        """The buttons, the chips and the domain tree say the filters; the searches in these results
        are for a list they can take."""
        if chips_container['ref'] is None:
            return      # the features' button, while the page is being built
        for choice in availability_choices:
            choice.say()
        _update_library_filter_btn()
        chips = _chips()
        draw_chips(chips_container['ref'], chips, lambda: _in_page(clear_all_filters()))
        if not starting:
            domain_tree['ref'].show(current_domain['value'])
            results_line['ref'].filters_on(len(chips))
            _update_search_buttons()

    async def on_criteria_applied(criteria):
        """The panel's Apply, or a criteria chip removed: list by the new criteria."""
        criteria = clean_criteria(criteria, strict=False)[0]
        if criteria == current_criteria['value']:
            return
        current_criteria['value'] = criteria
        await filters_changed(chose=bool(criteria))

    # ── Filter change handlers ─────────────────────────────────────
    async def on_domain_selected(domain_name):
        """A domain chosen in the tree; None: the choice taken back."""
        current_domain['value'] = domain_name
        if author_select_ref['ref']:
            author_select_ref['ref'].value = None
        if work_select_ref['ref']:
            work_select_ref['ref'].value = None
        current_author['value'] = None
        current_work['value'] = None
        await filters_changed()

    async def on_author_selected(e):
        """Handle author selection from select."""
        if not initial_load_complete['value']:
            return
        val = e.value
        if val and isinstance(val, str) and val.strip():
            current_author['value'] = val.strip()
        else:
            current_author['value'] = None
        if work_select_ref['ref']:
            work_select_ref['ref'].value = None
        current_work['value'] = None
        await filters_changed()

    async def on_work_selected(e):
        """Handle work/title selection from select."""
        if not initial_load_complete['value']:
            return
        val = e.value
        if val and isinstance(val, str) and val.strip():
            current_work['value'] = val.strip()
        else:
            current_work['value'] = None
        await filters_changed()

    # ── Availability filters (PGP / Editions) ───────────
    async def choose_pgp(state):
        current_pgp_filter['value'] = state
        # safe_user_set absorbs the prune-race AssertionError.
        safe_user_set('catalog_pgp_filter', state)
        await filters_changed(chose=state != 'all')

    async def choose_editions(state):
        current_editions_filter['value'] = state
        safe_user_set('catalog_editions_filter', state)
        await filters_changed(chose=state != 'all')

    # ── Library filter helpers ─────────────────────────────────────
    # The ui.select(multiple=True) was replaced with a button +
    # checkbox dialog (_open_library_filter_dialog), mirroring the web-search domain dialog.
    # Inclusion model (locked): checked = include; all-checked ⇒ [] (show all);
    # strict subset ⇒ that subset; zero-checked ⇒ Apply guarded (FINDING 1).

    def _update_library_filter_btn():
        """What the library button says of the selection (catalog_filters.library_words)."""
        codes = current_library_filter['value']
        say(library_filter_btn_ref['ref'], library_words(codes, current_library_mode['value']), bool(codes))

    def _library_apply_selection(checked_codes, all_codes):
        """Pure mapping helper: maps the checked set to the filter value.

        Contract (FINDING 1 apply mapping):
          - all checked ⇒ [] (clear filter; '[]' = show all — the existing data-layer sentinel)
          - strict non-empty subset ⇒ that subset (inclusion filter)
          - zero checked ⇒ NEVER CALLED (blocked by Apply guard + defensive short-circuit)

        All-checked is reached ONLY via 'Select All'; the all-unchecked state is
        intentionally unreachable via Apply so it can never collide with the '[]'=show-all
        sentinel.
        """
        if set(checked_codes) == set(all_codes):
            return []
        return list(checked_codes)

    def _open_library_filter_dialog():
        """Open dual-mode library filter dialog.

        Dialog layout (mirrors web/pages/search.py _open_library_filter_dialog):
          1. Mode toggle (Show-only | Hide).
          2. Text-search input filtering rows client-side.
          3. Count shortlist — ALWAYS true full-set facets from fjms.get_browse_library_facets
             (NO page-local fallback; facet-query failure renders shortlist without counts).
          4. Sort affordance — count-desc / A-Z.
          5. Expandable section — libraries with manuscripts not in shortlist, A-Z.
          6. Select All / Select None / Apply / Cancel.

        Mode semantics:
          - Show-only: keep results whose library_code IN checked set.
          - Hide: keep results whose library_code NOT IN checked set.
          Empty Hide set = show all (applyable); empty Show-only = blocked.

        Show-all normalization:
          Show-only + all-universe-checked -> _library_apply_selection -> [] ->
          normalize to neutral Hide/[] before persisting.
        """
        import html as _html
        import json as _json
        import uuid as _uuid

        _lang = get_language()
        container_id = f'cat-lib-filter-{_uuid.uuid4().hex[:8]}'
        current_filter = set(current_library_filter['value'])
        current_mode = [current_library_mode['value']]  # mutable cell for toggle

        # --- Build shortlist from TRUE full-set facets ---
        # ALWAYS from current_library_facets (fetched via fjms.get_browse_library_facets).
        # If the facet fetch failed the cell is {}: render shortlist without counts.
        facets = current_library_facets['value']
        shortlist_codes = sorted(
            [c for c in facets if c in LIBRARY_CODES and c != 'LOCAL'],
            key=lambda c: -facets[c],
        )
        shortlist_set = set(shortlist_codes)

        # --- Build expand section: libraries with manuscripts, not in shortlist, LOCAL excluded ---
        _codes_with_mss = library_codes_with_manuscripts()
        expand_codes = sorted(
            [c for c in LIBRARY_CODES if c != 'LOCAL' and c not in shortlist_set
             and c in _codes_with_mss],
            key=lambda c: get_library_display(c, short=False, lang=_lang),
        )
        _all_for_norm = shortlist_codes + expand_codes

        def _make_cat_cb_row(code, label_text, checked, count=None):
            """Single checkbox row HTML for the catalog dialog (BUG-B safe — JS is page-level)."""
            code_attr = _html.escape(code, quote=True)
            label_esc = _html.escape(label_text, quote=True)
            checked_attr = 'checked' if checked else ''
            data_count = str(count) if count is not None else '0'
            return (
                f'<label class="cat-lib-cb-row" data-label="{label_esc.lower()}" '
                f'data-count="{data_count}" '
                f'style="display:flex;align-items:center;gap:8px;'
                f'padding:4px 0;cursor:pointer;font-size:0.9rem">'
                f'<input type="checkbox" class="cat-lib-cb" data-code="{code_attr}" '
                f'{checked_attr} '
                f'style="width:16px;height:16px;accent-color:#1976d2;cursor:pointer" '
                f'onchange="catLibFilterUpdateApply(\'{container_id}\')">'
                f'<span>{_html.escape(label_text)}</span></label>'
            )

        # Shortlist rows (with counts when available; without on facet-query failure)
        # Always append the code in parens (both EN and HE UI) so users can
        # search by 'CUL' regardless of the active language.
        shortlist_rows = []
        for code in shortlist_codes:
            count = facets.get(code)
            label = get_library_display(code, short=False, lang=_lang, with_code=True)
            label_with_count = f"{label} ({count})" if count is not None else label
            if current_mode[0] == 'show_only':
                is_checked = (not current_filter) or (code in current_filter)
            else:
                is_checked = code in current_filter
            shortlist_rows.append(_make_cat_cb_row(code, label_with_count, is_checked, count))

        # Expand section rows (no count)
        # Always append the code in parens (both EN and HE UI).
        expand_rows = []
        for code in expand_codes:
            label = get_library_display(code, short=False, lang=_lang, with_code=True)
            if current_mode[0] == 'show_only':
                is_checked = (not current_filter) or (code in current_filter)
            else:
                is_checked = code in current_filter
            expand_rows.append(_make_cat_cb_row(code, label, is_checked))

        # Wrap in data-libmode container so JS mode-awareness works.
        init_mode = _html.escape(current_mode[0], quote=True)
        shortlist_html = '\n'.join(shortlist_rows)
        full_html = f'<div id="{container_id}" data-libmode="{init_mode}">{shortlist_html}'
        if expand_rows:
            expand_label = _html.escape(tr('All libraries'))
            full_html += (
                f'<details style="margin-top:8px">'
                f'<summary style="cursor:pointer;font-size:0.85rem;color:#666;'
                f'padding:4px 0">{expand_label}</summary>'
                + '\n'.join(expand_rows) +
                f'</details>'
            )
        full_html += '</div>'

        with ui.dialog() as dialog, ui.card().classes('w-[520px] max-h-[80vh]'):
            with ui.column().classes('w-full gap-2'):
                ui.label(tr('Filter by Library')).classes('text-lg font-bold')

                # Mode toggle: Show-only | Hide, initialized from current mode.
                mode_options = {
                    'show_only': tr('Show only selected'),
                    'hide': tr('Hide selected'),
                }
                mode_toggle = ui.toggle(
                    options=mode_options,
                    value=current_mode[0],
                ).props('dense no-caps')

                def _on_mode_change(new_mode):
                    current_mode[0] = new_mode
                    # Flipping mode resets checked set + re-syncs Apply-enable.
                    ui.run_javascript(f'catLibFilterSetMode("{container_id}", "{new_mode}")')

                mode_toggle.on_value_change(lambda e: _on_mode_change(e.value))

                # Text-search input — client-side filter (no Python round-trip).
                ui.input(
                    placeholder=tr('Search libraries...'),
                    on_change=lambda e: ui.run_javascript(
                        f'catLibFilterSearch("{container_id}", {_json.dumps(e.value or "")})'
                    ),
                ).props('dense clearable').classes('w-full')

                # Sort affordance: count-desc / A-Z.
                with ui.row().classes('gap-1 items-center'):
                    ui.label(tr('Sort:')).classes('text-xs').style('color:#888')
                    ui.button(
                        tr('By count'),
                        on_click=lambda: ui.run_javascript(
                            f'catLibFilterSort("{container_id}", "count")')
                    ).props('flat dense no-caps').classes('text-xs')
                    ui.button(
                        tr('A–Z'),
                        on_click=lambda: ui.run_javascript(
                            f'catLibFilterSort("{container_id}", "az")')
                    ).props('flat dense no-caps').classes('text-xs')

                with ui.scroll_area().classes('w-full').style('max-height: 45vh;'):
                    # BUG-B: NO <script> inside ui.html — JS is at page level (add_head_html).
                    ui.html(full_html, sanitize=False)

                # Buttons row
                with ui.row().classes('w-full justify-between'):
                    _cid = container_id  # capture for closures
                    _all = _all_for_norm  # full universe for show-all normalization

                    with ui.row().classes('gap-1'):
                        ui.button(
                            tr('Select All'),
                            on_click=lambda: ui.run_javascript(
                                f'catLibFilterSelectAll("{_cid}", true)')
                        ).props('flat dense no-caps')
                        ui.button(
                            tr('Select None'),
                            on_click=lambda: ui.run_javascript(
                                f'catLibFilterSelectAll("{_cid}", false)')
                        ).props('flat dense no-caps')

                    with ui.row().classes('gap-2'):
                        async def apply_catalog_library_filter():
                            checked_list = await ui.run_javascript(
                                f'catLibFilterGetChecked("{_cid}")', timeout=5.0
                            )
                            checked = list(checked_list) if checked_list else []
                            # Sanitize JS-returned codes: drops non-str,
                            # unknown codes, and 'LOCAL' (inline guard).
                            checked = sanitize_library_codes(checked)
                            committed_mode = current_mode[0]

                            if committed_mode == 'show_only':
                                # Show-only guard: empty checked set blocked (can't show nothing).
                                if not checked:
                                    ui.notify(
                                        tr('Select at least one library, or check all to clear the filter'),
                                        type='warning',
                                    )
                                    return
                                # All-universe-checked -> _library_apply_selection -> [] -> normalize.
                                new_filter = [c for c in _library_apply_selection(checked, _all)
                                              if c in LIBRARY_CODES and c != 'LOCAL']
                                # Show-all normalization: show_only + empty = neutral hide/[].
                                if not new_filter:
                                    current_library_mode['value'] = 'hide'
                                    current_library_filter['value'] = []
                                else:
                                    current_library_mode['value'] = 'show_only'
                                    current_library_filter['value'] = new_filter
                            else:
                                # Hide mode: empty set allowed (= hide nothing = show all).
                                current_library_mode['value'] = 'hide'
                                current_library_filter['value'] = checked

                            # Persist dict shape: NEVER a bare list.
                            safe_user_set('catalog_library_filter', {
                                'mode': current_library_mode['value'],
                                'codes': current_library_filter['value'],
                            })
                            dialog.close()
                            await _in_page(filters_changed(chose=bool(current_library_filter['value'])))

                        apply_btn = ui.button(
                            tr('Apply'), on_click=apply_catalog_library_filter
                        ).props('dense no-caps color=primary')
                        apply_btn.props(f'id="catLibApplyBtn_{container_id}"')
                        ui.button(tr('Cancel'), on_click=dialog.close).props('flat dense no-caps')

        dialog.open()
        # Initialize Apply disabled-state from current checked count + mode.
        ui.run_javascript(f'catLibFilterUpdateApply("{container_id}")')

    async def add_text_term():
        """Filter by the words in the box, read as the list beside it says."""
        inp = text_input_ref['ref']
        if not add_words(inp.value, text_mode_ref['ref'].value, description_words, current_text_phrases['value']):
            return
        inp.value = ''
        await filters_changed()

    async def remove_text_term(kept_in: str, term: str):
        """Take one of the description's words away and list again."""
        for terms in (description_words[kept_in], *([current_text_phrases['value']] if kept_in == 'all' else [])):
            if term in terms:
                terms.remove(term)
        await filters_changed(chose=False)

    async def clear_filter(filter_name: str):
        """Clear a specific filter and refresh."""
        if filter_name == 'domain':
            current_domain['value'] = None
        elif filter_name == 'author':
            current_author['value'] = None
            if author_select_ref['ref']:
                author_select_ref['ref'].value = None
        elif filter_name == 'work':
            current_work['value'] = None
            if work_select_ref['ref']:
                work_select_ref['ref'].value = None
        elif filter_name == 'pgp':
            current_pgp_filter['value'] = 'all'
            safe_user_set('catalog_pgp_filter', 'all')
        elif filter_name == 'editions':
            current_editions_filter['value'] = 'all'
            safe_user_set('catalog_editions_filter', 'all')
        elif filter_name == 'library':
            # Clear library filter — reset to neutral hide/[].
            # Persist dict shape (NEVER a bare list).
            current_library_filter['value'] = []
            current_library_mode['value'] = 'hide'
            safe_user_set('catalog_library_filter', {'mode': 'hide', 'codes': []})
        await filters_changed(chose=False)

    async def clear_all_filters():
        """Clear all filters and refresh."""
        current_domain['value'] = None
        current_author['value'] = None
        current_work['value'] = None
        for terms in (*description_words.values(), current_text_phrases['value']):
            terms.clear()
        current_pgp_filter['value'] = 'all'
        current_editions_filter['value'] = 'all'
        current_library_filter['value'] = []
        current_library_mode['value'] = 'hide'
        current_criteria['value'] = {}
        if criteria_control['ref'] is not None:
            criteria_control['ref'].refresh()
        safe_user_set('catalog_pgp_filter', 'all')
        safe_user_set('catalog_editions_filter', 'all')
        # Persist dict shape — NEVER a bare list.
        safe_user_set('catalog_library_filter', {'mode': 'hide', 'codes': []})
        if text_input_ref['ref']:
            text_input_ref['ref'].value = ''
        await filters_changed(chose=False)

    # ── Browse-to-search navigation (Path B) ─────────────────────
    def _has_active_filters() -> bool:
        """Return True if any browse filter is currently active."""
        return any([
            current_domain['value'],
            current_author['value'],
            current_work['value'],
            current_text_all['value'],
            current_text_any['value'],
            current_text_not['value'],
            current_library_filter['value'],  # GAP-F: library selection enables "Search in these results"
            bool(current_criteria['value']),
        ])

    def _has_active_filters_excluding_library() -> bool:
        """Active filters that a TARGET page can actually apply, EXCLUDING library.

        Web Parallels has no library scoping — it ignores
        library_filter entirely. So a library-ONLY selection must NOT enable the
        "Parallels in these results" button (it would silently produce unscoped
        parallels). Library still enables the Search button via _has_active_filters().
        """
        return any([
            current_domain['value'],
            current_author['value'],
            current_work['value'],
            current_text_all['value'],
            current_text_any['value'],
            current_text_not['value'],
            bool(current_criteria['value']),
        ])

    def _build_incoming_filters(include_library: bool = True) -> dict:
        """Build incoming_filters dict from all active browse filters.

        include_library=False strips the library selection from the handoff — used for
        the Parallels target, which cannot apply a library filter.
        The criteria go unchanged to both targets.
        """
        incoming = {}
        if current_domain['value']:
            incoming['domain'] = current_domain['value']
        if current_author['value']:
            incoming['author'] = current_author['value']
            # Include display name for chip bar on target page
            incoming['author_name'] = _resolve_author_display(current_author['value'])
        if current_work['value']:
            incoming['work'] = current_work['value']
            incoming['work_name'] = _resolve_work_display(current_work['value'])
        # Text filters carry over as lists
        if current_text_all['value']:
            incoming['text_all'] = current_text_all['value']
        if current_text_any['value']:
            incoming['text_any'] = current_text_any['value']
        if current_text_not['value']:
            incoming['text_not'] = current_text_not['value']
        # Carry library filter to /search with FULL {mode,codes} dict
        # so a catalog Hide selection arrives at /search as Hide.
        # consume_incoming_filters() (filter_panel.py) accepts the dict shape.
        # Parallels passes include_library=False so the library scope isn't silently dropped.
        if include_library and current_library_filter['value']:
            incoming['library_filter'] = {
                'mode': current_library_mode['value'],
                'codes': list(current_library_filter['value']),
            }
        if current_criteria['value']:
            import copy as _copy
            incoming['criteria'] = _copy.deepcopy(current_criteria['value'])
        return incoming

    def _update_search_buttons():
        """Whether each search can take this list, and what its tooltip says: what to choose first,
        or which of the filters that are on it does not apply."""
        line = results_line['ref']
        beside = [name for name, on in (('PGP', current_pgp_filter['value'] != 'all'),
                                        (tr('Scholarly transcription'), current_editions_filter['value'] != 'all')) if on]
        active = _has_active_filters()
        line.allow('search', active, tr('Not applied there: {}').format(', '.join(beside)) if active and beside else
                   '' if active else tr('Choose a domain, author, work, library, words or manuscript features first'))
        # Parallels can't apply a library filter, so a
        # library-ONLY selection must not enable it (would yield unscoped parallels).
        parallels_active = _has_active_filters_excluding_library()
        if current_library_filter['value']:
            beside.insert(0, tr('Library'))
        line.allow('parallels', parallels_active,
                   tr('Not applied there: {}').format(', '.join(beside)) if parallels_active and beside else
                   '' if parallels_active else tr('Choose a domain, author, work, words or manuscript features first'))

    def _search_in_results():
        """Navigate to search page with all active browse filters pre-populated."""
        incoming = _build_incoming_filters()
        if not incoming:
            return
        # Class N/A — bare write, no wrapper. safe_user_set absorbs prune-race.
        safe_user_set('incoming_filters', incoming)
        ui.navigate.to('/search?from_browse=1')

    def _parallels_in_results():
        """Navigate to parallels page with all active browse filters pre-populated.

        Parallels cannot apply a library filter — strip it from the handoff
        (include_library=False); the button's tooltip says so (_update_search_buttons).
        """
        incoming = _build_incoming_filters(include_library=False)
        if not incoming:
            return
        # Class N/A — bare write, no wrapper. safe_user_set absorbs prune-race.
        safe_user_set('incoming_filters', incoming)
        ui.navigate.to('/parallels')

    # ══════════════════════════════════════════════════════════════
    # Page Layout (single-pass build)
    # ══════════════════════════════════════════════════════════════

    # BUG-B fix: catalog library filter JS helpers at page level (NOT inside ui.html).
    # ui.html() raises ValueError if a <script> tag is present; define once here instead.
    # Extended with catLibFilterSetMode (reset), catLibFilterSearch
    # (text filter), catLibFilterSort (count-desc / A-Z sort), and mode-aware Apply-enable.
    ui.add_head_html('''<script>
    // DMF (131-04) — mode-aware Apply enable:
    // Show-only: zero-checked DISABLES Apply (can\'t show nothing).
    // Hide: zero-checked LEAVES Apply ENABLED (hide nothing = show all = valid).
    function catLibFilterUpdateApply(cid) {
        var cont = document.getElementById(cid);
        if (!cont) return;
        var cbs = cont.querySelectorAll('.cat-lib-cb');
        var n = 0;
        cbs.forEach(function(cb) { if (cb.checked) n++; });
        var btn = document.getElementById('catLibApplyBtn_' + cid);
        if (!btn) return;
        var mode = cont.getAttribute('data-libmode') || 'hide';
        btn.disabled = (mode === 'show_only' && n === 0);
    }
    function catLibFilterGetChecked(cid) {
        var cont = document.getElementById(cid);
        if (!cont) return [];
        var result = [];
        cont.querySelectorAll('.cat-lib-cb:checked').forEach(function(cb) { result.push(cb.dataset.code); });
        return result;
    }
    function catLibFilterSelectAll(cid, val) {
        var cont = document.getElementById(cid);
        if (!cont) return;
        cont.querySelectorAll('.cat-lib-cb').forEach(function(cb) { cb.checked = val; });
        catLibFilterUpdateApply(cid);
    }
    // Set the mode attribute and reset checkboxes (D-04: flipping mode clears selection).
    function catLibFilterSetMode(cid, mode) {
        var cont = document.getElementById(cid);
        if (!cont) return;
        cont.setAttribute('data-libmode', mode);
        cont.querySelectorAll('.cat-lib-cb').forEach(function(cb) { cb.checked = false; });
        catLibFilterUpdateApply(cid);
    }
    // Text-search row filter: hide rows whose label does not contain the query string.
    function catLibFilterSearch(cid, query) {
        var cont = document.getElementById(cid);
        if (!cont) return;
        var q = query.toLowerCase().trim();
        cont.querySelectorAll('.cat-lib-cb-row').forEach(function(row) {
            if (!q) { row.style.display = 'flex'; return; }
            var label = (row.getAttribute('data-label') || '').toLowerCase();
            row.style.display = (label.indexOf(q) >= 0) ? 'flex' : 'none';
        });
    }
    // Sort rows by count-desc or A-Z (DMF-12).
    function catLibFilterSort(cid, key) {
        var cont = document.getElementById(cid);
        if (!cont) return;
        var rows = Array.from(cont.querySelectorAll('.cat-lib-cb-row'));
        rows.sort(function(a, b) {
            if (key === 'count') {
                return (parseInt(b.getAttribute('data-count') || '0') -
                        parseInt(a.getAttribute('data-count') || '0'));
            } else {
                var la = (a.getAttribute('data-label') || '').toLowerCase();
                var lb = (b.getAttribute('data-label') || '').toLowerCase();
                return la < lb ? -1 : la > lb ? 1 : 0;
            }
        });
        rows.forEach(function(r) { cont.appendChild(r); });
    }
    </script>''')

    dir_attr = 'rtl' if rtl else 'ltr'

    def toggle_filters():
        """A phone's Filters button: the card and the column under it, or away again."""
        page_root.classes(toggle='is-open')
        domain_tree['ref'].bring_into_view()

    def find_box(name, hint_text, on_chosen, ref, value=None):
        """The box to find an author or a work in; its names come after the page (fetch_authors)."""
        ref['ref'] = ui.select(options={}, with_input=True, on_change=on_chosen).props(
            f'dense outlined clearable use-input input-debounce=300 placeholder="{tr(hint_text)}" '
            f'aria-label="{tr(name)}"').classes('cat-find').mark(f'catalog-find-{name.split()[0].lower()}')
        if value:
            ref['ref'].value = value

    def open_subjects():
        """The start page's whole tree of domains."""
        def chosen(domain):
            if domain:
                current_domain['value'] = domain
                return filters_changed()

        with page_client.layout, ui.dialog() as dialog, ui.card().classes('cat-subjects'):
            with ui.element('div').classes('cat-subjects-head'):
                ui.label(tr('All the subjects')).classes('cat-part')
                ui.button(icon='close', on_click=dialog.close).props(f'flat round dense aria-label="{tr("Close")}"')
            with ui.element('div').classes('cat-tree-box'):
                DomainTree(domains_now(fjms), lang, chosen, rtl=rtl)
        dialog.on('hide', dialog.delete)
        dialog.open()

    dictionaries = None if starting else catalog_window.prepare_page()

    with ui.element('div').classes('cat-page' + (' is-start' if starting else '')).style(
            f'direction: {dir_attr}') as page_root:
        with ui.element('div').classes('cat-head'):
            with ui.row().classes('items-center gap-1 no-wrap'):
                h1(tr('Browse by Identification'), classes='cat-title', style='color: var(--primary-700)')
                help_link('catalog-browse')
            if starting:
                ui.add_head_html(catalog_start.RESUME_HEAD)
            else:
                ui.button(tr(START_OVER), icon='restart_alt', on_click=lambda: _in_page(clear_all_filters()), color=None).props(
                    f'flat dense no-caps aria-label="{tr(START_OVER)}"').classes('cat-start-over').tooltip(
                    tr('To the opening page. Your last list can be opened from there.')).mark('catalog-start-over')

        # ── The card: what narrows any list, and what is on ────────
        with ui.element('div').classes('cat-card'):
            with ui.element('div').classes('cat-card-line'):
                with ui.element('div').classes('cat-words'):
                    ui.label(f"{tr('Catalog description')}:").classes('cat-words-name')
                    text_mode_ref['ref'] = ui.select(
                        {mode: tr(name) for mode, name in TEXT_MODES.items()}, value=PHRASE,
                        on_change=lambda e: hint.set_text(tr(WORD_MODES_HINT) if e.value != PHRASE else ''),
                    ).props(f'dense outlined options-dense aria-label="{tr("Catalog description")}"').classes(
                        'cat-mode').mark('catalog-words-mode')
                    with ui.input(placeholder=tr('For example ketubba')).props(
                            f'dense outlined aria-label="{tr("Catalog description")}"').classes(
                            'cat-words-box').mark('catalog-words') as words_box:
                        with words_box.add_slot('append'):
                            ui.button(icon='search', on_click=add_text_term).props(
                                f'flat round dense size=sm aria-label="{tr("Search")}"')
                    words_box.on('keydown.enter', add_text_term).props('enterkeyhint=search')
                    text_input_ref['ref'] = words_box
                # Button opens a checkbox dialog (_open_library_filter_dialog)
                library_filter_btn_ref['ref'] = choice_button(_open_library_filter_dialog, mark='catalog-library')
                availability_choices += [
                    Choice(PGP_STATES, get=lambda: current_pgp_filter['value'], choose=choose_pgp, mark='catalog-pgp'),
                    Choice(EDITION_STATES, get=lambda: current_editions_filter['value'], choose=choose_editions,
                           mark='catalog-editions'),
                ]
                # Manuscript features: the period of copy, script, size and the
                # rest of the catalogue criteria, in one panel.
                criteria_control['ref'] = CriteriaControl(
                    get_criteria=lambda: current_criteria['value'],
                    on_apply=on_criteria_applied,
                    fjms=lambda: fjms,
                    universe=lambda: _corpus_sys_ids(_app_state_for_universe()),
                    mark='catalog-criteria', plain=True,
                    show_chips=False, on_chips=lambda _chips: show_filters(),
                ).build()
            hint = ui.label('').classes('cat-hint')
            hint.bind_visibility_from(hint, 'text')
            chips = ui.element('div').classes('cat-chips')

        if starting:
            start_page['ref'] = catalog_start.StartPage(
                on_subjects=open_subjects,
                find_author=lambda: find_box('Author', 'Find an author', on_author_selected, author_select_ref),
                find_work=lambda: find_box('Work / Title', 'Find a work', on_work_selected, work_select_ref))
        else:
            with ui.element('div').classes('catalog-layout'):
                # ── The column: what a manuscript is ───────────────────
                with ui.element('div').classes('catalog-sidebar'):
                    ui.label(tr('Domain')).classes('cat-part')
                    with ui.element('div').classes('cat-tree-box'):
                        domain_tree['ref'] = DomainTree(domains_now(fjms), lang, on_domain_selected, rtl=rtl)
                        unclassified_count = fjms.get_unclassified_count()
                        if unclassified_count > 0:
                            ui.label(f"{tr('Unclassified')} ({unclassified_count:,})").classes('cat-tree-rest')
                        # The corpus manuscripts with no catalogue record, so
                        # that the tree adds up to the list's total; counted once
                        # the corpus list is loaded (_load_uncatalogued_count).
                        uncatalogued_label_ref['ref'] = ui.label('').classes('cat-tree-rest').mark(
                            'catalog-uncatalogued-count')
                        uncatalogued_label_ref['ref'].set_visibility(False)

                    for name, hint_text, on_chosen, first_value, ref in (
                            ('Author', 'Find an author', on_author_selected, initial_author, author_select_ref),
                            ('Work / Title', 'Find a work', on_work_selected, initial_work, work_select_ref)):
                        ui.label(tr(name)).classes('cat-part')
                        find_box(name, hint_text, on_chosen, ref, first_value)
                    ui.button(tr('Show the list'), icon='expand_less', on_click=toggle_filters).props(
                        'outline dense no-caps').classes('cat-phone-only cat-filters-close')

                # ── The list ───────────────────────────────────────────
                with ui.element('div').classes('catalog-main'):
                    listed['ref'] = ManuscriptList(
                        on_press=row_pressed, on_chosen=lambda: selection_changed(), list_of=list_of, ids_of=ids_of_list,
                        on_menu=lambda row: catalog_row_menu.draw_menu(row, listed['ref'], row_pressed, page_root))
                    views = {}
                    results_line['ref'] = ResultsLine(
                        rtl=rtl, on_turn=turn, on_search=_search_in_results, on_parallels=_parallels_in_results,
                        on_filters=toggle_filters, on_all=listed['ref'].tick_all,
                        draw_views=lambda: views.update(switch=ViewSwitch(listed['ref'])))
                    with results_line['ref'].menu:
                        ui.separator()
                        views['switch'].menu_entries()
                    of_chosen = lambda act, *args: (lambda: act(list(listed['ref'].acted_on()), *args))
                    # A press may come when the one it is for has just left the list: it does nothing then.
                    on_some = lambda act: (lambda: act() if len(listed['ref'].acted_on()) else None)
                    chosen_actions = [catalog_selection.Action(*action[:4], on_some(action[4]), **fits) for action, fits in (
                        (('browse', 'Browse', 'Browse', BROWSE_ICON, browse_chosen), {'most': 1, 'phone': True}),
                        (('desk', 'Open in the Reading Desk', 'Reading Desk', 'auto_stories', lambda: catalog_chosen.to_desk(
                            listed['ref'].chosen, shelfmark_of, page_root)), {'least': 2, 'phone': True}),
                        (('window', 'Go through them', 'Go through', 'slideshow', go_through_chosen), {'least': 2}),
                        (('search', 'Search in them', 'Search in them', 'search', search_in_chosen), {'one': 'Search in it'}),
                        (('list', 'Add to List', 'To list', 'star_border',
                          of_chosen(catalog_chosen.to_list, listed['ref'].starred)), {'phone': True}),
                        (('puzzle', 'Puzzle', 'Puzzle', 'extension', of_chosen(catalog_chosen.to_puzzle)), {}),
                        (('excel', 'Export to Excel', 'Excel', 'download', lambda: catalog_chosen.ask_excel(
                            listed['ref'].acted_on(), shelfmark_of,
                            lambda ids: _chosen_rows_blocking(ids, chars=EXCEL_TEXT_CHARS), page_root)), {}),
                    ) if action[0] != 'puzzle' or WEB_PUZZLE_ENABLED]
                    selection = catalog_chosen.SelectionBar(
                        chosen_actions, chosen_button, on_clear=lambda: listed['ref'].drop(None),
                        on_unmark=listed['ref'].unmark)
                    listed['ref'].build()
                    pagination_container['ref'] = ui.element('div').classes('cat-foot')
    chips_container['ref'] = chips
    show_filters()

    # ── Initial data load ──────────────────────────────────────────
    def _numbers_key() -> tuple:
        """The filters the start page's numbers are of: the reader's own saved ones."""
        return (current_library_mode['value'], tuple(sorted(current_library_filter['value'])),
                current_pgp_filter['value'], current_editions_filter['value'])

    def _numbers_blocking(key):
        from web.state import state as _state
        library_mode, libraries, pgp_state, ed_state = key
        return catalog_start.read_numbers(
            key, fjms, _availability_blocking(pgp_state, ed_state, list(libraries), library_mode), _corpus_sys_ids(_state))

    async def show_numbers():
        """How many each of the start page's choices lists."""
        key = _numbers_key()
        found = catalog_start.numbers_now(key)
        if found is None:
            try:
                found = await run.io_bound(_numbers_blocking, key)
            except Exception:
                logger.warning('catalog_browse: the start page has no numbers', exc_info=True)
        if found is not None and key == _numbers_key():
            start_page['ref'].show(found)

    async def _load_start_page():
        try:
            await page_client.connected(timeout=10)
        except TimeoutError:                    # left at once for the tab's list (RESUME_HEAD)
            return
        try:
            start_page['ref'].show_last(catalog_start.read_last(
                await ui.run_javascript(catalog_start.LAST_JS, timeout=2.0), lang))
        except Exception:       # a browser that does not answer in time: no way back
            logger.info('catalog_browse: the last list was not read', exc_info=True)
        initial_load_complete['value'] = True
        await show_numbers()
        await fetch_authors()
        await fetch_works()

    def _uncatalogued_count_blocking():
        """How many corpus manuscripts have no catalogue record."""
        from web.state import state as _state
        corpus = _corpus_sys_ids(_state)
        if corpus is None:
            return None
        return len(set(corpus()) - fjms.catalogued_ids())

    async def _load_uncatalogued_count():
        """The domain tree's "No catalogue record (N)" line; left hidden when
        the corpus or the catalogue cannot be read."""
        try:
            n = await run.io_bound(_uncatalogued_count_blocking)
        except Exception:
            logger.info("catalog_browse: uncatalogued count failed", exc_info=True)
            return
        label = uncatalogued_label_ref['ref']
        if not n or label is None or label.is_deleted:
            return
        label.set_text(tr('No catalogue record ({n})').format(n=f"{n:,}"))
        label.set_visibility(True)

    async def initial_load():
        """Load initial data and fetch results on page open."""
        if starting:
            await _load_start_page()
            return
        try:
            # The list first: reading every author and work for the two selectors takes seconds
            # on the first visit after a start. A chosen author or work needs their names.
            named = bool(current_author['value'] or current_work['value'])
            ui.run_javascript(CARD_JS)
            asyncio.ensure_future(_in_page(selection_again()))
            if not named:
                await refresh_results()
                listed['ref'].come_back()
            await fetch_authors()
            await fetch_works()
            if named:
                await refresh_results()
                listed['ref'].come_back()
            await _load_uncatalogued_count()
        finally:
            initial_load_complete['value'] = True

    # NiceGUI keeps the current page per asyncio task, and a task started with
    # ensure_future starts with none: without the page's client, the first
    # ui.run_javascript raised "slot stack ... empty" and the page never loaded.
    _page_client = ui.context.client

    async def _deferred_initial_load():
        await asyncio.sleep(0.1)
        try:
            with _page_client:
                await initial_load()
        except Exception:
            logger.warning("catalog_browse: initial load failed", exc_info=True)
    asyncio.ensure_future(_deferred_initial_load())
