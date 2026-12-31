"""
GenizahService - Thread-safe wrapper for genizah_core.
Updated to proxy web.state.state for backward compatibility.
"""

import logging
import sys
import os
import re
from typing import Optional, List, Dict, Tuple
from dataclasses import dataclass, field

logger = logging.getLogger(__name__)

# Add parent directory to path for importing genizah_core
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from genizah_core import (
    get_library_display,
)
from shared.synthetic_sys_id import is_synthetic_sys_id  # noqa: F401  Imported as a defensive marker. Synthetic-aware page-count plumbing flows through web/pages/browse_enrichment.py (cambridge_images population) — NOT through this file. get_cambridge_manifest_with_bridge returns a single manifest URL string, not a dict with canvases.
from web.state import state
from shared.sys_id_patterns import CORPUS_SYS_ID_PATTERN
from shared.browse_map_utils import last_number
from shared.new_readings import reading_for
from shared.metadata_manager import OXFORD_IMAGE_CREDIT_EN

# Library-specific attribution: (english, hebrew) tuples.
# None = attribution comes from IIIF manifest (don't override).
# Missing key = NLI default.
_NLI_EN = 'National Library of Israel'
_NLI_HE = '\u05d4\u05e1\u05e4\u05e8\u05d9\u05d9\u05d4 \u05d4\u05dc\u05d0\u05d5\u05de\u05d9\u05ea'

ATTRIBUTION_BY_LIBRARY = {
    'CUL': None,        # Cambridge IIIF manifest provides attribution
    'JTS': None,        # JTS/Princeton Figgy manifest provides attribution
    'Manchester': ('The University of Manchester Library \u00b7 CC BY-NC-SA 4.0',
                   'The University of Manchester Library \u00b7 CC BY-NC-SA 4.0'),
    # Oxford's Genizah Fragments licence (2026-09-02): credit form is
    # "Image provided by [owner]" with a link to the site; it is NOT CC BY-NC.
    'Oxford': (OXFORD_IMAGE_CREDIT_EN,
               'התמונה באדיבות ספריות הבודליאנה, אוניברסיטת אוקספורד'),
    'BL': (f'British Library \u00b7 image: {_NLI_EN}',
           f'\u05d4\u05e1\u05e4\u05e8\u05d9\u05d9\u05d4 \u05d4\u05d1\u05e8\u05d9\u05d8\u05d9\u05ea \u00b7 image: {_NLI_HE}'),
    'RNL': (f'National Library of Russia \u00b7 image: {_NLI_EN}',
            f'\u05d4\u05e1\u05e4\u05e8\u05d9\u05d9\u05d4 \u05d4\u05dc\u05d0\u05d5\u05de\u05d9\u05ea \u05e9\u05dc \u05e8\u05d5\u05e1\u05d9\u05d4 \u00b7 image: {_NLI_HE}'),
    'AIU': (f'Alliance Isra\u00e9lite Universelle \u00b7 image: {_NLI_EN}',
            f'\u05d0\u05dc\u05d9\u05d0\u05e0\u05e1 \u05d9\u05e9\u05e8\u05d0\u05dc\u05d9\u05ea \u05d0\u05d5\u05e0\u05d9\u05d1\u05e8\u05e1\u05dc\u05d9\u05ea \u00b7 image: {_NLI_HE}'),
    'Mosseri': (f'Mosseri Collection \u00b7 image: {_NLI_EN}',
                f'\u05d0\u05d5\u05e1\u05e3 \u05de\u05d5\u05e1\u05e8\u05d9 \u00b7 image: {_NLI_HE}'),
    'Gaster': (f'Gaster Collection \u00b7 image: {_NLI_EN}',
               f'\u05d0\u05d5\u05e1\u05e3 \u05d2\u05e1\u05d8\u05e8 \u00b7 image: {_NLI_HE}'),
    'Halper': (f'Halper Collection \u00b7 image: {_NLI_EN}',
               f'\u05d0\u05d5\u05e1\u05e3 \u05d4\u05dc\u05e4\u05e8 \u00b7 image: {_NLI_HE}'),
    'Westminster': (f'Westminster College \u00b7 image: {_NLI_EN}',
                    f'\u05de\u05db\u05dc\u05dc\u05ea \u05d5\u05e1\u05d8\u05de\u05d9\u05e0\u05e1\u05d8\u05e8 \u00b7 image: {_NLI_HE}'),
    'Freer': (f'Freer Gallery of Art \u00b7 image: {_NLI_EN}',
              f'Freer Gallery of Art \u00b7 image: {_NLI_HE}'),
    'HUC': (f'Hebrew Union College \u00b7 image: {_NLI_EN}',
            f'\u05d4\u05d9\u05d1\u05e8\u05d5 \u05d9\u05d5\u05e0\u05d9\u05d5\u05df \u05e7\u05d5\u05dc\u05d2\u05f3 \u00b7 image: {_NLI_HE}'),
}
from web.translations import get_language


def _get_library_attribution(library_code: str) -> Optional[str]:
    """Get language-aware attribution for a library code, or None to keep IIIF manifest."""
    entry = ATTRIBUTION_BY_LIBRARY.get(library_code)
    if entry is None:
        return None  # None in dict = keep IIIF manifest; missing key handled by caller
    if isinstance(entry, tuple):
        return entry[1] if get_language() == 'he' else entry[0]
    return entry

# ============================================================================
# Data Classes
# ============================================================================

@dataclass
class SearchResult:
    """Structured search result for the web UI."""
    uid: str
    sys_id: str
    display: Dict[str, str]
    snippet: str
    raw_header: str
    source: str
    full_text: str = ''
    highlight_pattern: Optional[str] = None
    cross_page: bool = False
    page_highlights: List[Dict] = field(default_factory=list)
    scope: str = 'page'
    library_code: str = ''  # Library code (e.g., 'CUL', 'JTS')

@dataclass
class BrowsePage:
    """Page data with navigation info."""
    uid: str
    p_num: int
    text: str
    full_header: str
    total_pages: int
    current_idx: int
    sys_id: str
    fl_id: Optional[str] = None
    shelfmark: str = ''
    title: str = ''
    # Never built from the locator's FL id: NLI renumbered its image ids, and the index's
    # locators carry the old ones (none of 33 sampled was in NLI's manifests, 2026-11-28).
    # Browse asks for the image by its place (web/components/image_resolution.py).
    thumb_url: Optional[str] = None
    image_url: Optional[str] = None
    internal_index: int = 0
    attribution: str = ''  # Image credit/attribution
    attribution_nli: str = ''  # NLI/Ktiv credit for the SAME folio, shown when the NLI image is what is displayed (Oxford pages fall back to it)
    is_oxford: bool = False  # Whether this is an Oxford manuscript
    is_cambridge: bool = False # Whether this is a Cambridge manuscript
    external_url: Optional[str] = None # URL to external viewer (Bodleian/CUDL)
    oxford_part_id: Optional[str] = None # Oxford Part ID (e.g. "MS. Heb. d. 29/2")
    oxford_part_display: str = '' # Display name for part (e.g. "heb. d. 29 part 2")
    oxford_part_label: str = ''  # Header badge text: "part 2" / "fol. 27" / '' (shared codicological.get_part_label)
    oxford_part_metadata: Dict[str, str] = field(default_factory=dict) # Oxford Part metadata
    library_code: str = ''  # Library code (e.g., 'CUL', 'JTS')
    library_name: str = ''  # Full library name for display
    folio_label: str = ''  # Current folio label (e.g., '1r', '2v')
    image_source_info: Dict = field(default_factory=dict)  # {nli_fgp: bool, cambridge: bool, image_count: int}
    folio_images: List[Dict] = field(default_factory=list)  # Folio sequence from NliCrossrefService
    cambridge_images: List[Dict] = field(default_factory=list)  # Cambridge IIIF canvas URLs from nli_cache images_ext
    external_provider: str = ''  # Provider of images_ext, e.g. cambridge, manchester, jts, katz
    cambridge_alignment: Optional[Dict] = None  # 260421-aln: CUDL↔NLI alignment verdict (see shared.nli_crossref_service.classify_cambridge_alignment)
    physical_metadata: Optional[Dict] = None  # {material, num_folio, num_bifolio, size} from NLI crossref
    nli_stale_from: Optional[float] = None  # epoch of the oldest stored NLI answer served because NLI could not answer (shared/nli_metadata_store.py); None when fresh
    library_viewer_url: Optional[Dict] = None  # {url, label, library_abbrev} for holding library link
    # Volume-aware browse (multi-IE manuscripts)
    volume_ie: Optional[str] = None  # Active IE identifier (e.g. 'IE89040977')
    volume_suffix: int = 1  # IIIF manifest suffix for active IE (1=primary)
    volume_count: int = 1  # Total number of volumes/IEs for this manuscript
    volumes: List[Dict] = field(default_factory=list)  # [{ie_id, suffix, page_count}, ...]
    volume_pages: Dict[str, int] = field(default_factory=dict)  # the pages Browse goes through, by ie_id
    bodleian_links: Dict[str, str] = field(default_factory=dict)  # recto, verso, volume as catalogued
    katz_component_links: List[Dict[str, str]] = field(default_factory=list)
    metadata_only: bool = False
    places: Optional[List] = None  # (number, volume) of each page there is, where the numbers have gaps
    reading: Optional[Dict] = None  # the page's second automatic transcription (shared/new_readings.py)

    @property
    def place(self) -> int:
        """Which of the pages this is, from 1: its number, where the numbers have no gaps."""
        return self.current_idx if self.places else self.p_num

    @property
    def last_number(self) -> int:
        """How far the pages' numbers go: what a box that takes a page's number says it is of."""
        return last_number({'places': self.places, 'total_pages': self.total_pages})

@dataclass
class ManuscriptPageIds:
    """A manuscript's discovery `page_id` list.

    `resolved` is the load-bearing field. An EMPTY `page_ids` means one of two
    completely different things -- "this manuscript has no resolvable pages"
    (the browse map is absent, the sys_id is unknown, no header parsed) or
    "there is nothing here" -- and the discovery panel must be able to tell
    them apart, because querying an empty page set and rendering a zero would
    present a resolution failure as a fact about the manuscript.
    """
    sys_id: str
    page_ids: List[str] = field(default_factory=list)
    total: int = 0          # BEFORE the bound below is applied
    truncated: bool = False
    resolved: bool = False


@dataclass
class DocumentPage:
    """Single page data for document viewer."""
    uid: str
    p_num: int
    text: str
    full_header: str
    fl_id: Optional[str] = None
    sys_id: str = ''
    #: The text is this reading's: the page has none of MiDRASH-v0.8 (shared/new_pages.py).
    reading: Optional[Dict] = None

@dataclass
class ManuscriptInfo:
    sys_id: str
    shelfmark: str
    title: str
    page_count: int = 0
    thumb_url: Optional[str] = None
    has_external_images: bool = False
    oxford_part_id: Optional[str] = None
    attribution: str = ''
    library_code: str = ''  # Library code (e.g., 'CUL', 'JTS')

@dataclass
class ImageInfo:
    label: str
    url: str
    thumb_url: str
    source: str
    fl_id: Optional[str] = None
    folio_num: Optional[int] = None

# ============================================================================
# Image URL Helpers
# ============================================================================

NLI_IIIF_BASE = "https://iiif.nli.org.il/IIIFv21"

# get_thumbnail_url(fl_id) / get_full_image_url(fl_id) built NLI image addresses from an FL
# id; every caller passed a search-index locator's, which NLI no longer knows (it renumbered
# its ids; 0 of 33 sampled locators in its manifests, 2026-11-28). Removed with their callers:
# ask for a page's image by its place, /api/nli_image_by_sysid (image_resolution.py).

def build_iiif_image_url(base_url: str, size: str = 'full') -> str:
    if not base_url: return ''
    if size == 'thumb': size_param = '400,'
    elif size == 'full': size_param = '2000,'
    else: size_param = size
    return f"{base_url}/full/{size_param}/0/default.jpg"


# ============================================================================
# Discovery page-ID resolution
# ============================================================================

#: A multi-volume manuscript can carry many pages (the largest in the corpus
#: carries 427 claims, and 429 manuscripts carry over 50), and the resulting
#: list becomes an `IN (...)` bind list -- so it is BOUNDED, and the accessor
#: says when it truncated rather than silently shortening the manuscript.
DISCOVERY_PAGE_ID_LIMIT = 500

#: A discovery `page_id` IS the corpus page header:
#: `{sys_id}_{IE...}_{P00000N}_{FL...}` -- verified against both the asset and
#: `Transcriptions.txt`, whose `==> ... <==` markers carry exactly this token.
#: All four components are REQUIRED: a LOCAL ("My Library") header carries an
#: `F####` component instead of an `IE` one and is not a Genizah page at all,
#: so it must never resolve here.
#: NARROWED to the CORPUS namespace: the sys_id group used to
#: accept 97 as well, which contradicted the note above -- a LOCAL record is
#: not a Genizah page and must never resolve here. Do not re-widen; see
#: shared/sys_id_patterns.py.
_DISCOVERY_PAGE_ID_RE = re.compile(
    CORPUS_SYS_ID_PATTERN + r'_(IE\d+)_P(\d+)_(FL\d+)'
)


def discovery_page_id_from_header(full_header: str) -> Optional[str]:
    """The discovery `page_id` for a browse-map page header, or None.

    Normalizes the page component to the asset's own six-digit zero padding,
    so a header written `P2` resolves to the same id the sidecar stores as
    `P000002`. Pure and side-effect free -- unit-testable without app state.
    """
    if not full_header:
        return None
    match = _DISCOVERY_PAGE_ID_RE.search(str(full_header))
    if not match:
        return None
    sys_id, ie_id, p_num, fl_id = match.groups()
    try:
        page_component = f"P{int(p_num):06d}"
    except (TypeError, ValueError):  # pragma: no cover -- \d+ guarantees an int
        return None
    return f"{sys_id}_{ie_id}_{page_component}_{fl_id}"


def is_oxford_manuscript(shelfmark: str = '', library_code: str = '') -> bool:
    """Is it one of the Bodleian's manuscripts? The library's code decides where there is one.

    The shelfmark speaks only for a manuscript without a code: "Ms. Heb." opens some 450 shelfmarks
    of other libraries too (the National Library of Israel, the BnF), whose images were asked for at
    the Bodleian and never came.
    """
    code = (library_code or '').strip().lower()
    if code and code != 'unknown':
        return code == 'oxford'
    shelfmark_lower = (shelfmark or '').strip().lower()
    return shelfmark_lower.startswith('ms heb') or shelfmark_lower.startswith('ms. heb')


def bodleian_links_for_page(page, codico, folio_images, part_meta=None):
    """Resolve this browse or search-result page against the Bodleian catalogue."""
    from shared.codicological import get_bodleian_links
    if part_meta is None and codico:
        part_id = codico.get_part_for_folio(page.sys_id)
        part_meta = codico.get_part_metadata(part_id) if part_id else None
    if not part_meta and codico:
        part_meta = {'volume_url': codico.get_bodleian_volume_url(page.shelfmark)}
    return get_bodleian_links(
        part_meta, page.shelfmark, folio_offset=max(0, (page.volume_suffix or 1) - 1),
        page_num=page.p_num or 1, total_pages=page.total_pages or len(folio_images), folio_images=folio_images,
    )


def get_oxford_direct_image_url(shelfmark: str = '', page_idx: int = 0, folio_offset: int = 0) -> str:
    """Build direct Bodleian image URL from Oxford shelfmark (MS heb. e.93/58).

    Args:
        folio_offset: For multi-IE manuscripts, offset the folio number by this amount
                      (e.g., Volume 2 of d.50/19 → folio 20 = offset 1).
    """
    if not shelfmark:
        return ''
    from shared.codicological import current_oxford_shelfmark
    match = re.match(
        r'^(?:MS\.?\s*)?Heb\.?\s*([a-z])\.?\s*(\d+)[./](\d+)',
        current_oxford_shelfmark(shelfmark).strip(),
        re.IGNORECASE,
    )
    if not match:
        return ''
    letter, volume, folio = match.groups()
    folio_num = int(folio) + folio_offset
    side = 'b' if int(page_idx or 0) % 2 == 1 else 'a'
    return f"https://hebrew.bodleian.ox.ac.uk/fragments/full/MS_HEB_{letter}_{volume}_{folio_num}{side}.jpg"


def get_oxford_image_src(shelfmark: str = '', page_idx: int = 0, folio_offset: int = 0, *,
                         thumbnail: bool = False) -> str:
    """The address an ``<img>`` loads a Bodleian leaf from: the website's
    ``/api/bodleian_image/...`` path for ``get_oxford_direct_image_url``'s image, or '' when the
    shelfmark names none.

    A reader's browser never loads the Bodleian's own image address: only the website's server
    asks the Bodleian, as one named client (shared/bodleian_images.py, GS-255). The direct URL
    stays what a person's link opens. ``thumbnail``: the Bodleian's thumbnail of the same side,
    for a list or a grid.
    """
    from shared.bodleian_images import proxy_path
    return proxy_path(get_oxford_direct_image_url(shelfmark, page_idx, folio_offset), thumbnail=thumbnail)

# ============================================================================
# Shelfmark lookup that says how it matched
# ============================================================================

#: How resolve_shelfmark found its manuscripts. 'exact', 'catalogue_form' and 'alias' name
#: the manuscripts meant; 'suggestions' are only similar shelfmarks; 'none' found nothing.
SHELFMARK_MATCH_KINDS = ('exact', 'catalogue_form', 'alias', 'suggestions', 'none')
SHELFMARK_LOOKUP_LIMIT = 100


@dataclass
class ShelfmarkMatch:
    kind: str
    manuscripts: List[ManuscriptInfo] = field(default_factory=list)
    total: int = 0          # the full count, before the limit cut `manuscripts`
    spelling: str = ''      # kind 'alias': the catalogue's spelling the resolver answered


def _alias_lookups(text: str) -> Tuple[Tuple[str, str], ...]:
    """``(lookup, spelling)`` pairs for the alias step: the candidates of
    ``shared/shelfmark_alias.py::alias_candidates`` for the input, then for the input without a
    library's name in front (``CUL L-G Bible 6.26``). A candidate of the second kind is looked up
    with that name in front again (``CUL L-G Bib. VI 26``), so the resolver keeps the library it
    names (``catalog_shelfmark.named_library_exact``); the spelling, without it, is what is shown
    and searched. Pure: no catalogue read."""
    from shared.browse_map_utils import _strip_library_prefix
    from shared.shelfmark_alias import alias_candidates
    pairs = [(c, c) for c in alias_candidates(text)]
    bare = _strip_library_prefix(text)
    if bare and bare != text:
        named = text[:len(text) - len(bare)]
        pairs += [(named + c, c) for c in alias_candidates(bare) if c not in {s for _l, s in pairs}]
    return tuple(pairs)


def alias_spellings(query: str) -> Tuple[str, ...]:
    """The catalogue spellings the alias step tries for *query* (``_alias_lookups``). Pure: no
    catalogue read, so a caller may ask it first and skip the lookup when it is empty."""
    return tuple(spelling for _lookup, spelling in _alias_lookups((query or '').strip()))


def _in_catalogue(meta_mgr, entries) -> list:
    """The entries with a libraries.csv row. The resolver's index also holds the NLI cache's
    shelfmarks, and a manuscript known only from there has no record page to open."""
    return [entry for entry in entries if entry.get('sys_id') in meta_mgr.csv_bank]


def _cached_only_count(meta_mgr) -> int:
    """How many manuscripts the NLI cache holds that libraries.csv does not: at most this many
    entries of an answer can be dropped by ``_in_catalogue``."""
    return sum(1 for sys_id, _data in list(meta_mgr.nli_cache.items()) if sys_id not in meta_mgr.csv_bank)


def _answer_entries(answer) -> list:
    if answer.get('sys_id'):
        return [{'sys_id': answer['sys_id'], 'shelfmark': answer.get('selected_shelfmark') or ''}]
    return answer.get('options') or []


def _named_entries(meta_mgr, text, answer) -> list:
    """The catalogue's own entries an exact-or-catalogue-form *answer* for *text* names, all of
    them: an answer cut at its limit is asked for again whole, so the NLI cache's manuscripts
    never fill the cut or the count (a second pass over the index, only for an answer longer
    than the limit)."""
    found = _answer_entries(answer)
    if int(answer['total']) > len(found):
        found = _answer_entries(meta_mgr.resolve_catalog_form(text, limit=int(answer['total'])))
    return _in_catalogue(meta_mgr, found)


def _first_exact_spelling(meta_mgr, lookups, limit):
    """``(spelling, entries)`` for the first ``(lookup, spelling)`` of *lookups* whose lookup the
    resolver answers exactly with a catalogue record, else None. All are checked together, in
    one pass over the index (``resolve_catalog_forms``); a catalogue-form answer (tier ``direct``
    or ``parent``) does not count: a candidate only renames a shelfmark, and only its exact
    answer is the manuscript."""
    answers = meta_mgr.resolve_catalog_forms([lookup for lookup, _spelling in lookups], limit=limit)
    for lookup, spelling in lookups:
        answer = answers.get(lookup) or {}
        if answer.get('tier') != 'exact' or not answer.get('total'):
            continue
        entries = _named_entries(meta_mgr, lookup, answer)
        if entries:
            return spelling, entries
    return None


def _match_manuscripts(meta_mgr, entries) -> List[ManuscriptInfo]:
    found = []
    for entry in entries:
        sys_id = entry['sys_id']
        row = meta_mgr.csv_bank.get(sys_id) or {}
        found.append(ManuscriptInfo(
            sys_id=sys_id,
            shelfmark=entry.get('shelfmark') or row.get('shelfmark', ''),
            title=entry.get('title') or row.get('title', ''),
            library_code=row.get('library_code', ''),
        ))
    return found


def resolve_shelfmark(query: str, limit: int = SHELFMARK_LOOKUP_LIMIT, *,
                      suggestions: bool = True) -> ShelfmarkMatch:
    """The manuscripts a shelfmark names, and how they matched, in one order:

    1. ``MetadataManager.resolve_catalog_form``: an exact match, or a catalogue form, with the
       full count (so one record is told from one of several);
    2. the alias, only where step 1 found nothing: the spellings of
       ``alias_spellings``, checked together, and only one the resolver answers exactly
       (kind ``alias``, ``spelling`` the one it answered). An alias changes how a shelfmark is
       written, never which manuscript is meant: it replaces only the suggestions of step 3;
    3. only then the old resolver, whose answers are suggestions: a similar shelfmark is
       never the manuscript meant, even when it is the only one. ``suggestions=False`` skips
       this step (kind ``none`` instead), for a caller that asks only for steps 1 and 2.

    ``search_by_shelfmark`` (Browse, Joins Lab) keeps its own behaviour, where a lone
    suggestion counts as exact, and asks this for the alias. Blocking (the resolver passes over
    the whole index): call it off the event loop. Needs a loaded catalogue
    (``MetadataManager.catalogue_loaded``).

    Only manuscripts with a libraries.csv row are returned, at every step (``_in_catalogue``):
    the plain record page can serve no other, so an answer naming only the NLI cache's
    manuscripts counts as no answer, and the count leaves them out.
    """
    meta_mgr = state.meta_mgr
    text = (query or '').strip()
    if not text or meta_mgr is None:
        return ShelfmarkMatch('none')
    answer = meta_mgr.resolve_catalog_form(text, limit=limit)
    if answer.get('total'):
        kind = 'exact' if answer.get('tier') == 'exact' else 'catalogue_form'
        entries = _named_entries(meta_mgr, text, answer)
        if entries:
            return ShelfmarkMatch(kind, _match_manuscripts(meta_mgr, entries[:limit]), len(entries))

    lookups = _alias_lookups(text)
    if lookups:
        hit = _first_exact_spelling(meta_mgr, lookups, limit)
        if hit:
            spelling, entries = hit
            return ShelfmarkMatch('alias', _match_manuscripts(meta_mgr, entries[:limit]), len(entries), spelling)
    if not suggestions:
        return ShelfmarkMatch('none')

    # Asked for as many more as the NLI cache could put first, so that after they are dropped
    # the cut still holds `limit` of the catalogue's own (the resolver builds the whole list
    # before it cuts it, so a larger limit costs no second pass).
    old = meta_mgr.resolve_system_by_shelfmark(text, limit=limit + _cached_only_count(meta_mgr))
    entries = _in_catalogue(meta_mgr, _answer_entries(old))[:limit]
    if not entries:
        return ShelfmarkMatch('none')
    return ShelfmarkMatch('suggestions', _match_manuscripts(meta_mgr, entries), len(entries))


def shelfmark_search_retry(query: str) -> Optional[Tuple[str, frozenset]]:
    """``(spelling, sys_ids)`` to search again with, for a Shelfmark search that found nothing
    (the API's and MCP's, ``web/search_api.py``), or None.

    Tried: the alias spellings (``_alias_lookups``), then the input without a library's name in
    front (``CUL L-G Bib. VI 26``: the resolver strips the name, the Shelfmark search does not).
    Each is looked up with any library's name the input had, so the resolver keeps that library
    (``JTS ZZ 5.5`` names JTS's record, not CUL's of the same shelfmark), and searched without it.
    They are checked together, in one pass, and only one the resolver answers exactly with a
    catalogue record is returned, with the records it names: the search again is bound to them,
    because the Shelfmark search reads a spelling far more widely than the resolver (`A 1`, left
    of `Manchester A 1`, finds tens of thousands of records there, one here). Nothing is read
    when there is nothing to try, or while the catalogue is still loading (an index of a partial
    catalogue would be kept). A failure here is logged and answers None: it must never take the
    search's own answer away.
    """
    from shared.browse_map_utils import _strip_library_prefix
    meta_mgr = state.meta_mgr
    text = (query or '').strip()
    if not text or meta_mgr is None:
        return None
    lookups = list(_alias_lookups(text))
    bare = _strip_library_prefix(text)
    if bare and bare != text and bare not in {s for _l, s in lookups}:
        lookups.append((text, bare))
    if not lookups:
        return None
    try:
        if not meta_mgr.catalogue_loaded():
            return None
        hit = _first_exact_spelling(meta_mgr, lookups, SHELFMARK_LOOKUP_LIMIT)
    except Exception:
        logger.warning('Shelfmark spelling lookup failed for %r', text, exc_info=True)
        return None
    if not hit:
        return None
    spelling, entries = hit
    return spelling, frozenset(entry['sys_id'] for entry in entries)


# ============================================================================
# Service Proxy
# ============================================================================

class GenizahService:
    """Proxy class that maps Service calls to the global State objects."""

    @property
    def is_ready(self) -> bool:
        return state.is_ready()

    @property
    def index_exists(self) -> bool:
        return state.searcher and state.searcher.index is not None

    @property
    def init_error(self) -> Optional[str]:
        return None

    def initialize(self) -> bool:
        # Initialization is handled by main.py startup thread
        return True

    def search_by_shelfmark(self, shelfmark_query: str, limit: int = 100) -> Tuple[List[ManuscriptInfo], bool]:
        """
        Search for manuscripts by shelfmark using MetadataManager.resolve_system_by_shelfmark().

        This uses the same logic as the desktop app:
        - Normalizes query and all shelfmarks for comparison
        - Finds exact matches first, then partial matches
        - Sorts using natural_sort_key (100.1, 100.2, 100.10 not 100.1, 100.10, 100.2)

        Where the resolver names no single manuscript and the alias rewrites the input
        (``alias_spellings``), ``resolve_shelfmark`` is asked for an alias answer before the
        suggestions are kept: its answer is then what the catalogue's
        spelling gives here, one manuscript opened and several listed. An exact match or a
        catalogue form still comes first, there as here.

        Returns:
            Tuple of (list of ManuscriptInfo, exact_match_found boolean)
            If single exact match is found, returns that match with exact_match=True.
            Otherwise returns sorted suggestions with exact_match=False.
        """
        if not self.is_ready or not state.meta_mgr:
            return [], False

        try:
            # Use the same resolution logic as desktop app
            result = state.meta_mgr.resolve_system_by_shelfmark(shelfmark_query, limit=limit)
            if not result.get('sys_id') and alias_spellings(shelfmark_query):
                match = resolve_shelfmark(shelfmark_query, limit, suggestions=False)
                if match.kind == 'alias':
                    result = state.meta_mgr.resolve_system_by_shelfmark(match.spelling, limit=limit)

            # Single exact match found
            if result.get('sys_id'):
                sys_id = result['sys_id']
                library_code = state.meta_mgr.get_library_for_id(sys_id) if state.meta_mgr else ''
                return [ManuscriptInfo(
                    sys_id=sys_id,
                    shelfmark=result.get('selected_shelfmark', ''),
                    title='',  # Title fetched later if needed
                    library_code=library_code
                )], True

            # Multiple options - already sorted by natural_sort_key in genizah_core
            options = result.get('options', [])
            if not options:
                return [], False

            manuscripts = []
            for opt in options:
                sys_id = opt['sys_id']
                library_code = state.meta_mgr.get_library_for_id(sys_id) if state.meta_mgr else ''
                manuscripts.append(ManuscriptInfo(
                    sys_id=sys_id,
                    shelfmark=opt['shelfmark'],
                    title=opt.get('title', ''),
                    library_code=library_code
                ))

            # If there's only one option, treat it as exact match
            if len(manuscripts) == 1:
                return manuscripts, True

            return manuscripts, False

        except Exception as e:
            logger.error("Search by shelfmark error: %s", e)
            return [], False

    def is_warm(self) -> bool:
        """Is the engine's browse map already in memory?

        Consumed by ``shared.browse_service._fetch_core``: while this is False the
        first page resolution pays the one-off cold load (~20 s measured), so the
        core budget is widened instead of 504-ing every request in that window.
        A missing searcher counts as warm -- there is nothing to wait for and the
        resolver will return None -> 404 quickly.
        """
        searcher = getattr(state, 'searcher', None)
        if searcher is None:
            return True
        try:
            from shared.search_engine import SearchEngine
            return SearchEngine._shared_browse_map is not None
        except Exception:
            return True

    def get_browse_page(self, sys_id: str, p_num: Optional[int] = None, direction: int = 0, absolute_index: Optional[int] = None, allow_cross: bool = False, volume_ie: Optional[str] = None) -> Optional[BrowsePage]:
        """Phase A (hot path): Tantivy + csv_bank only. No SQLite/crossref calls.

        Args:
            volume_ie: If set, navigate within this IE's pages only (for multi-IE manuscripts).
        """
        if not self.is_ready: return None
        try:
            result = state.searcher.get_browse_page(
                sys_id, p_num=p_num, next_prev=direction, absolute_index=absolute_index, allow_cross=allow_cross, volume_ie=volume_ie
            )
            if not result: return None

            actual_sys_id = result.get('sys_id', sys_id)
            shelfmark, title = state.meta_mgr.get_meta_for_id(actual_sys_id)
            library_code = state.meta_mgr.get_library_for_id(actual_sys_id)
            library_name = get_library_display(library_code, short=False, lang=get_language()) if library_code else ''

            fl_id = None
            try:
                parsed = state.meta_mgr.parse_full_id_components(result.get('full_header', ''))
                fl_id = parsed.get('fl_id')
            except Exception:
                pass  # PGP enrichment failed for this result; continue without

            # Pure string check -- no I/O
            is_oxford = is_oxford_manuscript(shelfmark, library_code)

            # Default NLI attribution (Phase B will refine if needed)
            attribution = _NLI_HE if get_language() == 'he' else _NLI_EN

            # Volume info for multi-IE manuscripts
            from genizah_core import get_volumes_for_sys_id, _extract_ie_from_header
            volumes = get_volumes_for_sys_id(actual_sys_id)
            active_ie = result.get('volume_ie') or _extract_ie_from_header(result.get('full_header', ''))
            volume_suffix = 1
            if volumes and active_ie:
                for v in volumes:
                    if v['ie_id'] == active_ie:
                        volume_suffix = v['suffix']
                        break

            return BrowsePage(
                uid=result.get('uid', ''),
                metadata_only=result.get('metadata_only', False),
                places=result.get('places'),
                reading=reading_for(result.get('uid')),
                p_num=result.get('p_num', 0),
                text=result.get('text', ''),
                full_header=result.get('full_header', ''),
                total_pages=result.get('total_pages', 0),
                current_idx=result.get('current_idx', 0),
                sys_id=actual_sys_id,
                fl_id=fl_id,
                shelfmark=shelfmark or '',
                title=title or '',
                internal_index=result.get('internal_index', 0),
                attribution=attribution,
                is_oxford=is_oxford,
                library_code=library_code,
                library_name=library_name,
                volume_ie=active_ie,
                volume_suffix=volume_suffix,
                volume_count=len(volumes) if volumes else 1,
                volumes=volumes,
                volume_pages=state.searcher.volume_page_counts(actual_sys_id) if len(volumes) > 1 else {},
            )
        except Exception as e:
            logger.error("Browse page error: %s", e)
            return None

    def get_manuscript_page_ids(
        self, sys_id: str, volume_ie: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> ManuscriptPageIds:
        """A manuscript's discovery `page_id` list.

        NEW plumbing, and the reason it is needed: the discovery panel's
        manuscript scope is served by `page_id IN (...)` -- `discovery_evidence`
        has no `sys_id` index, while `ix_discovery_claim_page_id` exists -- and
        `BrowsePage` does not carry the manuscript's page ids at all (it holds
        the CURRENT uid, page number and totals only). The browse map does, so
        this derives them from it.

        BLOCKING (it may load the browse map). Call it through
        `web.discovery.get_manuscript_page_ids`, which dispatches it off the
        event loop -- the web app runs a SINGLE uvicorn worker, so a
        synchronous load on the loop stalls every concurrent request.

        Volume-aware: `volume_ie` restricts to one IE, exactly as browse
        navigation does for a multi-volume manuscript.

        NEVER raises. An unresolvable manuscript comes back as
        `resolved=False`, which is a DIFFERENT fact from an empty result, and
        the panel must render it differently.
        """
        bound = DISCOVERY_PAGE_ID_LIMIT if limit is None else max(1, int(limit))
        empty = ManuscriptPageIds(sys_id=sys_id)
        if not sys_id:
            return empty
        try:
            searcher = getattr(state, 'searcher', None)
            if searcher is None or not hasattr(searcher, '_load_browse_map'):
                return empty
            browse_map = searcher._load_browse_map() or {}
            pages = browse_map.get(sys_id) or []
            if volume_ie:
                pages = [p for p in pages if p.get('ie_id') == volume_ie]

            page_ids: List[str] = []
            seen = set()
            for entry in pages:
                page_id = discovery_page_id_from_header(entry.get('full_header', ''))
                if page_id and page_id not in seen:
                    seen.add(page_id)
                    page_ids.append(page_id)
        except Exception as e:
            logger.error("get_manuscript_page_ids error for %s: %s", sys_id, e)
            return empty

        if not page_ids:
            return empty
        return ManuscriptPageIds(
            sys_id=sys_id,
            page_ids=page_ids[:bound],
            total=len(page_ids),
            truncated=len(page_ids) > bound,
            resolved=True,
        )

    def get_metadata_only_browse_page(
        self, sys_id: str, p_num: Optional[int] = None
    ) -> Optional[BrowsePage]:
        """Phase A (hot path): csv_bank only for metadata-only records. No SQLite/crossref.

        Returns None if sys_id is not in csv_bank.
        fl_id, images, and enrichment data are populated by Phase B.

        When the caller passes a p_num (e.g. user clicked Next on a
        synthetic row), preserve it on the returned BrowsePage. Phase B
        enrichment derives total_pages from cambridge_images and clamps
        p_num to that range.
        """
        if not self.is_ready or not sys_id:
            return None
        try:
            shelfmark, title = state.meta_mgr.get_meta_for_id(sys_id)
            if shelfmark == 'Unknown':
                return None  # Not in csv_bank

            library_code = state.meta_mgr.get_library_for_id(sys_id)
            library_name = get_library_display(library_code, short=False, lang=get_language()) if library_code else ''

            # Pure string check -- no I/O
            is_oxford = is_oxford_manuscript(shelfmark, library_code)

            # Default NLI attribution (Phase B will refine if needed)
            attribution = _NLI_HE if get_language() == 'he' else _NLI_EN

            requested_p = max(1, p_num) if p_num else 0

            return BrowsePage(
                uid='',
                metadata_only=True,
                p_num=requested_p,
                text='',
                full_header='',
                total_pages=0,
                current_idx=requested_p,
                sys_id=sys_id,
                shelfmark=shelfmark or '',
                title=title or '',
                internal_index=0,
                attribution=attribution,
                is_oxford=is_oxford,
                library_code=library_code,
                library_name=library_name,
            )
        except Exception as e:
            logger.error("Metadata-only browse page error: %s", e)
            return None

    def get_browse_page_by_fl(self, fl_id: str, sys_id: Optional[str] = None) -> Optional[BrowsePage]:
        """Phase A (hot path): Tantivy + csv_bank only. No SQLite/crossref calls."""
        if not self.is_ready: return None
        try:
            result = state.searcher.get_browse_page_by_fl(fl_id, sys_id=sys_id)
            if not result: return None

            actual_sys_id = result.get('sys_id', '')
            shelfmark, title = state.meta_mgr.get_meta_for_id(actual_sys_id)
            library_code = state.meta_mgr.get_library_for_id(actual_sys_id)
            library_name = get_library_display(library_code, short=False, lang=get_language()) if library_code else ''

            fl_id_parsed = None
            try:
                parsed = state.meta_mgr.parse_full_id_components(result.get('full_header', ''))
                fl_id_parsed = parsed.get('fl_id')
            except Exception:
                pass  # IE volume enrichment failed; use default volume

            # Pure string check -- no I/O
            is_oxford = is_oxford_manuscript(shelfmark, library_code)

            # Default NLI attribution (Phase B will refine if needed)
            attribution = _NLI_HE if get_language() == 'he' else _NLI_EN

            # Volume info for multi-IE manuscripts
            from genizah_core import get_volumes_for_sys_id, _extract_ie_from_header
            volumes = get_volumes_for_sys_id(actual_sys_id)
            active_ie = result.get('volume_ie') or _extract_ie_from_header(result.get('full_header', ''))
            volume_suffix = 1
            if volumes and active_ie:
                for v in volumes:
                    if v['ie_id'] == active_ie:
                        volume_suffix = v['suffix']
                        break

            return BrowsePage(
                uid=result.get('uid', ''),
                p_num=result.get('p_num', 0),
                text=result.get('text', ''),
                full_header=result.get('full_header', ''),
                total_pages=result.get('total_pages', 0),
                current_idx=result.get('current_idx', 0),
                places=result.get('places'),
                sys_id=actual_sys_id,
                fl_id=fl_id_parsed,
                reading=reading_for(result.get('uid')),
                shelfmark=shelfmark or '',
                title=title or '',
                internal_index=result.get('internal_index', 0),
                attribution=attribution,
                is_oxford=is_oxford,
                library_code=library_code,
                library_name=library_name,
                volume_ie=active_ie,
                volume_suffix=volume_suffix,
                volume_count=len(volumes) if volumes else 1,
                volumes=volumes,
                volume_pages=state.searcher.volume_page_counts(actual_sys_id) if len(volumes) > 1 else {},
            )
        except Exception as e:
            logger.error("Browse page by FL error: %s", e)
            return None

    def get_full_manuscript(self, sys_id: str) -> List[DocumentPage]:
        """Get all pages for a manuscript."""
        if not self.is_ready: return []
        try:
            pages = state.searcher.get_full_manuscript(sys_id)
            result = []
            for p in pages:
                fl_id = None
                try:
                    parsed = state.meta_mgr.parse_full_id_components(p.get('full_header', ''))
                    fl_id = parsed.get('fl_id')
                except Exception:
                    pass  # Search enrichment failed; continue with available results

                result.append(DocumentPage(
                    uid=p.get('uid', ''),
                    p_num=p.get('p_num', 0),
                    text=p.get('text', ''),
                    full_header=p.get('full_header', ''),
                    fl_id=fl_id,
                    sys_id=sys_id,
                    reading=p.get('reading'),
                ))
            return result
        except Exception as e:
            logger.error("Get full manuscript error: %s", e)
            return []

    def page_count(self, sys_id: str) -> int:
        """How many pages the index holds of a manuscript (0: none), from the browse map alone: the
        Reading Desk's page limit (``shared/shelfmark_tree_limits.py::desk_pages_function``). Blocking
        the first time the map is read: call it off the loop."""
        if not self.is_ready:
            return 0
        try:
            return int(state.searcher.page_count(sys_id))
        except Exception as e:
            logger.debug("page count of %s not read: %s", sys_id, e)
            return 0

    def get_adjacent_shelfmark(self, sys_id: str, direction: int) -> Optional[str]:
        """Get next/prev shelfmark based on file order in Transcriptions.txt.

        Args:
            sys_id: Current system ID
            direction: 1 for next, -1 for previous

        Returns:
            Adjacent system ID or None if at boundary
        """
        if not self.is_ready: return None
        try:
            return state.searcher.get_adjacent_sys_id_by_file_order(sys_id, direction)
        except Exception as e:
            logger.error("Get adjacent shelfmark error: %s", e)
            return None

_service_instance = GenizahService()

def get_service():
    return _service_instance

def init_service():
    return True
