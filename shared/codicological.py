# -*- coding: utf-8 -*-
"""Codicological unit management for Oxford/Neubauer manuscripts.

Extracted from genizah_core.py (v8.3.0 God-File Decomposition).
genizah_core.py retains a permanent same-object re-export shim so all
existing ``from genizah_core import CodicologicalManager`` callers continue working.
"""

import json
import logging
import os
import re

from shared import same_manuscript
from shared.browse_map_utils import natural_sort_key
from shared.config import Config

LOGGER = logging.getLogger("genizah." + __name__)

_OXFORD_SHELFMARK = re.compile(
    r"(?:MS\.?\s*)?(Heb|Georg|Syr)\.?\s*([a-z])\.?\s*(\d+)"
    r"\s*(\*|\([PR]\))?(?:\s*[/.]\s*(\d+)(?:\(([a-z]+)\)|([a-z]+))?"
    r"(?:[-–]\d+)?)?",
    re.IGNORECASE,
)
_OXFORD_SIDE_LABEL = re.compile(r"(\d+(?:\([a-z]+\))?)([ab])")
_OXFORD_SITE = "https://hebrew.bodleian.ox.ac.uk/"


def current_oxford_shelfmark(shelfmark):
    """The number the Bodleian now has a leaf under, for one written with its former number ("arch. O.d.8/23" is
    MS heb. d.32/23, "MS heb. e.56/33" is e.82/6); any other shelfmark as it is. Its images go by the new one."""
    name = (shelfmark or "").partition("|")[0].strip()
    match = re.fullmatch(r"arch\.\s*O\.\s*d\.\s*8\s*[/.]\s*(\d+)", name, re.IGNORECASE)
    if match:
        return f"MS heb. d.32/{match.group(1)}"
    match = re.fullmatch(r"MS\.?\s*heb\.?\s*e\.?\s*56\s*[/.]\s*(\d+)", name, re.IGNORECASE)
    if match and 33 <= int(match.group(1)) <= 39:
        return f"MS heb. e.82/{int(match.group(1)) - 27}"
    return shelfmark


def _oxford_volume_and_folio(shelfmark):
    """Convert local and Oxford punctuation to the catalogue's volume and folio keys."""
    match = _OXFORD_SHELFMARK.fullmatch((current_oxford_shelfmark(shelfmark) or "").partition("|")[0].strip())
    if not match:
        return "", ""
    language, letter, number, mark, folio, qualifier, bare_qualifier = match.groups()
    volume = f"MS. {language.title()}. {letter.lower()}. {number}"
    if mark:
        volume += "*" if mark == "*" else f" {mark.upper()}"
    qualifier = qualifier or bare_qualifier
    if qualifier:
        folio += f"({qualifier.lower()})"
    return volume, folio or ""


def bodleian_cache_needs_refresh(meta_mgr, sys_id, entry):
    """Check persisted Oxford assignments against the currently loaded catalogue."""
    record = (getattr(meta_mgr, "csv_bank", {}) or {}).get(sys_id) or {}
    if record.get("library_code") != "Oxford":
        return False
    catalogue = getattr(meta_mgr, "codico_mgr", None)
    entry = entry or {}
    if getattr(catalogue, "_loaded", False) is not True:
        # During startup the volume names may already disprove the cached part.
        old_volume, _ = _oxford_volume_and_folio((entry.get("oxford_part_id") or "").partition("/")[0])
        volume, _ = _oxford_volume_and_folio(record.get("shelfmark"))
        return bool(volume and old_volume and volume != old_volume)
    part = catalogue.get_part_for_folio(sys_id)
    if entry.get("oxford_part_id") != part:
        return True
    current = catalogue.get_part_metadata(part)
    volume = current.get("volume_url") or catalogue.get_bodleian_volume_url(record.get("shelfmark"))
    cached = entry.get("oxford_part_metadata") or {}
    if (cached.get("volume_url") or "") != volume:
        return True
    old_url = entry.get("external_url") or ""
    return old_url.startswith(_OXFORD_SITE) and old_url != current.get("direct_link")


def get_bodleian_links(part_meta, shelfmark, *, folio_offset=0, folio_num=None,
                       page_num=1, total_pages=0, folio_images=()):
    """Link a catalogue volume and the attested image(s) of one physical leaf.

    The Oxford image list can be incomplete or out of order. For records with
    several leaves, match the original library filename from the NLI crossref.
    An explicit folio from the Oxford image viewer takes precedence.
    """
    part_meta = part_meta or {}
    links = {}
    volume_url = part_meta.get("volume_url") or ""
    if re.fullmatch(re.escape(_OXFORD_SITE) + r"catalog/volume_\d+", volume_url):
        links["volume"] = volume_url
    images = part_meta.get("images") or []
    volume, folio = _oxford_volume_and_folio(shelfmark)
    side = {1: "a", 2: "b"}.get(page_num)
    if folio_num is not None:
        folio = str(folio_num).lower()
    elif folio_offset:
        # Each of the mapped secondary Oxford IEs represents the next leaf.
        folio = str(int(folio) + folio_offset) if folio.isdigit() else ""
        if page_num not in (1, 2):
            return links
    elif folio_images and len(folio_images) == total_pages and 1 <= page_num <= total_pages:
        row = folio_images[page_num - 1]
        # Repeated local labels mean the rows cannot be aligned to display order.
        if sum(i.get("folio_label") == row.get("folio_label") for i in folio_images) != 1:
            return links
        filename = (row.get("image_source_name") or "").lower().removesuffix(".jpg")
        for image in images:
            url = image.get("full_url") or ""
            if filename and url.lower().endswith("/" + filename + ".jpg"):
                match = _OXFORD_SIDE_LABEL.fullmatch(image.get("label") or "")
                if not match:
                    return links
                folio, side = match.groups()
                break
        else:
            # Some leaves are absent from the harvested Oxford catalogue. Keep
            # the historical direct link only if the NLI crossref records the
            # exact expected filename for this leaf and side.
            if total_pages <= 2 and folio.isdigit() and volume.startswith("MS. Heb. "):
                prefix = volume.replace("MS. Heb. ", "MS_HEB_").replace(". ", "_")
                source = f"{prefix}_{folio}{side}"
                if source.lower() == filename and not any(
                        i.get("label") in (folio + "a", folio + "b") for i in images):
                    links["current"] = _OXFORD_SITE + "fragments/full/" + source + ".jpg"
                    return links
            if total_pages > 2 or filename.startswith("ms_"):
                # Keep any other attested side of this leaf visible, even
                # when the active side's filename is absent.
                side = None
                if total_pages > 2:
                    return links
    elif total_pages > 2 or page_num > 2:
        return links

    for image in images:
        label = image.get("label") or ""
        url = image.get("full_url") or ""
        if label not in (folio + "a", folio + "b") or not url.startswith(_OXFORD_SITE + "fragments/full/"):
            continue
        links["recto" if label.endswith("a") else "verso"] = url
        if label[-1] == side:
            links["current"] = url
    return links


def bodleian_image_link_items(links):
    """The links offered together above a Bodleian scan in either app."""
    for key, label in (('recto', 'Recto'), ('verso', 'Verso'), ('volume', 'Whole volume')):
        if links.get(key):
            yield key, label, links[key]
    current = links.get('current')
    if current and current not in (links.get('recto'), links.get('verso')):
        yield 'current', 'Open in Bodleian Libraries', current


class CodicologicalManager:
    """
    Manages codicological units (Parts) for Oxford manuscripts.
    Maps between our folio-based system IDs and Oxford's Neubauer catalog Parts.

    A "Part" is a codicological unit in the Neubauer catalog that may contain
    multiple folios (and thus multiple system IDs in our system).
    """

    def __init__(self):
        # Core mappings
        self.folio_to_part = {}       # sys_id → part_id (e.g., "MS. Heb. d. 29/2")
        self.part_to_folios = {}      # part_id → [sys_ids] (ordered by folio number)
        self.part_metadata = {}       # part_id → {title, contents, provenance, images, ...}
        self.part_to_volume = {}      # part_id → volume_number (for grouping)

        # For autocomplete: [(display_text, normalized, part_id)]
        self.part_autocomplete = []

        # Raw JSON data (loaded once)
        self._oxford_db = {}
        self._loaded = False

        # Volume structure: volume_num → {part_id → folio_range}
        self._volume_parts = {}

    def load(self, csv_bank=None):
        """
        Load Oxford database and build all mappings.

        Args:
            csv_bank: Optional dict of sys_id → {shelfmark, title, oxford_part_id}
                      from MetadataManager for resolving missing parts.
        """
        if self._loaded:
            return True

        if not os.path.exists(Config.OXFORD_DB):
            LOGGER.warning("Oxford database not found at %s", Config.OXFORD_DB)
            return False

        try:
            LOGGER.info("Loading Oxford codicological database from %s", Config.OXFORD_DB)
            with open(Config.OXFORD_DB, 'r', encoding='utf-8') as f:
                self._oxford_db = json.load(f)

            self._build_part_mappings()
            self._build_folio_mappings(csv_bank)
            self._build_autocomplete_list()

            self._loaded = True
            LOGGER.info("Loaded %d codicological parts from Oxford database", len(self.part_metadata))
            return True

        except MemoryError:
            raise
        except Exception as e:
            LOGGER.error("Failed to load Oxford database: %s", e)
            return False

    def _build_part_mappings(self):
        """Build part_metadata and volume structure from JSON."""
        for volume_num, parts in self._oxford_db.items():
            self._volume_parts[volume_num] = {}

            for part_id, part_data in parts.items():
                # Store metadata
                self.part_metadata[part_id] = {
                    'title': part_data.get('metadata', {}).get('title', ''),
                    'contents': part_data.get('metadata', {}).get('contents', ''),
                    'provenance': part_data.get('metadata', {}).get('provenance', ''),
                    'languages': part_data.get('metadata', {}).get('languages', ''),
                    'volume_url': part_data.get('volume_url', ''),
                    'direct_link': part_data.get('direct_link', ''),
                    'folio_range': part_data.get('folio_range', []),
                    'images': part_data.get('images', []),
                }

                self.part_to_volume[part_id] = volume_num

                # Store folio range for later resolution
                folio_range = part_data.get('folio_range', [])
                if folio_range and len(folio_range) == 2:
                    self._volume_parts[volume_num][part_id] = folio_range

                # Initialize empty folio list (will be populated from CSV)
                self.part_to_folios[part_id] = []

    def _build_folio_mappings(self, csv_bank=None):
        """
        Build folio→part mappings using CSV data.
        For entries with oxford_part_id, use it directly.
        For entries without, try to resolve using folio_range from JSON.
        """
        if csv_bank is None:
            return

        # First pass: direct mappings from CSV oxford_part_id
        for sys_id, data in csv_bank.items():
            oxford_part_id = data.get('oxford_part_id', '')
            if oxford_part_id and oxford_part_id in self.part_metadata:
                self.folio_to_part[sys_id] = oxford_part_id
                if sys_id not in self.part_to_folios[oxford_part_id]:
                    self.part_to_folios[oxford_part_id].append(sys_id)

        # Second pass: resolve missing parts using folio_range
        second_records = same_manuscript.listed()
        for sys_id, data in csv_bank.items():
            if sys_id in self.folio_to_part:
                continue  # Already mapped

            shelfmark = data.get('shelfmark', '')
            resolved_part = self._resolve_part_by_folio_range(shelfmark)
            if resolved_part:
                self.folio_to_part[sys_id] = resolved_part
                # A second record of a leaf that is in the part already is not another leaf of it.
                if sys_id not in second_records and sys_id not in self.part_to_folios[resolved_part]:
                    self.part_to_folios[resolved_part].append(sys_id)

        # Sort folio lists by natural order of shelfmark
        for part_id in self.part_to_folios:
            self.part_to_folios[part_id].sort(
                key=lambda sid: self._get_folio_number(csv_bank.get(sid, {}).get('shelfmark', ''))
            )

    def _resolve_part_by_folio_range(self, shelfmark):
        """
        Resolve a shelfmark to its Part using folio_range from JSON.

        Example: "MS heb. d.29/8" → folio 8 in volume d.29
        We look for a Part in that volume whose folio_range contains 8.
        """
        if not shelfmark:
            return None

        volume, folio = _oxford_volume_and_folio(shelfmark)
        if not folio:
            return None

        folio_num = int(folio.partition("(")[0])
        for part_id, (start, end) in self._volume_parts.get(volume, {}).items():
            if start <= folio_num <= end:
                return part_id
        return None

    def get_bodleian_volume_url(self, shelfmark):
        """The volume remains identifiable when the catalogue has no matching part."""
        volume, _ = _oxford_volume_and_folio(shelfmark)
        first_part = next(iter(self._oxford_db.get(volume, {}).values()), {})
        return first_part.get("volume_url", "")

    def _get_folio_number(self, shelfmark):
        """Extract folio number from shelfmark for sorting."""
        if not shelfmark:
            return 0
        match = re.search(r'[/.](\d+)\s*$', shelfmark)
        return int(match.group(1)) if match else 0

    def _build_autocomplete_list(self):
        """Build autocomplete entries for Parts with 'part X' suffix."""
        self.part_autocomplete = []

        for part_id, metadata in self.part_metadata.items():
            # Part ID format: "MS. Heb. d. 29/2" -> "heb. d. 29 part 2"
            # Parse the Part ID
            match = re.match(r'^MS\.?\s*Heb\.?\s*([a-z])\.?\s*(\d+)/(\d+)$', part_id, re.IGNORECASE)
            if match:
                letter, volume, part_num = match.groups()
                # Display format: "heb. d. 29 part 2"
                display = f"heb. {letter}. {volume} part {part_num}"
            else:
                # Fallback for non-standard Part IDs
                display = f"{part_id} part"

            # Normalized for matching (lowercase, no dots/spaces)
            normalized = re.sub(r'[\s.]', '', display.lower())

            title = metadata.get('title', '')

            self.part_autocomplete.append({
                'display': display,
                'normalized': normalized,
                'part_id': part_id,
                'title': title,
            })

        # Sort by natural order
        self.part_autocomplete.sort(key=lambda x: natural_sort_key(x['display']))

    # --- Public API ---

    def get_part_for_folio(self, sys_id):
        """Get the Part ID for a given system ID (folio)."""
        return self.folio_to_part.get(sys_id)

    def get_folios_for_part(self, part_id):
        """Get all system IDs (folios) belonging to a Part, in order."""
        return self.part_to_folios.get(part_id, [])

    def get_part_metadata(self, part_id):
        """Get full metadata for a Part."""
        return self.part_metadata.get(part_id, {})

    def get_part_images(self, part_id):
        """Get all images for a Part."""
        metadata = self.part_metadata.get(part_id, {})
        return metadata.get('images', [])

    def get_part_display_name(self, part_id):
        """Get display name for a Part (with 'part X' suffix)."""
        if part_id in self.part_metadata:
            # Convert "MS. Heb. d. 29/2" to "heb. d. 29 part 2"
            # Also handles letter parts like "MS. Heb. d. 25/C" -> "heb. d. 25 part C"
            match = re.match(r'^MS\.?\s*Heb\.?\s*([a-z])\.?\s*(\d+)/([A-Za-z0-9]+)$', part_id, re.IGNORECASE)
            if match:
                letter, volume, part_num = match.groups()
                return f"heb. {letter}. {volume} part {part_num}"
            # A Part ID with no "/N" is the whole codex (e.g. "MS. Heb. g. 2"):
            # there is no part number to show, so never append a bare " part"
            # (it would render as "[part ]" on web / "[part]" on desktop).
            return part_id
        return part_id

    def get_part_label(self, part_id, shelfmark=None):
        """Return a short label for the shelfmark suffix badge, or "".

        * Part ID with a part number ("MS. Heb. d. 29/2", "MS. Heb. d. 25/C")
          -> "part 2" / "part C".
        * Part ID that is the whole codex ("MS. Heb. g. 2") -> the record's own
          folio inside it, taken from ``shelfmark`` ("MS heb. g.2/27" -> "fol. 27"),
          because that number is what positions the images and the FGP rows.
          No parseable folio -> "" (callers render nothing) -- never a bare "part".
        """
        if not part_id:
            return ""

        match = re.search(r'/([A-Za-z0-9]+)$', part_id)
        if match:
            return f"part {match.group(1)}"

        folio = self._get_folio_number(shelfmark) if shelfmark else 0
        if folio:
            return f"fol. {folio}"
        return ""

    def is_part_id(self, identifier):
        """Check if an identifier is a Part ID (vs a regular shelfmark)."""
        # Check for "part" suffix (new format)
        if re.search(r'\bpart\s*\d*\s*$', identifier, re.IGNORECASE):
            return True
        # Legacy: check for "(neubauer)" suffix
        if "(neubauer)" in identifier.lower():
            return True
        # Also check if it's directly in our metadata
        clean = identifier.strip()
        return clean in self.part_metadata

    def parse_part_identifier(self, identifier):
        """
        Parse an identifier that might be a Part.
        Returns (part_id, is_part) tuple.

        Handles formats:
        - "heb. d. 29 part 2" -> "MS. Heb. d. 29/2"
        - "MS. Heb. d. 29/2 (neubauer)" -> "MS. Heb. d. 29/2"
        - "MS. Heb. d. 29/2" -> "MS. Heb. d. 29/2"
        """
        if not identifier:
            return None, False

        # Check for new format: "heb. d. 29 part 2"
        match = re.match(r'^(?:ms\.?\s*)?heb\.?\s*([a-z])\.?\s*(\d+)\s+part\s*(\d+)\s*$',
                         identifier, re.IGNORECASE)
        if match:
            letter, volume, part_num = match.groups()
            # Convert to canonical Part ID format
            part_id = f"MS. Heb. {letter}. {volume}/{part_num}"
            if part_id in self.part_metadata:
                return part_id, True
            # Try with uppercase letter
            part_id_upper = f"MS. Heb. {letter.upper()}. {volume}/{part_num}"
            if part_id_upper in self.part_metadata:
                return part_id_upper, True

        # Legacy: remove "(neubauer)" suffix if present
        clean = re.sub(r'\s*\(neubauer\)\s*$', '', identifier, flags=re.IGNORECASE).strip()
        # Also remove " part" suffix without number
        clean = re.sub(r'\s+part\s*$', '', clean, flags=re.IGNORECASE).strip()

        if clean in self.part_metadata:
            return clean, True

        # Try to normalize and find
        normalized = re.sub(r'\s+', ' ', clean).strip()
        if normalized in self.part_metadata:
            return normalized, True

        return identifier, False

    def get_image_for_folio(self, sys_id, side='a'):
        """
        Get the specific image URL for a folio within its Part.

        Args:
            sys_id: System ID of the folio
            side: 'a' or 'b' for recto/verso

        Returns:
            dict with 'label', 'full_url', 'thumb_url' or None
        """
        part_id = self.folio_to_part.get(sys_id)
        if not part_id:
            return None

        images = self.get_part_images(part_id)
        if not images:
            return None

        # Find the folio number in the part's folio list
        folios = self.part_to_folios.get(part_id, [])
        if sys_id not in folios:
            return None

        folio_index = folios.index(sys_id)

        # Each folio has 2 images (a and b)
        # folio_index 0 → images[0] (a), images[1] (b)
        # folio_index 1 → images[2] (a), images[3] (b)
        image_offset = 0 if side == 'a' else 1
        image_index = (folio_index * 2) + image_offset

        if image_index < len(images):
            return images[image_index]

        return None

    def get_all_images_for_part(self, part_id):
        """Get all images for a Part with their labels."""
        return self.get_part_images(part_id)

    def get_adjacent_part(self, part_id, direction=1):
        """
        Get the next or previous Part in the same volume.

        Args:
            part_id: Current Part ID
            direction: 1 for next, -1 for previous

        Returns:
            Adjacent Part ID or None
        """
        volume = self.part_to_volume.get(part_id)
        if not volume or volume not in self._oxford_db:
            return None

        # Get parts in this volume, sorted
        volume_parts = list(self._oxford_db[volume].keys())
        volume_parts.sort(key=natural_sort_key)

        try:
            idx = volume_parts.index(part_id)
            new_idx = idx + direction
            if 0 <= new_idx < len(volume_parts):
                return volume_parts[new_idx]
        except ValueError:
            pass

        return None


