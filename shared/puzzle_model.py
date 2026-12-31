# -*- coding: utf-8 -*-
"""
Puzzle Data Model for Fragment Puzzle feature.

Shared dataclass containers for multi-fragment puzzle state.
Used by both web and desktop apps, persisted via PuzzleService to joins.db.
"""

import json
import logging
import math
import re
import uuid
from dataclasses import dataclass, field, asdict, fields
from typing import Any, Dict, Iterable, List
from datetime import datetime

from shared.shown_shelfmark import former_of, shown_now
from shared.sys_id_patterns import ANY_SYS_ID_RE

logger = logging.getLogger(__name__)

# NLI image ids as the puzzle names them: digits, optionally prefixed FL ('' when
# the fragment's image comes from another library).
PUZZLE_FL_ID_RE = re.compile(r'^(FL)?\d+$')

# The libraries ``/api/puzzle_ext_image`` serves images for ('' for NLI).
PUZZLE_EXTERNAL_PROVIDERS = ('cambridge', 'manchester', 'jts', 'oxford', 'katz')

# Bounds a stored number must fall within; anything outside is not a placement the
# canvas made, so the fragment is not drawn.
_MAX_COORD = 1e6        # x, y (canvas pixels)
_MAX_ROTATION = 1e5     # degrees, unnormalised
_MAX_SCALE = 1e3
_MAX_CROP = 10 ** 6     # pixels
_MAX_THRESHOLD = 1e3
_MAX_PAGE_INDEX = 10 ** 6
_MAX_TEXT = 500         # folio label, shelfmark
_MAX_URL = 2000


@dataclass
class PuzzleFragment:
    """A single fragment positioned on the puzzle canvas."""
    sys_id: str
    folio_label: str          # e.g., "1r", "2v"
    fl_id: str                # NLI FL ID for image loading
    shelfmark: str = ''       # display shelfmark (e.g., "T-S 12.1")
    x: float = 0.0
    y: float = 0.0
    rotation: float = 0.0    # degrees
    scale: float = 1.0
    flip_h: bool = False
    flip_v: bool = False
    bg_removal_threshold: float = 30.0  # HSV color distance threshold
    # Crop offsets in pixels (applied to original image before other transforms)
    crop_top: int = 0
    crop_bottom: int = 0
    crop_left: int = 0
    crop_right: int = 0
    # Whether background removal has been applied
    processed: bool = True
    # External library image fields (non-NLI sources: Manchester, Oxford, JTS, Cambridge)
    image_url: str = ''          # Direct IIIF canvas URL (empty for NLI)
    external_provider: str = ''  # 'cambridge', 'manchester', 'oxford', 'jts', or ''
    page_index: int = -1         # 0-based page index into images_ext (-1 = use fl_id)
    # How wide another library's image was on the canvas that x, y, the scale and the crop count its
    # pixels on: the website and the desktop ask for different widths. 0: not recorded, or NLI's.
    image_width: int = 0


def guide_shelfmark(sys_id: str, shelfmark: str) -> str:
    """The shelfmark, in capitals, by whose first letters an image's background is taken for a Cambridge
    or an Oxford one: the one before the change of 2026-12-30 (shared/shown_shelfmark.py), so that a
    fragment is cut out as it was. The British Library's ``Or.`` numbers would be taken for Cambridge's."""
    return (former_of(sys_id) or shelfmark or '').upper()


def count_on(frag: PuzzleFragment, width: int, height: int) -> None:
    """A stored fragment made to count the pixels of its image as it is here, ``width`` x ``height`` before
    any crop: it stands where it stood and is as large. Nothing where the width is as stored, or was not."""
    if not frag.image_width or width <= 0 or frag.image_width == width:
        return
    by = width / frag.image_width
    was_wide = frag.image_width - frag.crop_left - frag.crop_right
    was_high = height / by - frag.crop_top - frag.crop_bottom
    for name in ('crop_top', 'crop_bottom', 'crop_left', 'crop_right'):
        setattr(frag, name, round(getattr(frag, name) * by))
    # its middle: x and y are the corner it would have at scale 1
    frag.x += (was_wide - (width - frag.crop_left - frag.crop_right)) / 2
    frag.y += (was_high - (height - frag.crop_top - frag.crop_bottom)) / 2
    frag.scale /= by
    frag.image_width = width


def _number(value: Any, name: str, low: float, high: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise ValueError(f'{name} is not a number')
    try:
        number = float(value)
    except ValueError:
        raise ValueError(f'{name} is not a number') from None
    except OverflowError:       # an int beyond a float's range
        raise ValueError(f'{name} is out of range') from None
    if not math.isfinite(number) or not low <= number <= high:
        raise ValueError(f'{name} is out of range')
    return number


def _integer(value: Any, name: str, low: int, high: int) -> int:
    number = _number(value, name, low, high)
    if number != int(number):
        raise ValueError(f'{name} is not a whole number')
    return int(number)


def _flag(value: Any, name: str) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and value in (0, 1):
        return bool(value)
    if isinstance(value, str) and value.strip().lower() in ('true', 'false', '1', '0'):
        return value.strip().lower() in ('true', '1')
    raise ValueError(f'{name} is not true or false')


def _text(value: Any, name: str, limit: int = _MAX_TEXT) -> str:
    if value is None:
        return ''
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        raise ValueError(f'{name} is not text')
    text = str(value)
    if len(text) > limit:
        raise ValueError(f'{name} is too long')
    return text


def fragment_from_dict(raw: Any, *, check_ids: bool = True) -> 'PuzzleFragment':
    """A stored fragment dict as a checked ``PuzzleFragment``; ValueError if it is not one.

    Every field is coerced to its type, numbers must be finite and within bounds, and
    keys the model does not have are ignored, so a newer or older save still loads.
    With ``check_ids`` (a puzzle someone else wrote: a published one) the identifiers are
    checked too: ``sys_id`` is a sys_id, ``fl_id`` an NLI image id or empty,
    ``external_provider`` a known library or empty, and an ``image_url`` off the known
    library hosts is dropped (it is only a hint; the image is found by ``sys_id`` and page).
    Without it (the visitor's or the desktop user's own saved puzzles) they need only be text.
    """
    from shared.puzzle_image_service import is_allowed_image_url

    if not isinstance(raw, dict):
        raise ValueError('fragment is not an object')
    sys_id = _text(raw.get('sys_id'), 'sys_id', 100)
    fl_id = _text(raw.get('fl_id'), 'fl_id', 100)
    provider = _text(raw.get('external_provider'), 'external_provider', 100)
    image_url = _text(raw.get('image_url'), 'image_url', _MAX_URL)
    if not sys_id.strip():
        raise ValueError('sys_id is empty')
    if check_ids:
        sys_id, fl_id, provider, image_url = sys_id.strip(), fl_id.strip(), provider.strip(), image_url.strip()
        if not ANY_SYS_ID_RE.fullmatch(sys_id):
            raise ValueError('sys_id is not a sys_id')
        if fl_id and not PUZZLE_FL_ID_RE.match(fl_id):
            raise ValueError('fl_id is not an image id')
        if provider and provider not in PUZZLE_EXTERNAL_PROVIDERS:
            raise ValueError('external_provider is not a known library')
        if image_url and not is_allowed_image_url(image_url):
            image_url = ''
    defaults = {f.name: f.default for f in fields(PuzzleFragment) if f.name not in ('sys_id', 'folio_label', 'fl_id')}

    def _get(name):
        value = raw.get(name)
        return defaults[name] if value is None else value

    return PuzzleFragment(
        sys_id=sys_id,
        folio_label=_text(raw.get('folio_label'), 'folio_label'),
        fl_id=fl_id,
        shelfmark=shown_now(sys_id, _text(raw.get('shelfmark'), 'shelfmark')),    # saved, maybe, under the one before
        x=_number(_get('x'), 'x', -_MAX_COORD, _MAX_COORD),
        y=_number(_get('y'), 'y', -_MAX_COORD, _MAX_COORD),
        rotation=_number(_get('rotation'), 'rotation', -_MAX_ROTATION, _MAX_ROTATION),
        scale=_number(_get('scale'), 'scale', 1e-6, _MAX_SCALE),
        flip_h=_flag(_get('flip_h'), 'flip_h'),
        flip_v=_flag(_get('flip_v'), 'flip_v'),
        bg_removal_threshold=_number(_get('bg_removal_threshold'), 'bg_removal_threshold', 0, _MAX_THRESHOLD),
        crop_top=_integer(_get('crop_top'), 'crop_top', 0, _MAX_CROP),
        crop_bottom=_integer(_get('crop_bottom'), 'crop_bottom', 0, _MAX_CROP),
        crop_left=_integer(_get('crop_left'), 'crop_left', 0, _MAX_CROP),
        crop_right=_integer(_get('crop_right'), 'crop_right', 0, _MAX_CROP),
        processed=_flag(_get('processed'), 'processed'),
        image_url=image_url,
        external_provider=provider,
        page_index=_integer(_get('page_index'), 'page_index', -1, _MAX_PAGE_INDEX),
        image_width=_integer(_get('image_width'), 'image_width', 0, _MAX_CROP),
    )


def fragments_from_dicts(raws: Any, *, source: str = 'document', check_ids: bool = True) -> List['PuzzleFragment']:
    """The fragments of ``raws`` that pass ``fragment_from_dict``; the others are logged and dropped."""
    out: List[PuzzleFragment] = []
    if not isinstance(raws, (list, tuple)):
        if raws:
            logger.warning('puzzle %s: fragments is not a list; none loaded', source)
        return out
    for index, raw in enumerate(raws):
        try:
            out.append(fragment_from_dict(raw, check_ids=check_ids))
        except (ValueError, TypeError, OverflowError) as e:
            logger.warning('puzzle %s: fragment %d not loaded: %s', source, index, e)
    return out


def fragments_to_dicts(fragments: Iterable['PuzzleFragment']) -> List[Dict[str, Any]]:
    """``fragments`` as they are stored: an ``image_width`` only where it is known."""
    out = [asdict(f) for f in fragments]
    for one in out:
        if not one['image_width']:
            del one['image_width']
    return out


@dataclass
class PuzzleDocument:
    """A puzzle document containing positioned fragments."""
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    title: str = ''
    notes: str = ''
    join_type: str = 'physical'  # always physical for puzzle joins
    fragments: List[PuzzleFragment] = field(default_factory=list)
    created_at: str = field(default_factory=lambda: datetime.now().isoformat())
    updated_at: str = field(default_factory=lambda: datetime.now().isoformat())
    same_scale: bool = False     # "Same scale": its fragments are resized together

    def to_json(self) -> str:
        """Serialize to JSON string (``same_scale`` and an ``image_width`` only where there is one)."""
        data = asdict(self)
        if not self.same_scale:
            del data['same_scale']
        data['fragments'] = fragments_to_dicts(self.fragments)
        return json.dumps(data, ensure_ascii=False)

    @classmethod
    def from_json(cls, json_str: str) -> 'PuzzleDocument':
        """Deserialize from JSON string."""
        data = json.loads(json_str)
        fragments = fragments_from_dicts(data.pop('fragments', []), source='json')
        known = {f.name for f in fields(cls)} - {'fragments'}
        return cls(fragments=fragments, **{k: v for k, v in data.items() if k in known})
