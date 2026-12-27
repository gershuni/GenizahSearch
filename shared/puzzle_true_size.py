# -*- coding: utf-8 -*-
"""The Fragment Puzzle at true size: which photograph an image is, how large it is, and the sums of one scale
for several fragments. No user interface.

The website's canvas does the sums in the browser (``web/static/js/puzzle_true_size.js``), the desktop's here
(``desktop/puzzle_true_size.py``); ``tests/test_puzzle_sums_both_apps.py`` holds the two to the same numbers.
Both take the photograph's size, and draw the bar under an exported picture, from here.

A canvas has one scale: its pixels to a millimetre. An image's own is the millimetres of one of its pixels,
which is known only for an image of the photograph's proportions (``width_of``).
"""
from __future__ import annotations

from typing import Any, Callable, Optional, Sequence

from shared.image_ruler import LENGTHS, bar_for, bar_text  # one choice of a bar for every image
from shared.image_scale import PhotoSize, page_photo_size
from shared.library_images import page_index
from shared.word_positions import aspect_agrees

BAR_LENGTHS = LENGTHS

SAME = 0.005                                  # two scales this near are one
LEAST, MOST = 0.1, 4.0                        # a fragment's scale, as far as a reader's own resizing goes
LEAST_OF_ALL, MOST_OF_ALL = 0.01, 20.0        # ... and as far as it goes with another that is resized
EXPORT_SIZE = 3000                            # the size the website draws a picture at itself


# --------------------------------------------------------------------------- which photograph

class NoList(LookupError):
    """The manuscript's list of images did not come: what is asked may yet be known."""


def place_of(fl_id: str, fl_ids: Sequence[Any]) -> int:
    """The place of one of NLI's images in its list, or -1. *fl_id* in digits, the list's with FL or without."""
    digits = [''.join(c for c in str(one) if c.isdigit()) for one in fl_ids]
    return digits.index(fl_id) if fl_id in digits else -1


def place_in_list(sys_id: str, fl_id: str, provider: str, page: int, *, fl_ids_of: Callable[[str], Sequence[Any]],
                  images_of: Callable[[str], Sequence[Any]], volumes: Sequence[Any]) -> Optional[tuple[int, int]]:
    """Where a canvas's image is among the manuscript's: (its place from 0, how many there are). None: it is not
    in the list, or which volume it is of is not known, or it does not stand at its page's place in a library's
    list (a cover before it, or the list in another order). ``NoList`` when no list came.

    An image is named as the puzzle names it: NLI's by its id (its list is the first volume's), another library's
    by *provider* and its place, *page*."""
    if provider and len(volumes) > 1:                     # which images are of which volume is not known
        return None
    images = images_of(sys_id) if provider else fl_ids_of(sys_id)
    if not images:
        raise NoList(f'no list of images of {sys_id} came')
    place = page if provider else place_of(fl_id, images)
    if not 0 <= place < len(images) or (provider and page_index(sys_id, place + 1, images, provider) != place):
        return None
    return place, len(images)


def photo_size(sys_id: str, place: int, count: int, *, nli: Any = None, fjms: Any = None) -> Optional[PhotoSize]:
    """The size of the photograph at *place* (from 0) in a manuscript's list of *count* images, or None.

    Stricter than Browse, whose bar is of one image alone: only where the list has as many images as the
    manuscript has photographs, one to one."""
    if not 0 <= place < count:
        return None
    if nli is None:
        from shared.nli_crossref_service import get_nli_crossref_service
        nli = get_nli_crossref_service(thread_safe=True)
    if len(nli.get_folio_images(sys_id) or []) != count:
        return None
    return page_photo_size(sys_id, place + 1, count, nli=nli, fjms=fjms)


# --------------------------------------------------------------------------- one scale

def alike(a: Optional[float], b: Optional[float]) -> bool:
    """Are two scales one?"""
    return bool(a and b and a > 0 and b > 0 and abs(a / b - 1) <= SAME)


def width_of(size: Optional[PhotoSize], width: float, height: float) -> Optional[float]:
    """How many millimetres the width of an image of these proportions covers, or None: not this photograph."""
    if size is None or not (size.width_mm > 0 and size.height_mm > 0 and width > 0 and height > 0):
        return None
    if aspect_agrees(size.width_mm / size.height_mm, width, height):
        return size.width_mm
    if aspect_agrees(size.height_mm / size.width_mm, width, height):      # a quarter turn
        return size.height_mm
    return None


def common_of(scales: Sequence[float]) -> Optional[float]:
    """The scale most of these share; of two shared by as many, the one that comes first. None for none."""
    best, most = None, 0
    for one in scales:
        many = sum(1 for other in scales if alike(other, one))
        if many > most:
            best, most = one, many
    return best


def within(wanted: float, now: float) -> float:
    """The scale a reader's resizing comes to, from *now*. The limits are for the hand alone: a fragment that its
    true size, or another fragment's resizing, took past them can always be brought back, and never jumps."""
    return max(min(LEAST, now), min(max(MOST, now), wanted))


def together(by: float, scales: Sequence[float]) -> float:
    """The factor fragments at these scales are all resized by, for the one the reader asks: none is brought past
    where a saved puzzle can still hold it, and be drawn."""
    least = max((min(1.0, LEAST_OF_ALL / one) for one in scales), default=0.0)
    most = min((max(1.0, MOST_OF_ALL / one) for one in scales), default=by)
    return max(least, min(most, by))


# --------------------------------------------------------------------------- the bar

def length_text(mm: int, cm: str = 'cm', small: str = 'mm') -> str:
    return bar_text(mm, cm, small)


def add_scale_bar(picture: Any, scale: Any, export_size: int = EXPORT_SIZE) -> Any:
    """A drawn puzzle (``shared.puzzle_export.compose_puzzle_export`` at *export_size*) with the bar under it, in
    English as the banner under it; as it is without a scale. *scale*: ``{'per_mm', 'mixed'}``, the canvas's own
    pixels to a millimetre, and whether some fragment is not at that scale."""
    from PIL import Image, ImageDraw

    from shared.puzzle_export import CANVAS_IMAGE_WIDTH, _load_font
    per_mm = scale.get('per_mm') if isinstance(scale, dict) else None
    if not isinstance(per_mm, (int, float)) or not per_mm > 0:
        return picture
    bar = bar_for(per_mm * export_size / CANVAS_IMAGE_WIDTH, picture.width * 0.4, picture.width * 0.9)
    if bar is None:
        return picture
    mm, long = bar
    s = max(0.6, picture.width / 800)
    pad, size, tick, pen = round(14 * s), round(14 * s), round(8 * s), max(1, round(2 * s))
    notes = ['Scale: FGP measurements'] + (['Not all the fragments are at this scale'] if scale.get('mixed') else [])
    out = Image.new('RGBA', (picture.width, picture.height + pad * 2 + size + tick + len(notes) * round(size * 1.4)),
                    (255, 255, 255, 255))
    out.alpha_composite(picture.convert('RGBA'))
    draw, ink, y, right = ImageDraw.Draw(out), (48, 48, 48, 255), picture.height + pad, pad + round(long) - 1
    draw.text((pad, y), length_text(mm), fill=ink, font=_load_font(size))
    y += size + round(size * 0.2)
    for box in ((pad, y, pad + pen - 1, y + tick), (right - pen + 1, y, right, y + tick), (pad, y + tick - pen + 1, right, y + tick)):
        draw.rectangle(box, fill=ink)
    y += tick
    for note in notes:
        y += round(size * 0.3)
        draw.text((pad, y), note, fill=ink, font=_load_font(round(12 * s)))
        y += size
    return out
