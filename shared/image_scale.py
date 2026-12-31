# -*- coding: utf-8 -*-
"""How large a manuscript's photograph is, in millimetres: what a scale bar needs. No user interface.

The Friedberg Genizah Project measured pages on its photographs, and the resolution it measured them
at (``computed_measurements.DisplayDPI``) gives the size of the whole photograph:

    width in mm = 25.4 * the photograph's width in pixels / DisplayDPI

A size, not a resolution, because the image on screen comes from the library in another number of
pixels: whoever draws divides the millimetres by the width shown. That holds only for an image of
the same photograph, which is the drawer's to check, by its proportions
(``web/static/js/image_scale.js``).

A wrong scale is worse than none, so a size is given only where the measurement was found reliable
(checked against the catalogues and the photographs' edges, 2026-12-24, and on some hundred photographs
against the ruler, label or squared paper in them, 2026-12-26 and 27):

* the libraries of ``LIBRARIES``. The British Library has values too, but they disagree with the
  catalogue.
* only near 300 or 600 dpi, what these photographs were taken at: Cambridge's few far from 600 are wrong
  by 4% to 27%.
* Cambridge's near 600 are all taken as ``CUL_NEAR_600``. FGP has 584 to 612, but the label with its four
  centimetres in 275 of the photographs gives 594 to 613, and no nearer what FGP has for each: by its figures one
  in six of the T-S photographs is off by more than 3%, by the one figure one in thirty (2026-12-28).
* Manchester's camera had no one resolution, and FGP's figure is sometimes twice the real one: there it is
  the ruler in each photograph that says (``shared/manchester_scale.py``), and where it could not be read
  there is no size.
* AIU's are nearly all given as 450 or 453, the resolution of a copy at three quarters of the size: the
  photograph's own is 4/3 of it (``AIU_GIVEN``). So it was in all 39 checked, to 0.6%, ten of them with a
  page measured as larger than the photograph (FGP has the page turned, or wrong; the resolution is right).
* no resolution FGP itself flagged, and every page measured on the photograph fits inside it.
* a photograph that was not measured takes the resolution of the other side of its leaf, in
  ``BOTH_SIDES_ALIKE`` only, when the two are of about the same size in pixels.

The names in the data mislead: ``DpiGrid`` is not the resolution (often 200 where it is 600), and
``nli_images.FGPNumber`` has lost its first digit, so photographs are joined by
``FGPImageNumberId``.
"""
from __future__ import annotations

import os
import re
from dataclasses import dataclass
from typing import Any, Mapping, Optional

from shared import manchester_scale

ENV_ENABLED = "IMAGE_SCALE_ENABLED"

LIBRARIES = frozenset({"CUL", "AIU", "Mosseri", "Manchester", "Budapest, MTA", "JTS"})
RESOLUTIONS = (300, 600)
RESOLUTION_TOLERANCE = 0.03
BY_ITS_RULER = "Manchester"
AIU_GIVEN = {450: 600, 453: 604}       # what AIU's photographs are given as, and what they are
CUL_NEAR_600 = 602
BOTH_SIDES_ALIKE = frozenset({"CUL", "AIU", "Mosseri"})
SIDES_SIZE_TOLERANCE = 0.25
EDGE_TOLERANCE = 1.03          # a measured page may pass the photograph's edge by this much

_MM = 25.4
_CM = 2.54
_SIDE = re.compile(r"^(.*S)([12])$")


@dataclass(frozen=True)
class PhotoSize:
    """What a whole photograph covers, the way FGP has it: turned a quarter turn, its width is
    ``height_mm``."""
    width_mm: float
    height_mm: float


def image_scale_enabled() -> bool:
    """On unless it is turned off."""
    return os.environ.get(ENV_ENABLED, "1").strip().lower() not in ("0", "false", "no", "off")


def _pixels(photo: Optional[Mapping[str, Any]]) -> Optional[tuple[int, int]]:
    width, height = (photo or {}).get("width_px"), (photo or {}).get("height_px")
    return (width, height) if width and height and width > 0 and height > 0 else None


def measured_dpi(library: str, photo: Optional[Mapping[str, Any]], fgp_image_number: str) -> Optional[int]:
    """The resolution of a photograph FGP measured (*photo*: ``FjmsService.get_photo_measurements``), or None
    where it was not measured or the measurement is not one to rely on."""
    size, rows = _pixels(photo), (photo or {}).get("measured")
    if not size or not rows or library not in LIBRARIES:
        return None
    dpi = rows[0]["dpi"]
    for row in rows:
        width, height = row["page_width_cm"], row["page_height_cm"]
        if row["flag_high"] != 0 or row["flag_low"] != 0 or row["dpi"] != dpi:
            return None
        if not (dpi and dpi > 0 and width and height):
            return None
        if any(cm / _CM * dpi > EDGE_TOLERANCE * px for cm, px in zip((width, height), size)):
            return None
    if library == "AIU":
        dpi = AIU_GIVEN.get(dpi, dpi)
    if library == BY_ITS_RULER:
        return manchester_scale.photo_dpi(fgp_image_number)
    near = next((known for known in RESOLUTIONS if abs(dpi - known) <= RESOLUTION_TOLERANCE * known), None)
    if near is None:
        return None
    return CUL_NEAR_600 if library == "CUL" and near == 600 else dpi


def other_side(image_name: str) -> str:
    """The name of the photograph of the leaf's other side ('..S1' and '..S2'), or ''."""
    match = _SIDE.match(image_name or "")
    return match.group(1) + ("2" if match.group(2) == "1" else "1") if match else ""


def _alike(a: tuple[int, int], b: tuple[int, int]) -> bool:
    return all(abs(x / y - 1) <= SIDES_SIZE_TOLERANCE for x, y in zip(a, b))


def photo_size(fgp_image_number: str, *, nli: Any = None, fjms: Any = None) -> Optional[PhotoSize]:
    """The size of the FGP photograph of this number (``nli_images.FGPImageNumberId``), or None where
    it is not known. Reads the two sidecars: call it off the event loop."""
    if nli is None:
        from shared.nli_crossref_service import get_nli_crossref_service
        nli = get_nli_crossref_service(thread_safe=True)
    if fjms is None:
        from shared.fjms_service import get_fjms_service
        fjms = get_fjms_service(thread_safe=True)
    named = nli.get_photo(fgp_image_number)
    if not named:
        return None
    library = named["library"]
    photo = fjms.get_photo_measurements(f"C{fgp_image_number}")
    pixels = _pixels(photo)
    if not pixels:
        return None
    dpi = measured_dpi(library, photo, fgp_image_number)
    if dpi is None and not photo["measured"] and library in BOTH_SIDES_ALIKE:
        other = nli.get_photo_number(named["shelfmark"], other_side(named["image_name"]))
        its_photo = fjms.get_photo_measurements(f"C{other}") if other else None
        its_pixels = _pixels(its_photo)
        if its_pixels and _alike(pixels, its_pixels):
            dpi = measured_dpi(library, its_photo, other)
    if dpi is None:
        return None
    return PhotoSize(_MM * pixels[0] / dpi, _MM * pixels[1] / dpi)


def page_photo_size(sys_id: str, p_num: int, total_pages: int = 0, *, volume_suffix: int = 1,
                    nli: Any = None, fjms: Any = None) -> Optional[PhotoSize]:
    """The size of the photograph of a manuscript's page, or None where it is not known.

    The page's photograph is found by its place among the manuscript's photographs, as the page's FGP
    transcription is (``shared/fgp_service.py``). Those are not told apart by volume, so a page of a
    later volume has no size."""
    if not sys_id or (volume_suffix or 1) > 1:
        return None
    if nli is None:
        from shared.nli_crossref_service import get_nli_crossref_service
        nli = get_nli_crossref_service(thread_safe=True)
    from shared.fgp_service import fgp_image_number_for_displayed_page
    number = fgp_image_number_for_displayed_page(nli.get_folio_images(sys_id), p_num, total_pages)
    return photo_size(number, nli=nli, fjms=fjms) if number else None


def image_width_mm(sys_id: str, p_num: int, total_pages: int = 0, **where: Any) -> Optional[float]:
    """The width in millimetres of what the page's photograph shows, or None: :func:`page_photo_size`."""
    size = page_photo_size(sys_id, p_num, total_pages, **where)
    return size.width_mm if size else None
