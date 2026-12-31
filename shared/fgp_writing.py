# -*- coding: utf-8 -*-
"""What the Friedberg Genizah Project measured of the writing on a page: how many lines, how far apart, how
high the letters, and the written area. No user interface.

For a page whose lines of writing are not marked on its photograph (``WordPositionsService.lines``). Where they
are, the lines are the better count: on 1,445 pages the two agree on the spacing (nearly two in three within
5%), and where they do not it is FGP that missed lines, or took two for one, nearly every time it was looked at.

Given only for a photograph whose resolution is one to rely on (``shared/image_scale.py::measured_dpi``). The
lengths are as FGP has them, AIU's too: the resolution given for those is that of the smaller copy that was
measured, so it is to be corrected for the whole photograph, and the centimetres are not. Where Manchester's
resolution is wrong the lengths are wrong with it, and ``FjmsService`` corrects them (``shared/manchester_scale.py``).
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional

from shared.image_scale import measured_dpi


@dataclass(frozen=True)
class Writing:
    """One page of writing, or one of the two on a photograph: lengths in millimetres."""
    lines: int
    spacing: Optional[float]
    letters: float
    width: float
    height: float


def photo_writing(fgp_image_number: str, *, nli: Any = None, fjms: Any = None) -> list[Writing]:
    """The pages of writing on the FGP photograph of this number, from right to left; [] when it was not
    measured. Reads the two sidecars: call it off the event loop."""
    if nli is None:
        from shared.nli_crossref_service import get_nli_crossref_service
        nli = get_nli_crossref_service(thread_safe=True)
    if fjms is None:
        from shared.fjms_service import get_fjms_service
        fjms = get_fjms_service(thread_safe=True)
    named = nli.get_photo(fgp_image_number)
    photo = fjms.get_photo_measurements(f"C{fgp_image_number}") if named else None
    if not photo or measured_dpi(named["library"], photo, fgp_image_number) is None:
        return []
    out = []
    for row in fjms.get_photo_writing(f"C{fgp_image_number}"):
        lines, letters, width, height = (row[k] for k in ("lines", "letters_mm", "width_cm", "height_cm"))
        if row["flagged"] or not (lines and letters and width and height) or min(lines, letters, width, height) <= 0:
            return []
        between = (10 * height - letters) / (lines - 1) if lines > 1 else 0
        out.append(Writing(lines, between if between > 0 else None, letters, 10 * width, 10 * height))
    return out


def page_writing(sys_id: str, p_num: int, total_pages: int = 0, *, volume_suffix: int = 1,
                 nli: Any = None, fjms: Any = None) -> list[Writing]:
    """The same for a manuscript's page, its photograph found as ``image_scale.page_photo_size`` finds it."""
    if not sys_id or (volume_suffix or 1) > 1:
        return []
    if nli is None:
        from shared.nli_crossref_service import get_nli_crossref_service
        nli = get_nli_crossref_service(thread_safe=True)
    from shared.fgp_service import fgp_image_number_for_displayed_page
    number = fgp_image_number_for_displayed_page(nli.get_folio_images(sys_id), p_num, total_pages)
    return photo_writing(number, nli=nli, fjms=fjms) if number else []
