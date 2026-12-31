"""Reviewed NLI catalogue / digitization mismatches in the MiDRASH releases.

Each correction concerns one (Alma number, IE) pair. Keep the catalogue record.
Never infer exclusion from script, date, file name, library or length.

The retained pairs were checked against the two canvases and MARC 907 $d
on 2026-12-23. The live IIIF suffix is 1 even where the old MARC order put
the manuscript second. FL numbers below are image IDs, never text keys.
An empty pair means no verified alternative in this snapshot.
"""
from __future__ import annotations

import os
import re
from typing import NamedTuple


class Correction(NamedTuple):
    foreign_ie: str
    manuscript_ie: str = ""
    image_fls: tuple[str, ...] = ()


CORRECTIONS = {
    "990002020370205171": Correction("IE50598229", "IE162781523", ("162781528", "162781529")),
    "990002021850205171": Correction("IE36692227"),
    "990002025650205171": Correction("IE37618913", "IE169328161", ("169328166", "169328167")),
    "990002026970205171": Correction("IE45538475", "IE169328181", ("169328186", "169328187")),
    "990002030410205171": Correction("IE46788551", "IE169754953", ("169754958", "169754959")),
    "990002030800205171": Correction("IE45308652", "IE169754963", ("169754968", "169754969")),
    "990002030830205171": Correction("IE45110313", "IE169754973", ("169754978", "169754979")),
    "990002032710205171": Correction("IE45307209", "IE169328201", ("169328206", "169328207")),
    "990002034660205171": Correction("IE50769802", "IE169328051", ("169328056", "169328057")),
    "990002034810205171": Correction("IE36853002", "IE169754983", ("169754988", "169754989")),
    "990002034830205171": Correction("IE45101913", "IE169754993", ("169754998", "169754999")),
    "990002035550205171": Correction("IE45310522", "IE162812439", ("162812444", "162812445")),
    "990002035620205171": Correction("IE56051732", "IE162812559", ("162812564", "162812565")),
    "990002035650205171": Correction("IE56049368", "IE162812599", ("162812604", "162812605")),
    "990002035810205171": Correction("IE45111442"),
    "990002036120205171": Correction("IE47731752"),
    "990002036380205171": Correction("IE55860250"),
    "990002036400205171": Correction("IE55860421"),
    "990002036580205171": Correction("IE36853814"),
    "990002036720205171": Correction("IE45538432"),
    "990002036800205171": Correction("IE55842946"),
    "990002037510205171": Correction("IE45308784"),
    "990002038410205171": Correction("IE47010832"),
    "990002038990205171": Correction("IE45186920"),
    "990002040090205171": Correction("IE10354839", "IE162813211", ("162813216", "162813217")),
}

_PREFIX = os.path.commonprefix(list(CORRECTIONS))
# v0.8 plain IDs and v0.7 paths, including escaped paths in stored JSON.
_PAIR = re.compile(rf"(?<!\d)({'|'.join(CORRECTIONS)})[_\\/]+(IE\d+)(?=[_\\/])")


def is_misbound(sid: str, ie: str) -> bool:
    correction = CORRECTIONS.get(str(sid))
    return correction is not None and ie == correction.foreign_ie


def misbound_header(header: str) -> bool:
    if not header or _PREFIX not in header:
        return False
    return any(is_misbound(*match.groups()) for match in _PAIR.finditer(header))


def misbound_document(doc) -> bool:
    """Screen pre-correction Tantivy indexes, including mixed aggregates.

    An old composite can start on a legitimate page. Withhold that composite
    until rebuilt, keeping its legitimate standalone page documents available.
    """
    for field in ("full_header", "boundaries"):
        try:
            values = doc[field]
        except (KeyError, IndexError):
            continue
        if values and misbound_header(values[0]):
            return True
    return False


def corrected_manifest(sid: str, suffix: int, manifest: dict) -> dict:
    """*manifest* with the verified images alone, wherever it was kept; its credit and their labels stay."""
    fix = CORRECTIONS.get(sid)
    if fix is None:
        return manifest
    labels = manifest.get("canvas_map") or {}
    images = fix.image_fls if suffix == 1 else ()
    return dict(manifest, canvas_map={fl: labels.get(fl) or str(n) for n, fl in enumerate(images, 1)})


def corrected_volumes(volume_map):
    """Apply only the verified pair replacements to a freshly read map."""
    for sid, fix in CORRECTIONS.items():
        info = volume_map.get(sid)
        if not info or not any(v["ie_id"] == fix.foreign_ie for v in info["volumes"]):
            continue
        kept = [v for v in info["volumes"] if v["ie_id"] != fix.foreign_ie]
        if not kept and fix.manuscript_ie:
            kept = [{"ie_id": fix.manuscript_ie}]
        if not kept:
            del volume_map[sid]
            continue
        if len(kept) == 1 and kept[0]["ie_id"] == fix.manuscript_ie:
            kept = [dict(kept[0], suffix=1, page_count=len(fix.image_fls))]
        info["volumes"] = kept
        if info.get("primary_ie") == fix.foreign_ie:
            info["primary_ie"] = kept[0]["ie_id"]
    return volume_map
