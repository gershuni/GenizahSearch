# -*- coding: utf-8 -*-
"""The JavaScript the Fragment Puzzle page sends to its canvas, built from fragment data.

A fragment's fields come from saved and published puzzles as well as from the page itself,
so no value is pasted into the JavaScript as it stands: every string goes in as a JSON
literal, every number through ``float``/``int``, every flag as ``true``/``false``, and the
query of each image address is built with ``urllib.parse.urlencode``. A number that is not
finite becomes the default the canvas would use.

Used by ``web/pages/puzzle.py``; no NiceGUI here, so the strings can be tested as they are.
"""
from __future__ import annotations

import json
import math
from typing import Any, Mapping, Optional
from urllib.parse import urlencode


def js_string(value: Any) -> str:
    """``value`` as a JavaScript string literal."""
    return json.dumps('' if value is None else str(value))


def js_number(value: Any, default: float = 0.0) -> str:
    """``value`` as a JavaScript number; ``default`` when it is not a finite number.
    A whole number given as an int is written as one (``60``, not ``60.0``)."""
    if isinstance(value, int) and abs(value) < 2 ** 53:
        return str(int(value))
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        number = float(default)
    if not math.isfinite(number):
        number = float(default)
    return repr(number)


def js_flag(value: Any) -> str:
    """``value`` as ``true`` or ``false`` (the strings "false" and "0" are false)."""
    if isinstance(value, str):
        value = value.strip().lower() in ('true', '1')
    return 'true' if bool(value) else 'false'


def puzzle_image_url(fl_id: Any, threshold: Any, processed: Any, is_cul: Any, size: int = 800) -> str:
    """The address of an NLI fragment image on ``/api/puzzle_image``."""
    return '/api/puzzle_image?' + urlencode({
        'fl_id': '' if fl_id is None else str(fl_id),
        'threshold': js_number(threshold, 30.0),
        'size': int(size),
        'processed': js_flag(processed),
        'is_cul': js_flag(is_cul),
    })


def puzzle_ext_image_url(sys_id: Any, page: Any, provider: Any, threshold: Any, processed: Any,
                         version_suffix: str, size: int = 800) -> str:
    """The address of another library's fragment image on ``/api/puzzle_ext_image``.

    ``version_suffix`` is the page's own constant cache-busting parameter (``&cv=...``)."""
    try:
        page_index = int(page)
    except (TypeError, ValueError):
        page_index = 0
    return '/api/puzzle_ext_image?' + urlencode({
        'sys_id': '' if sys_id is None else str(sys_id),
        'page': max(page_index, 0),
        'provider': '' if provider is None else str(provider),
        'threshold': js_number(threshold, 30.0),
        'size': int(size),
        'processed': js_flag(processed),
    }) + version_suffix


def add_fragment_js(key: Any, url: Any, x: Any, y: Any, rotation: Any, scale: Any,
                    flip_h: Any, flip_v: Any, meta: Mapping[str, Any],
                    pos_origin: Optional[bool] = None, center_origin: Optional[bool] = None) -> str:
    """The ``window.puzzleCanvas.addFragment(...)`` call for one fragment.

    ``pos_origin`` / ``center_origin`` are the canvas's two optional trailing arguments:
    left out when None (``center_origin`` given alone sends ``pos_origin`` as false)."""
    args = [
        js_string(key), js_string(url),
        js_number(x), js_number(y), js_number(rotation), js_number(scale, 1.0),
        js_flag(flip_h), js_flag(flip_v), json.dumps(dict(meta)),
    ]
    if pos_origin is not None or center_origin is not None:
        args.append(js_flag(pos_origin))
    if center_origin is not None:
        args.append(js_flag(center_origin))
    return f"window.puzzleCanvas.addFragment({', '.join(args)})"


def reload_fragment_js(key: Any, url: Any, meta: Mapping[str, Any]) -> str:
    """Draws the fragment ``key`` again from ``url`` (after its threshold changed)."""
    return f"window.puzzleCanvas._reloadFragment({js_string(key)}, {js_string(url)}, {json.dumps(dict(meta))})"


def navigate_folio_js(key: Any, step: int) -> str:
    """Turns the fragment ``key`` to its next (``step`` 1) or previous (-1) folio."""
    return f"window.puzzleCanvas.navigateFolio({js_string(key)}, {int(step)})"


def fragment_fl_id_js(key: Any) -> str:
    """The NLI image id the fragment ``key`` now shows ('' when it shows none)."""
    obj = f"window.puzzleCanvas.fragments[{js_string(key)}]"
    return f'{obj} && {obj}._fragmentMeta ? {obj}._fragmentMeta.fl_id : ""'


def select_fragment_js(key: Any) -> str:
    """Selects the fragment ``key`` on the canvas, if it is there."""
    return (
        '(function() {'
        '  var c = window.puzzleCanvas;'
        '  if (!c || !c.canvas) return;'
        f'  var obj = c.fragments[{js_string(key)}];'
        '  if (obj) { c.canvas.setActiveObject(obj); c.canvas.requestRenderAll(); }'
        '})()'
    )


def open_browse_js(sys_id: Any) -> str:
    """Opens the Browse page of ``sys_id`` in a new tab."""
    return f'window.open({js_string("/browse?" + urlencode({"sys_id": str(sys_id)}))}, "_blank")'


def apply_crop_js(key: Any, crop: Mapping[str, Any]) -> str:
    """Crops the drawn fragment ``key`` as ``crop`` (a pending crop) says and puts it back
    where it was: at ``centerX``/``centerY`` (a tab restore keeps the centre) or else with
    the cropped image's top left at ``x``/``y`` (a saved document, whose numbers may count the image at
    another width: ``_countedBy``, see the canvas's ``addFragment``)."""
    if 'centerX' in crop:
        center_x = js_number(crop.get('centerX'))
        center_y = js_number(crop.get('centerY'))
    else:
        center_x = f"{js_number(crop.get('x'))} + obj.width / by / 2"
        center_y = f"{js_number(crop.get('y'))} + obj.height / by / 2"
    return f'''
        var obj = window.puzzleCanvas.fragments[{js_string(key)}];
        if (obj) {{
            obj._originalWidth = obj._originalWidth || obj.width;
            obj._originalHeight = obj._originalHeight || obj.height;
            var by = obj._countedBy || 1;
            var cropX = {js_number(crop.get('cropX'))};
            var cropY = {js_number(crop.get('cropY'))};
            var cropRight = {js_number(crop.get('crop_right'))};
            var cropBottom = {js_number(crop.get('crop_bottom'))};
            obj.set({{
                cropX: Math.round(cropX * by),
                cropY: Math.round(cropY * by),
                width: obj._originalWidth - Math.round(cropX * by) - Math.round(cropRight * by),
                height: obj._originalHeight - Math.round(cropY * by) - Math.round(cropBottom * by)
            }});
            if (typeof obj.setPositionByOrigin === 'function') {{
                var centerX = {center_x};
                var centerY = {center_y};
                var so = obj._moved;            // resized with the rest while its picture was on its way
                if (so) {{ centerX = centerX * so.by + so.dx; centerY = centerY * so.by + so.dy; }}
                var pt = (typeof fabric.Point === 'function')
                    ? new fabric.Point(centerX, centerY)
                    : {{ x: centerX, y: centerY }};
                obj.setPositionByOrigin(pt, 'center', 'center');
            }}
            obj.setCoords();
            window.puzzleCanvas.canvas.requestRenderAll();
        }}
    '''
