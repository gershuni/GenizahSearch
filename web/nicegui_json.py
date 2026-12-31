# -*- coding: utf-8 -*-
"""The website's JSON for NiceGUI: Python's own ``json`` in place of ``orjson``.

``orjson`` can write past its buffer when nested lists are closed (GHSA-x24x-6cph-g679) and can give a value the name of
another (GHSA-8w9h-qcf8-jg86), in every version there is. What a browser sends to the site is read here, and what readers
wrote is sent from here, so neither may go through it. NiceGUI brings the package along, so it stays installed.

What is written is the same as before: NaN and infinity as null, an enum as its value, a dataclass as an object, NumPy's
numbers and arrays, dates, and keys that are not text. Tests: tests/test_nicegui_json.py.
"""
from __future__ import annotations

import dataclasses
import json
import math
from datetime import date, datetime, time
from decimal import Decimal
from enum import Enum
from typing import Any
from uuid import UUID

import nicegui.json
import numpy as np

_COMPACT = (',', ':')


def _known(value: Any) -> Any:
    """What ``json`` does not know, as something that it does."""
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, np.ndarray):
        return value.tolist()
    if isinstance(value, np.generic):
        return value.item()
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {field.name: getattr(value, field.name) for field in dataclasses.fields(value) if not field.name.startswith('_')}
    raise TypeError(f'Object of type {value.__class__.__name__} is not JSON serializable')


def _key(key: Any) -> Any:
    if isinstance(key, float) and not math.isfinite(key):
        return 'null'
    return key if key is None or isinstance(key, (str, int, float)) else _key(_known(key))


def _plain(value: Any) -> Any:
    """*value* with null for what is not a number, and with keys that ``json`` takes."""
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if value is None or isinstance(value, (str, int)):
        return value
    if isinstance(value, dict):
        return {_key(key): _plain(one) for key, one in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(one) for one in value]
    return _plain(_known(value))


def dumps(obj: Any, sort_keys: bool = False, separators: tuple[str, str] | None = None, *, indent: bool = False) -> str:
    """*obj* as JSON. The arguments are those of ``nicegui.json.dumps``."""
    how = dict(sort_keys=sort_keys, separators=(',', ': ') if indent else separators or _COMPACT, indent=2 if indent else None,
               ensure_ascii=False, allow_nan=False, default=_known)
    try:
        out = json.dumps(obj, **how)
    except (TypeError, ValueError):             # a NaN, or a key of another type: rare, and slower
        out = json.dumps(_plain(obj), **how)
    if not out.isascii():
        try:
            out.encode('utf-8')
        except UnicodeEncodeError as e:         # half a character: refused here, and not when it is on its way
            raise TypeError('str is not valid UTF-8: surrogates not allowed') from e
    return out


def _refused(name: str) -> Any:
    raise ValueError(f'{name} is not JSON')


def loads(value: str | bytes) -> Any:
    """What the JSON text says. A ``ValueError`` where it is not JSON, also when it is nested too deep to be read."""
    try:
        return json.loads(value, parse_constant=_refused)
    except RecursionError as e:
        raise ValueError('JSON is nested too deep') from e


def _render(_response: Any, content: Any) -> bytes:
    return dumps(content).encode('utf-8')


def install() -> None:
    """NiceGUI and its socket look the two up in ``nicegui.json`` at each call; its responses have their own."""
    nicegui.json.dumps, nicegui.json.loads = dumps, loads
    nicegui.json.NiceGUIJSONResponse.render = _render


__all__ = ['dumps', 'install', 'loads']
