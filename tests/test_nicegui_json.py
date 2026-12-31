# -*- coding: utf-8 -*-
"""The website writes and reads NiceGUI's JSON with Python's own ``json`` (web/nicegui_json.py), and writes what
``orjson`` wrote."""
from __future__ import annotations

import dataclasses
import datetime
import decimal
import enum
import json
import math
import uuid

import numpy as np
import pytest

from web import nicegui_json as ours


class Colour(enum.Enum):
    RED = 'red'


class Word(str, enum.Enum):
    ONE = 'one'


class Number(enum.IntEnum):
    THREE = 3


@dataclasses.dataclass
class Point:
    x: int = 1
    _hidden: int = 2


VALUES = [
    {'a': [1, 2.5, None, True, 'x'], 'b': {}}, [], '', 1e22, 'שָׁלוֹם', '\u2028 </script> "\\', (1, (2, 3)),
    [math.nan, {'far': math.inf}, -math.inf], Colour.RED, Word.ONE, Number.THREE, Point(), {'p': [Point(3)]},
    uuid.UUID(int=1), decimal.Decimal('1.5'), datetime.date(2026, 1, 2), datetime.datetime(2026, 1, 2, 3, 4, 5, 6), datetime.time(1, 2),
    {1: 'a', None: 'b', 1.5: 'c', False: 'd'}, {datetime.date(2026, 1, 2): 1}, {Colour.RED: 1, Word.ONE: 2, Number.THREE: 3}, {uuid.UUID(int=1): math.nan},
    np.arange(3), np.array([[1.5, math.nan]]), np.float64(1.5), np.float32(0.5), np.int64(4), np.bool_(True), {'n': np.float64(math.nan)},
]


@pytest.mark.parametrize('value', VALUES, ids=lambda v: type(v).__name__)
def test_it_writes_what_orjson_wrote(value):
    from nicegui.json import orjson_wrapper
    assert ours.dumps(value) == orjson_wrapper.dumps(value)
    assert ours.dumps(value, separators=(',', ':')) == orjson_wrapper.dumps(value)
    assert json.loads(ours.dumps(value, indent=True)) == json.loads(orjson_wrapper.dumps(value, indent=True))


def test_indented_and_sorted_as_before():
    from nicegui.json import orjson_wrapper
    value = {'b': [1, {'c': 'א'}], 'a': 2}
    assert ours.dumps(value, indent=True) == orjson_wrapper.dumps(value, indent=True)
    assert ours.dumps(value, sort_keys=True) == orjson_wrapper.dumps(value, sort_keys=True)


@pytest.mark.parametrize('value', [{1, 2}, object(), Point, '\ud800', {'a': 'x\udfff'}])
def test_what_it_refuses(value):
    with pytest.raises(TypeError):
        ours.dumps(value)


@pytest.mark.parametrize('text', ['', '{', 'NaN', '[Infinity]', '[' * 200_000, b'\xff'], ids=['nothing', 'cut', 'nan', 'infinity', 'deep', 'bytes'])
def test_what_is_no_json_is_a_value_error(text):
    with pytest.raises(ValueError):
        ours.loads(text)


def test_the_site_uses_it_for_the_socket_the_pages_and_the_answers(monkeypatch):
    """What a visitor sends is not read by orjson, nor is anything written by it."""
    import nicegui.json
    from nicegui import core
    from nicegui.json import orjson_wrapper
    from web.framework_patches import _patch_json

    class NotOrjson:
        def __getattr__(self, name):
            raise AssertionError(f'orjson.{name}')
    kept = nicegui.json.dumps, nicegui.json.loads, nicegui.json.NiceGUIJSONResponse.render
    try:
        _patch_json()
        monkeypatch.setattr(orjson_wrapper, 'orjson', NotOrjson())
        packet = core.sio.packet_class
        assert packet(encoded_packet=packet(2, ['event', {'a': 'א'}]).encode()).data == ['event', {'a': 'א'}]
        assert nicegui.json.NiceGUIJSONResponse({'a': math.nan}).body == b'{"a":null}'
        assert nicegui.json.dumps([Colour.RED]) == '["red"]'
    finally:
        nicegui.json.dumps, nicegui.json.loads, nicegui.json.NiceGUIJSONResponse.render = kept
