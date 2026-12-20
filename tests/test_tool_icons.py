# -*- coding: utf-8 -*-
"""The site's own icons (web/tool_icons.py): drawings Quasar's icon component takes, on the grid.

Each icon is a string Quasar draws as an inline SVG. Quasar decides that by a regular expression
on the name (a drawing begins with M and a number); this file reads that expression from the
Quasar NiceGUI ships, so a Quasar that changed it fails here and not on the live menu. The
header's mark is a picture, not a drawing (``SITE_MARK``): its file is checked here too. Where the
icons are shown, rendered: tests/render_smoke/test_sidebar_render_smoke.py.
"""
from __future__ import annotations

import hashlib
import re
from pathlib import Path

import nicegui
import pytest
from PIL import Image

from web.framework_patches import versioned_static_cache_control
from web.tool_icons import DRAWINGS, SITE_MARK, SITE_MARK_FILE, tool_icon

ROOT = Path(__file__).resolve().parents[1]
QUASAR = Path(nicegui.__file__).parent / 'static' / 'quasar.umd.prod.js'
QUASAR_DRAWING = r'/^[Mm]\s?[-+]?\.?\d/'
LINE = 'fill:none;stroke:currentColor;stroke-width:2;stroke-linecap:round;stroke-linejoin:round'
FILL = 'fill:currentColor;stroke:none'


def _endpoints(d: str):
    """Every point a path's commands end on, in absolute terms. The drawings use M, L, H, V, A,
    C, Z and their relative forms (an arc's bulge is not counted: its ends are). A curve's two
    control points are counted with its end: the curve lies inside the four, so it cannot bulge
    out of the grid unseen."""
    tokens = re.findall(r'[MLHVACZmlhvacz]|-?(?:\d+\.?\d*|\.\d+)', d)
    x = y = sx = sy = 0.0
    cmd, i, points = None, 0, []

    def take(n):
        nonlocal i
        chunk = tokens[i:i + n]
        assert len(chunk) == n and not any(t.isalpha() for t in chunk), (d, chunk)
        i += n
        return [float(t) for t in chunk]

    while i < len(tokens):
        if tokens[i].isalpha():
            cmd = tokens[i]
            i += 1
            if cmd in 'Zz':
                x, y = sx, sy
                continue
        assert cmd is not None, d
        rel = cmd.islower()
        c = cmd.upper()
        if c in 'ML':
            dx, dy = take(2)
            x, y = (x + dx, y + dy) if rel else (dx, dy)
            if c == 'M':
                sx, sy = x, y
                cmd = 'l' if rel else 'L'  # pairs after a move are lines
        elif c == 'H':
            (v,) = take(1)
            x = x + v if rel else v
        elif c == 'V':
            (v,) = take(1)
            y = y + v if rel else v
        elif c == 'A':
            *_, ex, ey = take(7)
            x, y = (x + ex, y + ey) if rel else (ex, ey)
        elif c == 'C':
            x1, y1, x2, y2, ex, ey = take(6)
            ox, oy = (x, y) if rel else (0.0, 0.0)
            points += [(ox + x1, oy + y1), (ox + x2, oy + y2)]
            x, y = ox + ex, oy + ey
        else:
            raise AssertionError(f'a command the drawings do not use: {cmd} in {d}')
        points.append((x, y))
    return points


def test_quasar_still_takes_a_name_beginning_with_m_and_a_number_as_a_drawing():
    assert QUASAR_DRAWING in QUASAR.read_text(encoding='utf-8', errors='ignore'), (
        "Quasar's test for a drawing changed: the menu's tool icons would show as their text")


@pytest.mark.parametrize('name', sorted(DRAWINGS))
def test_each_icon_is_a_drawing_quasar_draws(name):
    icon = tool_icon(name)
    assert re.match(QUASAR_DRAWING.strip('/'), icon), icon[:40]
    paths, view_box = icon.split('|')
    assert view_box == '0 0 24 24'
    for part in paths.split('&&'):
        d, style = part.split('@@')
        assert style in (LINE, FILL), style
        assert re.fullmatch(r'[MLHVACZmlhvacz0-9 .,-]+', d), d


@pytest.mark.parametrize('name', sorted(DRAWINGS))
def test_each_icon_stays_inside_the_grid(name):
    """The live area is 2..22 of the 24 grid (Material's): a point outside it is a typing slip,
    or a line cut at the icon's edge."""
    for d, _ in DRAWINGS[name]:
        for x, y in _endpoints(d):
            assert 2 - 1e-9 <= x <= 22 + 1e-9 and 2 - 1e-9 <= y <= 22 + 1e-9, (name, x, y, d[:50])


def test_the_endpoint_reader_reads_a_known_shape():
    assert _endpoints('M4 4h6v2H4z') == [(4, 4), (10, 4), (10, 6), (4, 6)]
    assert _endpoints('M3 10.5a7.5 7.5 0 1 0 15 0') == [(3, 10.5), (18, 10.5)]
    # A curve: its control points, then its end; relative to where it starts, as each segment is.
    assert _endpoints('M10 4c1 2 3 4 5 6C1 2 3 4 5 6') == [
        (10, 4), (11, 6), (13, 8), (15, 10), (1, 2), (3, 4), (5, 6)]


def test_every_icon_is_shown_and_given_by_tool():
    """Each drawing is used, by its tool's name; none is left drawn for nothing."""
    source = (ROOT / 'web' / 'main.py').read_text(encoding='utf-8') + (
        ROOT / 'web' / 'pages' / 'home.py').read_text(encoding='utf-8')
    for name in DRAWINGS:
        assert f"tool_icon('{name}')" in source, name


def test_the_mark_is_the_fragment_cut_from_its_mount():
    """The header's mark is the app icon's fragment, a picture: 84px square for a 28px place on a
    3x screen, with its mount cut away (its corners clear, its middle not), so it sits on the
    header's own colour in every theme."""
    with Image.open(SITE_MARK_FILE) as picture:
        assert picture.format == 'PNG' and picture.mode == 'RGBA', (picture.format, picture.mode)
        assert picture.size == (84, 84), picture.size
        alpha = picture.getchannel('A')
        for corner in ((0, 0), (83, 0), (0, 83), (83, 83)):
            assert alpha.getpixel(corner) == 0, corner
        assert alpha.getpixel((42, 42)) == 255
    # Small enough to be part of every page's first paint.
    assert SITE_MARK_FILE.stat().st_size < 20_000


def test_the_marks_address_changes_with_its_picture_and_is_kept():
    """The address carries the picture's own hash, the form /static answers as immutable: a browser
    keeps it, and a new picture is a new address, never a stale one."""
    version = hashlib.md5(SITE_MARK_FILE.read_bytes()).hexdigest()[:10]
    assert SITE_MARK == f'img:/static/{SITE_MARK_FILE.name}?v={version}', SITE_MARK
    assert SITE_MARK_FILE.parent == ROOT / 'web' / 'static'
    assert versioned_static_cache_control(f'/static/{SITE_MARK_FILE.name}', version, 200) is not None


def test_the_mark_is_shown_in_the_header():
    main = (ROOT / 'web' / 'main.py').read_text(encoding='utf-8')
    assert "ui.icon(SITE_MARK).props('aria-hidden=true').classes('header-mark')" in main
    css = (ROOT / 'web' / 'static' / 'common.css').read_text(encoding='utf-8')
    # 28px: the two lines of the name beside it, and the logo link's cap (test_phone_layout_rules).
    assert re.search(r'\.header-mark \{ font-size: 28px;', css)
