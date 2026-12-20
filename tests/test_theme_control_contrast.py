"""A coloured control is readable in each of the three themes.

Quasar colours a control from seven variables (``--q-primary`` and the rest) and from palette
classes (``.bg-green``, ``.text-red``). Until 2026-12-18 the dark and parchment themes did not
change them in effect: the dark theme's rule had no ``!important`` and lost to the value Quasar
writes into the body's inline style, and parchment had no rule. A filled button was white on
``#5898d4`` (3.06:1) in both, and a flat one was that blue on cream (2.8:1). The light theme set
the variables, but its rules for the palette classes had stopped applying (below): its Go button
on /browse was white on ``#4caf50``, 2.78:1.

``web/static/common.css`` gives every theme its own values. These tests compute the contrast of
every pair from the stylesheet (WCAG 2.x, 4.5:1), and pin the two facts the rules depend on:

- a variable is changed with ``!important`` on the theme (it has to beat an inline style);
- a palette class is changed from ``@layer overrides``, because NiceGUI loads Quasar's
  ``!important`` rules in the layer ``quasar_importants`` and a layered ``!important`` beats
  an unlayered one whatever its selector. ``overrides`` must stay before that layer.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
CSS = (ROOT / 'web' / 'static' / 'common.css').read_text(encoding='utf-8')

AA = 4.5
WHITE = '#ffffff'
THEMES = ('light', 'parchment', 'dark')
BRAND = ('primary', 'secondary', 'accent', 'positive', 'negative', 'info', 'warning')
SURFACES = ('--bg-primary', '--bg-secondary', '--bg-tertiary', '--bg-card')
# Surfaces that are dark in every theme: the puzzle's toolbar and the frame around an image.
ALWAYS_DARK = ('#2d2d2d', '#1a1a1a')


def _luminance(colour: str) -> float:
    colour = colour.lstrip('#')
    if len(colour) == 3:
        colour = ''.join(ch * 2 for ch in colour)
    channels = []
    for i in (0, 2, 4):
        value = int(colour[i:i + 2], 16) / 255
        channels.append(value / 12.92 if value <= 0.03928 else ((value + 0.055) / 1.055) ** 2.4)
    return 0.2126 * channels[0] + 0.7152 * channels[1] + 0.0722 * channels[2]


def _contrast(one: str, other: str) -> float:
    lighter, darker = sorted((_luminance(one), _luminance(other)), reverse=True)
    return (lighter + 0.05) / (darker + 0.05)


def _block(selector: str, css: str = CSS) -> str:
    """The declarations of the rule whose selector list is exactly ``selector``."""
    pattern = re.compile(r'(?:^|[}\n])\s*' + re.escape(selector) + r'\s*\{([^{}]*)\}')
    found = pattern.findall(css)
    assert found, f'no rule {selector!r} in common.css'
    return '\n'.join(found)


def _value(block: str, name: str) -> tuple[str, bool]:
    """``(value, is_important)`` of the declaration ``name`` in ``block``."""
    match = re.search(r'(?<![\w-])' + re.escape(name) + r'\s*:\s*([^;]+);', block)
    assert match, f'{name} is not set in {block[:80]!r}'
    raw = match.group(1).strip()
    important = raw.endswith('!important')
    return raw.removesuffix('!important').strip().lower(), important


def _theme_variables(theme: str) -> dict[str, str]:
    """Quasar's seven variables as the theme sets them; every one must be ``!important``."""
    block = _block(f'[data-theme="{theme}"], body[data-theme="{theme}"]')
    values = {}
    for name in BRAND:
        value, important = _value(block, f'--q-{name}')
        assert important, (
            f"--q-{name} in the {theme} theme has no !important: Quasar's inline style on the body "
            'beats it and the control goes back to the default colour')
        values[name] = value
    return values


def _root() -> str:
    """The declarations of ``:root``, where the light theme's surfaces and the shades live."""
    start = CSS.index(':root')
    return CSS[CSS.index('{', start) + 1:CSS.index('}', start)]


def _surfaces(theme: str) -> dict[str, str]:
    block = _root() if theme == 'light' else _block(f'[data-theme="{theme}"]')
    return {name: _value(block, name)[0] for name in SURFACES}


_DARK_PRIMARY_GROUND = re.compile(
    r'\[data-theme="dark"\] \.bg-primary,\s*'
    r'\[data-theme="dark"\] \.q-badge:not\(\.q-badge--outline\):not\(\.q-badge--transparent\),\s*'
    r'\[data-theme="dark"\] \.q-uploader__header \{([^{}]*)\}')


def _ground(theme: str, name: str) -> str:
    """What white text sits on for a colour: the element's own value of the variable where a
    rule gives it one (every ground of the dark theme; the warning ground of every theme), and
    the theme's value otherwise."""
    if name == 'warning':
        return _value(_block('[data-theme] .bg-warning'), '--q-warning')[0]
    if theme != 'dark':
        return _theme_variables(theme)[name]
    if name == 'primary':
        rule = _DARK_PRIMARY_GROUND.search(CSS)
        assert rule, 'the dark ground of .bg-primary, a filled badge and the upload header'
        return _value(rule.group(1), '--q-primary')[0]
    return _value(_block(f'[data-theme="dark"] .bg-{name}'), f'--q-{name}')[0]


def _layer_overrides() -> str:
    start = CSS.index('@layer overrides {')
    depth, i = 0, CSS.index('{', start)
    for j in range(i, len(CSS)):
        if CSS[j] == '{':
            depth += 1
        elif CSS[j] == '}':
            depth -= 1
            if depth == 0:
                return CSS[i + 1:j]
    raise AssertionError('@layer overrides is not closed')


def _layer_rules(theme: str, prefix: str) -> dict[str, str]:
    """``{name: colour}`` for the theme's ``.bg-<name>`` or ``.text-<name>`` rules in the layer.

    ``[data-theme] .bg-green`` is a rule for every theme.

    Rules that narrow the class (``.q-btn--flat.text-green-8``) are returned by
    :func:`_layer_button_rules`, not here.
    """
    layer = _layer_overrides()
    prop = 'background' if prefix == 'bg' else 'color'
    out: dict[str, str] = {}
    for selectors, body in re.findall(r'([^{}]+)\{([^{}]*)\}', layer):
        for selector in selectors.split(','):
            match = re.fullmatch(
                r'\s*\[data-theme(?:="' + theme + r'")?\]\s+\.' + prefix + r'-([a-z0-9-]+)\s*', selector)
            if match:
                value, important = _value(body, prop)
                assert important, f'{selector.strip()!r} needs !important to beat Quasar\'s class'
                out[match.group(1)] = value
    return out


def _layer_button_rules(theme: str) -> dict[str, str]:
    """``{name: colour}`` for the theme's flat-or-outlined-button rules in the layer."""
    layer = _layer_overrides()
    out: dict[str, str] = {}
    for selectors, body in re.findall(r'([^{}]+)\{([^{}]*)\}', layer):
        for selector in selectors.split(','):
            match = re.fullmatch(
                r'\s*\[data-theme="' + theme + r'"\]\s+\.q-btn--(?:flat|outline)\.text-([a-z0-9-]+)\s*',
                selector)
            if match:
                value, important = _value(body, 'color')
                assert important, f'{selector.strip()!r} needs !important to beat Quasar\'s class'
                out[match.group(1)] = value
    return out


# ---------------------------------------------------------------------------
# The seven variables
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('theme', THEMES)
def test_each_colour_is_readable_as_text_on_the_themes_surfaces(theme):
    colours, surfaces = _theme_variables(theme), _surfaces(theme)
    for name, colour in colours.items():
        for surface, ground in surfaces.items():
            assert _contrast(colour, ground) >= AA, f'{theme} {name} {colour} on {surface} {ground}'


@pytest.mark.parametrize('theme', THEMES)
def test_white_is_readable_on_each_colours_ground(theme):
    for name in BRAND:
        ground = _ground(theme, name)
        assert _contrast(WHITE, ground) >= AA, f'white on the {theme} theme\'s {name} ground {ground}'


@pytest.mark.parametrize('theme', ['light', 'parchment'])
def test_on_a_light_theme_one_shade_is_the_ground_and_the_text(theme):
    # The warning colour is the exception: its ground is amber-700 in every theme.
    colours = _theme_variables(theme)
    for name in BRAND:
        if name != 'warning':
            assert _ground(theme, name) == colours[name]


def test_on_the_dark_theme_no_shade_is_both():
    # The light shade that is text there is not a ground for white text.
    assert all(_contrast(WHITE, colour) < AA for colour in _theme_variables('dark').values())


def test_a_filled_badge_and_the_upload_header_take_the_dark_ground():
    # Quasar paints both with var(--q-primary) and white text, with no bg-* class. An outlined
    # badge is text on the surface and keeps the light shade.
    assert _DARK_PRIMARY_GROUND.search(CSS), 'the dark ground of a filled badge and the upload header'
    assert _contrast(WHITE, _ground('dark', 'primary')) >= AA


def test_a_warning_notice_is_white_on_its_ground():
    # Quasar's warning notice is text-dark (var(--q-dark)) on the warning colour: 3.4:1 on the
    # ground that white is readable on.
    assert _value(_block('[data-theme] .bg-warning.text-dark'), '--q-dark')[0] == WHITE
    ground = _ground('light', 'warning')
    assert _contrast(WHITE, ground) >= AA
    assert _contrast('#1d1d1d', ground) < AA


def test_the_primary_colour_is_each_themes_own():
    assert _theme_variables('light')['primary'] == _value(_root(), '--primary-700')[0]
    assert _theme_variables('parchment')['primary'] == _value(_block('[data-theme="parchment"]'), '--primary-700')[0]
    assert _theme_variables('dark')['primary'] == _value(_root(), '--primary-400')[0]


def test_the_mark_on_a_checked_box_and_a_slider_label_is_dark_in_the_dark_theme():
    # Both are drawn on the text colour, which is light there; Quasar draws them white.
    dark = _block('[data-theme="dark"]')
    inverse = _value(dark, '--text-inverse')[0]
    for part in ('.q-checkbox__svg', '.q-slider__text'):
        assert _value(_block(f'[data-theme="dark"] {part}'), 'color')[0] == 'var(--text-inverse)'
    assert _contrast(inverse, _theme_variables('dark')['primary']) >= AA
    assert _contrast(WHITE, _theme_variables('dark')['primary']) < AA


def test_a_control_marked_dark_takes_light_shades_in_every_theme():
    # The buttons of the puzzle's dialogs and an image's sliders are on a ground that is dark in
    # every theme. A filled button there keeps its own ground, so it is left out.
    match = re.search(
        r'\[data-theme\] \.q-btn\[dark\]:not\(\[class\*="bg-"\]\),\s*'
        r'\[data-theme\] \.q-slider--dark,\s*'
        r'\[data-theme\] \.q-checkbox--dark,\s*'
        r'\[data-theme\] \.q-toggle--dark,\s*'
        r'\[data-theme\] \.q-radio--dark,\s*'
        r'\[data-theme\] \.q-field--dark \{([^{}]*)\}', CSS)
    assert match, 'the rule for controls marked dark'
    dark = _theme_variables('dark')
    for name in BRAND:
        value = _value(match.group(1), f'--q-{name}')[0]
        assert value == dark[name], f'{name}: a dark ground takes the dark theme\'s shade'
        for ground in ALWAYS_DARK:
            assert _contrast(value, ground) >= AA
    for ground in ALWAYS_DARK:  # what a light theme's own primary would be there
        for theme in ('light', 'parchment'):
            assert _contrast(_theme_variables(theme)['primary'], ground) < AA


# ---------------------------------------------------------------------------
# Quasar's palette names
# ---------------------------------------------------------------------------

def _quasar_palette() -> dict[str, str]:
    """Quasar's own colour for each palette class, from the stylesheet NiceGUI ships."""
    nicegui = pytest.importorskip('nicegui')
    sheet = (Path(nicegui.__file__).parent / 'static' / 'quasar.important.css').read_text(encoding='utf-8')
    return {name: value.lower() for name, value in re.findall(
        r'\.text-([a-z]+(?:-[a-z]+)?(?:-\d+)?)\s*\{\s*color:\s*(#[0-9a-fA-F]{3,6})\s*!important', sheet)}


_NOT_PALETTE = {'white', 'black', 'dark', 'transparent', 'none'} | set(BRAND)


def _names_given_to_controls() -> set[str]:
    """Every plain palette name (no number) this site's pages give a control."""
    palette = _quasar_palette()
    names: set[str] = set()
    for path in (ROOT / 'web').rglob('*.py'):
        for name in re.findall(r"""(?:toggle-)?color=["']?([a-z]+(?:-[a-z]+)?)\b(?!-\d)""",
                               path.read_text(encoding='utf-8')):
            if name in palette and name not in _NOT_PALETTE:
                names.add(name)
    return names


def test_the_site_uses_palette_names():
    # The guard below is empty if this scan stops finding them.
    assert {'green', 'red', 'blue', 'grey'} <= _names_given_to_controls()


@pytest.mark.parametrize('theme', THEMES)
def test_every_palette_name_a_control_is_given_is_a_readable_ground_and_text(theme):
    palette, surfaces = _quasar_palette(), _surfaces(theme)
    grounds, texts = _layer_rules(theme, 'bg'), _layer_rules(theme, 'text')
    failures = []
    for name in sorted(_names_given_to_controls()):
        ground = grounds.get(name, palette[name])
        if _contrast(WHITE, ground) < AA:
            failures.append(f'white on .bg-{name} {ground}: {_contrast(WHITE, ground):.2f}')
        text = texts.get(name, palette[name])
        for surface, colour in surfaces.items():
            if _contrast(text, colour) < AA:
                failures.append(f'.text-{name} {text} on {surface} {colour}: {_contrast(text, colour):.2f}')
    assert not failures, (
        f'In the {theme} theme (add the name to @layer overrides in common.css):\n  ' + '\n  '.join(failures))


@pytest.mark.parametrize('theme', THEMES)
def test_the_numbered_shades_on_browse_buttons(theme):
    # toggle-color=green-7 is a ground under white; color=green-8 and color=red-9 are outlined
    # buttons, text on the theme's surface.
    palette, surfaces = _quasar_palette(), _surfaces(theme)
    assert _contrast(WHITE, _layer_rules(theme, 'bg')['green-7']) >= AA
    buttons = _layer_button_rules(theme)
    for name in ('green-8', 'red-9'):
        text = buttons.get(name, palette[name])
        for surface, colour in surfaces.items():
            assert _contrast(text, colour) >= AA, f'{theme}: outlined {name} {text} on {surface}'


def test_a_numbered_shade_is_not_changed_wherever_it_is_used():
    # text-color=green-9 sits on a white button and deep-orange-9 on a tinted badge, in every
    # theme: a rule for the bare class would turn them light on light in the dark theme.
    for theme in THEMES:
        numbered = [name for name in _layer_rules(theme, 'text') if re.search(r'-\d+$', name)]
        assert not numbered, f'{theme}: .text-{numbered} is changed on every element'


# ---------------------------------------------------------------------------
# Why the rules are written the way they are
# ---------------------------------------------------------------------------

def test_the_layer_these_rules_use_still_comes_before_quasars_important_rules():
    nicegui = pytest.importorskip('nicegui')
    template = (Path(nicegui.__file__).parent / 'templates' / 'index.html').read_text(encoding='utf-8')
    order = re.search(r'@layer\s+([\w\s,]+);', template)
    assert order, 'NiceGUI no longer declares its layer order in templates/index.html'
    layers = [name.strip() for name in order.group(1).split(',')]
    assert 'overrides' in layers and 'quasar_importants' in layers, layers
    assert layers.index('overrides') < layers.index('quasar_importants'), (
        'An !important rule beats one from a LATER layer. If "overrides" no longer comes before '
        '"quasar_importants", the palette rules in common.css stop applying without any error.')
    assert re.search(r'quasar\.important[\w.]*\.css"\)\s*layer\(quasar_importants\)', template), (
        "Quasar's !important rules are no longer loaded in the layer quasar_importants")


def test_no_rule_for_a_quasar_colour_class_is_written_outside_the_layer():
    # Outside it the rule is dead: Quasar's layered !important wins. The light theme had
    # eleven such rules, written before NiceGUI had the layer; nothing reported them.
    layer = _layer_overrides()
    outside = CSS.replace(layer, '')
    names = (r'primary|secondary|accent|positive|negative|info|warning|green|red|blue|light-blue|cyan|teal|'
             r'orange|deep-orange|amber|yellow|pink|purple|deep-purple|grey')
    stray = re.findall(
        r'\[data-theme(?:="\w+")?\][^{},]*\.(?:bg|text)-(?:' + names + r')(?:-\d+)?(?![\w-])[^{}]*'
        r'\{[^}]*(?<![\w-])(?:background|background-color|color)\s*:', outside)
    assert not stray, stray


def test_the_ineffective_dark_rule_is_gone():
    # It set #60a5fa with no !important; under white that blue would be 2.5:1.
    assert '--q-primary: #60a5fa' not in CSS
