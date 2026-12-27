# -*- coding: utf-8 -*-
"""The Fragment Puzzle's sums, which the website does in the browser and the desktop in Python: the same numbers
from both (``shared/puzzle_true_size.py``, ``shared/puzzle_line_guides.py`` and the two scripts of ``web/static/js``)."""
from __future__ import annotations

import json
import random
import shutil
import subprocess
from pathlib import Path

import pytest

from shared import puzzle_line_guides as guides
from shared import puzzle_true_size as sizes
from shared.image_scale import PhotoSize

ROOT = Path(__file__).resolve().parents[1]

# [script, function, arguments]; an argument {"bare": [[a, b], ...]} is the question where a picture is transparent:
# across it from a to b.
_NODE = """
const path = require('node:path'), asked = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
const bare = (a) => a && a.bare ? (x) => a.bare.some(([l, r]) => x > l && x < r) : a;
process.stdout.write(JSON.stringify(asked.map(([script, name, args]) => {
  const got = require(path.join(process.cwd(), 'web/static/js', script))[name](...args.map(bare));
  return got === undefined ? null : got;
})));
"""


def _browser(script, *asked):
    node = shutil.which('node')
    if not node:
        pytest.skip('node is not installed')
    done = subprocess.run([node, '-e', _NODE], cwd=ROOT, input=json.dumps([[script, *one] for one in asked]),
                          capture_output=True, text=True, encoding='utf-8', timeout=60)
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


def _near(a, b):
    if isinstance(a, dict):
        return set(a) == set(b) and all(_near(a[k], b[k]) for k in a)
    if isinstance(a, (list, tuple)):
        return len(a) == len(b) and all(_near(x, y) for x, y in zip(a, b))
    return a is b or (a is not None and b is not None and a == pytest.approx(b, abs=1e-9))


def _same(ours, theirs):
    assert len(ours) == len(theirs)
    for one, other in zip(ours, theirs):
        assert _near(one, other), (one, other)


TRUE, LINES = 'puzzle_true_size.js', 'puzzle_line_guides.js'


def test_what_an_images_width_covers():
    size = {'w': 200, 'h': 150}
    images = [(2000, 1500), (400, 296), (400, 294), (1500, 2000), (1000, 1000), (800, 591.2), (0, 0)]
    ours = [sizes.width_of(PhotoSize(200, 150), *one) for one in images]
    assert ours[:4] == [200, 200, None, 150]
    _same(ours, _browser(TRUE, *[('widthOf', [size, *one]) for one in images]))
    assert sizes.width_of(None, 4, 3) is None


def test_the_bar():
    asked = [(per_mm, 220, 480) for per_mm in (0.5, 2, 2.2, 3, 5, 12, 30, 100, 300, 500, 0)]
    ours = [sizes.bar_for(*one) for one in asked]
    assert ours[1] == (100, 200) and ours[-2:] == [None, None]
    _same([one and {'mm': one[0], 'px': one[1]} for one in ours], _browser(TRUE, *[('barFor', one) for one in asked]))
    words = {'cm': 'cm', 'mm': 'mm'}
    _same([sizes.length_text(mm) for mm in sizes.BAR_LENGTHS],
          _browser(TRUE, *[('lengthText', [mm, words]) for mm in sizes.BAR_LENGTHS]))


def test_the_scale_most_of_an_arrangement_shares():
    seeded = random.Random(7)
    asked = [[], [3], [3, 2, 2.004], [3, 2, 2.02], [2, 3, 3, 2],
             *[[seeded.choice((2, 2.008, 3, 3.01, 4)) for _ in range(9)] for _ in range(40)]]
    ours = [sizes.common_of(one) for one in asked]
    assert ours[:5] == [None, 3, 2, 3, 2]
    _same(ours, _browser(TRUE, *[('commonOf', [one]) for one in asked]))


def _lines(seeded, many=60):
    for _ in range(many):
        left, right, y = seeded.uniform(0, 0.4), seeded.uniform(0.5, 1), seeded.uniform(0, 1.2)
        path = [v for k in range(5) for v in (left + (right - left) * k / 4, y + seeded.uniform(-0.02, 0.02))]
        yield {'p': path, 'l': seeded.choice(([-1, 0], [-0.8, 0.6], None)), 'r': seeded.choice(([1, 0], [0.6, -0.8], None))}


def test_how_a_line_is_drawn_on_a_fragment():
    seeded, asked = random.Random(3), []
    for line in _lines(seeded):
        box = seeded.choice(([0, 0, 1, 1.25], [0.1, 0, 0.55, 1.25], [0, 0.6, 1, 1.25]))
        bare = seeded.choice(([], [[-1, 0.1], [0.93, 2]], [[0.45, 0.5], [0.8, 0.806], [0.9, 2]], [[0.3, 0.6]]))
        asked.append((line, box, bare))
    ours = [guides.shape(line, box, lambda x, _y, bare=bare: any(a < x < b for a, b in bare)) for line, box, bare in asked]
    assert any(one is None for one in ours) and any(one and one['l'] and one['r'] for one in ours)
    _same(ours, _browser(LINES, *[('shape', [line, box, {'bare': bare}]) for line, box, bare in asked]))


def test_a_margin_is_the_fragments_and_what_is_left_of_the_background_is_not():
    line = {'p': [0.3, 0.5, 0.7, 0.5], 'l': [-1, 0], 'r': [1, 0]}
    paper = [(0.2, 0.742), (0.748, 0.8), (0.9, 0.95)]             # a crack at 0.745, and a scrap of the mat at 0.9
    one = guides.shape(line, (0, 0, 1, 1), lambda x, _y: not any(a < x < b for a, b in paper))
    assert (one['l']['from'][0], one['r']['from'][0]) == (pytest.approx(0.2, abs=0.006), pytest.approx(0.8, abs=0.006))


def test_the_fragments_colours():
    given, ours, asked = {}, [], []
    for keys in ('abc', 'cbd', 'd', 'abcdefghij', 'jihg'):
        asked.append(('colour', [given, list(keys)]))
        given = guides.colour(given, list(keys))
        ours.append(given)
    assert ours[1] == {'c': 2, 'b': 1, 'd': 0}
    _same(ours, _browser(LINES, *asked))
    script = (ROOT / 'web/static/js' / LINES).read_text(encoding='utf-8')
    assert all(f"'{one}'" in script for one in guides.COLOURS) and script.count("'#") == len(guides.COLOURS) + 2


def test_a_line_drawn_by_hand():
    asked = [((0.2, 0.3), (0.7, 0.35)), ((0.7, 0.35), (0.2, 0.3)), ((0.2, 0.3), (0.27, 0.3))]
    ours = [guides.by_hand(*one) for one in asked]
    assert _near(ours[0], ours[1]) and ours[2] is None
    _same(ours, _browser(LINES, *[('byHand', one) for one in asked]))


def test_the_lines_hold_for_a_picture_of_the_photographs_proportions():
    said = {'aspect': 0.8, 'lines': [{'p': [0, 0, 1, 0], 'l': None, 'r': None}]}
    asked = [(said, 800, 1000), (said, 2000, 2490), (said, 1000, 800), (said, 0, 0), ({'lines': []}, 800, 1000), (None, 8, 10)]
    ours = [guides.lines_for(*one) for one in asked]
    assert [bool(one) for one in ours] == [True, True, False, False, False, False]
    _same(ours, _browser(LINES, *[('linesFor', one) for one in asked]))


@pytest.mark.parametrize('wanted, now, comes_to', [
    (0.02, 0.5, 0.1), (9, 0.5, 4.0), (0.7, 0.5, 0.7),
    (0.05, 0.07, 0.07), (0.09, 0.07, 0.09), (6, 5, 5), (4.5, 5, 4.5), (0.01, 5, 0.1),
])
def test_the_limits_of_a_readers_resizing_do_not_make_a_fragment_jump(wanted, now, comes_to):
    assert sizes.within(wanted, now) == comes_to
