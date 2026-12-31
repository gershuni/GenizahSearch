# -*- coding: utf-8 -*-
"""What the two apps' gap tools have in common (``shared/gap_tool.py``): the places of gaps, words and copies beside
the website's script, which does the same sums in the browser, and what is kept of an image."""
from __future__ import annotations

import json
import random
import shutil
import subprocess
from dataclasses import asdict, replace
from math import cos, radians, sin
from pathlib import Path

import numpy as np
import pytest

from shared import gap_letters
from shared import gap_tool as g
from tests.js_calls import ROOT, answers
from tests.test_gap_letters import page as written

W, H = 2100, 1400
ASPECT = W / H


def _hand(*, turn=0.0, sizes=(20,) * 12, seed=1, hide=(6, 3, 4)):
    reading, said = written(list(sizes), seed=seed, words=9, turn=turn, hide=hide)
    return gap_letters.hand_of(reading, lambda x, y: (x / W, y / W)), said


def _script(asked):
    return answers("gap_tool.js", asked)


def _told(hand):
    """A hand as the script has it."""
    if hand is None:
        return None
    if isinstance(hand, g.Marked):
        return {"scale": hand.scale, "mix": hand.mix, "spread": 1, "learned": hand.learned, "right": hand.right}
    return {"mix": hand.mix, "spread": hand.spread, "learned": 0,
            "lines": [{"path": line.middle, "tall": line.tall, "scale": line.scale} for line in hand.lines],
            "words": [{"poly": outline, "line": n, "text": word} for outline, n, word in hand.words]}


def _told_gap(gap):
    return gap and {"width": gap.width, "right": gap.right, "left": gap.left, "way": gap.way, "tall": gap.tall,
                    "line": {"path": gap.path} if gap.path else None,
                    "hand": {"scale": gap.scale, "mix": gap.mix, "spread": gap.spread, "learned": gap.learned}}


def _told_piece(piece):
    return {"poly": piece.outline, "at": piece.at, "turn": piece.turn}


def _same(mine, theirs, what=""):
    if isinstance(mine, dict):
        for name in mine:
            _same(mine[name], theirs[name], f"{what}.{name}")
    elif isinstance(mine, (list, tuple)):
        assert len(mine) == len(theirs), what
        for n, (a, b) in enumerate(zip(mine, theirs)):
            _same(a, b, f"{what}[{n}]")
    elif isinstance(mine, float):
        assert mine == pytest.approx(theirs, abs=1e-9), what
    else:
        assert mine == theirs, what


def _stretches(rng, many):
    for _ in range(many):
        a = rng.uniform(0, 1), rng.uniform(0, 1 / ASPECT)
        far, way = rng.uniform(0.001, 0.4), radians(rng.choice([rng.uniform(-10, 10), rng.uniform(170, 190), rng.uniform(0, 360)]))
        yield a, (a[0] + far * cos(way), a[1] + far * sin(way))


def test_a_gap_is_measured_as_the_script_measures_it():
    rng, asked, mine = random.Random(5), [], []
    hands = [_hand()[0], _hand(turn=7, sizes=(20,) * 5 + (36,) * 3 + (20,) * 4, seed=3)[0],
             g.Marked(0.01, 0.99, 7, (0.0, 1.0)), g.Marked(0.012, 0.99, 30, (1.0, 0.0))]
    for gap in _stretches(rng, 150):
        for hand in hands:
            got = g.gap_of(hand, gap)
            asked.append(("gapOf", [_told(hand), gap]))
            mine.append(_told_gap(got))
            if got.path:
                asked.append(("offLine", [got.path, gap[0]]))
                mine.append(dict(zip(("far", "at", "way"), g.off_line(got.path, gap[0]))))
                asked.append(("under", [_told(hand), *gap]))
                said = g.under(hand, *gap)
                mine.append(said and {"text": said[0], "ends": said[1]})
    theirs = _script(asked)
    for (name, _), a, b in zip(asked, mine, theirs, strict=True):
        assert (a is None) == (b is None), name
        if a is not None:
            _same(a, b, name)
    assert sum(name == "under" and a is not None for (name, _), a in zip(asked, mine)) > 20
    assert g.gap_of(None, ((0, 0), (1, 1))) is None and g.gap_of(hands[0], None) is None


def test_the_word_at_a_place_and_an_image_upside_down():
    rng, hand = random.Random(6), _hand(turn=3)[0]
    places = [(rng.uniform(0.2, 1), rng.uniform(0, 1 / ASPECT)) for _ in range(600)]
    found = [g.word_at(hand, p) for p in places]
    for n, theirs in zip(found, _script([("wordAt", [_told(hand)["words"], p]) for p in places]), strict=True):
        assert (n < 0) == (theirs is None) and (n < 0 or theirs["text"] == hand.words[n][2])
    assert sum(n >= 0 for n in found) > 50
    [theirs] = _script([("turnedRound", [_told(hand), ASPECT])])
    _same(_told(g.turned_round(hand, ASPECT)), theirs)


def test_a_copy_is_laid_where_the_script_lays_it():
    rng, asked, mine = random.Random(8), [], []
    for turn in (0, 6, 180):
        hand = _hand(turn=turn)[0]
        for gap in [None, *_stretches(rng, 12)]:
            measured, pieces = g.gap_of(hand, gap), []
            for _ in range(4):
                outline, line, _word = rng.choice(hand.words)
                outline = g.grown(outline)
                way = rng.choice([None, g.off_line(hand.lines[line].middle, g.mean(outline))[2]])
                asked.append(("laid", [outline, way, _told_gap(measured), measured.space if measured else 0,
                                       [_told_piece(p) for p in pieces], ASPECT]))
                pieces.append(g.laid(outline, way, measured, pieces, ASPECT))
                mine.append(_told_piece(pieces[-1]))
                asked.append(("pieceNow", [_told_piece(pieces[-1])]))
                mine.append(g.piece_now(pieces[-1]))
    tall = ((0.2, 0.1), (0.2, 0.4), (0.3, 0.4), (0.3, 0.1))         # a piece of the image higher than its lines
    asked += [("laid", [tall, None, _told_gap(measured), 0, [], ASPECT]), ("grown", [tall, g.GROWN])]
    mine += [_told_piece(g.laid(tall, None, measured, [], ASPECT)), g.grown(tall)]
    for (name, _), a, b in zip(asked, mine, _script(asked), strict=True):
        _same(a, b, name)


def test_the_answers_are_the_scripts_words():
    letters = [gap_letters.Letters(*pair) for pair in ((0, 0), (0, 1), (1, 1), (1, 4), (2, 2), (3, 7))]
    fits = [None, *(gap_letters.Fitting(how, sure, by, 1.0) for how in ("fits", "long", "short") for sure in (True, False) for by in (1, 4))]
    mine = [g.count_text(one, str) for one in letters] + [g.fit_text(one, str) for one in fits]
    assert mine == _script([("countText", [asdict(one), g.WORDS]) for one in letters]
                           + [("fitText", [one and asdict(one), g.WORDS]) for one in fits])


def test_the_ink_of_a_piece_is_the_scripts():
    rng = np.random.default_rng(4)
    pieces = []
    for paper, ink in ((210, 40), (225, 200), (60, 60)):
        pixels = np.clip(rng.normal(paper, 9, (900, 4)), 0, 255)
        pixels[rng.random(900) < 0.15] = ink
        pixels[:, 3] = rng.choice([255, 255, 255, 120, 0], 900)
        pieces.append(pixels.astype(np.uint8))
    pieces.append(np.zeros((5, 4), np.uint8))       # nothing of it is of the piece
    node = shutil.which("node")
    if not node:
        pytest.skip("node is not installed")
    code = ("const g = require(process.argv[1]), [colour, all] = JSON.parse(require('fs').readFileSync(0, 'utf-8'));"
            "process.stdout.write(JSON.stringify(all.map(p => { const a = Uint8ClampedArray.from(p); g.inkOnly(a, colour); return [...a]; })))")
    done = subprocess.run([node, "-e", code, str(ROOT / "web/static/js/gap_tool.js")], capture_output=True, text=True, encoding="utf-8", timeout=60,
                          input=json.dumps([g.INK, [p.ravel().tolist() for p in pieces]]))
    assert done.returncode == 0, done.stderr
    for pixels, theirs in zip(pieces, json.loads(done.stdout), strict=True):
        assert g.ink_of(pixels, g.INK).ravel().tolist() == theirs
    first = g.ink_of(pieces[0], g.INK)
    assert 0.05 < (first[:, 3] > 200).mean() < 0.2 and (first[:, 3] == 0).mean() > 0.7       # the ink stays, the parchment goes


def test_the_hand_on_an_image_that_may_lie_upside_down():
    hand = _hand()[0]
    grey = np.full((round(400 / ASPECT), 400), 220, np.uint8)
    for outline, _line, _word in hand.words:
        left, top, right, bottom = (round(v * 400) for v in g.box_of(outline))
        grey[top + 1:bottom, left:right] = 40

    def on(image, one=hand):
        return g.as_shown(one, ASPECT, image.tobytes(), image.shape[1], image.shape[0])
    assert on(grey) is hand
    turned = on(grey[::-1, ::-1])
    assert turned.words[0][0][0] == pytest.approx((1 - hand.words[0][0][0][0], 1 / ASPECT - hand.words[0][0][0][1]), abs=0.003)
    ink = 220 - grey.astype(int)
    either = (220 - (0.1 * ink + 0.12 * ink[::-1, ::-1])).astype(np.uint8)      # writing both ways up, a little more of it reversed
    loose = on(either, replace(hand, loose=True))
    assert on(either) is None and loose.words == () and loose.lines == hand.lines           # an edition's: their widths are right


def test_copies_in_the_gap_and_the_typed_words_beside_its_end():
    hand = _hand()[0]
    y = hand.lines[6].middle[0][1]
    gap = g.gap_of(hand, ((0.5, y), (0.6, y)))
    word = g.grown(hand.words[0][0])
    inside = g.laid(word, None, gap, [], ASPECT)
    assert g.covered(gap, [inside]) and not g.covered(gap, []) and not g.covered(None, [inside])
    assert not g.covered(gap, [replace(inside, at=(inside.at[0], inside.at[1] + 2 * gap.tall))])
    fit = gap.fits("אב")
    assert g.words_from(gap, fit, "אב")[0] == pytest.approx(gap.right[0] - gap.space, abs=1e-3)     # a space away
    assert g.words_from(gap, fit, " אב") == pytest.approx(gap.right)                                # it was typed
    assert g.words_from(gap, replace(fit, width=2 * gap.width), "אב") == pytest.approx(gap.right)
    dark = np.full((134, 200), 200.0)
    dark[int(200 * y) - 10:int(200 * y) + 10] = 30
    assert g.is_dark(inside, dark) and not g.is_dark(replace(inside, at=(inside.at[0], 0.1)), dark)
    dark[int(200 * y) + 1:] = 200                   # half of it on the parchment
    assert g.is_dark(inside, dark)
    dark[dark < 100] = 130                          # a brown leaf shows through
    assert not g.is_dark(inside, dark)


def test_both_apps_call_the_same_ground_dark():
    script = (Path(__file__).resolve().parents[1] / "web" / "static" / "js" / "gap_tool.js").read_text(encoding="utf-8")
    assert f"var DARK = {g.DARK}, MUCH = {g.MUCH};" in script


def test_what_is_kept_of_an_image():
    store = {}

    def write(everything):
        store.clear()
        store.update(json.loads(json.dumps(everything)))
    kept = g.KeptGaps(lambda: store, write)
    one = g.Laid(g.Marked(0.01, 0.99, 12, (1.0, 0.0)), ((0.1, 0.2), (0.3, 0.2)), (g.Piece(((0.1, 0.1), (0.1, 0.2), (0.2, 0.2), (0.2, 0.1)), (0.5, 0.5), 3.0),))
    kept.set("a", one)
    assert kept.get("a") == one and kept.get("b") == g.Laid() and not kept.get("b")
    for n in range(g.MOST_KEPT):
        kept.set(f"page {n}", one)
        if n == 5:
            kept.set("a", one)                      # touched again: among the newest
    assert len(store) == g.MOST_KEPT and "a" in store and "page 0" not in store
    kept.set("a", g.Laid())
    assert "a" not in store
    for broken in (3, {"pieces": 4}, {"gap": [[1]]}, {"hand": {"scale": "x"}}, {"pieces": [{"poly": [], "at": None, "turn": 0}]}):
        store["b"] = broken
        assert kept.get("b") == g.Laid()
    assert not g.KeptGaps(lambda: ["not a dictionary"], write).get("a")


@pytest.mark.parametrize("value, on", [("1", True), ("on", True), ("", True), (None, True), ("0", False), (" Off ", False)])
def test_the_switch_is_on_unless_it_is_turned_off(monkeypatch, value, on):
    monkeypatch.delenv(g.ENV_ENABLED, raising=False)
    if value is not None:
        monkeypatch.setenv(g.ENV_ENABLED, value)
    assert g.gap_tool_enabled() is on
