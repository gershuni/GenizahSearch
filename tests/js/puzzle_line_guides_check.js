// "Extend the lines": the geometry of web/static/js/puzzle_line_guides.js, run by
// tests/test_puzzle_line_guides.py. What is drawn on the canvas: tests/test_puzzle_line_guides_browser.py.
'use strict';
const assert = require('node:assert/strict');
const path = require('node:path');
const g = require(path.join(__dirname, '..', '..', 'web', 'static', 'js', 'puzzle_line_guides.js'));
const near = (a, b, by = 0.011) => assert.ok(a && Math.abs(a[0] - b[0]) < by && Math.abs(a[1] - b[1]) < by, `${a} is not ${b}`);

const line = { p: [0.3, 0.5, 0.5, 0.52, 0.7, 0.5], l: [-1, 0], r: [1, 0] }, whole = [0, 0, 1, 1.25];
const opaque = () => false;

// Followed closely, and to its very end.
const all = g.follow(line.p);
assert.deepEqual([all[0], all[all.length - 1]], [[0.3, 0.5], [0.7, 0.5]]);
assert.ok(all.every((at, i) => !i || Math.hypot(at[0] - all[i - 1][0], at[1] - all[i - 1][1]) <= 0.00501));

// With its background, a fragment ends with its picture.
let s = g.shape(line, whole, opaque);
near(s.l.from, [0, 0.5]);
near(s.r.from, [1, 0.5]);
near(s.on[0], [0, 0.5]);

// Without it, where the paper does: the margin beside the writing is the fragment's, a crack in it too,
// and what is left of the background further out is not.
const paper = (x) => x > 0.2 && x < 0.8 && !(x > 0.74 && x < 0.75) || x > 0.9 && x < 0.95;
s = g.shape(line, whole, (x) => !paper(x));
near(s.l.from, [0.2, 0.5]);
near(s.r.from, [0.8, 0.5]);

// Torn at the writing itself: from the last word. A hole within the line is not its end.
s = g.shape(line, whole, (x) => x > 0.7 || (x > 0.4 && x < 0.5));
near(s.r.from, [0.7, 0.5], 1e-9);
near(s.l.from, [0, 0.5]);

// A crop cuts it there; a line that is all cropped away is not shown.
s = g.shape(line, [0.1, 0, 0.5, 1.25], opaque);
near(s.r.from, [0.5, 0.52]);
near(s.l.from, [0.1, 0.5]);
assert.equal(g.shape(line, [0, 0.6, 1, 1.25], opaque), null);

// On a side where another column stands it does not go on.
s = g.shape({ ...line, l: null }, whole, opaque);
assert.equal(s.l, null);
near(s.on[0], [0.3, 0.5], 1e-9);
assert.ok(s.r);

// The lines hold for a picture of the photograph's proportions, of any size.
const said = { aspect: 0.8, lines: [line] };
assert.equal(g.linesFor(said, 800, 1000), said.lines);
assert.equal(g.linesFor(said, 2000, 2490), said.lines);
for (const [one, w, h] of [[said, 1000, 800], [said, 800, 800], [said, 0, 0], [{ lines: [] }, 800, 1000], [null, 800, 1000], [undefined, 800, 1000]]) {
  assert.equal(g.linesFor(one, w, h), null);
}

// On the photograph turned upside down the lines run the other way round; and boxes of the writing, for telling.
const long = { p: [0.1, 0.2, 0.5, 0.22, 0.9, 0.3], t: 0.02, l: null, r: [0.8, 0.6] };
const [round] = g.upsideDown([long], 1.25);
near(round.p, [0.1, 0.95, 0.5, 1.03, 0.9, 1.05], 1e-9);
assert.deepEqual([round.l, round.r, round.t], [[-0.8, -0.6], null, 0.02]);
near(g.upsideDown([round], 1.25)[0].p, long.p, 1e-9);
const around = g.boxes([long, line], 0.8);
assert.equal(around.length, 2);                       // a line whose height is not known has none
near(around[0].p, [1000, 1520, 5000, 1520, 5000, 1840, 1000, 1840], 1e-6);

// A fragment keeps its colour while others come and go; a new one has the colour least used.
let given = g.colour({}, ['a', 'b', 'c']);
assert.deepEqual(given, { a: 0, b: 1, c: 2 });
given = g.colour(given, ['c', 'b', 'd']);
assert.deepEqual(given, { b: 1, c: 2, d: 0 });
const many = Object.values(g.colour({}, [...'abcdefghij']));
assert.equal(new Set(many.slice(0, g.COLOURS.length)).size, g.COLOURS.length);

// Drawn by hand, either way, it goes on at both ends; a touch is not a line.
const hand = g.byHand([0.7, 0.4], [0.3, 0.1]);
assert.deepEqual(hand, g.byHand([0.3, 0.1], [0.7, 0.4]));
assert.deepEqual(hand.p, [0.3, 0.1, 0.7, 0.4]);
near(hand.r, [0.8, 0.6], 1e-9);
near(hand.l, [-0.8, -0.6], 1e-9);
assert.equal(g.byHand([0.5, 0.5], [0.52, 0.5]), null);
