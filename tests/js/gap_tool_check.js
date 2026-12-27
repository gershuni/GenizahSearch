// The arithmetic of web/static/js/gap_tool.js. Run by tests/test_gap_tool_web.py; with --cases it reads
// {model, cases} from its input and prints what the script makes of them, for the test to lay beside
// shared/gap_letters.py.
'use strict';
const assert = require('assert');
const path = require('path');
const g = require(path.join(__dirname, '../../web/static/js/gap_tool.js'));

if (process.argv.includes('--cases')) {
  const { model, cases } = JSON.parse(require('fs').readFileSync(0, 'utf-8'));
  const out = cases.map((c) => c.shown !== undefined ? g.handBy(model, c.width, c.shown)
    : { in: g.lettersIn(model, c.width, c.hand), fits: g.fits(model, c.text, c.width, c.hand) });
  process.stdout.write(JSON.stringify(out));
  process.exit(0);
}

const near = (a, b, by = 1e-6) => a.forEach((v, i) => assert.ok(Math.abs(v - b[i]) <= by, `${a} is not ${b}`));

// ---- a point of the image and the same on the screen, at any turn and zoom
for (const [turn, zoom] of [[0, 1], [90, 2], [33, 0.7], [180, 3]]) {
  const a = turn * Math.PI / 180, view = { x: 300, y: 200, w: 400, h: 300, a: zoom * Math.cos(a), b: zoom * Math.sin(a), c: -zoom * Math.sin(a), d: zoom * Math.cos(a) };
  near(g.toImage(view, ...g.toFrame(view, [0.31, 0.52])), [0.31, 0.52]);
  near(g.toFrame(view, [0.5, 0.375]), [300, 200]);
}

// ---- the page's hand, and a gap on it
const U = g.UNIT, raw = { mix: 1.25, spread: 1, lines: [
  { p: [0.1 * U, 0.2 * U, 0.5 * U, 0.2 * U, 0.9 * U, 0.22 * U], t: 0.03 * U, s: 0.02 * U },
  { p: [0.1 * U, 0.3 * U, 0.9 * U, 0.3 * U], t: 0.03 * U, s: 0.01 * U }],
  words: [[0.8 * U, 0.285 * U, 0.8 * U, 0.315 * U, 0.9 * U, 0.315 * U, 0.9 * U, 0.285 * U, 1],
          [0.72 * U, 0.285 * U, 0.72 * U, 0.315 * U, 0.82 * U, 0.315 * U, 0.82 * U, 0.285 * U, 1]], said: ['אמר', 'רבי'] };
const hand = g.readHand(raw), below = hand.lines[1];
assert.strictEqual(g.lineOf(hand.lines, [0.3, 0.31], [0.5, 0.29]), below);
assert.strictEqual(g.lineOf(hand.lines, [0.05, 0.302], [-0.2, 0.302]), below);      // past its end: the edge of a leaf
let gap = g.gapOf(hand, [[0.3, 0.3], [0.5, 0.31]]);
near([gap.width, gap.hand.scale], [0.2, 0.01]);                                     // along the writing, not along the drag
near(gap.right, [0.5, 0.31]); near(gap.left, [0.3, 0.3]);
near(g.gapOf(hand, [[0.5, 0.31], [0.3, 0.3]]).right, [0.5, 0.31]);                  // either way round
near([g.gapOf(hand, [[0.3, 0.25], [0.3, 0.35]]).width], [0.1]);                     // across the writing: its own length
near([g.gapOf(hand, [[0.3, 0.2], [0.5, 0.2]]).hand.scale], [0.02]);
assert.strictEqual(g.gapOf(null, [[0, 0], [1, 1]]), null);
assert.strictEqual(g.gapOf(hand, null), null);

// on an image that is upside down the right end is at the left
const round = g.turnedRound(hand, 1);
gap = g.gapOf(round, [[0.5, 0.7], [0.7, 0.7]]);
near(gap.right, [0.5, 0.7]); near([gap.hand.scale], [0.01]);

// a hand the reader showed on a leaf that lies on its side: right is down
gap = g.gapOf({ scale: 0.01, mix: 1.27, spread: 1, learned: 12, right: [0, 1] }, [[0.4, 0.5], [0.41, 0.2]]);
near(gap.right, [0.4, 0.5]); near([gap.width, gap.hand.learned], [0.3, 12]);

// ---- words
assert.strictEqual(g.wordAt(hand.words, [0.85, 0.3]), hand.words[0]);
assert.strictEqual(g.wordAt(hand.words, [0.805, 0.3]), hand.words[1]);               // in both: the nearer middle
assert.strictEqual(g.wordAt(hand.words, [0.4, 0.3]), null);
// under a stretch that is marked: the words whose middle it passes, and from which end to which
let below2 = g.under(hand, [0.88, 0.3], [0.7, 0.305]);
assert.strictEqual(below2.text, 'אמר רבי'); near(below2.ends[0], [0.9, 0.3]); near(below2.ends[1], [0.72, 0.3]);
below2 = g.under(hand, [0.8, 0.3], [0.88, 0.3]);
assert.strictEqual(below2.text, 'אמר'); near(below2.ends[1], [0.8, 0.3]);
assert.strictEqual(g.under(hand, [0.3, 0.3], [0.5, 0.3]), null);                     // no words are known there
assert.strictEqual(g.under(hand, [0.7, 0.4], [0.9, 0.4]), null);                     // below the last line
below2 = g.under(round, [0.12, 0.7], [0.3, 0.7]);
assert.strictEqual(below2.text, 'אמר רבי'); near(below2.ends[0], [0.1, 0.7]);
const tall = g.grown(hand.words[0].poly, 0.1);
near(tall[0], [0.8, 0.282]); near(tall[1], [0.8, 0.318]); near(tall[2], [0.9, 0.318]); near(tall[3], [0.9, 0.282]);

// ---- copies: the first at the gap's right end, the next beside it, on the line
gap = g.gapOf(hand, [[0.2, 0.295], [0.5, 0.305]]);
const one = g.laid(hand.words[0].poly, [1, 0], gap, 0.01, [], 1), two = g.laid(hand.words[1].poly, [1, 0], gap, 0.01, [one], 1);
const span = (p) => g.pieceNow(p).map((q) => q[0]).sort((a, b) => a - b);
assert.ok(Math.abs(span(one)[3] - 0.5) < 0.002 && Math.abs(one.at[1] - 0.3) < 0.002, JSON.stringify(one));
assert.ok(Math.abs(span(two)[3] - (span(one)[0] - 0.01)) < 0.002, JSON.stringify(two));
near([one.turn], [0]);                                                               // as the writing runs, not the drag
const tilted = g.laid(hand.words[0].poly, [1, 0], g.gapOf({ scale: 0.01, mix: 1.27, spread: 1, learned: 9, right: [1, 0] }, [[0.2, 0.3], [0.5, 0.33]]), 0.01, [], 1);
near([tilted.turn], [Math.atan2(0.03, 0.3) * 180 / Math.PI]);                         // no line is known: as the gap was drawn
const loose = g.laid(hand.words[0].poly, [1, 0], null, 0, [], 1);                    // no gap: beside its place, not on it
assert.ok(loose.at[1] > 0.32 && loose.turn === 0);
const high = g.laid([[0, 0], [0, 0.5], [0.2, 0.5], [0.2, 0]], null, gap, 0, [], 1);  // several lines: not into the gap
assert.ok(high.at[0] < 0.2);

// ---- the ink: dark stays, in the colour; the parchment goes
const rgba = new Uint8ClampedArray(4 * 100);
for (let i = 0; i < 100; i++) rgba.set(i < 20 ? [40, 30, 20, 255] : i < 90 ? [210, 190, 150, 255] : [0, 0, 0, 0], 4 * i);
g.inkOnly(rgba, [1, 2, 3]);
assert.deepStrictEqual([...rgba.slice(0, 4)], [1, 2, 3, 255]);
assert.strictEqual(rgba[4 * 50 + 3], 0);
assert.strictEqual(rgba[4 * 95 + 3], 0);                                             // outside the word's outline
const flat = new Uint8ClampedArray([200, 200, 200, 255, 200, 200, 200, 255]);
g.inkOnly(flat, [1, 2, 3]);
assert.strictEqual(flat[3], 0);

// ---- texts
const words = { range: '{low}-{high}', about: '={n}', upto: '<{n}', one: 'one', none: 'none', fits: 'fits', long: '+{n}', long1: '+one', short: '-{n}', short1: '-one', maylong: 'long?', mayshort: 'short?' };
assert.deepStrictEqual([[8, 11], [3, 3], [1, 4], [0, 1], [0, 0]].map(([low, high]) => g.countText({ low, high }, words)), ['8-11', '=3', '<4', 'one', 'none']);
assert.deepStrictEqual([null, ['fits', true, 0], ['long', true, 1], ['long', true, 4], ['short', false, 2], ['short', true, 1]]
  .map((f) => g.fitText(f && { how: f[0], sure: f[1], by: f[2] }, words)), ['', 'fits', '+one', '+4', 'short?', '-one']);

// ---- whose image, and what is kept of it
assert.strictEqual(g.addressOf('/api/x/1?page=2&width=400&suffix=1'), g.addressOf('/api/x/1?width=2000&page=2'));
assert.notStrictEqual(g.addressOf('/api/x/1?page=2'), g.addressOf('/api/x/1?page=3'));
const held = {}, kept = new g.Kept({ getItem: (k) => held[k] || null, setItem: (k, v) => { held[k] = v; } }, 'gaps');
for (let i = 0; i < 45; i++) kept.set('page ' + i, { gap: [[i, 0], [1, 1]] });
assert.deepStrictEqual(kept.get('page 3'), {});
assert.deepStrictEqual(kept.get('page 44'), { gap: [[44, 0], [1, 1]] });
kept.set('page 44', null);
assert.deepStrictEqual(kept.get('page 44'), {});
