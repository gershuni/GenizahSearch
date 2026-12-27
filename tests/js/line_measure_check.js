// The arithmetic of a pressed line (web/static/js/line_measure.js), run by tests/test_line_measure_web.py.
// What the page does with it: tests/test_line_measure_browser.py.
'use strict';
const assert = require('node:assert/strict');
const path = require('node:path');
const m = require(path.join(__dirname, '..', '..', 'web', 'static', 'js', 'line_measure.js'));
const near = (a, b, by = 1e-9) => assert.ok(Math.abs(a - b) <= by, `${a} is not ${b}`);
const nearly = (a, b, by) => a.forEach((v, i) => near(v, b[i], by));

const line = m.lineOf({ p: [1000, 2000, 4000, 2000, 7000, 2500], t: 400, l: 6041, d: 700, n: 1 });
assert.deepEqual(line.path, [[0.1, 0.2], [0.4, 0.2], [0.7, 0.25]]);
assert.deepEqual([line.tall, line.long, line.next, line.below], [0.04, 0.6041, 0.07, 1]);
assert.equal(m.lineOf({ p: [0, 0, 1, 1], t: 1, l: 1, d: 0, n: -1 }).next, 0);

// Upside down, an image half as high as wide.
nearly(m.turnedRound([line], 2)[0].path[2], [0.3, 0.25]);
assert.deepEqual(line.path[2], [0.7, 0.25]);

// The line under a point: the nearest one, on its outline or a little off it.
const level = (y, from = 0.1, to = 0.9) => ({ path: [[from, y], [to, y]], tall: 0.04 });
const lines = [level(0.2), level(0.26), level(0.5, 0.1, 0.3)];
assert.deepEqual([[0.5, 0.2], [0.5, 0.225], [0.5, 0.235], [0.5, 0.29], [0.5, 0.35], [0.95, 0.2], [0.5, 0.5], [0.31, 0.51]]
  .map((p) => m.lineAt(lines, p[0], p[1])), [0, 0, 1, -1, -1, -1, -1, 2]);
assert.equal(m.lineAt(lines, 0.5, 0.283), 1);

nearly(m.along([[0, 0], [1, 0], [1, 3]], 0.5), [1, 1]);
nearly(m.along([[0, 0], [1, 0], [1, 3]], 1), [1, 3]);

// Round a line, half its height to either side.
assert.deepEqual(m.bandOf([[0, 0], [2, 0]], 1).map((p) => p.map((v) => v + 0)), [[0, -1], [2, -1], [2, 1], [0, 1]]);

// The distance to the next line is shown near the line's start, and square to it.
nearly(m.stepTo([[0, 0], [10, 0]], [[0, 2], [10, 2]]).flat(), [9, 0, 9, 2], 1e-6);
nearly(m.stepTo([[0, 0], [10, 0]], [[0, 2], [5, 2]]).flat(), [5, 0, 5, 2], 1e-6);       // a short one
assert.equal(m.stepTo([[0, 0], [4, 0]], [[9, 1], [12, 1]]), null);                       // it stands beside it

// The letters: rows 41 to 60 of a page, with strokes above and below them, straight and slanted.
function page(slope) {
  const w = 600, h = 200, grey = new Uint8Array(w * h).fill(200);
  for (let x = 40; x < 560; x++) {
    const top = Math.round(80 + slope * x), at = x % 20;
    for (let y = 0; y < 20; y++) if (at < 5 || (at < 15 && (y < 4 || y > 15))) grey[(top + y) * w + x] = 40;
    if (x % 120 < 4) for (let y = -14; y < 34; y++) grey[(top + y) * w + x] = 40;
  }
  return m.lettersHeight(grey, w, h, [[40, 90 + slope * 40], [560, 90 + slope * 560]], 40);
}
near(page(0), 20, 2);
near(page(0.08), 20, 3);
assert.equal(m.lettersHeight(new Uint8Array(600 * 200).fill(200), 600, 200, [[40, 90], [560, 90]], 40), 0);      // bare paper
assert.equal(m.lettersHeight(new Uint8Array(600 * 200).map((_, i) => (i % 600 < 300 ? 30 : 200)), 600, 200, [[40, 90], [560, 90]], 40), 0);

const words = { long: 'L {cm}', letters: 'H {mm}', next: 'N {mm}', unknown: '?', one: 'one', lines: '{n} lines', spacing: 'S {mm}', area: '{width} x {height}' };
assert.equal(m.lineText(line, 0.02, 200, words), 'L 12.1 · H 4.0 · N 14.0');
assert.equal(m.lineText({ long: 0.04, next: 0 }, 0, 200, words), 'L 0.80');
assert.equal(m.lineText(line, 0.02, 0, words), '?');

assert.deepEqual(m.pageFigures([[20, 7.5, 3.2, 104.4, 146]], words), ['20 lines', 'S 7.5', 'H 3.2', '10.4 x 14.6']);
assert.deepEqual(m.pageFigures([[20, 6, 3, 100, 120], [10, 9, 6, 90, 80]], words), ['20 + 10 lines', 'S 7.0', 'H 4.0', '10.0 + 9.0 x 12.0 + 8.0']);
assert.deepEqual(m.pageFigures([[20, 6, 3, 100, 120], [1, 0, 3, 50, 5]], words).slice(0, 2), ['20 + 1 lines', 'S 6.0']);
assert.deepEqual(m.pageFigures([[1, 0, 0, 50, 4]], words), ['one', '5.0 x 0.40']);
assert.deepEqual(m.pageFigures([[12, 0, 0, 0, 0]], words), ['12 lines']);      // without a scale
assert.deepEqual(m.pageFigures([], words), []);
