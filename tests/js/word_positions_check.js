// The pure parts of web/static/js/word_positions.js, run by tests/test_word_positions_web.py.
'use strict';
const assert = require('assert');
const W = require('../../web/static/js/word_positions.js');

// The image that loaded: the page's own, from a provider the places are for.
const chosen = { src: '/api/cambridge_image/990000000010205171?page=2&_cb=3&cv=1', from: 'cambridge' };
const at = (src, turned = {}, said = 'own') => W.providerOf(src, chosen, turned, said);
const cambridge = 'https://genizahsearch.com/api/cambridge_image/990000000010205171?page=2&_cb=3&cv=1&width=400';
assert.strictEqual(at(cambridge), 'cambridge');
assert.strictEqual(at(cambridge, {}, 'nli'), 'nli', "NLI's image, sent in place of Cambridge's");
assert.strictEqual(at(cambridge, {}, ''), null, 'a stand-in');
assert.strictEqual(at(cambridge, {}, null), null, 'the website said nothing yet');
assert.strictEqual(at(cambridge.replace('page=2', 'page=1')), null);
assert.strictEqual(at(cambridge.replace('genizahsearch.com', 'example.org')), null);
assert.strictEqual(at('/api/jts_image/990000000010205171?page=2'), null, 'not the library Browse chose');
assert.strictEqual(at(''), null);
assert.strictEqual(W.providerOf(cambridge, { src: chosen.src, from: null }, {}, 'nli'), null, "no one's, whatever was sent");
// The images the viewer turns to when the chosen one fails.
const nli = { src: '/api/nli_image_by_sysid/990000000010205171?page=2&suffix=2', from: 'nli' };
const there = 'https://genizahsearch.com/api/nli_image_by_sysid/990000000010205171';
assert.strictEqual(at(there + '?page=2&suffix=2', nli), 'nli');
assert.strictEqual(at(there + '?page=2&suffix=2', nli, ''), null, "another page's image, where NLI has none of this one");
assert.strictEqual(at(there + '?page=2&suffix=2'), null, 'the viewer did not turn to it');
assert.strictEqual(at(there + '?page=2', nli), null, 'another volume');
assert.strictEqual(at(there + '?page=3&suffix=2', nli), null);
const own = 'https://iiif.nli.org.il/IIIFv21/FL167042239/full/2000,/0/default.jpg';
assert.strictEqual(at(own, { src: own, from: 'nli' }, null), 'nli', 'its address names the image');
assert.strictEqual(at(own.replace('239', '240'), { src: own, from: 'nli' }), null);
const bodleian = '/api/bodleian_image/full/MS_HEB_f_21_2a.jpg';
assert.strictEqual(at('https://genizahsearch.com' + bodleian, { src: bodleian, from: 'oxford' }), 'oxford');
assert.strictEqual(W.saidOf({ serverTiming: [{ name: 'cfEdge', description: '' }, { name: 'page-image', description: 'own' }] }), 'own');
assert.strictEqual(W.saidOf({ serverTiming: [] }), '');
assert.strictEqual(W.saidOf({}), '');
// A record counts at once for one load; a later load of the same address waits for its own.
const records = new W.Records();
assert.strictEqual(records.take(cambridge), false, 'no record yet');
records.hear(cambridge, 'own');
assert.strictEqual(records.take(cambridge), true);
assert.strictEqual(records.take(cambridge), false, 'the same address loaded again: this record is of the load before');
assert.strictEqual(records.said(cambridge), 'own', 'it holds once no new record has come');
records.hear(cambridge, '');
assert.strictEqual(records.take(cambridge), true);
assert.strictEqual(records.said(cambridge), '');
assert.strictEqual(at('/api/nli_image_by_sysid/990000000020205171?page=2'), null);
assert.strictEqual(at('https://example.org/iiif/1/full.jpg'), null);
assert.strictEqual(at(''), null);
assert(W.aspectAgrees(4 / 3, 400, 300) && W.aspectAgrees(4 / 3, 400, 301));
assert(!W.aspectAgrees(4 / 3, 400, 320) && !W.aspectAgrees(4 / 3, 0, 0));

// Screen to image and back, zoomed, turned and moved.
for (const [turn, scale] of [[0, 1], [90, 1], [180, 2.5], [270, 0.5], [-90, 3], [37, 1.7]]) {
  for (const [u, v] of [[0, 0], [0.25, 0.9], [1, 1]]) {
    const p = W.fromFraction(u, v, { x: 310, y: 205 }, 400, 300, turn, scale);
    const q = W.toFraction(p[0], p[1], { x: 310, y: 205 }, 400, 300, turn, scale);
    assert(Math.abs(q[0] - u) < 1e-9 && Math.abs(q[1] - v) < 1e-9, `${turn} ${scale}`);
  }
}
// A quarter turn clockwise puts the image's top left corner at the top right.
const corner = W.fromFraction(0, 0, { x: 0, y: 0 }, 400, 300, 90, 1);
assert(Math.abs(corner[0] - 150) < 1e-9 && Math.abs(corner[1] + 200) < 1e-9);

const box = (x, y, w, h) => [x, y, x + w, y, x + w, y + h, x, y + h];
const mark = (line, s, word, p) => ({ line, s, e: s + 3, word, p, key: p.join(' ') });
const marks = [mark(0, 0, true, box(6000, 1000, 1000, 400)), mark(0, 4, true, box(4500, 1000, 1000, 400)),
               mark(1, 0, false, box(1000, 3000, 6000, 400)), mark(1, 4, false, box(1000, 3000, 6000, 400)),
               mark(1, 8, true, box(2000, 3000, 900, 400)), mark(3, 5, true, box(4500, 5000, 1000, 400))];
assert.deepStrictEqual(W.marksAt(marks, 0.65, 0.12), [0]);
assert.deepStrictEqual(W.marksAt(marks, 0.25, 0.32), [4], 'a word before its line');
assert.deepStrictEqual(W.marksAt(marks, 0.55, 0.32), [2, 3], 'the words known by the line only');
const two = [mark(0, 0, true, box(1000, 1000, 2000, 400)), mark(0, 4, true, box(2500, 1000, 2000, 400))];
assert.deepStrictEqual(W.marksAt(two, 0.27, 0.12), [0], 'two boxes overlap');
assert.deepStrictEqual(W.marksAt(two, 0.29, 0.12), [1], 'two boxes overlap');
const one = [mark(0, 0, true, box(1000, 1000, 900, 400)), mark(0, 4, true, box(1000, 1000, 900, 400))];
assert.deepStrictEqual(W.marksAt(one, 0.12, 0.12), [0, 1], 'two words in one box');
assert.deepStrictEqual(W.marksAt(marks, 0.65, 0.155), [0], 'just under a word');
assert.deepStrictEqual(W.marksAt(marks, 0.65, 0.2), [], 'far under it');

// The arrow keys: along the text, and to the nearest word of the next line that has any.
assert.strictEqual(W.step(marks, -1, 'ArrowLeft'), 0);
assert.strictEqual(W.step(marks, 0, 'ArrowLeft'), 1);
assert.strictEqual(W.step(marks, 0, 'ArrowRight'), 0);
assert.strictEqual(W.step(marks, 1, 'ArrowDown'), 3);
assert.strictEqual(W.step(marks, 3, 'ArrowDown'), 5);
assert.strictEqual(W.step(marks, 5, 'ArrowUp'), 3);
assert.strictEqual(W.step(marks, 0, 'ArrowUp'), 0);
assert.strictEqual(W.step(marks, 0, 'End'), 5);
assert.strictEqual(W.step([], -1, 'End'), -1);
const far = [mark(0, 10, true, box(0, 0, 9, 9)), mark(1, 0, true, box(0, 20, 9, 9)), mark(2, 10, true, box(0, 40, 9, 9))];
assert.strictEqual(W.step(far, 0, 'ArrowDown'), 1, 'the next line, though a later one has a word right below');
assert.deepStrictEqual(W.marksAt([], 0.5, 0.5), []);

// An image upside down: the words lie on ink the other way up.
const page = [[8200, 900], [6000, 900], [3800, 900], [8200, 1900], [6000, 1900], [3800, 1900], [6000, 2900]]
  .map(([x, y], i) => mark(i, 0, true, box(x, y, 1500, 500)));
const W0 = 400, H0 = 300;
const picture = (marksOnIt) => {
  const grey = new Float64Array(W0 * H0).fill(200);
  for (const m of marksOnIt) {
    for (let y = Math.round(m.p[1] / 10000 * H0); y < m.p[5] / 10000 * H0; y++) {
      for (let x = Math.round(m.p[0] / 10000 * W0); x < m.p[2] / 10000 * W0; x++) if (x % 3) grey[y * W0 + x] = 60;
    }
  }
  return grey;
};
const round = W.turnedRound(page);
assert.deepStrictEqual(round[0].p.slice(4, 6), [10000 - 9700, 10000 - 1400]);
const drawnRound = page.map((m) => mark(m.line, 0, true, box(10000 - m.p[2], 10000 - m.p[5], 1500, 500)));
assert.strictEqual(W.standing(page, picture(page), W0, H0), 1);
assert.strictEqual(W.standing(page, picture(drawnRound), W0, H0), -1);
assert.strictEqual(W.standing(round, picture(drawnRound), W0, H0), 1, 'turned round, they fit');
assert.strictEqual(W.standing(page.slice(0, 4), picture(drawnRound), W0, H0), 1, 'too few words to tell');
assert.strictEqual(W.standing(page, picture([]), W0, H0), 1, 'a browser that hides the pixels');
assert.strictEqual(W.standing(page, picture(page.slice(0, 4).concat(drawnRound.slice(0, 5))), W0, H0), 0, 'not clear');

// The outline drawn: every corner is cut, by the same amount, and never past the middle of a side.
const outline = W.rounded(box(1000, 1000, 4000, 1000), 2000, 1000);
assert.deepStrictEqual(outline.map((c) => c[1]), [[200, 100], [1000, 100], [1000, 200], [200, 200]]);
const cut = outline[0][2][0] - 200;
assert.ok(cut > 15 && cut < 50, String(cut));
for (const [from, corner, to] of outline) {
  for (const p of [from, to]) assert.ok(Math.abs(Math.hypot(p[0] - corner[0], p[1] - corner[1]) - cut) < 1e-6);
}
assert.strictEqual(W.rounded([5, 5, 5, 5, 5, 5], 100, 100).length, 3, 'no size: no failure');
console.log('ok');
