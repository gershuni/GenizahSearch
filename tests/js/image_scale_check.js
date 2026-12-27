// The scale bar's and the measuring tool's arithmetic (web/static/js/image_scale.js), run by
// tests/test_image_scale_web.py. What the page does with it: tests/test_image_scale_browser.py.
'use strict';
const assert = require('node:assert/strict');
const path = require('node:path');
const s = require(path.join(__dirname, '..', '..', 'web', 'static', 'js', 'image_scale.js'));
const near = (a, b, by = 1e-9) => assert.ok(Math.abs(a - b) <= by, `${a} is not ${b}`);
const words = { cm: 'cm', mm: 'mm' };

// The size is this image's only where the proportions are the photograph's, or its quarter turn's.
const size = { w: 200, h: 150 };
assert.equal(s.widthOf(size, 2000, 1500), 200);
assert.equal(s.widthOf(size, 400, 296), 200);         // 1.35% off
assert.equal(s.widthOf(size, 400, 294), null);        // 2% off
assert.equal(s.widthOf(size, 1500, 2000), 150);
assert.equal(s.widthOf(size, 1000, 1000), null);
assert.equal(s.widthOf(null, 2000, 1500), null);
assert.equal(s.widthOf(size, 0, 0), null);
assert.equal(s.widthOf({ w: 200, h: 0 }, 2000, 1500), null);

// The longest length that fits; the shortest, where that is all there is, up to a limit.
const bar = (perMm, room = 220, most = 480) => { const b = s.barFor(perMm, room, most); return b && [b.mm, b.px]; };
assert.deepEqual([bar(2), bar(3), bar(5), bar(12), bar(30), bar(100)],
                 [[100, 200], [50, 150], [20, 100], [10, 120], [5, 150], [2, 200]]);
assert.deepEqual([bar(300), bar(500), bar(0), bar(NaN)], [[1, 300], null, null, null]);
assert.deepEqual([bar(0.5)], [[100, 50]]);

// A point of the image on the frame and back, under any turn, zoom and shift.
const turned = (deg, zoom) => {
  const r = deg * Math.PI / 180;
  return { x: 320, y: 200, w: 400, h: 300, a: zoom * Math.cos(r), b: zoom * Math.sin(r), c: -zoom * Math.sin(r), d: zoom * Math.cos(r) };
};
for (const [deg, zoom] of [[0, 1], [90, 1], [-37, 2.5], [180, 8]]) {
  const view = turned(deg, zoom), p = s.toFrame(view, [0.2, 0.9]);
  s.toImage(view, p[0], p[1]).forEach((v, i) => near(v, [0.2, 0.9][i]));
  near(s.zoomOf(view), zoom);
}
assert.deepEqual(s.toFrame(turned(0, 1), [0, 0]), [120, 50]);
assert.deepEqual(s.toImage(turned(0, 1), 0, 1000), [0, 1]);     // outside: the image's edge

// A length belongs to the image, an angle to what is seen.
const across = [[0.25, 0.5], [0.75, 0.5]], slant = [[0.1, 0.1], [0.4, 0.5]];
for (const [deg, zoom, seen] of [[0, 1, 0], [30, 1, 30], [90, 4, 90], [150, 1, 30], [-30, 2, 30]]) {
  const got = s.lineOf(turned(deg, zoom), across);
  near(got.share, 0.5);
  near(got.angle, seen, 1e-6);
}
near(s.lineOf(turned(0, 3), slant).share, Math.hypot(0.3 * 400, 0.4 * 300) / 400);     // both ways by the same millimetre
near(s.lineOf(turned(0, 3), slant).angle, 45);

assert.deepEqual([4.26, 9.99, 10, 70.4, 123].map((mm) => s.lengthText(mm, words)), ['0.43 cm', '1.00 cm', '1.0 cm', '7.0 cm', '12.3 cm']);
assert.deepEqual([1, 5, 10, 100].map((mm) => s.barText(mm, words)), ['1 mm', '5 mm', '1 cm', '10 cm']);
assert.deepEqual(['5', ' 2.5 ', '2,5', '.5', '0', '', '-1', '5cm', '1e3', '1.2.3', '1,000,000'].map(s.typedMm),
                 [50, 25, 25, 5, null, null, null, null, null, null, null]);

assert.deepEqual(['10', ' 2 ', '1', '0', '', '-3', '2.5', '100', 'x'].map(s.typedGaps), [10, 2, 0, 0, 0, 0, 0, 0, 0]);

// A line of writing drawn on past the edge of its frame, 400 by 300, whichever way the image lies in it.
const ends = [[0.7, 0.25, 1, 0], [0.1, 0.25, -1, 0]];
const onFrame = (view) => s.guidesPath(view, ends, 400, 300).split('M').slice(1).map((l) => l.split('L').map((p) => p.split(' ').map(Number)));
let [[a, b], [c, d]] = onFrame({ x: 200, y: 150, w: 200, h: 100, a: 1, b: 0, c: 0, d: 1 });
assert.deepEqual([a, c], [[240, 150], [120, 150]]);            // 0.25 of its width down is half its height
assert.ok(b[0] > 400 && b[1] === 150 && d[0] < 0 && d[1] === 150);
[[a, b]] = onFrame({ x: 200, y: 150, w: 200, h: 100, a: 0, b: 2, c: -2, d: 0 });        // a quarter turn, twice as large
assert.deepEqual(a, [200, 230]);
assert.ok(b[0] === 200 && b[1] > 300);
[[a, b]] = onFrame({ x: -900, y: 150, w: 200, h: 100, a: 1, b: 0, c: 0, d: 1 });         // dragged out of the frame: still across it
assert.ok(a[0] < 0 && b[0] > 400);
s.turnedRound(ends, 2)[0].forEach((v, i) => near(v, [0.3, 0.25, -1, 0][i]));

// Two images at one scale: the pixels to the millimetre at which both are whole, or those asked for, within
// what the viewers can show.
const side = (one, fit, least = 0.1, most = 8) => ({ one, fit, least, most });
near(s.together([side(4, 1), side(2, 1)]), 2);             // the second needs the greater reduction
near(s.together([side(4, 0.25), side(2, 1)]), 1);          // the first: at 1 it is larger than its frame
near(s.together([side(4, 1), side(2, 1)], 6), 6);          // the reader's zoom
near(s.together([side(4, 1), side(2, 1)], 40), 16);        // the second is at its most
near(s.together([side(4, 1), side(2, 1)], 0.01), 0.4);     // the first at its least

// The same image in another size, and another image.
const at = (more) => s.addressOf('/api/nli_image_by_sysid/990000000010205171?' + more);
assert.equal(at('page=2&w=400'), at('page=2&w=2000&v=3'));
assert.notEqual(at('page=2'), at('page=3'));
assert.notEqual(at('page=2'), at('page=2&suffix=2'));
assert.equal(s.addressOf(''), '');
assert.equal(s.saidOf({ serverTiming: [{ name: 'other', description: 'x' }, { name: 'page-image', description: 'own' }] }), 'own');
assert.equal(s.saidOf({ serverTiming: [] }), '');
assert.equal(s.saidOf({}), '');

// A scale set by hand: that image's alone, and not after the image at its address changed.
const held = {}, store = { getItem: (k) => held[k] || null, setItem: (k, v) => { held[k] = v; } };
const kept = new s.Kept(store, 'k', 2);
let now = 1; const clock = Date.now; Date.now = () => now++;
kept.set('one', 200, 1.5);
assert.equal(kept.get('one', 1.501), 200);
assert.equal(kept.get('one', 1.6), null);
assert.equal(kept.get('two', 1.5), null);
kept.set('two', 100, 1); kept.set('three', 50, 1);
assert.deepEqual([kept.get('one', 1.5), kept.get('two', 1), kept.get('three', 1)], [null, 100, 50]);
kept.drop('two');
assert.equal(kept.get('two', 1), null);
held.k = '{broken';
assert.equal(kept.get('three', 1), null);
Date.now = clock;
console.log('ok');
