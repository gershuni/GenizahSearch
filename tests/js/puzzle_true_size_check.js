// The Fragment Puzzle's true size: the arithmetic of web/static/js/puzzle_true_size.js, run by
// tests/test_puzzle_true_size.py. What it does on the canvas: tests/test_puzzle_true_size_browser.py.
'use strict';
const assert = require('node:assert/strict');
const path = require('node:path');
const js = (name) => require(path.join(__dirname, '..', '..', 'web', 'static', 'js', name));
const s = js('puzzle_true_size.js'), browse = js('image_scale.js');

// Which image is the photograph, and how long the bar is: as on Browse's image, to the last digit.
const size = { w: 200, h: 150 };
for (const [w, h] of [[2000, 1500], [400, 296], [400, 294], [1500, 2000], [1000, 1000], [0, 0]]) {
  assert.equal(s.widthOf(size, w, h), browse.widthOf(size, w, h), `${w} x ${h}`);
}
assert.deepEqual([s.widthOf(size, 2000, 1500), s.widthOf(size, 1500, 2000), s.widthOf(size, 400, 294), s.widthOf(null, 4, 3)],
                 [200, 150, null, null]);
for (const perMm of [0.5, 2, 3, 5, 12, 30, 100, 300, 500, 0, NaN]) {
  assert.deepEqual(s.barFor(perMm, 220, 480), browse.barFor(perMm, 220, 480), String(perMm));
}
const words = { cm: 'cm', mm: 'mm' };
assert.deepEqual([1, 5, 10, 100].map((mm) => s.lengthText(mm, words)), ['1 mm', '5 mm', '1 cm', '10 cm']);

// The scale of a saved arrangement: what most of it shares; between equals, what came first.
assert.equal(s.commonOf([]), null);
assert.equal(s.commonOf([3]), 3);
assert.equal(s.commonOf([3, 2, 2.004]), 2);           // within half a percent: one scale
assert.equal(s.commonOf([3, 2, 2.02]), 3);
assert.equal(s.commonOf([2, 3, 3, 2]), 2);

// All resized together stop where one of them can go no further, and one that is past that place can come back.
assert.equal(s.together(2, [0.5, 1, 3]), 2);
assert.equal(s.together(2, [0.5, 15]), 20 / 15);
assert.equal(s.together(0.1, [0.5, 0.05]), 0.01 / 0.05);
assert.deepEqual([s.together(2, [30, 1]), s.together(0.5, [30, 1])], [1, 0.5]);
assert.deepEqual([s.together(0.5, [0.002, 1]), s.together(2, [0.002, 1])], [1, 2]);

// The size is asked for the image the loader asks for.
assert.equal(s.askFor('FL123', { sys_id: '99 1' }, '991,1r'), '/api/puzzle_photo_size/99%201?fl_id=123');
assert.equal(s.askFor('123', null, '991,1r'), '/api/puzzle_photo_size/991?fl_id=123');
assert.equal(s.askFor('123', { sys_id: '991', external_provider: 'jts', page_index: 3 }, ''),
             '/api/puzzle_photo_size/991?provider=jts&page=3');
assert.equal(s.askFor('', { sys_id: '991' }, ''), '');
assert.equal(s.askFor('123', null, ''), '');

// A picture that stands in for the one asked for has no size.
assert.equal(s.isAsked({ url: 'blob:1', fromCache: true }, {}), true);
assert.equal(s.isAsked({ url: 'blob:1', fromProxy: true }, { external_provider: 'jts' }), true);
assert.equal(s.isAsked({ url: 'https://iiif.example/1', direct: true, degraded: true }, {}), true);
assert.equal(s.isAsked({ url: 'blob:1', fromProxy: true }, { sys_id: '991' }), false);      // page 1 of another library
assert.equal(s.isAsked({ url: '', error: true }, {}), false);
