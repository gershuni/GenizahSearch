// The pure parts of web/static/js/reading_differences.js, run by tests/test_reading_differences_web.py.
'use strict';
const assert = require('assert');
const R = require('../../web/static/js/reading_differences.js');

const view = { width: 1000, height: 800 };
const word = (left, top) => ({ left: left, right: left + 60, top: top, bottom: top + 20 });
assert.strictEqual(R.into(word(0, 300), view), 0, 'in sight: the window stays');
assert(R.into(word(0, 1500), view) > 0 && R.into(word(0, -400), view) < 0);

// The keyboard opens the word pressed or walked to when it is marked, else the next marked one, else the first.
const marks = [{ line: 0, s: 5, e: 8 }, { line: 2, s: 0, e: 3 }, { line: 2, s: 9, e: 12 }];
assert.strictEqual(R.from(marks, null), 0);
assert.strictEqual(R.from(marks, { line: 2, s: 0, e: 3 }), 1);
assert.strictEqual(R.from(marks, { line: 2, s: 4, e: 8 }), 2);
assert.strictEqual(R.from(marks, { line: 1, s: 0, e: 3 }), 1);
assert.strictEqual(R.from(marks, { line: 3, s: 0, e: 3 }), 0);
