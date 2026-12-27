// Calls functions of one of the website's scripts for a Python test that does the same sums in Python:
// `node call.js SCRIPT` reads [[name, arguments], ...] and writes the answers, in order.
'use strict';
const path = require('node:path');
const script = require(path.resolve(process.argv[2]));
const asked = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
process.stdout.write(JSON.stringify(asked.map(([name, args]) => {
  const got = script[name](...args);
  return got === undefined ? null : got;
})));
