// Which answer of the website an image on the page is taken for: the real
// web/static/js/word_positions.js in a small fake page, run by tests/test_word_positions_web.py.
// The browser's record of a load comes just before or after the image's load event, and an image the
// page still has in memory is shown again without one.
'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const ORIGIN = 'https://genizahsearch.com';
const HERE = '/api/nli_image_by_sysid/990000000010205171?page=1';
const SOURCE = fs.readFileSync(path.join(__dirname, '..', '..', 'web', 'static', 'js', 'word_positions.js'), 'utf8');

function element(more) {
  const listeners = {};
  return Object.assign({
    style: { transform: '', setProperty() {} }, dataset: {}, isConnected: true, parentNode: null, children: [],
    setAttribute() {}, removeAttribute() {}, replaceChildren() {}, getAttribute() { return null; },
    appendChild(child) { child.remove(); child.parentNode = this; this.children.push(child); },
    remove() { if (this.parentNode) this.parentNode.children = this.parentNode.children.filter((c) => c !== this); this.parentNode = null; },
    addEventListener(type, fn) { (listeners[type] = listeners[type] || new Set()).add(fn); },
    fire(type) { (listeners[type] || new Set()).forEach((fn) => fn({ target: this })); },
  }, more);
}

function page() {
  const host = element();
  const picture = (src) => element({
    src: ORIGIN + src, currentSrc: ORIGIN + src, complete: true, naturalWidth: 300, naturalHeight: 400,
    offsetWidth: 300, offsetHeight: 400, offsetLeft: 0, offsetTop: 0, closest: () => host,
  });
  const at = { img: picture(HERE) };
  const plain = { firstChild: { nodeType: 3, data: 'אב גד', nextSibling: null } };
  const text = element({ querySelectorAll: () => [], querySelector: (s) => (s.startsWith('.transcription-text') ? plain : null) });
  const root = { on: false, toggleAttribute(_n, on) { this.on = on; }, removeAttribute() { this.on = false; } };
  let heard, timers = [], sources = [];
  class Watcher { observe() {} disconnect() {} }
  const window = {
    getComputedStyle: () => ({ transition: 'transform 0.2s ease-out' }),
    location: { origin: ORIGIN }, URL, innerHeight: 800, innerWidth: 1200,
    PerformanceObserver: class { constructor(fn) { heard = fn; } observe() {} takeRecords() { return []; } },
    MutationObserver: class extends Watcher { constructor(fn) { super(); sources.push(fn); } },
    setTimeout: (fn) => timers.push(fn), clearTimeout: (n) => { if (n) timers[n - 1] = null; },
    document: {
      documentElement: root, addEventListener() {}, getElementById: () => null,
      createElementNS: () => element(), createElement: () => { throw new Error('no canvas'); },
      querySelector: (s) => (/\bimg\b/.test(s) ? at.img : text),
    },
  };
  window.window = window;
  vm.createContext(window);
  vm.runInContext(SOURCE, window, { filename: 'word_positions.js' });
  return {
    window, at, picture,
    show() {
      window.wordPositions.show({ image: { src: HERE, from: 'nli' }, lines: [5], images: {
        nli: { aspect: 0.75, marks: [[0, 0, 2, 0, [1000, 1000, 3000, 1000, 3000, 2000, 1000, 2000]]] } } });
    },
    load() { at.img.fire('load'); },
    // what the website said of the image, as the browser's record of the load gives it
    record(said) {
      heard({ getEntries: () => [{ initiatorType: 'img', name: at.img.currentSrc,
                                   serverTiming: said ? [{ name: 'page-image', description: said }] : [] }] });
    },
    later() { const due = timers; timers = []; due.forEach((fn) => fn && fn()); },
    setSource(complete) { at.img.complete = complete; sources[sources.length - 1]([{ attributeName: 'src' }]); },
    marks: () => host.children.length > 0,
    offered: () => root.on,
  };
}

const checks = {
  'nothing is marked before the website has said whose image it is'() {
    const p = page();
    p.show();
    assert.equal(p.marks(), false);
    p.later();
    assert.equal(p.marks(), false, 'and it never said');
    p.record('own');
    assert.equal(p.marks(), true);
    assert.equal(p.offered(), true);
  },
  'the record may come before the load event, or before the page has its places'() {
    const p = page();
    p.at.img.complete = false;
    p.show();
    p.at.img.complete = true;
    p.record('own');
    assert.equal(p.marks(), false, 'not loaded yet');
    p.load();
    assert.equal(p.marks(), true);
    const q = page();
    q.record('own');
    q.show();
    assert.equal(q.marks(), true);
  },
  'another answer at the same address is not taken for the one before'() {
    const p = page();
    p.show();
    p.record('own');
    p.load();
    assert.equal(p.marks(), false, 'loaded again, and its own record has not come');
    assert.equal(p.offered(), true, 'the switch does not blink meanwhile');
    p.record('');
    assert.equal(p.marks(), false);
    p.later();
    assert.equal(p.marks(), false);
    assert.equal(p.offered(), false);
  },
  'nor when the page is drawn again with a new image element'() {
    const p = page();
    p.show();
    p.record('own');
    p.window.wordPositions.clear();
    p.at.img = p.picture(HERE);
    p.show();
    assert.equal(p.marks(), false);
    p.record('');
    p.later();
    assert.equal(p.marks(), false);
  },
  'an image shown again from memory has no new record'() {
    const p = page();
    p.show();
    p.record('own');
    p.load();
    p.later();
    assert.equal(p.marks(), true);
  },
  'a new address waits for its load'() {
    const p = page();
    p.show();
    p.record('own');
    p.at.img.src = p.at.img.currentSrc = ORIGIN + HERE + '&width=400';
    p.setSource(false);
    assert.equal(p.marks(), false);
    p.at.img.complete = true;
    p.load();
    assert.equal(p.marks(), false);
    p.record('own');
    assert.equal(p.marks(), true);
  },
  'the load of an image left behind changes nothing'() {
    const p = page();
    p.show();
    p.record('own');
    const old = p.at.img;
    p.at.img = p.picture(HERE);
    p.show();
    p.later();
    assert.equal(p.marks(), true);
    old.fire('load');
    assert.equal(p.marks(), true);
  },
  'the marks move together with the image'() {
    const p = page();
    p.show();
    p.record('own');
    const laid = p.at.img.closest().children;
    assert.equal(laid.length, 2);
    laid.forEach((layer) => assert.equal(layer.style.transition, 'transform 0.2s ease-out'));
  },
  'an image that fails takes the switch away'() {
    const p = page();
    p.show();
    p.record('own');
    p.setSource(false);
    p.at.img.naturalWidth = 0;
    p.at.img.fire('error');
    assert.equal(p.offered(), false);
  },
};

let n = 0;
for (const [name, fn] of Object.entries(checks)) {
  try { fn(); n += 1; } catch (err) { console.error(`FAIL: ${name}\n${(err && err.stack) || err}`); process.exit(1); }
}
console.log(`all ${n} image checks passed`);
