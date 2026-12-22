// The Reading Desk's image viewer (web/static/reading_desk_viewer.js), run by node with a small
// fake DOM: its window listeners are installed once, a drawing forgets the views of the images
// it replaced, and an image drawn smaller first gets its full image when the reader zooms in.
// Driven by tests/test_reading_desk_viewer_js.py; exits non-zero on the first failure.
'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const SOURCE = fs.readFileSync(path.join(__dirname, '..', '..', 'web', 'static', 'reading_desk_viewer.js'), 'utf8');

class FakeImg {
    constructor(id, attrs) {
        this.id = id;
        this.attrs = Object.assign({}, attrs || {});
        this.dataset = {};
        this.style = {};
        this.isConnected = true;
    }
    getAttribute(name) { return name in this.attrs ? this.attrs[name] : null; }
    get src() { return this.attrs.src || ''; }
    set src(value) { this.attrs.src = value; }
}

function makePage(images) {
    const timers = [];
    const loads = [];  // images loaded aside (new Image())
    const listeners = [];
    const labels = {};
    const byId = {};
    for (const img of images || []) byId[img.id] = img;
    const document = {
        getElementById(id) { return byId[id] || labels[id] || null; },
        querySelectorAll(sel) { return sel === '.rd-zoomable' ? Object.values(byId) : []; },
        body: { appendChild() {} },
    };
    class AsideImage {
        constructor() { this.onload = null; this.onerror = null; this._src = ''; loads.push(this); }
        set src(value) { this._src = value; }
        get src() { return this._src; }
    }
    const window = {
        addEventListener(type, fn) { listeners.push({ type, fn }); },
    };
    const context = {
        window, document, Image: AsideImage, console,
        setTimeout(fn, ms) { timers.push({ fn, ms }); return timers.length; },
    };
    vm.createContext(context);
    const page = { window, document, timers, loads, listeners, byId, labels };
    page.load = () => vm.runInContext(SOURCE, context);
    page.flush = () => { while (timers.length) timers.shift().fn(); };
    page.label = (id) => { labels[id + '-zoom-label'] = { textContent: '100%' }; return labels[id + '-zoom-label']; };
    return page;
}

let checks = 0;
function check(name, fn) { fn(); checks += 1; console.log('ok', name); }

const THUMB = '/api/nli_image_by_sysid/990000862190205171?page=2&_cb=3&width=800';
const FULL = '/api/nli_image_by_sysid/990000862190205171?page=2&_cb=3';

function pageImage(extra) {
    const img = new FakeImg('rd-page-viewer-2', { src: THUMB });
    img.dataset.zoomSrc = FULL;
    Object.assign(img.dataset, extra || {});
    return img;
}

check('its window listeners are installed once, however often the script is loaded', () => {
    const page = makePage([]);
    page.load();
    page.load();
    assert.equal(page.listeners.filter((l) => l.type === 'mousemove').length, 1);
    assert.equal(page.listeners.filter((l) => l.type === 'mouseup').length, 1);
});

check('a drawing forgets the views of the images it replaced, and sets up dragging on its own', () => {
    const img = new FakeImg('rd-viewer-0-0', { src: '/x.jpg' });
    const page = makePage([img]);
    page.load();
    page.window.rdZoom('rd-viewer-0-0', 0.5);
    assert.equal(page.window.rdViewers['rd-viewer-0-0'].scale, 1.5);
    page.window.rdViewerDrawn(0);
    assert.deepEqual(Object.keys(page.window.rdViewers), [], 'a new image under the same id starts unzoomed');
    assert.equal(img.dataset.rdDragInit, undefined, 'not before the drawing is on the page');
    page.flush();
    assert.equal(img.dataset.rdDragInit, 'true');
    assert.equal(typeof img.onmousedown, 'function');
    assert.equal(typeof img.onwheel, 'function');
});

check('zooming in on an image drawn smaller first brings its full image, loaded aside', () => {
    const img = pageImage();
    const page = makePage([img]);
    page.load();
    const label = page.label(img.id);
    page.window.rdZoom(img.id, 0.25);
    assert.equal(label.textContent, '125%');
    assert.equal(page.loads.length, 1);
    assert.equal(page.loads[0].src, FULL);
    assert.equal(img.src, THUMB, 'the smaller image stays until the full one has come');
    page.loads[0].onload();
    assert.equal(img.src, FULL);
    page.window.rdZoom(img.id, 0.25);
    assert.equal(page.loads.length, 1, 'asked for once');
});

check('at 100% or less the smaller image is enough', () => {
    const img = pageImage();
    const page = makePage([img]);
    page.load();
    page.window.rdZoom(img.id, -0.25);
    page.window.rdZoom(img.id, 0.25);
    assert.equal(page.loads.length, 0);
});

check("a fallback's image, or one the page has changed meanwhile, is not replaced", () => {
    // handleImageError put another library's address there: that is the one that answered
    const fallen = pageImage({ triedServerProxy: 'true' });
    let page = makePage([fallen]);
    page.load();
    page.window.rdZoom(fallen.id, 0.5);
    assert.equal(page.loads.length, 0);
    // the image changed while the full one was on its way
    const moved = pageImage();
    page = makePage([moved]);
    page.load();
    page.window.rdZoom(moved.id, 0.5);
    moved.src = '/api/oxford_image/x?page=2';
    page.loads[0].onload();
    assert.equal(moved.src, '/api/oxford_image/x?page=2');
});

check('a full image that fails leaves the smaller one, and is not asked for again', () => {
    const img = pageImage();
    const page = makePage([img]);
    page.load();
    page.window.rdZoom(img.id, 0.5);
    page.loads[0].onerror();
    assert.equal(img.src, THUMB);
    page.window.rdZoom(img.id, 0.5);
    assert.equal(page.loads.length, 1);
});

check("the desk's images, drawn at full size, never change their address", () => {
    const img = new FakeImg('rd-viewer-1-0', { src: '/api/nli_image_by_sysid/1?page=0' });
    const page = makePage([img]);
    page.load();
    page.window.rdZoom(img.id, 1);
    assert.equal(page.loads.length, 0);
    assert.equal(img.src, '/api/nli_image_by_sysid/1?page=0');
});

function wheel(img, ctrlKey) {
    let prevented = false;
    img.onwheel({ deltaY: -1, ctrlKey: !!ctrlKey, metaKey: false, preventDefault() { prevented = true; } });
    return prevented;
}

check('in All pages the wheel scrolls the stack of images, and zooms with Ctrl (a pinch)', () => {
    const img = pageImage();
    img.closest = (sel) => (sel === '.rd-pages-image-pane' ? {} : null);
    const page = makePage([img]);
    page.load();
    const label = page.label(img.id);
    page.window.rdViewerDrawn(0);
    page.flush();
    assert.equal(wheel(img), false, 'left to the pane, which scrolls');
    assert.equal(label.textContent, '100%');
    assert.equal(wheel(img, true), true);
    assert.equal(label.textContent, '125%');
});

check("on the desk the wheel zooms, as before", () => {
    const img = new FakeImg('rd-viewer-0-0', { src: '/x.jpg' });
    img.closest = () => null;
    const page = makePage([img]);
    page.load();
    const label = page.label(img.id);
    page.window.rdViewerDrawn(0);
    page.flush();
    assert.equal(wheel(img), true);
    assert.equal(label.textContent, '125%');
});

console.log(`all ${checks} checks passed`);
