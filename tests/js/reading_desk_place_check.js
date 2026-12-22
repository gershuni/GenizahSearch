// The Reading Desk keeps the reader's place when it is redrawn: run by node against the real
// web/static/reading_desk_place.js with a small fake DOM. Driven by
// tests/test_reading_desk_place_js.py; exits non-zero on the first failure.
'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const SOURCE = fs.readFileSync(path.join(__dirname, '..', '..', 'web', 'static', 'reading_desk_place.js'), 'utf8');

class FakeElement {
    constructor(doc, id, classes, rect) {
        this.doc = doc;
        this.id = id || '';
        this.classes = new Set(classes || []);
        this.parent = null;
        this.rect = rect || { top: 0 };
        this.scrollTop = 0;
        this.scrolledTo = [];
        this.intoView = 0;
    }
    append(child) { child.parent = this; return child; }
    closest(selector) {
        const cls = selector.replace(/^\./, '');
        for (let el = this; el; el = el.parent) if (el.classes.has(cls)) return el;
        return null;
    }
    contains(other) {
        for (let el = other; el; el = el.parent) if (el === this) return true;
        return false;
    }
    focus() { this.doc.activeElement = this; }
    blur() { if (this.doc.activeElement === this) this.doc.activeElement = this.doc.body; }
    getBoundingClientRect() { return this.rect; }
    scrollTo(options) { this.scrolledTo.push(JSON.parse(JSON.stringify(options))); }  // out of the vm's realm
    scrollIntoView() { this.intoView += 1; this.doc.pageScrolled += 1; }
}

function makePage() {
    const timers = [];
    const observers = [];
    const doc = {
        listeners: [], pageScrolled: 0, byId: {}, bySelector: {}, all: {},
        addEventListener(type, fn, capture) { this.listeners.push({ type, fn, capture }); },
        querySelector(sel) { return this.bySelector[sel] || null; },
        querySelectorAll(sel) { return this.all[sel] || []; },
        getElementById(id) { return this.byId[id] || null; },
    };
    doc.body = new FakeElement(doc, 'body');
    doc.activeElement = doc.body;
    class FakeObserver {
        constructor(callback, options) {
            this.callback = callback; this.options = options; this.targets = []; this.disconnected = false;
            observers.push(this);
        }
        observe(target) { this.targets.push(target); }
        disconnect() { this.disconnected = true; this.targets = []; }
    }
    const window = {
        scrolls: 0,
        scrollTo() { this.scrolls += 1; },
    };
    const context = {
        window, document: doc, IntersectionObserver: FakeObserver,
        setTimeout(fn, ms) { const timer = { fn, ms, due: (timers.now || 0) + (ms || 0), id: timers.nextId = (timers.nextId || 0) + 1 }; timers.push(timer); return timer.id; },
        clearTimeout(id) { const i = timers.findIndex((t) => t.id === id); if (i >= 0) timers.splice(i, 1); },
        console,
    };
    vm.createContext(context);
    const page = { context, window, doc, timers, observers };
    page.load = () => vm.runInContext(SOURCE, context);
    page.flush = () => { while (timers.length) timers.shift().fn(); };
    // ``ms`` of time pass: the timers due by then run, in the order they fall due.
    page.advance = (ms) => {
        const until = (timers.now || 0) + ms;
        for (;;) {
            timers.sort((a, b) => a.due - b.due || a.id - b.id);
            if (!timers.length || timers[0].due > until) break;
            const timer = timers.shift();
            timers.now = timer.due;
            timer.fn();
        }
        timers.now = until;
    };
    page.click = (target, detail) => {
        for (const l of doc.listeners) if (l.type === 'click') l.fn({ target, detail: detail === undefined ? 1 : detail });
    };
    return page;
}

let checks = 0;
function check(name, fn) { fn(); checks += 1; console.log('ok', name); }

check('a click on a control that redraws the desk lets go of its focus', () => {
    const page = makePage();
    page.load();
    const toggle = new FakeElement(page.doc, '', ['rd-image-view', 'rd-redraws']);
    const button = toggle.append(new FakeElement(page.doc, '', ['q-btn']));
    const helper = button.append(new FakeElement(page.doc, '', ['q-focus-helper']));
    helper.focus();  // where a mouse click leaves Quasar's focus
    page.click(button);
    assert.equal(page.doc.activeElement, helper, 'not before the click has been handled');
    page.flush();
    assert.equal(page.doc.activeElement, page.doc.body);
    // A keyboard click (Enter, Space) too: the control is destroyed either way.
    helper.focus();
    page.click(button, 0);
    page.flush();
    assert.equal(page.doc.activeElement, page.doc.body);
});

check('other controls, and focus elsewhere, are left alone', () => {
    const page = makePage();
    page.load();
    const zoom = new FakeElement(page.doc, '', ['q-btn']);  // zoom, rotate: the desk is not redrawn
    zoom.focus();
    page.click(zoom);
    page.flush();
    assert.equal(page.doc.activeElement, zoom);
    const toggle = new FakeElement(page.doc, '', ['rd-redraws']);
    const box = new FakeElement(page.doc, '', ['q-input']);
    box.focus();  // the focus is not in the control clicked
    page.click(toggle);
    page.flush();
    assert.equal(page.doc.activeElement, box);
});

check('the listener is installed once however often the script is loaded', () => {
    const page = makePage();
    page.load();
    page.load();
    assert.equal(page.doc.listeners.filter((l) => l.type === 'click' && l.capture === true).length, 1);
});

function deskWithPanes(page) {
    const imgPane = new FakeElement(page.doc, '', ['q-scrollarea__container'], { top: 100 });
    const textPane = new FakeElement(page.doc, '', ['q-scrollarea__container'], { top: 100 });
    textPane.scrollTop = 40;
    page.doc.bySelector['.rd-image-pane .q-scrollarea__container'] = imgPane;
    page.doc.bySelector['.rd-text-pane .q-scrollarea__container'] = textPane;
    const imgs = [0, 1].map((n) => new FakeElement(page.doc, `rd-img-frag-${n}`, [], { top: 100 + 500 * n }));
    const texts = [0, 1].map((n) => new FakeElement(page.doc, `rd-text-frag-${n}`, [], { top: 100 + 700 * n }));
    for (const el of imgs.concat(texts)) page.doc.byId[el.id] = el;
    page.doc.all['[id^="rd-img-frag-"]'] = imgs;
    page.doc.all['[id^="rd-text-frag-"]'] = texts;
    return { imgPane, textPane, imgs, texts };
}

check('the panes follow each other inside themselves, never by scrolling the page', () => {
    const page = makePage();
    page.load();
    const desk = deskWithPanes(page);
    page.window.rdSyncPanes(2, 0);
    page.flush();
    assert.equal(page.observers.length, 2);
    const [imgObserver, textObserver] = page.observers;
    assert.equal(imgObserver.options.root, desk.imgPane);
    assert.equal(textObserver.options.root, desk.textPane);
    assert.deepEqual(imgObserver.targets.map((t) => t.id), ['rd-img-frag-0', 'rd-img-frag-1']);
    // The first report is where the panes already are, as soon as the observers are set up:
    // nothing moves (it used to bring the text side's top into view, page and all).
    imgObserver.callback([{ target: desk.imgs[0], isIntersecting: true }]);
    textObserver.callback([{ target: desk.texts[0], isIntersecting: true }]);
    assert.deepEqual(desk.textPane.scrolledTo, []);
    assert.deepEqual(desk.imgPane.scrolledTo, []);
    // The reader scrolls the images to the second fragment: the text pane follows, by its own
    // scroll -- its offset plus the header's distance from the pane's top.
    imgObserver.callback([{ target: desk.imgs[1], isIntersecting: true }]);
    assert.deepEqual(desk.textPane.scrolledTo, [{ top: 40 + 800 - 100, behavior: 'smooth' }]);
    // While it follows, the other pane's report is not followed back.
    textObserver.callback([{ target: desk.texts[1], isIntersecting: true }]);
    assert.deepEqual(desk.imgPane.scrolledTo, []);
    page.flush();
    textObserver.callback([{ target: desk.texts[0], isIntersecting: true }]);
    assert.deepEqual(desk.imgPane.scrolledTo, [{ top: 0 + 100 - 100, behavior: 'smooth' }]);
    assert.equal(page.window.scrolls, 0, 'the page itself never scrolls');
    assert.equal(page.doc.pageScrolled, 0, 'no scrollIntoView, which scrolls the page too');
});

check("each drawing of the desk replaces the last one's observers", () => {
    const page = makePage();
    page.load();
    deskWithPanes(page);
    page.window.rdSyncPanes(2, 0);
    page.flush();
    const [oldImg, oldText] = page.observers;
    page.window.rdSyncPanes(2, 0);  // the desk drawn again
    assert.ok(oldImg.disconnected && oldText.disconnected, "the last drawing's observers are let go");
    page.flush();
    assert.equal(page.observers.length, 4);
    assert.ok(!page.observers[2].disconnected && !page.observers[3].disconnected);
    // Two drawings close together: the first's setup, still waiting, is not made.
    page.window.rdSyncPanes(2, 0);
    page.window.rdSyncPanes(2, 0);
    page.flush();
    assert.equal(page.observers.length, 6, 'one pair for the two calls');
    assert.ok(page.observers[2].disconnected && page.observers[3].disconnected);
    // A desk of one, drawn after: the last pair is let go and none is made.
    page.window.rdSyncPanes(1, 0);
    page.flush();
    assert.ok(page.observers[4].disconnected && page.observers[5].disconnected);
    assert.equal(page.observers.length, 6);
});

check('a desk of one fragment, or one without both panes, is not synced', () => {
    const page = makePage();
    page.load();
    deskWithPanes(page);
    page.window.rdSyncPanes(1, 0);
    page.flush();
    assert.equal(page.observers.length, 0);
    delete page.doc.bySelector['.rd-text-pane .q-scrollarea__container'];  // One at a time
    page.window.rdSyncPanes(2, 0);
    page.flush();
    assert.equal(page.observers.length, 0);
});

class FakePane extends FakeElement {
    constructor(doc, top, height, contentHeight) {
        super(doc, '', ['q-scrollarea__container'], { top });
        this.clientHeight = height;
        this.scrollHeight = contentHeight;
        this.handlers = [];
    }
    addEventListener(type, fn) { if (type === 'scroll') this.handlers.push(fn); }
    removeEventListener(type, fn) { this.handlers = this.handlers.filter((h) => h !== fn); }
    scrollToNow(top) { this.scrollTop = top; this.handlers.forEach((h) => h()); }  // a scroll the reader made
}

class FakeHeading extends FakeElement {
    constructor(doc, id, pane, offset) { super(doc, id); this.pane = pane; this.offset = offset; }
    getBoundingClientRect() { return { top: this.pane.rect.top + this.offset - this.pane.scrollTop }; }
}

function allPages(page) {
    // three pages: the images each the pane's height; the text's first two pages longer than
    // the pane, its last one short (its heading never reaches the top)
    const imgPane = new FakePane(page.doc, 100, 600, 1800);
    const textPane = new FakePane(page.doc, 100, 600, 2700);
    page.doc.bySelector['.rd-pages-image-pane .q-scrollarea__container'] = imgPane;
    page.doc.bySelector['.rd-pages-text-pane .q-scrollarea__container'] = textPane;
    const imgs = [0, 600, 1200].map((off, n) => new FakeHeading(page.doc, `rd-img-page-${n}`, imgPane, off));
    const texts = [0, 900, 2400].map((off, n) => new FakeHeading(page.doc, `rd-text-page-${n}`, textPane, off));
    for (const el of imgs.concat(texts)) page.doc.byId[el.id] = el;
    page.doc.all['[id^="rd-img-page-"]'] = imgs;
    page.doc.all['[id^="rd-text-page-"]'] = texts;
    page.window.rdSyncPanes(3, 0, {
        imagePane: '.rd-pages-image-pane .q-scrollarea__container',
        textPane: '.rd-pages-text-pane .q-scrollarea__container',
        imagePrefix: 'rd-img-page-', textPrefix: 'rd-text-page-', band: 0.4,
    });
    page.flush();
    return { imgPane, textPane };
}

check('All pages: its panes follow each other page by page, however fast the reader scrolls', () => {
    const page = makePage();
    page.load();
    deskWithPanes(page);  // the desk's panes and ids on the page too: not the ones followed
    const { imgPane, textPane } = allPages(page);
    assert.equal(page.observers.length, 0, 'the scrolling itself is followed, not observers');
    // One jump into the middle of the second page: its heading never crossed a line while
    // anything looked, and the images still go to the second page.
    textPane.scrollToNow(1950);
    page.advance(150);
    assert.deepEqual(imgPane.scrolledTo, [{ top: 600, behavior: 'smooth' }]);
    // The image pane's own scrolling there is not followed back to the text.
    imgPane.scrollToNow(300);  // on its way: the first page is at the line here
    page.advance(150);
    imgPane.scrollToNow(600);
    page.advance(400);  // it has stopped
    assert.deepEqual(textPane.scrolledTo, []);
    // The reader scrolls the images back to the first page: the text follows.
    imgPane.scrollToNow(0);
    page.advance(150);
    assert.deepEqual(textPane.scrolledTo, [{ top: 0, behavior: 'smooth' }]);
    textPane.scrollToNow(0);
    page.advance(1000);
    // At the end of the text, the last page is the one read, short as it is.
    textPane.scrollToNow(2100);
    page.advance(150);
    assert.deepEqual(imgPane.scrolledTo.at(-1), { top: 1200, behavior: 'smooth' });
    assert.equal(page.window.scrolls, 0, 'the page itself never scrolls');
    assert.equal(page.doc.pageScrolled, 0);
});

check("All pages: a new drawing, or the desk's, stops following the old panes", () => {
    const page = makePage();
    page.load();
    const { imgPane, textPane } = allPages(page);
    assert.equal(textPane.handlers.length, 1);
    deskWithPanes(page);
    page.window.rdSyncPanes(2, 0);  // the desk's call, with no options: its observers, as before
    page.flush();
    assert.equal(textPane.handlers.length, 0);
    assert.equal(imgPane.handlers.length, 0);
    const [deskImg] = page.observers.slice(-2);
    assert.equal(deskImg.options.threshold, 0.3);
    assert.equal(deskImg.options.rootMargin, undefined);
    assert.deepEqual(deskImg.targets.map((h) => h.id), ['rd-img-frag-0', 'rd-img-frag-1']);
});

check('All pages: at the top of a short first page, the first page is the one read', () => {
    const page = makePage();
    page.load();
    const { imgPane, textPane } = allPages(page);
    // The second page's heading is in the band at the text's top: the first page is a line long.
    page.doc.byId['rd-text-page-1'].offset = 100;
    textPane.scrollToNow(900);
    page.advance(1000);
    assert.deepEqual(imgPane.scrolledTo.at(-1), { top: 600, behavior: 'smooth' });
    textPane.scrollToNow(0);
    page.advance(150);
    assert.deepEqual(imgPane.scrolledTo.at(-1), { top: 0, behavior: 'smooth' }, 'back at the top: the first page');
});

check('All pages: its images, shown again, come back at the page the text is on', () => {
    const page = makePage();
    page.load();
    const { imgPane, textPane } = allPages(page);
    // The images hidden: the text is read on to its third page, and the hidden pane, which
    // cannot be scrolled, stays at its first.
    textPane.scrollToNow(2100);
    page.advance(1000);
    imgPane.scrolledTo = [];
    // Shown again: straight to the third page, not gliding there from the first.
    page.window.rdPanesRejoin();
    assert.deepEqual(imgPane.scrolledTo, [{ top: 1200, behavior: 'auto' }]);
    // Its own scrolling there is not followed back to the text.
    imgPane.scrollToNow(1200);
    page.advance(150);
    assert.deepEqual(textPane.scrolledTo, []);
    // After the desk is drawn instead, there is nothing to take back.
    deskWithPanes(page);
    page.window.rdSyncPanes(2, 0);
    page.flush();
    imgPane.scrolledTo = [];
    page.window.rdPanesRejoin();
    assert.deepEqual(imgPane.scrolledTo, []);
});

console.log(`all ${checks} checks passed`);
