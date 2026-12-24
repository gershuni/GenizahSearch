// The image credit after the viewer falls back to NLI, run by node against the real
// web/static/manuscript_viewer.js with a small fake DOM. Driven by
// tests/test_manuscript_viewer_js.py; exits non-zero on the first failure.
//
// A library image (Cambridge) loads as a 400-px thumbnail first and is upgraded to its
// full size from data-full-src (progressiveLoad). When the thumbnail fails,
// handleImageError shows NLI's image and switches the credit to NLI's. The upgrade must
// not then put the library image back under the NLI credit.
//
// A thumbnail from the browser's cache can finish loading before initProgressiveImages
// runs (Quick View calls it 200 ms after drawing the image): it must still be upgraded.
'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const SYS = '990051340280205171';
const THUMB = `/api/cambridge_image/${SYS}?page=0&width=400`;
const FULL = `/api/cambridge_image/${SYS}?page=0`;

function makePage(attrs, props) {
    const listeners = {};
    const container = { classList: { add() {} } };
    const img = {
        src: THUMB,
        complete: false,
        naturalWidth: 0,
        dataset: Object.assign({}, attrs),
        style: {},
        parentElement: null,
        onload: null,
        getAttribute(name) { return name === 'data-full-src' ? FULL : null; },
        // A page of one image: no [data-credit-scope] around it (All pages has one per page).
        closest(sel) { return sel === '[data-credit-scope]' ? null : container; },
        addEventListener(type, fn) { (listeners[type] = listeners[type] || []).push(fn); },
        removeEventListener(type, fn) { listeners[type] = (listeners[type] || []).filter((f) => f !== fn); },
        fire(type) {
            if (type === 'load' && typeof img.onload === 'function') img.onload();
            (listeners[type] || []).slice().forEach((fn) => fn());
        },
    };
    Object.assign(img, props || {});
    const credit = { textContent: 'Cambridge University Library', dataset: {
        creditOxford: 'Cambridge University Library', creditNli: 'National Library of Israel' } };
    const document = {
        querySelector(sel) { return sel === '[data-role="image-credit"]' ? credit : null; },
        querySelectorAll(sel) { return sel === 'img[data-full-src]' ? [img] : []; },
        createElement() { return { style: {}, appendChild() {}, setAttribute() {} }; },
    };
    // Any full-size image the viewer preloads loads at once (the library's full image works).
    const preloads = [];
    class Image {
        constructor() { preloads.push(this); }
        set src(v) { this._src = v; setTimeout(() => this.onload && this.onload(), 0); }
        get src() { return this._src; }
    }
    const manifest = { sequences: [{ canvases: [
        { images: [{ resource: { service: { '@id': 'https://iiif.nli.org.il/IIIFv21/FL167042239' } } }] },
    ] }] };
    const sandbox = {
        document, Image, URL, console: { log() {}, warn() {}, error() {} }, setTimeout, clearTimeout,
        fetch: async () => ({ ok: true, status: 200, json: async () => manifest }),
    };
    sandbox.window = sandbox;
    vm.createContext(sandbox);
    const src = fs.readFileSync(path.join(__dirname, '..', '..', 'web', 'static', 'manuscript_viewer.js'), 'utf8');
    vm.runInContext(src, sandbox, { filename: 'manuscript_viewer.js' });
    return { sandbox, img, credit, preloads };
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// Every fallback tried, the last one the website's NLI route at `lastSrc`; the route answers
// `answer` ({status, retryAfter, contentType}, or a function of the address asked) when the
// viewer asks it once more. The page's texts are Hebrew.
function setUpOutage(answer, attrs, lastSrc) {
    const element = () => ({
        style: {}, kids: [], textContent: '', className: '', attrs: {}, listeners: {},
        appendChild(c) { this.kids.push(c); },
        setAttribute(k, v) { this.attrs[k] = v; },
        addEventListener(type, fn) { this.listeners[type] = fn; },
    });
    const credit = { attrs: {}, setAttribute(k, v) { this.attrs[k] = v; },
                     removeAttribute(k) { delete this.attrs[k]; } };
    const card = { querySelector: (sel) => (sel === '.browse-image-credit' ? credit : null) };
    const parent = { kids: [], isConnected: true,
                     get childNodes() { return this.kids.slice(); },
                     set innerHTML(v) { this.kids = []; },
                     appendChild(c) { this.kids.push(c); } };
    const page = makePage(Object.assign({
        triedOxford: 'true', triedManifest: 'true', triedServerProxy: 'true',
        unavailableLabel: 'תמונה לא זמינה', outageLabel: 'שרת התמונות של הספרייה אינו עונה.',
        outageRetryLabel: 'ננסה שוב בתוך דקה.', retryLabel: 'ניסיון חוזר עכשיו',
    }, attrs || {}), {
        src: lastSrc || `/api/nli_image_by_sysid/${SYS}?page=0&suffix=1`,
        closest: (sel) => (sel === '.q-card' ? card : null), parentElement: parent,
    });
    parent.kids.push(page.img);
    const asked = [];
    const timers = [];
    const cleared = [];
    page.sandbox.fetch = async (url) => {
        asked.push(url);
        const said = typeof answer === 'function' ? answer(url) : answer;
        return { status: said.status, ok: said.status === 200,
                 headers: { get: (k) => ({ 'Retry-After': said.retryAfter, 'Content-Type': said.contentType })[k] || null } };
    };
    page.sandbox.setTimeout = (fn, ms) => { timers.push({ fn, ms }); return timers.length; };
    page.sandbox.clearTimeout = (id) => { cleared.push(id); };
    page.sandbox.document.createElement = element;
    return { page, parent, credit, asked, timers, cleared };
}

async function thumbnailFailsThenNliLoads(attrs) {
    const page = makePage(attrs);
    page.sandbox.initProgressiveImages();
    page.img.fire('error');                                  // the 400-px Cambridge thumbnail fails
    await page.sandbox.handleImageError(page.img, SYS, 0, false, null);
    assert.match(page.img.src, /iiif\.nli\.org\.il\/IIIFv21\/FL167042239\//, 'fell back to NLI');
    page.img.fire('load');                                   // NLI's image loads
    await sleep(20);                                         // any full-size upgrade would land now
    return page;
}

const checks = {
    async 'a Penn image falls back to the same NLI scan even if its page number differs'() {
        const page = makePage({ nliFl: '262908052', creditFallback: 'nli' });
        await page.sandbox.handleImageError(page.img, SYS, 0, false, null);
        assert.equal(page.img.src, '/api/nli_image/262908052');
        page.img.fire('load');
        assert.equal(page.credit.textContent, 'National Library of Israel');
    },
    async 'a library image that fell back to NLI keeps NLI image and NLI credit'() {
        const { img, credit } = await thumbnailFailsThenNliLoads({ creditFallback: 'nli' });
        assert.match(img.src, /iiif\.nli\.org\.il/, `the upgrade put the library image back: ${img.src}`);
        assert.equal(credit.textContent, 'National Library of Israel');
    },
    async 'an image without the mark keeps its credit, as before'() {
        const { credit } = await thumbnailFailsThenNliLoads({});
        assert.equal(credit.textContent, 'Cambridge University Library');
    },
    async 'a thumbnail that loads is still upgraded to the full image'() {
        const page = makePage({ creditFallback: 'nli' });
        page.sandbox.initProgressiveImages();
        page.img.fire('load');
        await sleep(20);
        assert.equal(page.img.src, FULL);
        assert.equal(page.credit.textContent, 'Cambridge University Library');
    },
    async 'a thumbnail that loaded from the cache before init is upgraded too'() {
        const page = makePage({ creditFallback: 'nli' }, { complete: true, naturalWidth: 400 });
        page.sandbox.initProgressiveImages();                // no load event follows
        await sleep(20);
        assert.equal(page.img.src, FULL, 'the cached thumbnail stayed at 400 px');
    },
    async 'a thumbnail that failed before init is not upgraded'() {
        const page = makePage({ creditFallback: 'nli' }, { complete: true, naturalWidth: 0 });
        page.sandbox.initProgressiveImages();
        await sleep(20);
        assert.equal(page.img.src, THUMB);
    },
    async 'an image drawn at full size is not fetched again'() {
        // The browse page's full screen writes the full URL as both src and data-full-src;
        // the browser resolves img.src to an absolute URL.
        const page = makePage({}, {
            src: `http://localhost:8081${FULL}`,
            getAttribute(name) { return (name === 'data-full-src' || name === 'src') ? FULL : null; },
        });
        page.sandbox.initProgressiveImages();
        page.img.fire('load');
        await sleep(20);
        assert.equal(page.preloads.length, 0, 'the full image was preloaded a second time');
        assert.equal(page.img.src, `http://localhost:8081${FULL}`);
    },
    async 'a thumbnail is upgraded with one preload'() {
        const page = makePage({});
        page.sandbox.initProgressiveImages();
        page.img.fire('load');
        await sleep(20);
        assert.equal(page.preloads.length, 1);
        assert.equal(page.img.src, FULL);
    },
    async 'an image that no source could show takes its credit away'() {
        // Every source tried and failed: no credit may remain under "Image not available".
        const credit = { attrs: {}, setAttribute(k, v) { this.attrs[k] = v; } };
        const card = { querySelector: (sel) => (sel === '.browse-image-credit' ? credit : null) };
        const parent = { innerHTML: 'img', appendChild() {} };
        const page = makePage({ triedOxford: 'true', triedManifest: 'true', triedServerProxy: 'true' },
            { closest: (sel) => (sel === '.q-card' ? card : null), parentElement: parent });
        await page.sandbox.handleImageError(page.img, '', 0, false, null);
        assert.equal(page.img.style.display, 'none');
        assert.equal(credit.attrs.hidden, '', 'the credit stayed under no image');
    },
    async 'the image-unavailable message and the Bodleian link are in the reader\'s language'() {
        // "Image not available" and "Open in Bodleian Libraries" must not be English in Hebrew
        const parent = { innerHTML: 'img', kids: [], appendChild(c) { this.kids.push(c); } };
        const page = makePage({ triedOxford: 'true', triedManifest: 'true', triedServerProxy: 'true',
                                unavailableLabel: 'תמונה לא זמינה', oxfordDirectLabel: 'פתח בספריות הבודליאנה',
                                oxfordDirect: 'https://hebrew.bodleian.ox.ac.uk/fragments/full/MS_HEB_f_43_2b.jpg' },
            { closest: () => null, parentElement: parent });
        page.sandbox.document.createElement = () => ({
            style: {}, kids: [], textContent: '', appendChild(c) { this.kids.push(c); }, setAttribute() {} });
        await page.sandbox.handleImageError(page.img, '', 0, false, null);
        const box = parent.kids[0];
        assert.equal(box.kids[0].textContent, 'תמונה לא זמינה');
        assert.equal(box.kids[1].kids[0].textContent, 'פתח בספריות הבודליאנה');
    },
    async 'an Oxford side is retried through the website, never from the Bodleian itself'() {
        // GS-255: only the website's server asks the Bodleian. A failed NLI image of an Oxford
        // page is retried at /api/bodleian_image, not at hebrew.bodleian.ox.ac.uk.
        const page = makePage({ oxfordDirect: 'https://hebrew.bodleian.ox.ac.uk/fragments/full/MS_HEB_f_43_2b.jpg' },
            { src: `/api/nli_image_by_sysid/${SYS}?page=1` });
        await page.sandbox.handleImageError(page.img, SYS, 1, true, null);
        assert.equal(page.img.src, '/api/bodleian_image/full/MS_HEB_f_43_2b.jpg');
        assert.deepEqual([page.img.dataset.turnedTo, page.img.dataset.turnedToOf], [page.img.src, 'oxford']);
    },
    async 'the image says whose it is after each fallback to NLI'() {
        const page = makePage({}, { src: `/api/cambridge_image/${SYS}?page=0` });
        await page.sandbox.handleImageError(page.img, SYS, 0, false, null);
        assert.equal(page.img.src, 'https://iiif.nli.org.il/IIIFv21/FL167042239/full/2000,/0/default.jpg');
        assert.deepEqual([page.img.dataset.turnedTo, page.img.dataset.turnedToOf], [page.img.src, 'nli']);
        await page.sandbox.handleImageError(page.img, SYS, 0, false, null);
        assert.equal(page.img.src, `/api/nli_image_by_sysid/${SYS}?page=0&suffix=1`);
        assert.deepEqual([page.img.dataset.turnedTo, page.img.dataset.turnedToOf], [page.img.src, 'nli']);
    },
    async 'a failed website Bodleian image is not retried at the Bodleian'() {
        const page = makePage({ oxfordDirect: 'https://hebrew.bodleian.ox.ac.uk/fragments/full/MS_HEB_f_43_2b.jpg' },
            { src: 'http://localhost:8081/api/bodleian_image/full/MS_HEB_f_43_2b.jpg' });
        await page.sandbox.handleImageError(page.img, SYS, 1, true, null);
        assert.doesNotMatch(page.img.src, /hebrew\.bodleian/);
        assert.equal(page.img.dataset.triedOxford, 'true');
    },
    async 'a library that does not answer says so, tries again after its wait, and offers Try again now'() {
        // 2026-12-12: NLI did not answer and the viewer said "Image not available" for good.
        const outage = setUpOutage({ status: 503, retryAfter: '7' });
        await outage.page.sandbox.handleImageError(outage.page.img, SYS, 0, false, null);
        const box = outage.parent.kids[0];
        assert.equal(box.className, 'image-library-not-answering');
        assert.equal(box.kids[0].textContent, 'שרת התמונות של הספרייה אינו עונה.');
        assert.equal(box.kids[1].textContent, 'ננסה שוב בתוך דקה.');
        const link = box.kids[2].kids[0];
        assert.equal(link.textContent, 'ניסיון חוזר עכשיו');
        assert.deepEqual(outage.asked, [`/api/nli_image_by_sysid/${SYS}?page=0&suffix=1`]);
        assert.equal(outage.timers.length, 1);
        assert.equal(outage.timers[0].ms, 7000, 'the wait is the route\'s Retry-After');
        assert.equal(outage.credit.attrs.hidden, '');
        // Try again now: the image is put back and starts again from its first address.
        link.listeners.click({ preventDefault() {} });
        assert.deepEqual(outage.parent.kids, [outage.page.img]);
        assert.equal(outage.page.img.style.display, '');
        assert.equal(outage.page.img.src, FULL);
        assert.equal(outage.page.img.dataset.triedServerProxy, undefined);
        assert.equal(outage.page.img.dataset.outageTries, '1');
        assert.equal(outage.credit.attrs.hidden, undefined, 'the credit came back with the image');
        assert.equal(outage.cleared.length, 1, 'the automatic try was called off');
    },
    async 'after its tries by itself the page waits for the reader'() {
        const outage = setUpOutage({ status: 503, retryAfter: '60' }, { outageTries: '5' });
        await outage.page.sandbox.handleImageError(outage.page.img, SYS, 0, false, null);
        const box = outage.parent.kids[0];
        assert.equal(outage.timers.length, 0);
        assert.equal(box.kids.length, 2, 'no "Trying again" line');
        assert.equal(box.kids[1].kids[0].textContent, 'ניסיון חוזר עכשיו');
    },
    async 'a synthetic record\'s library image that does not answer says so too'() {
        // A synthetic record skips NLI, but its Cambridge image comes through the website's route.
        const outage = setUpOutage({ status: 503, retryAfter: '30' }, { triedServerProxy: undefined },
            `/api/cambridge_image/${SYS}?page=0`);
        outage.page.sandbox.GENIZAH_IS_SYNTHETIC = true;
        await outage.page.sandbox.handleImageError(outage.page.img, SYS, 0, false, null);
        assert.equal(outage.page.img.dataset.triedServerProxy, undefined, 'NLI is still skipped');
        assert.deepEqual(outage.asked, [`/api/cambridge_image/${SYS}?page=0`]);
        assert.equal(outage.parent.kids[0].className, 'image-library-not-answering');
        assert.equal(outage.timers[0].ms, 30000);
    },
    async 'a library that answers by the time it is asked shows the image again'() {
        // The library came back between the failed image and the question (Codex on PR 402).
        const shown = setUpOutage({ status: 200, contentType: 'image/jpeg' });
        const src = shown.page.img.src;
        let loads = 0;
        shown.page.img.onload = () => { loads += 1; };          // the last fallback's own handler
        await shown.page.sandbox.handleImageError(shown.page.img, SYS, 0, false, null);
        assert.deepEqual(shown.parent.kids, [shown.page.img], 'no "Image not available" box');
        assert.notEqual(shown.page.img.style.display, 'none');
        assert.equal(shown.page.img.src, src, 'the same address, asked again');
        assert.equal(shown.credit.attrs.hidden, undefined);
        assert.equal(shown.timers.length, 0);
        shown.page.img.fire('load');
        assert.equal(loads, 1, "the fallback's handler runs when it loads");
        assert.equal(shown.page.img.dataset.probeRestored, undefined);
    },
    async 'an image that fails again after it came back is "Image not available"'() {
        const again = setUpOutage({ status: 200, contentType: 'image/jpeg' });
        await again.page.sandbox.handleImageError(again.page.img, SYS, 0, false, null);
        assert.equal(again.page.img.dataset.probeRestored, 'true');
        await again.page.sandbox.handleImageError(again.page.img, SYS, 0, false, null);
        assert.equal(again.parent.kids[0].kids[0].textContent, 'תמונה לא זמינה', 'once, not a loop');
    },
    async 'a 200 that is not an image is no image'() {
        const page = setUpOutage({ status: 200, contentType: 'text/html; charset=utf-8' });
        await page.page.sandbox.handleImageError(page.page.img, SYS, 0, false, null);
        assert.equal(page.parent.kids[0].kids[0].textContent, 'תמונה לא זמינה');
    },
    async 'a first library that does not answer is not hidden by its fallback\'s 404'() {
        // Cambridge answered 503, then NLI's fallback 404 (Codex on PR 402).
        const NLI_ROUTE = `/api/nli_image_by_sysid/${SYS}?page=0&suffix=1`;
        const outage = setUpOutage((url) => (url === FULL ? { status: 503, retryAfter: '45' } : { status: 404 }));
        await outage.page.sandbox.handleImageError(outage.page.img, SYS, 0, false, null);
        assert.deepEqual(outage.asked, [NLI_ROUTE, FULL]);
        assert.equal(outage.parent.kids[0].className, 'image-library-not-answering');
        assert.equal(outage.timers[0].ms, 45000, "the first library's wait");
    },
    async 'a first library that answers again after its fallback\'s 404 shows its image'() {
        const shown = setUpOutage((url) => (url === FULL ? { status: 200, contentType: 'image/jpeg' } : { status: 404 }));
        let fallbackLoads = 0;
        shown.page.img.onload = () => { fallbackLoads += 1; };   // NLI's handler: NLI's credit
        await shown.page.sandbox.handleImageError(shown.page.img, SYS, 0, false, null);
        assert.deepEqual(shown.parent.kids, [shown.page.img]);
        assert.equal(shown.page.img.src, FULL, 'the first library\'s image');
        shown.page.img.fire('load');
        assert.equal(fallbackLoads, 0, "the fallback's handler is not run for the first image");
    },
    async 'when neither answers with an image it is "Image not available"'() {
        const gone = setUpOutage({ status: 404 });
        await gone.page.sandbox.handleImageError(gone.page.img, SYS, 0, false, null);
        assert.deepEqual(gone.asked, [`/api/nli_image_by_sysid/${SYS}?page=0&suffix=1`, FULL]);
        assert.equal(gone.parent.kids[0].kids[0].textContent, 'תמונה לא זמינה');
        assert.equal(gone.timers.length, 0);
    },
    async 'an image the library does not have is still "Image not available"'() {
        const outage = setUpOutage({ status: 404 });
        await outage.page.sandbox.handleImageError(outage.page.img, SYS, 0, false, null);
        const box = outage.parent.kids[0];
        assert.equal(box.kids[0].textContent, 'תמונה לא זמינה');
        assert.equal(outage.timers.length, 0);
    },
    async 'a library\'s own address is never asked again from the page'() {
        const IIIF = 'https://iiif.nli.org.il/IIIFv21/FL167042239/full/2000,/0/default.jpg';
        const outage = setUpOutage({ status: 503 }, { retrySrc: IIIF },
            'https://iiif.nli.org.il/IIIFv21/FL167042239/full/2000,/0/default.jpg');
        await outage.page.sandbox.handleImageError(outage.page.img, SYS, 0, false, null);
        assert.deepEqual(outage.asked, []);
        assert.equal(outage.parent.kids[0].kids[0].textContent, 'תמונה לא זמינה');
    },
    async 'an NLI fallback that loaded before init is not upgraded'() {
        const page = makePage({ creditFallback: 'nli', triedManifest: 'true' },
            { complete: true, naturalWidth: 2000, src: 'https://iiif.nli.org.il/IIIFv21/FL167042239/full/max/0/default.jpg' });
        page.sandbox.initProgressiveImages();
        await sleep(20);
        assert.match(page.img.src, /iiif\.nli\.org\.il/);
    },
};

(async () => {
    let n = 0;
    for (const [name, fn] of Object.entries(checks)) {
        try {
            await fn();
            n += 1;
        } catch (err) {
            console.error(`FAIL: ${name}\n${err && err.stack || err}`);
            process.exit(1);
        }
    }
    console.log(`all ${n} credit checks passed`);
})();
