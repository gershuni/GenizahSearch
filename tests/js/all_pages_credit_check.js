// All pages: an image that falls back to NLI changes its own page's credit, run by node against
// the real web/static/manuscript_viewer.js with a small fake DOM. Driven by
// tests/test_browse_all_pages.py; exits non-zero on the first failure.
//
// All pages draws a credit under each page's image, inside the page's [data-credit-scope]
// (web/pages/browse_all_pages.py). switchImageCredit looked the credit up in the whole
// document, so a later page's fallback changed the first page's credit and left its own.
'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const SYS = '990000862190205171';
const NLI = 'National Library of Israel';
const NLI_LINK = 'https://www.nli.org.il/';

// One credit: its label and its link, each holding the library's text and NLI's.
function credit(name) {
    const label = { textContent: name, dataset: { creditOxford: name, creditNli: NLI } };
    const link = { attrs: { href: `https://${name}/` }, dataset: { linkOxford: `https://${name}/`, linkNli: NLI_LINK },
                   setAttribute(k, v) { this.attrs[k] = v; } };
    return {
        label, link,
        querySelector(sel) {
            if (sel === '[data-role="image-credit"]') return label;
            if (sel === '[data-role="image-credit-link"]') return link;
            return null;
        },
    };
}

// A page whose credits are `credits`; the document finds the first. `scope`: the credit the
// failing image's [data-credit-scope] holds, or null when the page has no such block. `image`:
// the failing image's own src and data attributes, where not the default's.
function load(credits, scope, image) {
    const document = {
        querySelector: (sel) => credits[0].querySelector(sel),
        querySelectorAll: () => [],
        createElement: () => ({ style: {}, appendChild() {}, setAttribute() {} }),
    };
    const sandbox = { document, URL, console: { log() {}, warn() {}, error() {} }, setTimeout, clearTimeout,
                      fetch: async () => ({ ok: false, status: 404, json: async () => ({}) }) };
    sandbox.window = sandbox;
    vm.createContext(sandbox);
    const src = fs.readFileSync(path.join(__dirname, '..', '..', 'web', 'static', 'manuscript_viewer.js'), 'utf8');
    vm.runInContext(src, sandbox, { filename: 'manuscript_viewer.js' });
    // A library image whose NLI scan is known (data-nli-fl): it falls back to the website's
    // NLI route, and its credit to NLI's when that loads.
    const img = Object.assign({
        src: `/api/cambridge_image/${SYS}?page=1`, style: {}, onload: null,
        dataset: { nliFl: '262908052', creditFallback: 'nli' },
        getAttribute: () => null,
        closest: (sel) => (sel === '[data-credit-scope]' ? scope : null),
    }, image || {});
    return { sandbox, img };
}

const checks = {
    async 'a later page that falls back changes its own credit, not the first page\'s'() {
        const first = credit('Cambridge University Library');
        const second = credit('The John Rylands Library');
        const { sandbox, img } = load([first, second], second);
        await sandbox.handleImageError(img, SYS, 1, false, null);
        assert.equal(img.src, '/api/nli_image/262908052');
        img.onload();
        assert.equal(second.label.textContent, NLI);
        assert.equal(second.link.attrs.href, NLI_LINK);
        assert.equal(first.label.textContent, 'Cambridge University Library', 'the first page kept its own credit');
        assert.equal(first.link.attrs.href, 'https://Cambridge University Library/');
    },
    async 'an Oxford page the reader shows from NLI falls back to its Bodleian side and credit'() {
        const side = 'https://hebrew.bodleian.ox.ac.uk/fragments/full/MS_HEB_e_93_58b.jpg';
        const first = credit('NLI first');
        const second = credit('NLI second');
        first.label.textContent = NLI;
        second.label.textContent = NLI;
        second.label.dataset.creditOxford = 'MS heb. e.93/58 · Bodleian';
        second.link.dataset.linkOxford = side;
        const { sandbox, img } = load([first, second], second, {
            src: `/api/nli_image_by_sysid/${SYS}?page=1&suffix=1&width=800`,
            dataset: { oxfordDirect: side },
        });
        await sandbox.handleImageError(img, SYS, 1, true, '');
        assert.equal(img.src, '/api/bodleian_image/full/MS_HEB_e_93_58b.jpg', "the page's own side, through the website");
        img.onload();
        assert.equal(second.label.textContent, 'MS heb. e.93/58 · Bodleian');
        assert.equal(second.link.attrs.href, side);
        assert.equal(first.label.textContent, NLI, "the first page's credit is left alone");
    },
    async 'a page with one credit changes that credit, as before'() {
        const only = credit('Cambridge University Library');
        const { sandbox, img } = load([only], null);
        await sandbox.handleImageError(img, SYS, 0, false, null);
        img.onload();
        assert.equal(only.label.textContent, NLI);
        assert.equal(only.link.attrs.href, NLI_LINK);
    },
};

(async () => {
    let n = 0;
    for (const [name, fn] of Object.entries(checks)) {
        try {
            await fn();
            n += 1;
        } catch (e) {
            console.error(`FAILED: ${name}\n${e && e.stack || e}`);
            process.exit(1);
        }
    }
    console.log(`all ${n} all-pages credit checks passed`);
})();
