/**
 * Shared Manuscript Viewer Module
 *
 * Provides:
 * - fetchFlIdsFromManifest(sysId) -- IIIF manifest FL ID resolution
 * - handleImageError(img, sysId, pageIdx, isOxford, viewerName) -- fallback chain
 * - progressiveLoad(img) -- thumbnail-to-full-resolution upgrade for one image
 * - initProgressiveImages() -- auto-init all [data-full-src] images on the page
 * - createManuscriptViewer(options) -- viewer factory (zoom/pan/rotate/adjustments)
 *
 * Usage:
 *   <script src="/static/manuscript_viewer.js" defer></script>
 *   window.manuscriptViewer = createManuscriptViewer({
 *       imageSelector: '.zoomable-image',
 *       containerSelector: '.image-container',
 *       zoomLabelSelector: '.zoom-level-label',
 *       gammaFilterId: 'gamma-main'
 *   });
 */

// NLI IIIF base URL for direct browser access
const NLI_IIIF_BASE = 'https://iiif.nli.org.il/IIIFv21';

// Cache for FL IDs fetched from IIIF manifests (shared across all viewers)
const _flIdCache = {};

/**
 * Fetch FL IDs from IIIF manifest (in the browser; a last-resort fallback).
 * Server-side /api/nli_image_by_sysid resolves FL IDs locally from crossref
 * sidecar (815K pre-resolved records). This client-side manifest fetch is a
 * last-resort fallback for uncovered manuscripts.
 *
 * Synthetic sys_ids skip the NLI manifest fetch entirely.
 * The window.GENIZAH_IS_SYNTHETIC flag is set by web/pages/browse.py at
 * page render time. Saves cold-cache external requests + prevents
 * polluting NLI access logs with PNX_MANUSCRIPTS99...000000 404s.
 */
async function fetchFlIdsFromManifest(sysId, suffix = 1) {
    if (typeof window !== 'undefined' && window.GENIZAH_IS_SYNTHETIC) {
        console.log(`[Manifest] Skipping NLI manifest fetch for synthetic ${sysId}`);
        return [];
    }

    const cacheKey = sysId + '-' + suffix;
    if (_flIdCache[cacheKey]) {
        console.log(`[Manifest] Cache hit for ${sysId}`);
        return _flIdCache[cacheKey];
    }

    const manifestUrl = `${NLI_IIIF_BASE}/DOCID/PNX_MANUSCRIPTS${sysId}-${suffix}/manifest`;
    console.log(`[Manifest] Fetching ${manifestUrl}`);
    try {
        const resp = await fetch(manifestUrl);
        console.log(`[Manifest] Response status: ${resp.status} for ${sysId}`);
        if (!resp.ok) {
            console.log(`[Manifest] Failed (${resp.status}) for ${sysId}`);
            return [];
        }

        const data = await resp.json();
        const flIds = [];

        if (data.sequences && data.sequences[0] && data.sequences[0].canvases) {
            console.log(`[Manifest] Found ${data.sequences[0].canvases.length} canvases for ${sysId}`);
            for (const canvas of data.sequences[0].canvases) {
                const images = canvas.images || [];
                if (images[0] && images[0].resource && images[0].resource.service) {
                    const serviceId = images[0].resource.service['@id'] || '';
                    const match = serviceId.match(/FL(\d+)/);
                    if (match) {
                        flIds.push(match[1]);
                    }
                }
            }
        } else {
            console.log(`[Manifest] No canvases found in manifest for ${sysId}`);
        }

        if (flIds.length > 0) {
            _flIdCache[cacheKey] = flIds;
            console.log(`[Manifest] Cached ${flIds.length} FL IDs for ${sysId}`);
        } else {
            console.log(`[Manifest] No FL IDs extracted for ${sysId}`);
        }
        return flIds;
    } catch (e) {
        console.error(`[Manifest] Error fetching for ${sysId}:`, e);
        return [];
    }
}

/**
 * Handle image error with fallback chain.
 * Uses lazy viewer resolution via viewerName string to prevent stale refs.
 *
 * @param {HTMLImageElement} img - The image element that failed
 * @param {string} sysId - System ID of the manuscript
 * @param {number} pageIdx - Page index
 * @param {boolean} isOxford - Whether this is an Oxford manuscript
 * @param {string} viewerName - Name of window property for viewer (e.g., 'manuscriptViewer')
 */

/**
 * 260902: when the fallback chain ends up showing an NLI image on a page whose
 * native source is another library (Oxford), swap the credit footer to the NLI
 * credit + link. Server-side (browse.py) renders both variants as data attributes.
 */
// Called with 'nli' when the viewer falls back to NLI for an Oxford image, or for any
// <img data-credit-fallback="nli"> (a Cambridge or other library image in Quick View).
// `img`: the image that fell back. All pages gives each page its own credit, inside the
// page's [data-credit-scope]; elsewhere the page has one.
function switchImageCredit(source, img) {
    try {
        const scope = (img && img.closest && img.closest('[data-credit-scope]')) || document;
        const lbl = scope.querySelector('[data-role="image-credit"]');
        const lnk = scope.querySelector('[data-role="image-credit-link"]');
        if (!lbl) return;
        const text = source === 'nli' ? lbl.dataset.creditNli : lbl.dataset.creditOxford;
        const href = source === 'nli' ? (lnk && lnk.dataset.linkNli) : (lnk && lnk.dataset.linkOxford);
        if (text) lbl.textContent = text;
        if (lnk && href) lnk.setAttribute('href', href);
    } catch (e) { /* cosmetic */ }
}

// The website's address of a Bodleian image (/api/bodleian_image/<folder>/<file>), or '' for
// any other URL. A reader's browser never loads the Bodleian's own image address: only the
// website's server asks the Bodleian, as one named client (shared/bodleian_images.py, GS-255).
function bodleianProxyPath(url) {
    const m = /^https:\/\/hebrew\.bodleian\.ox\.ac\.uk\/fragments\/(full|thumbs)\/([A-Za-z0-9_()\-]+\.jpg)(?:[?#].*)?$/.exec(url || '');
    return m ? `/api/bodleian_image/${m[1]}/${m[2]}` : '';
}

// How many times a page whose library is not answering is tried again by itself, a minute
// apart (the image routes' Retry-After); "Try again now" is there after that too.
const OUTAGE_AUTO_RETRIES = 5;

// The website's own image route this src names (a path under /api/), or ''. Only the
// website's routes are asked again: a library's address is never fetched from here.
function ownImageRoute(src) {
    try {
        const loc = (typeof window !== 'undefined' && window.location) || null;
        const url = new URL(src, loc ? loc.href : 'http://localhost/');
        if (loc && url.origin !== loc.origin) return '';
        return url.pathname.startsWith('/api/') ? url.pathname + url.search : '';
    } catch (e) {
        return '';
    }
}

// What became of a failed image: an <img> error carries no status, so the route that failed
// is asked once more. A 5xx or a 429 is an outage (the routes answer 503 with Retry-After:
// NLI's breaker, a timeout): {wait} is its seconds. A 200 with an image means the library
// answered meanwhile: {available}. Anything else (404: no such image) is {}.
async function probeFailedImage(src) {
    const route = ownImageRoute(src);
    if (!route || typeof fetch !== 'function') return {};
    try {
        const resp = await fetch(route, { cache: 'no-store', credentials: 'same-origin' });
        const header = (name) => (resp.headers && resp.headers.get && resp.headers.get(name)) || '';
        if (resp.status === 200) {
            return /^image\//i.test(header('Content-Type')) ? { available: true } : {};
        }
        if (!(resp.status >= 500 || resp.status === 429)) return {};
        const said = parseInt(header('Retry-After'), 10);
        return { wait: said > 0 ? Math.min(said, 600) : 60 };
    } catch (e) {
        return {};
    }
}

// Whose image of the page it is stays on the <img>, for the places of its words (word_positions.js).
function turnTo(img, src, whose) {
    img.dataset.turnedTo = src;
    img.dataset.turnedToOf = whose;
    img.src = src;
}

async function handleImageError(img, sysId, pageIdx, isOxford, viewerName) {
    const currentSrc = img.src || '';
    const isOxfordApiUrl = currentSrc.includes('/api/oxford_image/') || currentSrc.includes('/api/bodleian_image/');
    console.log(`[handleImageError] src=${currentSrc}, sysId=${sysId}, pageIdx=${pageIdx}, isOxford=${isOxford}, viewer=${viewerName}`);
    // The address to start from again when the library answers once more: the full image
    // (a thumbnail's upgrade stops once the fallbacks take the image over), else the first.
    if (!img.dataset.retrySrc) {
        const full = img.getAttribute && img.getAttribute('data-full-src');
        img.dataset.retrySrc = full || currentSrc;
    }

    const suffix = Number(img.dataset.volumeSuffix) || 1;
    // Browse knows the exact side. Retrying by ordinal in a whole-volume
    // image list can show a different leaf, especially after a change of IE.
    // The exact side's image is retried through the website, never from the Bodleian itself.
    const exactOxford = img.dataset.oxfordDirect;
    const exactOxfordSrc = exactOxford === undefined ? '' : bodleianProxyPath(exactOxford);
    const currentPath = currentSrc.split('?')[0].replace(/^https?:\/\/[^/]+/, '');
    const canRetryOxford = exactOxford === undefined || (
        exactOxfordSrc !== '' && currentPath !== exactOxfordSrc
    );
    if (isOxford && sysId && canRetryOxford && !isOxfordApiUrl && !img.dataset.triedOxford) {
        img.dataset.triedOxford = 'true';
        const oxfordUrl = exactOxfordSrc || `/api/oxford_image/${sysId}?page=${pageIdx || 0}`;
        console.log(`Trying Oxford API: ${oxfordUrl}`);
        turnTo(img, oxfordUrl, 'oxford');
        img.onload = function() {
            console.log('Oxford API image loaded');
            // The reverse fallback: the page was explicitly showing NLI, that image
            // failed, and Oxford answered. The footer would otherwise keep crediting
            // and linking NLI under a Bodleian image.
            switchImageCredit('oxford', img);
            if (viewerName && window[viewerName] && typeof window[viewerName].init === 'function') window[viewerName].init();
        };
        return;
    }

    // If Oxford API already failed, mark it as tried
    if (isOxfordApiUrl) {
        img.dataset.triedOxford = 'true';
    }

    // Try 2: Fetch FL IDs from NLI IIIF manifest (client-side fallback)
    const matchedFl = /^\d+$/.test(img.dataset.nliFl || '') ? img.dataset.nliFl : '';
    if (sysId && !matchedFl && !img.dataset.triedManifest) {
        img.dataset.triedManifest = 'true';
        console.log(`Trying NLI manifest for sysId: ${sysId}, page: ${pageIdx}`);

        const flIds = await fetchFlIdsFromManifest(sysId, suffix);
        const idx = pageIdx || 0;
        if (flIds[idx]) {
            const newUrl = `${NLI_IIIF_BASE}/FL${flIds[idx]}/full/2000,/0/default.jpg`;
            console.log(`Trying FL ID from manifest: ${flIds[idx]}`);
            turnTo(img, newUrl, 'nli');
            img.onload = function() {
                console.log('Manifest-based image loaded, initializing viewer');
                if (isOxford || img.dataset.creditFallback === 'nli') switchImageCredit('nli', img);
                if (viewerName && window[viewerName] && typeof window[viewerName].init === 'function') window[viewerName].init();
            };
            return;
        }
    }

    // Try 3: Use server-side NLI proxy (handles collections that block browser requests)
    // Synthetic sys_ids skip the proxy entirely — the
    // /api/nli_image_by_sysid endpoint returns 204 for synthetic, but the
    // <img> would still issue an unnecessary request. Skip cleanly to the
    // "All fallbacks exhausted" branch.
    const isSynth = (typeof window !== 'undefined' && window.GENIZAH_IS_SYNTHETIC);
    if (sysId && !img.dataset.triedServerProxy && !isSynth) {
        img.dataset.triedServerProxy = 'true';
        const proxyUrl = matchedFl ? `/api/nli_image/${matchedFl}`
                                   : `/api/nli_image_by_sysid/${sysId}?page=${pageIdx || 0}&suffix=${suffix}`;
        console.log(`Trying server-side NLI proxy: ${proxyUrl}`);
        turnTo(img, proxyUrl, 'nli');
        img.onload = function() {
            console.log('Server proxy image loaded');
            if (isOxford || img.dataset.creditFallback === 'nli') switchImageCredit('nli', img);
            if (viewerName && window[viewerName] && typeof window[viewerName].init === 'function') window[viewerName].init();
        };
        return;
    }

    // All fallbacks exhausted
    console.log('All image sources failed for:', currentSrc);
    // Not answering, there after all, or no such image? Asked of the route that failed last
    // (an NLI outage used to read as "Image not available" for good, 2026-12-12).
    // A synthetic record skips NLI's fallbacks, not this question: its library image (a
    // Cambridge one) comes through the website's own route, which is all that is asked.
    let probe = await probeFailedImage(currentSrc);
    let restoreSrc = currentSrc;
    let loaded = img.onload;
    // The fallbacks may have moved off a library that is not answering onto one without the
    // image (a Cambridge 503, then NLI's 404): the image's first route is asked too.
    const firstSrc = img.dataset.retrySrc || '';
    const firstRoute = ownImageRoute(firstSrc);
    if (!probe.wait && !probe.available && firstRoute && firstRoute !== ownImageRoute(currentSrc)) {
        const first = await probeFailedImage(firstSrc);
        if (first.wait) probe = first;
        else if (first.available) {
            probe = first;
            restoreSrc = firstSrc;
            loaded = null;                            // the last fallback's handler is not this image's
        }
    }
    if (probe.available && !img.dataset.probeRestored) {
        // The library answered between the failure and the question: the image is loaded
        // again, once, with the handler of the fallback that set this address.
        img.dataset.probeRestored = 'true';
        img.onload = function(event) {
            delete img.dataset.probeRestored;
            if (typeof loaded === 'function') loaded.call(this, event);
            else if (viewerName && window[viewerName] && typeof window[viewerName].init === 'function') window[viewerName].init();
        };
        if (img.removeAttribute) img.removeAttribute('src');
        img.src = restoreSrc;
        return;
    }
    const outageWait = probe.wait || 0;
    // No image on screen, so no credit for one. The `hidden` attribute, not a style
    // or a class: the server's redraw of the strip replaces those, and leaves an attribute it never set.
    let credit = null;
    try {
        const card = img.closest && img.closest('.q-card');
        credit = card && card.querySelector && card.querySelector('.browse-image-credit');
        if (credit) credit.setAttribute('hidden', '');
    } catch (e) { /* cosmetic */ }
    img.style.display = 'none';
    const parent = img.parentElement;
    if (parent && outageWait > 0) {
        showLibraryNotAnswering(img, parent, credit, outageWait, viewerName);
        return;
    }
    if (parent) {
        // 260902: when the manuscript is at the Bodleian, offer the reader a direct
        // link to the folio image on the Genizah Fragments site. Their own browser
        // can pass the site's JS bot-challenge; an <img> cannot. Attributes are
        // set server-side (browse.py) and HTML-escaped there; textContent/setAttribute
        // keep them inert here.
        const direct = img.dataset.oxfordDirect || '';
        const label = img.dataset.oxfordDirectLabel || 'Open in Bodleian Libraries';
        // in the reader's language: the page puts both texts on the image
        const unavailable = img.dataset.unavailableLabel || 'Image not available';
        const box = document.createElement('div');
        box.style.cssText = 'text-align: center; color: #888;';
        box.innerHTML = '<i class="material-icons" style="font-size: 4rem;">image_not_supported</i>';
        const said = document.createElement('p');
        said.textContent = unavailable;
        box.appendChild(said);
        if (direct && /^https:\/\/hebrew\.bodleian\.ox\.ac\.uk\//.test(direct)) {
            const p = document.createElement('p');
            const a = document.createElement('a');
            a.setAttribute('href', direct);
            a.setAttribute('target', '_blank');
            a.setAttribute('rel', 'noopener noreferrer');
            a.style.cssText = 'color: #9ecbff;';
            a.textContent = label;
            p.appendChild(a);
            box.appendChild(p);
        }
        parent.innerHTML = '';
        parent.appendChild(box);
    }
}

// The library's server did not answer: say so where the image would be, try again after
// `wait` seconds (OUTAGE_AUTO_RETRIES times), and give "Try again now". The page's own
// contents are put back as they were, the image starting again from its first address.
function showLibraryNotAnswering(img, parent, credit, wait, viewerName) {
    const tries = Number(img.dataset.outageTries || 0);
    const kept = Array.from(parent.childNodes || []);
    const box = document.createElement('div');
    box.className = 'image-library-not-answering';
    box.setAttribute('role', 'status');
    box.style.cssText = 'text-align: center; color: var(--text-on-image-frame-muted, #aaa); padding: 0 1rem;';
    box.innerHTML = '<i class="material-icons" aria-hidden="true" style="font-size: 4rem;">cloud_off</i>';
    const said = document.createElement('p');
    said.textContent = img.dataset.outageLabel || "The library's image server is not answering.";
    box.appendChild(said);
    let timer = null;
    function again(event) {
        if (event && event.preventDefault) event.preventDefault();
        if (timer) clearTimeout(timer);
        if (parent.isConnected === false) return;     // the page drew this image anew meanwhile
        img.dataset.outageTries = String(tries + 1);
        delete img.dataset.probeRestored;
        delete img.dataset.triedOxford;
        delete img.dataset.triedManifest;
        delete img.dataset.triedServerProxy;
        parent.innerHTML = '';
        kept.forEach((node) => parent.appendChild(node));
        img.style.display = '';
        if (credit) credit.removeAttribute('hidden');
        img.onload = function() {
            if (viewerName && window[viewerName] && typeof window[viewerName].init === 'function') window[viewerName].init();
        };
        const first = img.dataset.retrySrc;
        if (img.removeAttribute) img.removeAttribute('src');
        img.src = first;
    }
    if (tries < OUTAGE_AUTO_RETRIES) {
        const soon = document.createElement('p');
        soon.textContent = img.dataset.outageRetryLabel || 'Trying again within a minute.';
        box.appendChild(soon);
        timer = setTimeout(again, wait * 1000);
    }
    const p = document.createElement('p');
    const a = document.createElement('a');
    a.setAttribute('href', '#');
    a.setAttribute('role', 'button');
    a.style.cssText = 'color: #9ecbff; text-decoration: underline;';
    a.textContent = img.dataset.retryLabel || 'Try again now';
    a.addEventListener('click', again);
    p.appendChild(a);
    box.appendChild(p);
    // The Bodleian's own page of the folio, as under "Image not available" (an outage there
    // is answered 503 too): the reader's browser can open it.
    const direct = img.dataset.oxfordDirect || '';
    if (direct && /^https:\/\/hebrew\.bodleian\.ox\.ac\.uk\//.test(direct)) {
        const q = document.createElement('p');
        const b = document.createElement('a');
        b.setAttribute('href', direct);
        b.setAttribute('target', '_blank');
        b.setAttribute('rel', 'noopener noreferrer');
        b.style.cssText = 'color: #9ecbff;';
        b.textContent = img.dataset.oxfordDirectLabel || 'Open in Bodleian Libraries';
        q.appendChild(b);
        box.appendChild(q);
    }
    parent.innerHTML = '';
    parent.appendChild(box);
}

// The full-size downloads progressiveLoad has started, so one whose image left the page
// (the browse page draws again after its enrichment) can be dropped.
var _progressiveFulls = [];

// Fetch the full image only after the preview has arrived, as before, when
// the browser asks to save data or is on a 2G connection: there the two would share
// too little bandwidth.
function _progressiveSequential() {
    try {
        var c = typeof navigator !== 'undefined' && navigator.connection;
        return !!(c && (c.saveData || /(^|-)2g$/.test(c.effectiveType || '')));
    } catch (e) { return false; }
}

/**
 * Progressive image loading: a 400-px preview (src) and the full image
 * (data-full-src), asked for together; the full one replaces the preview when it
 * has arrived. Marks the surrounding .img-loading-container as loaded on the first
 * paint (or error).
 *
 * The full image used to be asked for only after the preview had arrived, so the
 * two waits added up: about a second more on every page. Started
 * together, one owner decides what is shown:
 * - a full image that arrives first replaces the preview at once (the preview's
 *   request is dropped with it);
 * - a full image that fails leaves the preview on screen;
 * - once handleImageError has taken over (a failed preview), nothing here touches
 *   the image again: it would put the library's image back under the NLI credit
 *   the fallback switched to;
 * - an image no longer in the page (drawn again meanwhile) starts nothing, and is
 *   not swapped when its full image arrives.
 *
 * @param {HTMLImageElement} img - Image element with an optional data-full-src
 */
function progressiveLoad(img) {
    var container = img.closest('.img-loading-container');
    var fullSrc = img.getAttribute('data-full-src');
    // The src this image was drawn with: a fallback that changes it takes the image over.
    var drawnSrc = img.getAttribute('src');
    var full = null;

    function markLoaded() {
        if (container) container.classList.add('img-loaded');
    }
    function fallenBack() {
        return !!(img.dataset.triedOxford || img.dataset.triedManifest || img.dataset.triedServerProxy);
    }
    function stillOurs() {
        return img.isConnected !== false && !fallenBack() && img.getAttribute('src') === drawnSrc;
    }
    // An image drawn at full size already (the browse page's full screen draws no
    // preview) needs no upgrade. `img.src` is the URL the browser resolved and
    // data-full-src the one as written, so compare the written `src` too: the
    // relative full URL never equals the absolute one, and the same full image was
    // fetched again and reassigned.
    function needsFull() {
        return !!fullSrc && img.src !== fullSrc && img.getAttribute('src') !== fullSrc;
    }
    function startFull() {
        if (full || !needsFull() || !stillOurs()) return;
        full = new Image();
        full.onload = function() {
            if (!stillOurs()) return;
            img.src = fullSrc;
            markLoaded();
        };
        full.src = fullSrc;
        _progressiveFulls.push({ img: img, full: full });
    }

    function onPreviewLoad() {
        img.removeEventListener('load', onPreviewLoad);
        markLoaded();
        startFull();
    }
    img.addEventListener('load', onPreviewLoad);
    // Also mark loaded on error (hide spinner)
    img.addEventListener('error', function onErr() {
        markLoaded();
        img.removeEventListener('error', onErr);
    });
    if (img.complete) {
        // A preview from the browser's cache can finish loading before this runs (Quick
        // View calls initProgressiveImages 200 ms after drawing the image): its load
        // event is gone, so the image would stay at 400 px. One that failed
        // before this ran is handleImageError's: nothing is fetched for it.
        if (img.naturalWidth > 0) onPreviewLoad();
        return;
    }
    if (!_progressiveSequential()) startFull();
}

/**
 * Auto-init all progressive images on the page (idempotent per image). Full-size
 * downloads started for images that have left the page are dropped first.
 */
function initProgressiveImages() {
    _progressiveFulls = _progressiveFulls.filter(function(entry) {
        if (entry.img.isConnected !== false) return true;
        entry.full.onload = null;
        entry.full.onerror = null;
        try { entry.full.src = ''; } catch (e) { /* best effort */ }
        return false;
    });
    document.querySelectorAll('img[data-full-src]').forEach(function(img) {
        if (!img.dataset.progressiveInit) {
            img.dataset.progressiveInit = 'true';
            progressiveLoad(img);
        }
    });
}

// Zoom. PostHog's 30 days to 2026-11-03 held 50 rage clicks by 19
// readers on /browse's + button: each click added a linear 0.25 and went
// through a server round-trip. Every step is now multiplicative -- ZOOM_FACTOR
// per click, so five clicks take the page from 100% to 759% where the old steps
// needed 27 -- anchored at the cursor (wheel, double-click, double-tap) or at
// the middle of the box (buttons, keyboard), and applied here at once. A viewer
// created with `onChange` tells its owner ZOOM_NOTIFY_MS after the last change;
// the browse page sends the level to the server with it, so a page it rebuilds
// keeps the zoom. web/pages/browse_state.py carries the same numbers for the
// server side; tests/test_browse_zoom_steps.py keeps the two in step.
const ZOOM_FACTOR = 1.5;
const MIN_ZOOM = 0.25;
const MAX_ZOOM = 8;
const DOUBLE_CLICK_ZOOM = 2;
// One mouse-wheel notch (100 px) is x1.22; a trackpad's small deltas add up,
// and no single event moves more than one click's worth.
const WHEEL_ZOOM_SENSITIVITY = 0.002;
const DOUBLE_TAP_MS = 300;
const DOUBLE_TAP_PX = 30;
const ZOOM_NOTIFY_MS = 150;
const ZOOM_BADGE_MS = 900;
// Every report to an owner carries a number from this counter (shared by the
// viewers on a page); the server puts the last number it heard on the image
// it draws (`data-zoom-seq`), so init() can tell an image drawn before the
// latest report from one drawn after it.
let _zoomReportSeq = 0;

/**
 * Create a manuscript viewer instance with zoom, pan, rotate, and image adjustments.
 *
 * @param {Object} options
 * @param {string} options.imageSelector - CSS selector for the zoomable image
 * @param {string} options.containerSelector - CSS selector for the image container
 * @param {string} options.zoomLabelSelector - CSS selector for the zoom level label
 * @param {string} options.gammaFilterId - ID of the SVG gamma filter element
 * @param {number} [options.minZoom=0.25] - Smallest zoom level
 * @param {number} [options.maxZoom=8] - Largest zoom level
 * @param {boolean} [options.keepAdjustments=false] - A new image shows the adjustments
 *     this viewer holds. Only for a page that draws its sliders from them (/browse); a
 *     page that draws neutral sliders with each image (search's Quick View) leaves it off.
 * @param {function} [options.onChange] - Called with the viewer ZOOM_NOTIFY_MS
 *     after the last zoom change made here (buttons, wheel, double-click,
 *     pinch, fit, reset); never for a level pushed in with update()/setTransform().
 * @returns {Object} Viewer object with full public API
 */
function createManuscriptViewer(options) {
    const imageSelector = options.imageSelector;
    const containerSelector = options.containerSelector;
    const zoomLabelSelector = options.zoomLabelSelector;
    const gammaFilterId = options.gammaFilterId;
    const minZoom = options.minZoom || MIN_ZOOM;
    const maxZoom = options.maxZoom || MAX_ZOOM;
    const keepAdjustments = !!options.keepAdjustments;
    const onChange = typeof options.onChange === 'function' ? options.onChange : null;

    const viewer = {
        el: null,
        container: null,
        state: {
            scale: 1,
            rotation: 0,
            x: 0,
            y: 0,
            isDragging: false,
            startX: 0,
            startY: 0,
            brightness: 0,
            contrast: 0,
            gamma: 1.0,
            invert: false
        },

        init: function() {
            this.el = document.querySelector(imageSelector);
            this.container = document.querySelector(containerSelector);

            if (!this.el) {
                console.log('viewer: image not found (' + imageSelector + ')');
                return;
            }
            if (!this.container) {
                console.log('viewer: container not found (' + containerSelector + ')');
                return;
            }

            console.log('viewer: initializing drag on ' + imageSelector);

            // A new element (the page was rebuilt, the folio changed) is drawn
            // with whatever transform the server put on it. Usually the state
            // takes that over, so the next step starts from what is on screen.
            // Not when the server drew it before it heard the latest level --
            // a rebuild within the wheel's reporting pause, or with a report
            // still on its way (its `data-zoom-seq` is behind this viewer's
            // last report): then the live state is the newer one, it goes
            // back onto the new element, and the level is said again.
            if (this._boundEl !== this.el) {
                var drawnSeq = parseInt((this.el.dataset && this.el.dataset.zoomSeq) || '0', 10) || 0;
                var stale = !!this._boundEl && (!!this._notifyTimer || drawnSeq < (this.reportSeq || 0));
                this._boundEl = this.el;
                if (stale) {
                    this.applyTransform();
                    this._setLabelText(Math.round(this.state.scale * 100) + '%');
                    this._changed(true);
                } else {
                    this._adoptInlineTransform();
                }
                // The adjustments are the viewer's, not the element's: where the
                // page draws its sliders from the values it heard (/browse, which
                // redraws the same page's image), the new image shows them too.
                if (keepAdjustments) this._applyFilters();
            }

            // Attach mousedown directly to the IMAGE element. Move/up are
            // bound to `document` on drag START and removed on release (see
            // onMouseDown/onMouseUp) instead of overwriting window.onmousemove
            // globally — so multiple viewers on one page (e.g. Compare's two panes)
            // each drag independently instead of the last-initialised one winning.
            this.el.onmousedown = this.onMouseDown.bind(this);
            this.el.ondragstart = function(e) { e.preventDefault(); };
            // The drag also starts on the box around the image -- the dark
            // band beside a page, the room around one zoomed out -- which
            // could not be grabbed (2026-12-13). Only where the press lands
            // on the box or a wrapper of the image: a link, a button or an
            // overlay drawn over it keeps its own press.
            var self = this;
            this.container.onmousedown = function(e) {
                var t = e.target;
                if (self.el && t !== self.el && t && t.contains && t.contains(self.el)) self.onMouseDown(e);
            };
            this.container.style.cursor = 'grab';

            // Mouse wheel zoom - attach to image
            this.el.onwheel = this.onWheel.bind(this);
            // Double-click: in to DOUBLE_CLICK_ZOOM at the pointer, or back to fit.
            this.el.ondblclick = this.onDoubleClick.bind(this);
            // The browser's own double-tap zoom would fight the one below;
            // `manipulation` leaves panning and pinching to the handlers.
            this.el.style.touchAction = 'manipulation';

            // Touch: two fingers pinch-zoom; one finger pans once
            // the image is zoomed in. A single finger on an unzoomed image is
            // left to the page, so a phone can still scroll past the picture.
            // init() runs again whenever the image reloads or is replaced (the
            // inline onload, the scheduled init, the progressive-load swap), so
            // the handlers are bound ONCE and taken off the previous element
            // first: adding the same function to the same element is a no-op,
            // where a fresh bind() per call stacked a handler set per init.
            // The mouse handlers are assigned, not added, so
            // they never stacked.
            if (!this._touch) {
                this._touch = {
                    start: this.onTouchStart.bind(this),
                    move: this.onTouchMove.bind(this),
                    end: this.onTouchEnd.bind(this)
                };
            }
            if (this._touchEl && this._touchEl !== this.el) {
                this._touchEl.removeEventListener('touchstart', this._touch.start);
                this._touchEl.removeEventListener('touchmove', this._touch.move);
                this._touchEl.removeEventListener('touchend', this._touch.end);
                this._touchEl.removeEventListener('touchcancel', this._touch.end);
            }
            this._touchEl = this.el;
            this.el.addEventListener('touchstart', this._touch.start, { passive: false });
            this.el.addEventListener('touchmove', this._touch.move, { passive: false });
            // touchend must be able to preventDefault too: a double-tap's
            // second touch would otherwise also arrive as a click pair.
            this.el.addEventListener('touchend', this._touch.end, { passive: false });
            this.el.addEventListener('touchcancel', this._touch.end);

            // Set initial cursor on the image
            this.el.style.cursor = 'grab';
        },

        clampZoom: function(scale) {
            return Math.max(minZoom, Math.min(maxZoom, scale));
        },

        // The translate / rotate / scale of the element's inline style (the
        // server renders `translate(0px, 0px) rotate(Rdeg) scale(S)`); an
        // element with none is drawn untransformed.
        _adoptInlineTransform: function() {
            var t = (this.el && this.el.style && this.el.style.transform) || '';
            var m = /translate\(\s*(-?[\d.]+)px\s*,\s*(-?[\d.]+)px\s*\)/.exec(t);
            this.state.x = m ? parseFloat(m[1]) : 0;
            this.state.y = m ? parseFloat(m[2]) : 0;
            m = /rotate\(\s*(-?[\d.]+)deg\s*\)/.exec(t);
            this.state.rotation = m ? parseFloat(m[1]) : 0;
            m = /scale\(\s*(-?[\d.]+)\s*\)/.exec(t);
            this.state.scale = m ? this.clampZoom(parseFloat(m[1])) : 1;
            this._setLabelText(Math.round(this.state.scale * 100) + '%');
        },

        _setLabelText: function(text) {
            var label = zoomLabelSelector ? document.querySelector(zoomLabelSelector) : null;
            if (label) label.textContent = text;
            return label;
        },

        // Where the image's centre sits with no translate, in client pixels.
        // Measured from the drawn box and the DRAWN translate (the computed
        // matrix), not the state's: the 0.1 s transform transition may still
        // be running, and the box moves with it. transform-origin is the
        // centre on every surface, so the drawn box is centred on
        // centre + drawn translate whatever the rotation and scale.
        _layoutCentre: function() {
            var rect = this.el.getBoundingClientRect();
            var drawn = { x: this.state.x, y: this.state.y };
            try {
                var t = getComputedStyle(this.el).transform;
                if (!t || t === 'none') {
                    drawn = { x: 0, y: 0 };
                } else {
                    var m = new DOMMatrix(t);
                    drawn = { x: m.e, y: m.f };
                }
            } catch (err) { /* no DOMMatrix: the state's translate will do */ }
            return { x: rect.left + rect.width / 2 - drawn.x, y: rect.top + rect.height / 2 - drawn.y };
        },

        // Zoom by `factor` about the client point (px, py), or, without one,
        // about the middle of the box (the buttons and the keyboard), so what
        // the reader is looking at stays put. The point under the anchor stays
        // under it: with k = new / old,
        //     translate' = translate * k + (anchor - centre) * (1 - k).
        // `now`: report the level at once (a click, a double-click); without
        // it the report waits ZOOM_NOTIFY_MS for the next one (wheel, pinch).
        zoomBy: function(factor, px, py, now) {
            if (!this.el) {
                this.el = document.querySelector(imageSelector);
                if (!this.el) return;
            }
            var scale = this.state.scale;
            var next = this.clampZoom(scale * factor);
            if (next === scale) return;
            var k = next / scale;
            var anchor;
            if (typeof px === 'number' && typeof py === 'number') {
                anchor = { x: px, y: py };
            } else {
                var box = (this.container || this.el).getBoundingClientRect();
                anchor = { x: box.left + box.width / 2, y: box.top + box.height / 2 };
            }
            var centre = this._layoutCentre();
            this.state.x = this.state.x * k + (anchor.x - centre.x) * (1 - k);
            this.state.y = this.state.y * k + (anchor.y - centre.y) * (1 - k);
            this.state.scale = next;
            this._clampPan(centre);
            this.applyTransform();
            this.updateLabel();
            this._changed(now === true);
        },

        // Back to the whole page in its box: scale 1 and no pan; the rotation
        // and the image adjustments stay. Reported at once, not after the
        // pause: the browse page calls this when the folio changes, and a
        // level still waiting from the last click must not land after it.
        fit: function() {
            var changed = this.state.scale !== 1 || this.state.x !== 0 || this.state.y !== 0;
            this.state.x = 0;
            this.state.y = 0;
            this.state.scale = 1;
            this.applyTransform();
            this.updateLabel(changed);
            this._changed(true);
        },

        // Double-click and double-tap: in to DOUBLE_CLICK_ZOOM at the point,
        // or, from any zoomed-in level, back to fit.
        toggleZoomAt: function(px, py) {
            if (this.state.scale > 1.01) {
                this.fit();
            } else {
                this.zoomBy(DOUBLE_CLICK_ZOOM / this.state.scale, px, py, true);
            }
        },

        onDoubleClick: function(e) {
            e.preventDefault();
            // A double-tap that toggled just now also reaches some browsers
            // as a dblclick; one toggle is enough.
            if (this._tapToggledAt && Date.now() - this._tapToggledAt < 500) return;
            this.toggleZoomAt(e.clientX, e.clientY);
        },

        onWheel: function(e) {
            e.preventDefault();
            var dy = e.deltaY;
            if (e.deltaMode === 1) dy *= 16;        // lines
            else if (e.deltaMode === 2) dy *= 100;  // pages
            var factor = Math.exp(-dy * WHEEL_ZOOM_SENSITIVITY);
            factor = Math.max(1 / ZOOM_FACTOR, Math.min(ZOOM_FACTOR, factor));
            this.zoomBy(factor, e.clientX, e.clientY);
        },

        // Tell the owner: at once (`now`: a click, a double-click, a fit, a
        // reset), or ZOOM_NOTIFY_MS after the last change (wheel, pinch). The
        // callback reads the live state when it fires, so a burst reports the
        // level the reader ended on; `reportSeq` numbers the report.
        _changed: function(now) {
            if (!onChange) return;
            var self = this;
            if (this._notifyTimer) clearTimeout(this._notifyTimer);
            this._notifyTimer = null;
            var report = function() {
                self._notifyTimer = null;
                self.reportSeq = ++_zoomReportSeq;
                onChange(self);
            };
            if (now) {
                report();
                return;
            }
            this._notifyTimer = setTimeout(report, ZOOM_NOTIFY_MS);
        },

        // The image stays in its box: a drag could carry it out of sight,
        // with nothing to bring it back but Reset (2026-12-13). On each axis
        // the drawn image keeps inside the box at least half of the smaller
        // of the two: a page zoomed in still covers half the box, a small one
        // shows at least half of itself. The drawn size is the layout box
        // (offsetWidth/Height, untransformed) turned and scaled; with no
        // layout to measure nothing is held. `centre`: _layoutCentre(),
        // measured once for a drag or a pinch.
        _clampPan: function(centre) {
            if (!this.el || !this.container) return;
            var w0 = this.el.offsetWidth, h0 = this.el.offsetHeight;
            if (!(w0 > 0 && h0 > 0)) return;
            var box = this.container.getBoundingClientRect();
            if (!box || !(box.width > 0 && box.height > 0)) return;
            var rad = (this.state.rotation || 0) * Math.PI / 180;
            var cos = Math.abs(Math.cos(rad)), sin = Math.abs(Math.sin(rad));
            var w = this.state.scale * (w0 * cos + h0 * sin);
            var h = this.state.scale * (w0 * sin + h0 * cos);
            var c = centre || this._layoutCentre();
            var keepX = Math.min(w, box.width) / 2;
            var keepY = Math.min(h, box.height) / 2;
            // The drawn box [c + t - w/2, c + t + w/2] overlaps the box by keepX or more.
            var minX = box.left + keepX - w / 2 - c.x;
            var maxX = box.left + box.width - keepX + w / 2 - c.x;
            var minY = box.top + keepY - h / 2 - c.y;
            var maxY = box.top + box.height - keepY + h / 2 - c.y;
            this.state.x = Math.max(minX, Math.min(maxX, this.state.x));
            this.state.y = Math.max(minY, Math.min(maxY, this.state.y));
        },

        // The image follows the pointer or the fingers at once while they
        // move: the 0.1 s transform transition (for the buttons' steps) left
        // it trailing behind.
        _follow: function(on) {
            if (this.el) this.el.style.transition = on ? 'none' : '';
        },

        update: function(scale, rotation) {
            this.state.scale = scale;
            this.state.rotation = rotation;
            this.applyTransform();
        },

        // The server's rotation; the zoom stays what the reader set here.
        setRotation: function(rotation) {
            this.state.rotation = rotation;
            this.applyTransform();
        },

        setTransform: function(x, y, scale, rotation) {
            this.state.x = x;
            this.state.y = y;
            this.state.scale = scale;
            this.state.rotation = rotation;
            this.applyTransform();
        },

        onMouseDown: function(e) {
            if (e.button !== 0) return; // Only left click
            e.preventDefault();
            e.stopPropagation();
            this.state.isDragging = true;
            this.state.startX = e.clientX - this.state.x;
            this.state.startY = e.clientY - this.state.y;
            this._dragCentre = this._layoutCentre();
            this._follow(true);
            this.el.style.cursor = 'grabbing';
            // Bind move/up for THIS drag only (removed on mouseup) so
            // concurrent viewers don't clobber each other's window handlers.
            if (!this._boundMove) this._boundMove = this.onMouseMove.bind(this);
            if (!this._boundUp) this._boundUp = this.onMouseUp.bind(this);
            document.addEventListener('mousemove', this._boundMove);
            document.addEventListener('mouseup', this._boundUp);
        },

        onMouseMove: function(e) {
            if (!this.state.isDragging) return;
            e.preventDefault();

            this.state.x = e.clientX - this.state.startX;
            this.state.y = e.clientY - this.state.startY;
            this._clampPan(this._dragCentre);

            var self = this;
            requestAnimationFrame(function() { self.applyTransform(); });
        },

        onMouseUp: function() {
            this.state.isDragging = false;
            this._follow(false);
            if (this.el) this.el.style.cursor = 'grab';
            // Detach this drag's document listeners (paired with onMouseDown).
            if (this._boundMove) document.removeEventListener('mousemove', this._boundMove);
            if (this._boundUp) document.removeEventListener('mouseup', this._boundUp);
        },

        _touchDistance: function(touches) {
            var dx = touches[0].clientX - touches[1].clientX;
            var dy = touches[0].clientY - touches[1].clientY;
            return Math.sqrt(dx * dx + dy * dy);
        },

        _touchMid: function(touches) {
            return { x: (touches[0].clientX + touches[1].clientX) / 2, y: (touches[0].clientY + touches[1].clientY) / 2 };
        },

        onTouchStart: function(e) {
            if (e.touches.length === 2) {
                e.preventDefault();
                this._pinch = {
                    distance: this._touchDistance(e.touches), scale: this.state.scale,
                    mid: this._touchMid(e.touches), x: this.state.x, y: this.state.y,
                    centre: this.el ? this._layoutCentre() : null
                };
                this.state.isDragging = false;
                this._tap = null;
                this._follow(true);
            } else if (e.touches.length === 1) {
                var touch = e.touches[0];
                // A tap that ends where it began, quickly, may be half of a
                // double-tap (onTouchEnd).
                this._tap = { x: touch.clientX, y: touch.clientY, time: Date.now(), moved: false };
                if (this.state.scale > 1.01) {
                    e.preventDefault();
                    this.state.isDragging = true;
                    this.state.startX = touch.clientX - this.state.x;
                    this.state.startY = touch.clientY - this.state.y;
                    this._dragCentre = this._layoutCentre();
                    this._follow(true);
                }
            }
        },

        onTouchMove: function(e) {
            var self = this;
            if (this._tap && e.touches.length === 1) {
                var t = e.touches[0];
                if (Math.abs(t.clientX - this._tap.x) > 10 || Math.abs(t.clientY - this._tap.y) > 10) {
                    this._tap.moved = true;
                }
            }
            if (this._pinch && e.touches.length === 2) {
                e.preventDefault();
                var p = this._pinch;
                var distance = this._touchDistance(e.touches);
                if (p.distance > 0) {
                    var scale = this.clampZoom(p.scale * distance / p.distance);
                    // The page under the fingers stays under them (it zoomed
                    // about the middle of the image, so a pinch at the foot of
                    // a page sent the foot off the screen): zoomBy's arithmetic
                    // from the pinch's start, anchored at the fingers' first
                    // midpoint, then moved with the midpoint -- two fingers pan.
                    if (p.centre) {
                        var k = scale / p.scale;
                        var mid = this._touchMid(e.touches);
                        this.state.x = p.x * k + (p.mid.x - p.centre.x) * (1 - k) + (mid.x - p.mid.x);
                        this.state.y = p.y * k + (p.mid.y - p.centre.y) * (1 - k) + (mid.y - p.mid.y);
                    }
                    this.state.scale = scale;
                    this._clampPan(p.centre);
                    requestAnimationFrame(function() {
                        self.applyTransform();
                        self.updateLabel();
                    });
                    this._changed();
                }
            } else if (this.state.isDragging && e.touches.length === 1) {
                e.preventDefault();
                this.state.x = e.touches[0].clientX - this.state.startX;
                this.state.y = e.touches[0].clientY - this.state.startY;
                this._clampPan(this._dragCentre);
                requestAnimationFrame(function() { self.applyTransform(); });
            }
        },

        onTouchEnd: function(e) {
            if (e.touches.length < 2 && this._pinch) {
                this._dragCentre = this._pinch.centre;
                this._pinch = null;
                // A pinch that drops to one finger goes on as a pan of the
                // zoomed image from where that finger is:
                // without this hand-off the remaining finger moved nothing
                // until it was lifted and put down again.
                if (e.touches.length === 1 && this.state.scale > 1.01) {
                    this.state.isDragging = true;
                    this.state.startX = e.touches[0].clientX - this.state.x;
                    this.state.startY = e.touches[0].clientY - this.state.y;
                }
            }
            if (e.touches.length === 0) {
                this.state.isDragging = false;
                this._follow(false);
                var tap = this._tap;
                this._tap = null;
                if (tap && !tap.moved && Date.now() - tap.time < DOUBLE_TAP_MS) {
                    var last = this._lastTap;
                    this._lastTap = { x: tap.x, y: tap.y, time: Date.now() };
                    if (last && this._lastTap.time - last.time < DOUBLE_TAP_MS &&
                            Math.abs(last.x - tap.x) < DOUBLE_TAP_PX && Math.abs(last.y - tap.y) < DOUBLE_TAP_PX) {
                        // Ours: no click pair, no browser zoom, and one toggle only.
                        e.preventDefault();
                        this._lastTap = null;
                        this._tapToggledAt = Date.now();
                        this.toggleZoomAt(tap.x, tap.y);
                    }
                }
            }
        },

        applyTransform: function() {
            if (!this.el) {
                this.el = document.querySelector(imageSelector);
                if (!this.el) return;
            }
            this.el.style.transform = 'translate(' + this.state.x + 'px, ' + this.state.y + 'px) rotate(' + this.state.rotation + 'deg) scale(' + this.state.scale + ')';
            this._applyFilters();
        },

        _applyFilters: function() {
            if (!this.el) return;
            var s = this.state;
            var b = 1 + s.brightness / 100;
            var c = 1 + s.contrast / 100;
            var inv = s.invert ? 1 : 0;
            var f = 'brightness(' + b + ') contrast(' + c + ') invert(' + inv + ')';
            if (s.gamma !== 1.0) {
                var svgFilter = document.getElementById(gammaFilterId);
                if (svgFilter) {
                    var exp = 1.0 / s.gamma;
                    svgFilter.querySelectorAll('feFuncR, feFuncG, feFuncB').forEach(function(fn) {
                        fn.setAttribute('exponent', exp);
                    });
                }
                f += ' url(#' + gammaFilterId + ')';
            }
            this.el.style.filter = f;
        },

        setBrightness: function(val) { this.state.brightness = val; this._applyFilters(); },
        setContrast: function(val) { this.state.contrast = val; this._applyFilters(); },
        setGamma: function(val) { this.state.gamma = val; this._applyFilters(); },
        toggleInvert: function() { this.state.invert = !this.state.invert; this._applyFilters(); },
        setInvert: function(on) { this.state.invert = !!on; this._applyFilters(); },
        resetAdjustments: function() {
            this.state.brightness = 0;
            this.state.contrast = 0;
            this.state.gamma = 1.0;
            this.state.invert = false;
            this._applyFilters();
        },

        zoomIn: function() { this.zoomBy(ZOOM_FACTOR, undefined, undefined, true); },
        zoomOut: function() { this.zoomBy(1 / ZOOM_FACTOR, undefined, undefined, true); },
        rotateLeft: function() {
            this.state.rotation = (this.state.rotation - 90) % 360;
            this.applyTransform();
        },
        rotateRight: function() {
            this.state.rotation = (this.state.rotation + 90) % 360;
            this.applyTransform();
        },

        // The toolbar figure; where that is hidden (a phone) or absent, a badge
        // over the image shows the level for a moment instead -- only when
        // the level moved (`changed`, default true): a folio change that
        // fits an unzoomed page flashes nothing.
        updateLabel: function(changed) {
            var text = Math.round(this.state.scale * 100) + '%';
            var label = this._setLabelText(text);
            if (changed === false) return;
            var shown = false;
            try { shown = !!label && getComputedStyle(label).display !== 'none'; } catch (err) { shown = !!label; }
            if (!shown) this._showBadge(text);
        },

        _showBadge: function(text) {
            var host = this.container || (this.el && this.el.parentElement);
            if (!host) return;
            var badge = null;
            for (var i = 0; i < host.children.length; i++) {
                if (host.children[i].className === 'zoom-badge') { badge = host.children[i]; break; }
            }
            if (!badge) {
                badge = document.createElement('div');
                badge.className = 'zoom-badge';
                badge.setAttribute('aria-hidden', 'true');
                badge.style.cssText = 'position:absolute;bottom:8px;left:50%;transform:translateX(-50%);' +
                    'background:rgba(0,0,0,0.65);color:#fff;font-size:12px;line-height:1;padding:4px 10px;' +
                    'border-radius:10px;pointer-events:none;opacity:0;transition:opacity 0.2s;z-index:2;';
                host.appendChild(badge);
            }
            badge.textContent = text;
            badge.style.opacity = '1';
            if (this._badgeTimer) clearTimeout(this._badgeTimer);
            var self = this;
            this._badgeTimer = setTimeout(function() {
                self._badgeTimer = null;
                badge.style.opacity = '0';
            }, ZOOM_BADGE_MS);
        },

        reset: function() {
            var changed = this.state.scale !== 1;
            this.state.x = 0;
            this.state.y = 0;
            this.state.rotation = 0;
            this.state.scale = 1;
            this.resetAdjustments();
            this.applyTransform();
            this.updateLabel(changed);
            this._changed(true);
        }
    };

    return viewer;
}
