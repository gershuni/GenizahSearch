# -*- coding: utf-8 -*-
"""
Fragment Puzzle page for GenizahSearch web application.

Provides a Fabric.js canvas for assembling and manipulating fragment images.
Users can add fragments by shelfmark, drag/rotate/flip/resize them, and
navigate folios. Session state persists across page navigations via
app.storage.tab.
"""

import asyncio
import logging
import json

from nicegui import ui, app, run
from web import io_bound_result
from web.client_guard import client_gone
from web.components import puzzle_line_guides, puzzle_true_size
from web.components.shelf_pick import shelf_pick_button
from shared.image_scale import image_scale_enabled
from shared.puzzle_model import guide_shelfmark
from shared.shelfmark_tree_limits import PUZZLE_MAX_ITEMS, limit_for, refusal_message
from web.components.shelfmark_picker import items_from_options, open_shelfmark_picker
from web.translations import tr, get_language
from web.puzzle_add_link import parse_puzzle_add
from web.puzzle_folios import folios_of_last_resort, library_folios, place_of_page
from web.puzzle_js import (
    add_fragment_js, apply_crop_js, fragment_fl_id_js, navigate_folio_js, open_browse_js,
    puzzle_ext_image_url, puzzle_image_url, reload_fragment_js, select_fragment_js,
)
from web.state import state
from web.safe_storage import safe_user_pop

# Shared NLI circuit breaker for puzzle folio resolution.
from shared.cudl_identity import RESOLVER_REVISION as CUDL_RESOLVER_REVISION
from shared.nli_circuit_breaker import (
    is_open as _nli_circuit_is_open,
    record_failure as _nli_record_failure,
    record_success as _nli_record_success,
    NLI_CONNECT_TIMEOUT,
    NLI_IIIF_READ_TIMEOUT,
)

logger = logging.getLogger(__name__)

#: Fragments one confirm of the shelf picker adds to the canvas (as the
#: Reading Desk): each is a folio lookup and an image; the rest stay chosen for the next.
#: Seconds a confirm waits for the canvas to say each image drew (``puzzle-add-result``); one it
#: has not answered for by then was sent, and counts as added.
PUZZLE_CONFIRM_WAIT = 30.0

# Fabric.js CDN (v6.4.3 stable)
FABRIC_JS_CDN = '<script src="https://cdn.jsdelivr.net/npm/fabric@6.4.3/dist/index.min.js"></script>'

# Appended to every /api/puzzle_ext_image URL. Its disk cache is keyed by the CUDL item the
# record's Cambridge decision names, but a browser keeps the bytes of an unchanged URL
# (Cache-Control max-age); a new decision revision must give the image a new URL
# (shared/cudl_identity.py).
EXT_IMAGE_VERSION = f"&cv={CUDL_RESOLVER_REVISION}"

# How often the canvas positions are kept in the tab, for a reload or a return to /puzzle.
STATE_SAVE_INTERVAL_S = 30


def drop_query_param_js(name: str) -> str:
    """JavaScript that takes ``?name=`` out of the address bar (no reload).

    ``?add=`` and ``?doc=`` are one-time instructions. Left in the address,
    every reload of the page (a language switch, a lost connection) carried
    them out again on top of the canvas the tab restores: the fragment was
    added a second time, at its default place, beside the saved one.
    """
    return (
        '(function(){try{var u=new URL(window.location.href);'
        f'if(u.searchParams.has({json.dumps(name)})){{u.searchParams.delete({json.dumps(name)});'
        "history.replaceState(history.state,'',u.pathname+u.search+u.hash);}}catch(e){}})()"
    )


# ── JavaScript: window.puzzleCanvas global object ─────────────────

PUZZLE_CANVAS_JS = '''
<script>
if (window.puzzleCanvas && typeof window.puzzleCanvas.destroy === 'function') {
    try { window.puzzleCanvas.destroy(); } catch (e) { console.warn('Puzzle canvas cleanup failed:', e); }
}

window.puzzleCanvas = {
    canvas: null,
    fragments: {},
    bgModeIndex: 0,
    BG_MODES: ['#333333', '#000000', '#FFFFFF', 'checker', '#F5F0E0', 'grid'],
    contextMenu: null,
    _panning: false,
    _lastPosX: 0,
    _lastPosY: 0,
    _pendingAdds: [],
    _listenersAttached: false,
    _resizeHandler: null,
    _resizeObserver: null,
    _keyboardHandler: null,
    _hideMenuClickHandler: null,
    _hideMenuEscapeHandler: null,
    _contextMenuSuppressHandler: null,
    _contextMenuTarget: null,
    _localHelperBase: 'http://127.0.0.1:43111',
    _localHelperAvailable: null,
    _localHelperCheckedAt: 0,
    _extensionDetected: null,
    _extensionPendingRequests: {},
    _extensionRequestCounter: 0,
    _extensionListenerAttached: false,
    _extensionBannerDismissed: false,
    // Image loads can take seconds (the extension, a slow library) and answer
    // out of order. Each load takes a number for its fragment; only the newest
    // one for that fragment, on the canvas it was asked for, may draw.
    _loadSeq: {},
    _generation: 0,
    _folioRequests: {},
    // Pictures being replaced right now (another side, another threshold).
    // Until they have all answered the canvas is between two states, and is
    // not saved: see isBusy and _swapEnded.
    _swapsInFlight: 0,
    _exportRun: 0,

    _swapEpoch: 0,

    isBusy: function() {
        return this._swapsInFlight > 0;
    },

    /**
     * For a save that reads the canvas in several calls: null while busy,
     * else a number that changes whenever a replacement starts. A save reads
     * it before and after, and writes only if it got the same number twice
     * (no replacement began while it was reading).
     */
    saveToken: function() {
        return this.isBusy() ? null : this._swapEpoch;
    },

    _swapEnded: function() {
        this._swapsInFlight = Math.max(0, this._swapsInFlight - 1);
        if (this._swapsInFlight === 0) {
            // Settled: now it may be saved.
            this._emitEvent('puzzle-object-modified', { key: null });
        }
    },

    /** The picture at result.url as a loaded element, or null. */
    _loadHtmlImage: function(result) {
        return new Promise(function(resolve) {
            if (!result || !result.url) { resolve(null); return; }
            var htmlImg = new Image();
            htmlImg.crossOrigin = result.direct ? undefined : 'anonymous';
            if (result.direct) htmlImg.removeAttribute('crossOrigin');
            htmlImg.decoding = 'async';
            htmlImg.onload = function() { resolve(htmlImg); };
            htmlImg.onerror = function() { resolve(null); };
            htmlImg.src = result.url;
        });
    },

    _nextLoadSeq: function(key) {
        this._loadSeq[key] = (this._loadSeq[key] || 0) + 1;
        return this._loadSeq[key];
    },

    _isStaleLoad: function(key, seq, generation) {
        return this._loadSeq[key] !== seq || this._generation !== generation;
    },

    /**
     * Tear down the puzzle canvas, removing all event listeners, fragments,
     * folio data, and disposing the Fabric.js canvas instance.
     * Called on page navigation or before re-initialization.
     */
    destroy: function() {
        this._hideContextMenu();
        if (this._resizeHandler) {
            window.removeEventListener('resize', this._resizeHandler);
            this._resizeHandler = null;
        }
        if (this._resizeObserver) {
            this._resizeObserver.disconnect();
            this._resizeObserver = null;
        }
        if (this._keyboardHandler) {
            document.removeEventListener('keydown', this._keyboardHandler);
            this._keyboardHandler = null;
        }
        if (this._hideMenuClickHandler) {
            document.removeEventListener('click', this._hideMenuClickHandler);
            this._hideMenuClickHandler = null;
        }
        if (this._hideMenuEscapeHandler) {
            document.removeEventListener('keydown', this._hideMenuEscapeHandler);
            this._hideMenuEscapeHandler = null;
        }
        if (this._contextMenuTarget && this._contextMenuSuppressHandler) {
            this._contextMenuTarget.removeEventListener('contextmenu', this._contextMenuSuppressHandler);
        }
        this._contextMenuTarget = null;
        this._contextMenuSuppressHandler = null;
        this._listenersAttached = false;
        if (this._fullscreenChangeHandler) {
            document.removeEventListener('fullscreenchange', this._fullscreenChangeHandler);
            this._fullscreenChangeHandler = null;
        }
        document.body.classList.remove('puzzle-fullscreen');
        this._pendingAdds = [];
        this._generation += 1;
        this._loadSeq = {};
        this.fragments = {};
        this.folioData = {};
        if (this.canvas) {
            try { this.canvas.dispose(); } catch (e) {}
            this.canvas = null;
        }
    },

    /**
     * Dispatch a CustomEvent on the canvas DOM element for Python-side handling.
     * @param {string} name - Event name (e.g. 'puzzle-add-result', 'puzzle-selection').
     * @param {Object} detail - Event payload, JSON-stringified into event.detail.
     */
    _emitEvent: function(name, detail) {
        var el = document.getElementById('puzzleCanvas');
        if (!el) return;
        el.dispatchEvent(new CustomEvent(name, {
            detail: JSON.stringify(detail || {}),
            bubbles: true
        }));
    },

    /**
     * Construct a Fabric.js Image object from an HTML Image element.
     * Disables middle edge handles (corners-only for proportional resize)
     * and calls setCoords() for accurate hit detection.
     * @param {HTMLImageElement} htmlImg - Loaded HTML image element.
     * @param {Object} [options] - Fabric.js properties to set (left, top, angle, etc.).
     * @returns {fabric.Image} The constructed Fabric image object.
     */
    _buildFragmentImage: function(htmlImg, options) {
        var ImageCtor = fabric.Image || fabric.FabricImage;
        if (!ImageCtor) {
            throw new Error('Fabric image constructor is unavailable');
        }
        var img = new ImageCtor(htmlImg);
        if (options) {
            img.set(options);
        }
        // Disable middle edge handles — corners only for proportional resize
        img.setControlsVisibility({
            mt: false, mb: false, ml: false, mr: false,
            tl: true, tr: true, bl: true, br: true, mtr: true
        });
        if (typeof img.setCoords === 'function') {
            img.setCoords();
        }
        return img;
    },

    _removePlaceholder: function(key) {
        if (!this.canvas) return;
        this.canvas.getObjects().forEach(function(obj) {
            if (obj._isPlaceholder && obj._placeholderKey === key) {
                this.canvas.remove(obj);
            }
        }, this);
    },

    _removeFragmentsByKey: function(key) {
        if (!this.canvas) return;
        this.canvas.getObjects().slice().forEach(function(obj) {
            if (obj && obj._fragmentKey === key) {
                this.canvas.remove(obj);
            }
        }, this);
        delete this.fragments[key];
    },

    _isLocalHelperEnabled: function() {
        try {
            var params = new URLSearchParams(window.location.search || '');
            var paramValue = params.get('local_helper');
            if (paramValue === '0') {
                return false;
            }
            if (window.localStorage) {
                var stored = window.localStorage.getItem('puzzleLocalHelperEnabled');
                if (stored === '0') {
                    return false;
                }
                if (stored === '1') {
                    return true;
                }
            }
        } catch (e) {
            console.warn('Failed to read local-helper toggle:', e);
        }
        return true;
    },

    _deriveLocalHelperPage: function(key, meta, flIdOverride) {
        var data = this.folioData[key];
        if (data && data.folios && data.folios.length) {
            if (flIdOverride) {
                var matchIndex = data.folios.findIndex(function(folio) {
                    return folio && folio.fl_id === flIdOverride;
                });
                if (matchIndex >= 0) {
                    return matchIndex;
                }
            }
            if (typeof data.currentIndex === 'number' && data.currentIndex >= 0) {
                return data.currentIndex;
            }
        }

        var label = meta && meta.folio_label ? String(meta.folio_label) : '';
        var parsed = label.match(/^(\\d+)([rv])$/i);
        if (!parsed) {
            return 0;
        }
        var number = parseInt(parsed[1], 10);
        if (!number || number < 1) {
            return 0;
        }
        return ((number - 1) * 2) + (parsed[2].toLowerCase() === 'v' ? 1 : 0);
    },

    _buildLocalHelperImageUrl: function(key, meta, flIdOverride) {
        var m = meta || {};
        var threshold = (m.threshold != null) ? m.threshold : 30;
        var size = m.size || 800;
        var processed = (m.processed !== false);
        var isCul = !!m.is_cul;
        var flId = flIdOverride || m.fl_id || '';
        var sysId = m.sys_id || (this.folioData[key] && this.folioData[key].sys_id) || '';

        if (sysId) {
            var page = this._deriveLocalHelperPage(key, m, flId);
            return this._localHelperBase + '/puzzle/image_by_sysid'
                + '?sys_id=' + encodeURIComponent(sysId)
                + '&page=' + encodeURIComponent(page)
                + '&threshold=' + encodeURIComponent(threshold)
                + '&size=' + encodeURIComponent(size)
                + '&processed=' + encodeURIComponent(processed)
                + '&is_cul=' + encodeURIComponent(isCul);
        }

        if (!flId) {
            return '';
        }

        return this._localHelperBase + '/puzzle/image'
            + '?fl_id=' + encodeURIComponent(flId)
            + '&threshold=' + encodeURIComponent(threshold)
            + '&size=' + encodeURIComponent(size)
            + '&processed=' + encodeURIComponent(processed)
            + '&is_cul=' + encodeURIComponent(isCul);
    },

    _tryLoadFromLocalHelper: async function(htmlImg, key, meta, onUnavailable, flIdOverride) {
        if (!this._isLocalHelperEnabled()) {
            if (typeof onUnavailable === 'function') onUnavailable();
            return false;
        }

        var now = Date.now();
        if (this._localHelperAvailable === false && (now - this._localHelperCheckedAt) < 5000) {
            if (typeof onUnavailable === 'function') onUnavailable();
            return false;
        }

        var localUrl = this._buildLocalHelperImageUrl(key, meta, flIdOverride);
        if (!localUrl) {
            if (typeof onUnavailable === 'function') onUnavailable();
            return false;
        }

        console.warn('Server fetch failed for', key, '-> trying local helper');
        var self = this;
        htmlImg.onerror = function() {
            console.warn('Local helper failed for', key, '-> continuing fallback');
            self._localHelperAvailable = false;
            self._localHelperCheckedAt = Date.now();
            if (typeof onUnavailable === 'function') onUnavailable();
        };
        htmlImg.addEventListener('load', function markLocalHelperSuccess() {
            self._localHelperAvailable = true;
            self._localHelperCheckedAt = Date.now();
            htmlImg.removeEventListener('load', markLocalHelperSuccess);
        });
        htmlImg.src = localUrl;
        return true;
    },

    _hasExtension: function() {
        return !!document.querySelector('meta[name="genizah-extension"]');
    },

    _fetchViaExtension: function(nliUrl) {
        var self = this;
        return new Promise(function(resolve) {
            var requestId = 'ext_' + (++self._extensionRequestCounter);
            var timer = setTimeout(function() {
                delete self._extensionPendingRequests[requestId];
                resolve(null);
            }, 15000);
            self._extensionPendingRequests[requestId] = { resolve: resolve, timer: timer };
            window.postMessage({
                type: 'genizah-fetch-image',
                url: nliUrl,
                requestId: requestId
            }, '*');
        });
    },

    _setupExtensionListener: function() {
        var self = this;
        if (this._extensionListenerAttached) return;
        this._extensionListenerAttached = true;
        window.addEventListener('message', function(event) {
            if (!event.data || event.data.type !== 'genizah-image-result') return;
            var pending = self._extensionPendingRequests[event.data.requestId];
            if (!pending) return;
            clearTimeout(pending.timer);
            delete self._extensionPendingRequests[event.data.requestId];
            if (event.data.error || !event.data.blobUrl) {
                pending.resolve(null);
            } else {
                fetch(event.data.blobUrl).then(function(resp) {
                    return resp.blob();
                }).then(function(blob) {
                    pending.resolve(blob);
                }).catch(function() {
                    pending.resolve(null);
                });
            }
        });
    },

    /**
     * The address an external library image is loaded from as it is (no BG removal), or ''.
     * A Bodleian image only through the website (/api/bodleian_image/<kind>/<file>): a reader's
     * browser never loads the Bodleian's own address, and any other address on its host is not
     * loaded at all (GS-255, shared/bodleian_images.py).
     */
    _directImageUrl: function(imageUrl, size) {
        var u;
        try { u = new URL(String(imageUrl), 'https://base.invalid/'); } catch (e) { return ''; }
        if (u.hostname.toLowerCase().replace(/[.]$/, '') === 'hebrew.bodleian.ox.ac.uk') {
            var parts = u.pathname.split('/');
            var isImage = u.protocol === 'https:' && u.port === '' && !u.username && !u.password
                && parts.length === 4 && parts[0] === '' && parts[1] === 'fragments'
                && (parts[2] === 'full' || parts[2] === 'thumbs')
                && /^[A-Za-z0-9_()-]{1,120}[.]jpg$/.test(parts[3]);
            return isImage ? '/api/bodleian_image/' + parts[2] + '/' + parts[3] : '';
        }
        return (imageUrl.indexOf('/full/') !== -1) ? imageUrl : imageUrl + '/full/' + size + ',/0/default.jpg';
    },

    /**
     * THE unified image loader. All image paths MUST call this.
     * Fallback chain: server cache -> extension -> localhost helper -> direct NLI (degraded)
     * Returns Promise<{url: string, degraded: boolean}>
     */
    _loadImageWithFallbacks: async function(flId, meta, key) {
        var threshold = (meta && meta.threshold != null) ? meta.threshold : 30;
        var size = (meta && meta.size) || 800;
        var processed = (meta && meta.processed !== false);
        var isCul = !!(meta && meta.is_cul);
        var apiUrl = '/api/puzzle_image?fl_id=' + encodeURIComponent(flId)
            + '&threshold=' + threshold + '&size=' + size
            + '&processed=' + processed + '&is_cul=' + isCul;

        // 0. External library images — use /api/puzzle_ext_image (fetch + BG removal + cache)
        if (meta && meta.external_provider && meta.sys_id) {
            var provider = meta.external_provider;
            var pageIdx = (meta.page_index != null) ? meta.page_index : 0;
            var extUrl = '/api/puzzle_ext_image?sys_id=' + encodeURIComponent(meta.sys_id)
                + '&page=' + pageIdx + '&provider=' + encodeURIComponent(provider)
                + '&threshold=' + threshold + '&size=' + size
                + '&processed=' + processed + '__EXT_IMAGE_VERSION__';
            try {
                var extResp = await fetch(extUrl);
                if (extResp.ok) {
                    var extBlob = await extResp.blob();
                    return { url: URL.createObjectURL(extBlob), degraded: false, fromProxy: true };
                }
            } catch (e) {
                console.warn('External puzzle image fetch failed:', e);
            }
            // Fallback: the image as it is, without BG removal (a Bodleian image through the website)
            var directUrl = meta.image_url ? this._directImageUrl(meta.image_url, size) : '';
            if (directUrl) {
                return { url: directUrl, degraded: true, direct: true };
            }
            return { url: '', degraded: true, error: true };
        }

        // 1. Try server cache
        try {
            var resp = await fetch(apiUrl);
            if (resp.ok) {
                var blob = await resp.blob();
                return { url: URL.createObjectURL(blob), degraded: false, fromCache: true };
            }
            var uploadToken = resp.headers.get('X-Puzzle-Upload-Token') || '';
        } catch (e) {
            var uploadToken = '';
        }

        // 2. Try extension (if installed)
        if (this._hasExtension() && flId) {
            var digits = String(flId).replace(/[^0-9]/g, '');
            if (digits) {
                var nliUrl = 'https://iiif.nli.org.il/IIIFv21/FL' + digits + '/full/' + size + ',/0/default.jpg';
                var blob = await this._fetchViaExtension(nliUrl);
                if (blob) {
                    try {
                        var processResp = await fetch('/api/puzzle_process?fl_id=' + encodeURIComponent(flId)
                            + '&threshold=' + threshold + '&size=' + size
                            + '&processed=' + processed + '&is_cul=' + isCul, {
                            method: 'POST',
                            headers: {
                                'Content-Type': blob.type || 'image/jpeg',
                                'X-Puzzle-Upload-Token': uploadToken
                            },
                            body: blob
                        });
                        if (processResp.ok) {
                            var resultBlob = await processResp.blob();
                            return { url: URL.createObjectURL(resultBlob), degraded: false, fromExtension: true };
                        }
                    } catch (e) {
                        console.warn('Extension process upload failed:', e);
                    }
                    return { url: URL.createObjectURL(blob), degraded: true, fromExtension: true };
                }
            }
        }

        // 3. Try localhost helper
        if (this._isLocalHelperEnabled()) {
            var helperUrl = this._buildLocalHelperImageUrl(key, meta, flId);
            if (helperUrl) {
                try {
                    var helperResp = await fetch(helperUrl);
                    if (helperResp.ok) {
                        var helperBlob = await helperResp.blob();
                        return { url: URL.createObjectURL(helperBlob), degraded: false, fromHelper: true };
                    }
                } catch (e) {
                    console.warn('Localhost helper failed:', e);
                }
            }
        }

        // 4. Try Oxford/library-specific proxy as last server-side fallback
        // Some Oxford manuscripts have NLI FL IDs that return 503 but images
        // are available from Oxford directly via /api/oxford_image
        if (meta && meta.sys_id) {
            var proxyFallbacks = [
                '/api/puzzle_ext_image?sys_id=' + encodeURIComponent(meta.sys_id) + '&page=0&provider=oxford&threshold=' + threshold + '&size=' + size + '&processed=' + processed + '__EXT_IMAGE_VERSION__',
                '/api/puzzle_ext_image?sys_id=' + encodeURIComponent(meta.sys_id) + '&page=0&provider=cambridge&threshold=' + threshold + '&size=' + size + '&processed=' + processed + '__EXT_IMAGE_VERSION__'
            ];
            for (var fi = 0; fi < proxyFallbacks.length; fi++) {
                try {
                    var fbResp = await fetch(proxyFallbacks[fi]);
                    if (fbResp.ok) {
                        var fbBlob = await fbResp.blob();
                        if (fbBlob.size > 2000) {
                            return { url: URL.createObjectURL(fbBlob), degraded: false, fromProxy: true };
                        }
                    }
                } catch (e) { /* try next */ }
            }
        }

        // 5. Degraded: display-only from NLI (no bg removal, tainted canvas)
        var digits2 = String(flId).replace(/[^0-9]/g, '');
        if (digits2) {
            var directUrl = 'https://iiif.nli.org.il/IIIFv21/FL' + digits2 + '/full/' + size + ',/0/default.jpg';
            return { url: directUrl, degraded: true, direct: true };
        }

        return { url: '', degraded: true, error: true };
    },

    _updateExtensionBanner: function() {
        var container = document.getElementById('extBannerContainer');
        if (!container) return;
        container.innerHTML = '';
        if (this._hasExtension()) {
            var ind = document.createElement('div');
            ind.style.cssText = 'display:inline-flex; align-items:center; gap:4px; padding:2px 8px; font-size:11px; color:#2e7d32;';
            var dot = document.createElement('span');
            dot.style.cssText = 'width:8px; height:8px; border-radius:50%; background:#4caf50; display:inline-block;';
            ind.appendChild(dot);
            ind.appendChild(document.createTextNode(this._bannerTexts ? this._bannerTexts.indicator : 'Extension active'));
            container.appendChild(ind);
        } else if (localStorage.getItem('puzzleBannerDismissed') !== '1') {
            var div = document.createElement('div');
            var isRtl = document.documentElement.dir === 'rtl' || document.body.dir === 'rtl';
            div.dir = isRtl ? 'rtl' : 'ltr';
            div.style.cssText = 'display:flex; align-items:center; gap:8px; padding:8px 16px; background:#fff3cd; border:1px solid #ffc107; border-radius:6px; margin-bottom:4px; font-size:13px; color:#664d03;';
            var span = document.createElement('span');
            span.style.flex = '1';
            var bannerMsg = this._bannerTexts ? this._bannerTexts.banner : 'For the best puzzle experience, install the GenizahSearch Image Helper extension.';
            span.textContent = bannerMsg;
            var isFirefox = typeof InstallTrigger !== 'undefined' || navigator.userAgent.indexOf('Firefox') !== -1;
            var link = document.createElement('a');
            link.href = isFirefox
                ? 'https://addons.mozilla.org/addon/genizahsearch-image-helper/'
                : 'https://chromewebstore.google.com/detail/ngohnlbbdifmccjdnjhcpmilpdpjmkmc';
            link.target = '_blank';
            link.rel = 'noopener noreferrer';
            var linkBg = isFirefox ? '#ff9400' : '#1a73e8';
            link.style.cssText = 'display:inline-flex; align-items:center; gap:4px; padding:4px 12px; background:' + linkBg + '; color:#fff; border-radius:4px; text-decoration:none; font-size:12px; font-weight:500; white-space:nowrap;';
            link.textContent = this._bannerTexts ? this._bannerTexts.install : 'Install Extension';
            div.appendChild(span);
            div.appendChild(link);
            var btn = document.createElement('button');
            btn.style.cssText = 'background:none; border:none; cursor:pointer; font-size:18px; color:#664d03; padding:0 4px;';
            btn.innerHTML = '&#x2715;';
            btn.addEventListener('click', function() {
                localStorage.setItem('puzzleBannerDismissed', '1');
                div.remove();
            });
            div.appendChild(btn);
            container.appendChild(div);
        }
    },

    /**
     * Initialize the Fabric.js canvas on the given DOM element.
     * Sets up wheel zoom, pan, keyboard shortcuts, context menu, selection
     * sync, window resize handling, and processes any fragments queued
     * before initialization.
     * @param {string} canvasId - DOM id of the <canvas> element.
     */
    init: function(canvasId) {
        var el = document.getElementById(canvasId);
        if (!el) { console.error('Canvas element not found:', canvasId); return; }

        // Dispose previous canvas if re-visiting
        if (this.canvas) {
            try { this.canvas.dispose(); } catch(e) {}
            this.canvas = null;
            this.fragments = {};
        }
        if (this._resizeHandler) {
            window.removeEventListener('resize', this._resizeHandler);
            this._resizeHandler = null;
        }
        if (this._resizeObserver) {
            this._resizeObserver.disconnect();
            this._resizeObserver = null;
        }

        this._setupExtensionListener();

        var container = el.parentElement;
        var w = container.clientWidth || 1200;
        var h = Math.max(container.clientHeight, 240) || 600;   // the floor the resize keeps (Codex #113)

        this.canvas = new fabric.Canvas(canvasId, {
            backgroundColor: '#333333',
            selection: true,
            preserveObjectStacking: true,
            stopContextMenu: true,
            fireRightClick: true,
            uniformScaling: true,
            width: w,
            height: h
        });

        // Enable Ctrl+click multi-select (Shift+click is default)
        this.canvas.altSelectionKey = 'ctrlKey';

        this.setupWheelZoom();
        this.setupPan();
        if (!this._listenersAttached) {
            this.setupKeyboard();
            this.setupContextMenu();
            this._listenersAttached = true;
        }
        this.setupSelectionSync();

        // Event-driven auto-save: fires on drag-end, rotate-end, scale-end
        var self = this;
        this.canvas.on('object:modified', function(e) {
            self._emitEvent('puzzle-object-modified', {
                key: e.target ? e.target._fragmentKey : null
            });
        });

        // Handle window resize (with cleanup reference)
        var self = this;
        this._resizeHandler = function() {
            if (!self.canvas) return;
            // Fabric wraps the canvas in its own fixed-size element: the room
            // available is that wrapper's parent, not the canvas's.
            var wrapper = self.canvas.wrapperEl || document.getElementById(canvasId);
            var p = wrapper && wrapper.parentElement;
            if (!p) return;
            self.canvas.setDimensions({
                width: p.clientWidth,
                height: Math.max(p.clientHeight, 240)
            });
            self.canvas.requestRenderAll();
        };
        window.addEventListener('resize', this._resizeHandler);
        // ... and whenever its room changes without the window (the side menu opened or closed, the
        // extension's notice dismissed, the toolbars wrapping): it kept the width it was drawn at, half
        // of the room (owner, 2026-11-23).
        var room = (this.canvas.wrapperEl || document.getElementById(canvasId) || {}).parentElement;
        if (room && window.ResizeObserver) {
            this._resizeObserver = new ResizeObserver(function () { self._resizeHandler && self._resizeHandler(); });
            this._resizeObserver.observe(room);
        }

        console.log('Puzzle canvas initialized:', w, 'x', h);

        // Update extension banner visibility
        var self2 = this;
        setTimeout(function() { self2._updateExtensionBanner(); }, 500);

        // Process any fragments queued before init
        if (this._pendingAdds.length > 0) {
            console.log('Processing', this._pendingAdds.length, 'queued fragments');
            var pending = this._pendingAdds.slice();
            this._pendingAdds = [];
            for (var i = 0; i < pending.length; i++) {
                var p = pending[i];
                this.addFragment(p.key, p.url, p.x, p.y, p.rotation, p.scale, p.flipH, p.flipV, p.meta, p.posOrigin, p.centerOrigin);
            }
        }
    },

    // The two fragments of a pair that was handed over: once both are drawn, and nothing else is on the canvas,
    // side by side in its middle, the first at the right. Drawn where they came in, one covers the other.
    _layPair: function(img, place) {
        img._pair = place;
        if (img._fragmentMeta) delete img._fragmentMeta.pair;
        var self = this, all = Object.keys(this.fragments).map(function(key) { return self.fragments[key]; });
        var first = all.filter(function(o) { return o._pair === 1; })[0];
        var second = all.filter(function(o) { return o._pair === 2; })[0];
        if (all.length !== 2 || !first || !second) return;
        var gap = 16, zoom = this.canvas.getZoom(), room = this.canvas.getWidth() / zoom;
        var wide = first.getScaledWidth() + gap + second.getScaledWidth();
        var left = Math.max(gap, (room - wide) / 2);
        second.set({ left: left });
        first.set({ left: left + second.getScaledWidth() + gap });
        all.forEach(function(o) { o.setCoords(); delete o._pair; });
        if (zoom !== 1 || wide + 2 * gap > room) this.fitAll();       // zoomed out, the view was moved too
    },

    /**
     * Load a fragment image and add it to the canvas.
     * Shows a "Loading..." placeholder while the image fetches. On success,
     * auto-fits large images to ~60% of canvas, selects the new fragment,
     * auto-loads its folio list, and emits 'puzzle-add-result'.
     * If the canvas is not yet initialized, the request is queued.
     * @param {string} key - Unique fragment key, typically "sys_id,folio_label".
     * @param {string} imageUrl - URL to fetch the fragment image from.
     * @param {number} x - Initial left position on canvas.
     * @param {number} y - Initial top position on canvas.
     * @param {number} rotation - Initial rotation angle in degrees.
     * @param {number} scale - Initial uniform scale factor (1.0 = original).
     * @param {boolean} flipH - Whether to flip horizontally.
     * @param {boolean} flipV - Whether to flip vertically.
     * @param {Object} [meta] - Fragment metadata (fl_id, threshold, sys_id, etc.).
     */
    addFragment: function(key, imageUrl, x, y, rotation, scale, flipH, flipV, meta, posOrigin, centerOrigin) {
        // posOrigin: if true, x/y come from the shared desktop model and will be
        // placed via the fragment's visual center after the image is created.
        // centerOrigin: if true, x/y are already the desired visual center.
        if (!this.canvas) {
            // Queue for when canvas is ready
            console.warn('Canvas not ready, queuing fragment:', key);
            this._pendingAdds.push({key:key, url:imageUrl, x:x, y:y, rotation:rotation, scale:scale, flipH:flipH, flipV:flipV, meta:meta, posOrigin:posOrigin, centerOrigin:centerOrigin});
            return;
        }
        var self = this;

        // Remove existing fragment with same key
        if (this.fragments[key]) {
            this._removeFragmentsByKey(key);
        }

        // Show loading placeholder
        var placeholder = new fabric.Text('Loading...', {
            left: x, top: y,
            fontSize: 14, fill: '#888',
            selectable: false, evented: false,
            _isPlaceholder: true, _placeholderKey: key
        });
        this.canvas.add(placeholder);
        this.canvas.requestRenderAll();

        console.log('Loading fragment image:', key, imageUrl);
        var m = meta || {};
        var flId = m.fl_id || '';
        var seq = this._nextLoadSeq(key);
        var generation = this._generation;
        self._loadImageWithFallbacks(flId, m, key).then(function(result) {
            // Asked again since, or the canvas was cleared for another
            // document: this answer belongs to nothing on the canvas.
            if (self._isStaleLoad(key, seq, generation)) return;
            var htmlImg = new Image();
            htmlImg.crossOrigin = result.direct ? undefined : 'anonymous';
            if (result.direct) htmlImg.removeAttribute('crossOrigin');
            htmlImg.decoding = 'async';
            htmlImg.onload = function() {
                if (self._isStaleLoad(key, seq, generation)) return;
                console.log('Image loaded:', key, htmlImg.naturalWidth, 'x', htmlImg.naturalHeight);
                try {
                    self._removePlaceholder(key);
                    // A saved place, scale and crop count the pixels of the image where it was saved, and
                    // the desktop app has another library's at another width (shared/puzzle_model.py::count_on).
                    var countedBy = (posOrigin && m.image_width) ? htmlImg.naturalWidth / m.image_width : 1;
                    var effectiveScale = (scale || 1.0) / countedBy;
                    if (effectiveScale === 1.0 && self.canvas && !posOrigin && !centerOrigin) {
                        var cw = self.canvas.getWidth();
                        var ch = self.canvas.getHeight();
                        var maxW = cw * 0.6;
                        var maxH = ch * 0.6;
                        if (htmlImg.naturalWidth > maxW || htmlImg.naturalHeight > maxH) {
                            effectiveScale = Math.min(maxW / htmlImg.naturalWidth, maxH / htmlImg.naturalHeight);
                        }
                    }
                    var img = self._buildFragmentImage(htmlImg, {
                        left: x, top: y,
                        angle: rotation || 0,
                        scaleX: effectiveScale,
                        scaleY: effectiveScale,
                        flipX: !!flipH,
                        flipY: !!flipV,
                        hasControls: true,
                        hasBorders: true,
                        cornerSize: 12,
                        transparentCorners: false,
                        lockUniScaling: true,
                        perPixelTargetFind: true,
                        _fragmentKey: key,
                        _imageUrl: result.url,
                        _countedBy: countedBy,
                        _fragmentMeta: meta ? Object.assign({}, meta) : null
                    });
                    if (posOrigin && typeof img.setPositionByOrigin === 'function') {
                        var centerX = x + (img.width || htmlImg.naturalWidth || 0) / countedBy / 2;
                        var centerY = y + (img.height || htmlImg.naturalHeight || 0) / countedBy / 2;
                        var pt = (typeof fabric.Point === 'function')
                            ? new fabric.Point(centerX, centerY)
                            : { x: centerX, y: centerY };
                        img.setPositionByOrigin(pt, 'center', 'center');
                        img.setCoords();
                    } else if (centerOrigin && typeof img.setPositionByOrigin === 'function') {
                        var centerPt = (typeof fabric.Point === 'function')
                            ? new fabric.Point(x, y)
                            : { x: x, y: y };
                        img.setPositionByOrigin(centerPt, 'center', 'center');
                        img.setCoords();
                    }

                    self.canvas.add(img);
                    self.fragments[key] = img;
                    if (self.trueSize) self.trueSize.placed(img, result, (scale || 1.0) === 1.0 && !posOrigin && !centerOrigin);
                    if (m.pair) self._layPair(img, m.pair);
                    self.canvas.setActiveObject(img);
                    self.canvas.requestRenderAll();
                    self._syncSelection();

                    if (meta && meta.sys_id) {
                        self.loadFolios(key, meta.sys_id);
                    }

                    self._emitEvent('puzzle-add-result', {
                        key: key,
                        success: true,
                        meta: img._fragmentMeta || null
                    });
                } catch (err) {
                    console.error('Failed to construct fabric image for', key, err);
                    self._removePlaceholder(key);
                    var constructErr = new fabric.Text('Render failed: ' + key, {
                        left: x, top: y,
                        fontSize: 12, fill: '#ff6666',
                        selectable: false, evented: false
                    });
                    self.canvas.add(constructErr);
                    self.canvas.requestRenderAll();
                    self._emitEvent('puzzle-add-result', {
                        key: key,
                        success: false,
                        error: String(err)
                    });
                }
            };
            htmlImg.onerror = function() {
                if (self._isStaleLoad(key, seq, generation)) return;
                console.error('All image sources failed for', key);
                self._removePlaceholder(key);
                self._emitEvent('puzzle-add-result', { key: key, success: false, error: 'all-failed' });
            };
            htmlImg.src = result.url;
        });
    },

    /**
     * Remove all currently selected fragment(s) from the canvas.
     * Dispatches a 'puzzle-delete' CustomEvent with the removed keys array
     * so Python can update session storage.
     * @returns {string[]} Array of removed fragment keys.
     */
    removeSelected: function() {
        if (!this.canvas) return;
        var active = this.canvas.getActiveObjects();
        if (!active || active.length === 0) return;

        var self = this;
        var removedKeys = [];
        active.forEach(function(obj) {
            for (var key in self.fragments) {
                if (self.fragments[key] === obj) {
                    removedKeys.push(key);
                    delete self.fragments[key];
                    // Nothing asked for it may come back, and a fragment
                    // added again under this key starts from its own state.
                    delete self.folioData[key];
                    self._nextLoadSeq(key);
                    self._folioRequests[key] = (self._folioRequests[key] || 0) + 1;
                    break;
                }
            }
            if (self._cropMode && self._cropTarget === obj) {
                self.toggleCropMode(false);
            }
            self.canvas.remove(obj);
        });
        this.canvas.discardActiveObject();
        this.canvas.requestRenderAll();

        // Notify Python of removed keys (works for keyboard, context-menu, and toolbar)
        if (removedKeys.length > 0) {
            var el = document.getElementById('puzzleCanvas');
            if (el) {
                el.dispatchEvent(new CustomEvent('puzzle-delete', {
                    detail: JSON.stringify(removedKeys), bubbles: true
                }));
            }
        }
        return removedKeys;
    },

    setupWheelZoom: function() {
        var self = this;
        this.canvas.on('mouse:wheel', function(opt) {
            var delta = opt.e.deltaY;
            var zoom = self.canvas.getZoom();
            zoom *= 0.999 ** delta;
            zoom = Math.min(Math.max(0.05, zoom), 10);
            self.canvas.zoomToPoint({ x: opt.e.offsetX, y: opt.e.offsetY }, zoom);
            opt.e.preventDefault();
            opt.e.stopPropagation();
        });
    },

    setupPan: function() {
        var self = this;
        this.canvas.on('mouse:down', function(opt) {
            if (opt.e.button === 0 && !opt.target) {
                self._panning = true;
                self.canvas.setCursor('grabbing');
                self._lastPosX = opt.e.clientX;
                self._lastPosY = opt.e.clientY;
                self.canvas.selection = false;
            }
        });
        this.canvas.on('mouse:move', function(opt) {
            if (self._panning) {
                var vpt = self.canvas.viewportTransform;
                vpt[4] += opt.e.clientX - self._lastPosX;
                vpt[5] += opt.e.clientY - self._lastPosY;
                self.canvas.requestRenderAll();
                self._lastPosX = opt.e.clientX;
                self._lastPosY = opt.e.clientY;
            }
        });
        this.canvas.on('mouse:up', function() {
            if (self._panning) {
                self._panning = false;
                self.canvas.setCursor('default');
                self.canvas.selection = true;
            }
        });
    },

    setupKeyboard: function() {
        var self = this;
        this._keyboardHandler = function(e) {
            if (!self.canvas) return;
            // Don't capture when typing in inputs
            if (e.target.tagName === 'INPUT' || e.target.tagName === 'TEXTAREA') return;

            var active = self.canvas.getActiveObject();

            // In crop mode, arrow keys crop edges; Enter confirms, Escape reverts
            if (self._cropMode) {
                var step = e.shiftKey ? 40 : 20;
                switch(e.key) {
                    case 'ArrowUp':    self.cropEdge('top', step); e.preventDefault(); break;
                    case 'ArrowDown':  self.cropEdge('bottom', step); e.preventDefault(); break;
                    case 'ArrowLeft':  self.cropEdge('left', step); e.preventDefault(); break;
                    case 'ArrowRight': self.cropEdge('right', step); e.preventDefault(); break;
                    case 'Enter':      self.cropConfirm(); e.preventDefault(); break;
                    case 'Escape':     self.cropRevert(); e.preventDefault(); break;
                }
                return;
            }

            var edited = false;
            switch(e.key) {
                case 'Delete':
                case 'Backspace':
                    self.removeSelected();
                    e.preventDefault();
                    break;
                case 'ArrowLeft':
                    if (active) {
                        active.set('left', active.left - (e.shiftKey ? 10 : 1));
                        self.canvas.requestRenderAll();
                        e.preventDefault();
                        edited = true;
                    }
                    break;
                case 'ArrowRight':
                    if (active) {
                        active.set('left', active.left + (e.shiftKey ? 10 : 1));
                        self.canvas.requestRenderAll();
                        e.preventDefault();
                        edited = true;
                    }
                    break;
                case 'ArrowUp':
                    if (active) {
                        active.set('top', active.top - (e.shiftKey ? 10 : 1));
                        self.canvas.requestRenderAll();
                        e.preventDefault();
                        edited = true;
                    }
                    break;
                case 'ArrowDown':
                    if (active) {
                        active.set('top', active.top + (e.shiftKey ? 10 : 1));
                        self.canvas.requestRenderAll();
                        e.preventDefault();
                        edited = true;
                    }
                    break;
                case 'r':
                    if (active && !e.ctrlKey && !e.metaKey) {
                        active.rotate((active.angle || 0) + 1);
                        self.canvas.requestRenderAll();
                        edited = true;
                    }
                    break;
                case 'R':
                    if (active && !e.ctrlKey && !e.metaKey) {
                        active.rotate((active.angle || 0) - 1);
                        self.canvas.requestRenderAll();
                        edited = true;
                    }
                    break;
                case 'Escape':
                    // In the browser's own full screen Escape is the browser's
                    // (see toggleFullscreen); this is the window-filling one.
                    if (document.body.classList.contains('puzzle-fullscreen') && !document.fullscreenElement) {
                        self.toggleFullscreen(false);
                    }
                    break;
            }
            if (edited) {
                // Fabric fires object:modified only for mouse edits; a saved
                // draft auto-saves these too (Python debounces the burst).
                if (typeof active.setCoords === 'function') active.setCoords();
                self._emitEvent('puzzle-object-modified', { key: active._fragmentKey || null });
            }
        };
        document.addEventListener('keydown', this._keyboardHandler);
    },

    setupContextMenu: function() {
        var self = this;

        // Prevent browser context menu on canvas
        var upperCanvas = this.canvas.upperCanvasEl || this.canvas.wrapperEl;
        if (upperCanvas) {
            this._contextMenuTarget = upperCanvas;
            this._contextMenuSuppressHandler = function(e) { e.preventDefault(); };
            upperCanvas.addEventListener('contextmenu', this._contextMenuSuppressHandler);
        }

        this.canvas.on('mouse:down', function(opt) {
            if (opt.button === 3 && opt.target) {
                self._showContextMenu(opt.e, opt.target);
            } else {
                self._hideContextMenu();
            }
        });

        // Hide on click anywhere
        this._hideMenuClickHandler = function() { self._hideContextMenu(); };
        this._hideMenuEscapeHandler = function(e) {
            if (e.key === 'Escape') self._hideContextMenu();
        };
        document.addEventListener('click', this._hideMenuClickHandler);
        document.addEventListener('keydown', this._hideMenuEscapeHandler);
    },

    _showContextMenu: function(event, target) {
        this._hideContextMenu();

        var menu = document.createElement('div');
        menu.id = 'puzzle-ctx-menu';
        menu.style.cssText = 'position:fixed;z-index:10000;background:#2d2d2d;border:1px solid #555;' +
            'border-radius:4px;padding:4px 0;box-shadow:0 4px 12px rgba(0,0,0,0.3);min-width:160px;';
        menu.style.left = event.clientX + 'px';
        menu.style.top = event.clientY + 'px';

        var items = [
            {label: 'Flip Horizontal', action: function() { target.set('flipX', !target.flipX); }},
            {label: 'Flip Vertical', action: function() { target.set('flipY', !target.flipY); }},
            {label: '---'},
            {label: 'Delete', action: function() {
                this.canvas.setActiveObject(target);
                this.removeSelected();
            }.bind(this)},
            {label: '---'},
            {label: 'Toggle Background', action: function() {
                self._toggleFragmentBg(target);
            }}
        ];

        var self = this;
        items.forEach(function(item) {
            if (item.label === '---') {
                var sep = document.createElement('div');
                sep.style.cssText = 'height:1px;background:#555;margin:4px 0;';
                menu.appendChild(sep);
            } else {
                var div = document.createElement('div');
                div.textContent = item.label;
                div.style.cssText = 'padding:6px 16px;color:#eee;cursor:pointer;font-size:13px;';
                div.onmouseenter = function() { this.style.background = '#3a3a3a'; };
                div.onmouseleave = function() { this.style.background = 'none'; };
                div.onclick = function(e) {
                    e.stopPropagation();
                    item.action();
                    self.canvas.requestRenderAll();
                    self._hideContextMenu();
                };
                menu.appendChild(div);
            }
        });

        document.body.appendChild(menu);
        this.contextMenu = menu;
    },

    _hideContextMenu: function() {
        if (this.contextMenu) {
            this.contextMenu.remove();
            this.contextMenu = null;
        }
    },

    /**
     * Get the fragment key of the currently selected canvas object.
     * @returns {string|null} The fragment key (e.g. "sys_id,1r") or null if
     *     no fragment is selected.
     */
    getSelectedKey: function() {
        var active = this.canvas.getActiveObject();
        if (!active) return null;
        return active._fragmentKey || null;
    },

    // === Folio Navigation (CANV-07) ===

    folioData: {},  // key -> {sys_id, folios: [{fl_id, label}], currentIndex}

    /**
     * Fetch the ordered list of folios for a manuscript from the server
     * and store them in folioData for navigation. Identifies the current
     * folio index by matching the fragment's fl_id.
     * @param {string} key - Fragment key to associate folio data with.
     * @param {string} sys_id - Manuscript system identifier for the API call.
     */
    loadFolios: async function(key, sys_id) {
        var known = this.folioData[key];
        if (known && known.sys_id === sys_id) {
            // The list is the manuscript's, not the picture's: keep it (and
            // whatever folio is wanted) and only note what is shown now.
            this._syncFolioIndex(key, false);
            return;
        }
        var generation = this._generation;
        var request = (this._folioRequests[key] || 0) + 1;
        this._folioRequests[key] = request;
        try {
            var resp = await fetch('/api/puzzle_folios/' + sys_id);
            if (!resp.ok) return;
            var folios = await resp.json();
            // An answer for a fragment since removed, re-added or cleared
            // must not reset the folio of the one on the canvas now.
            if (generation !== this._generation || this._folioRequests[key] !== request
                    || !this.fragments[key]) return;
            this.folioData[key] = { sys_id: sys_id, folios: folios, currentIndex: 0 };
            this._syncFolioIndex(key, true);
        } catch(e) {
            console.error('Failed to load folios for', key, e);
        }
    },

    /**
     * Note which folio the fragment's picture shows (_folioIndex), found by
     * its fl_id, else its label. setWanted also makes it the folio wanted
     * (currentIndex, which runs ahead while another side is loading).
     */
    _syncFolioIndex: function(key, setWanted) {
        var data = this.folioData[key];
        var frag = this.fragments[key];
        if (!data || !frag) return;
        var idx = -1;
        var meta = frag._fragmentMeta || {};
        if (meta.fl_id) {
            idx = data.folios.findIndex(function(f) { return f.fl_id === meta.fl_id; });
        }
        if (idx < 0 && meta.external_provider && meta.page_index != null) {
            idx = data.folios.findIndex(function(f) { return f.page_index === meta.page_index; });
        }
        if (idx < 0) {
            // Match by label for non-NLI fragments
            var label = meta.folio_label || key.split(',')[1] || '';
            if (label) {
                idx = data.folios.findIndex(function(f) { return f.label === label; });
            }
        }
        if (idx < 0) idx = 0;
        frag._folioIndex = idx;
        if (setWanted || !this.isBusy()) data.currentIndex = idx;
    },

    /**
     * Navigate a fragment to a different folio page within the same manuscript.
     * Loads the new folio image at the same position/rotation/scale/flip as
     * the current one, then emits 'puzzle-fragment-meta' to sync Python state.
     * @param {string} key - Fragment key to navigate.
     * @param {number} direction - Folio offset: +1 for next, -1 for previous.
     * @returns {Promise<string>} The label of the new folio (e.g. "1v", "2r").
     */
    navigateFolio: async function(key, direction, options) {
        var data = this.folioData[key];
        if (!data || !data.folios.length) return '';
        var newIndex = Math.max(0, Math.min(data.folios.length - 1, data.currentIndex + direction));
        if (newIndex === data.currentIndex) return data.folios[data.currentIndex].label || '';
        data.currentIndex = newIndex;
        var folio = data.folios[newIndex];
        var obj = this.fragments[key];
        if (!obj) return folio.label;

        // Newest request for this fragment: an image still on its way for an
        // earlier one is dropped when it arrives.
        var seq = this._nextLoadSeq(key);
        var generation = this._generation;
        if (obj._folioIndex === newIndex) {
            // Asked back to the picture already shown (a second flip before
            // the first one's image arrived): nothing to load.
            return folio.label || '';
        }
        var self = this;
        var meta = obj._fragmentMeta || {};
        var threshold = meta.threshold || 30;
        var size = meta.size || 800;
        var processed = meta.processed !== false;
        var isCul = meta.is_cul || false;
        var folioMeta = Object.assign({}, meta, {
            fl_id: folio.fl_id || '',
            threshold: threshold,
            size: size,
            processed: processed,
            is_cul: isCul
        });
        // Propagate external provider fields from folio data
        if (folio.external_provider) {
            folioMeta.external_provider = folio.external_provider;
            folioMeta.page_index = folio.page_index;
            folioMeta.image_url = folio.image_url || '';
        } else if (folio.fl_id) {
            // One of NLI's: the library's address would show the page left behind.
            folioMeta.external_provider = '';
            folioMeta.page_index = -1;
            folioMeta.image_url = '';
        }

        // The folio the canvas still shows if this load does not draw.
        function shownLabel() {
            var shown = self.fragments[key];
            var idx = shown ? shown._folioIndex : undefined;
            if (typeof idx === 'number' && data.folios[idx]) return data.folios[idx].label || '';
            return folio.label || '';
        }
        function stale() {
            return self._isStaleLoad(key, seq, generation) || !self.fragments[key];
        }

        this._swapsInFlight += 1;
        this._swapEpoch += 1;
        try {
            var result = await self._loadImageWithFallbacks(folio.fl_id || '', folioMeta, key);
            if (stale()) return shownLabel();
            var htmlImg = await self._loadHtmlImage(result);
            if (stale()) return shownLabel();
            var img = null;
            if (htmlImg) {
                try {
                    // The other side of the same leaf keeps the crop, mirrored;
                    // another leaf is another picture and starts uncropped.
                    var shownIndex = self.fragments[key]._folioIndex;
                    var otherSide = (typeof shownIndex === 'number' && shownIndex !== newIndex
                        && Math.floor(shownIndex / 2) === Math.floor(newIndex / 2));
                    img = self._swapFragmentImage(key, htmlImg, result, folioMeta,
                                                  otherSide ? 'mirror' : 'drop');
                } catch (err) {
                    console.error('Failed to render folio image:', key, err);
                }
            } else {
                console.error('Folio nav failed:', key);
            }
            if (!img) {
                // Nothing was drawn: the wanted folio goes back to the one shown.
                var shown = self.fragments[key];
                if (shown && typeof shown._folioIndex === 'number') {
                    data.currentIndex = shown._folioIndex;
                }
                if (shown && options && options.standInOnFailure) {
                    // Part of a puzzle flip: its place is already mirrored,
                    // so the picture is too (see flipAllPuzzle).
                    shown.set({ flipX: !shown.flipX });
                    shown._standIn = true;
                    shown.setCoords();
                    self.canvas.requestRenderAll();
                }
                return shownLabel();
            }
            img._folioIndex = newIndex;
            self._emitEvent('puzzle-fragment-meta', {
                key: key,
                meta: Object.assign({}, img._fragmentMeta || {}, {
                    folio_label: folio.label || ''
                })
            });
            return folio.label;
        } finally {
            self._swapEnded();
        }
    },

    /**
     * Replace a fragment's picture in place and return the new object.
     * Its place (centre, angle, scale, flips, crop, stacking order) is read
     * from the object on the canvas NOW, not from when the picture was asked
     * for: the fragment may have been moved, or the whole puzzle flipped
     * again, while a slow image was on its way.
     * @param {string} cropMode - 'keep' (the same picture, e.g. another
     *     threshold), 'mirror' (the other side of the leaf) or 'drop'.
     */
    _swapFragmentImage: function(key, htmlImg, result, meta, cropMode) {
        var old = this.fragments[key];
        if (!old || !this.canvas) return null;
        if (this._cropMode && this._cropTarget === old) {
            this.toggleCropMode(false);
        }
        var center = old.getCenterPoint();
        var oldEl = (typeof old.getElement === 'function') ? old.getElement() : null;
        var oldW = (oldEl && (oldEl.naturalWidth || oldEl.width)) || old.width;
        var oldH = (oldEl && (oldEl.naturalHeight || oldEl.height)) || old.height;
        var newW = htmlImg.naturalWidth || htmlImg.width;
        var newH = htmlImg.naturalHeight || htmlImg.height;
        var crop = null;
        var cropped = (old.cropX || 0) > 0 || (old.cropY || 0) > 0
            || old.width < oldW || old.height < oldH;
        if (cropped && cropMode !== 'drop' && oldW && oldH && newW && newH) {
            // Not rounded: the two sides' pictures can differ in size, and a
            // rounded crop would drift a little with every flip.
            var rx = newW / oldW;
            var ry = newH / oldH;
            var left = old.cropX || 0;
            if (cropMode === 'mirror') left = oldW - left - old.width;
            var cropX = Math.min(Math.max(0, left * rx), newW - 1);
            var cropY = Math.min(Math.max(0, (old.cropY || 0) * ry), newH - 1);
            crop = {
                cropX: cropX,
                cropY: cropY,
                width: Math.max(1, Math.min(old.width * rx, newW - cropX)),
                height: Math.max(1, Math.min(old.height * ry, newH - cropY))
            };
        }
        var options = {
            angle: old.angle, scaleX: old.scaleX, scaleY: old.scaleY,
            flipX: old.flipX, flipY: old.flipY,
            hasControls: true, hasBorders: true,
            cornerSize: 12, transparentCorners: false,
            perPixelTargetFind: true, _fragmentKey: key,
            _imageUrl: result.url, _fragmentMeta: meta
        };
        // Built in full before the old one is touched: if this throws, the
        // fragment stays on the canvas as it was.
        var img = this._buildFragmentImage(htmlImg, options);
        if (crop) img.set(crop);
        if (this.trueSize) this.trueSize.swapped(old, img, result);
        var pt = (typeof fabric.Point === 'function')
            ? new fabric.Point(center.x, center.y)
            : { x: center.x, y: center.y };
        img.setPositionByOrigin(pt, 'center', 'center');
        img.setCoords();
        if (cropMode === 'keep') img._standIn = !!old._standIn;

        var selected = this.canvas.getActiveObjects().indexOf(old) >= 0;
        var onlySelected = this.canvas.getActiveObject() === old;
        if (selected) this.canvas.discardActiveObject();
        var stackIndex = this.canvas.getObjects().indexOf(old);
        this._removeFragmentsByKey(key);
        if (stackIndex >= 0 && typeof this.canvas.insertAt === 'function') {
            this.canvas.insertAt(stackIndex, img);
        } else {
            this.canvas.add(img);
        }
        this.fragments[key] = img;
        if (onlySelected) {
            this.canvas.setActiveObject(img);
            this._syncSelection();
        }
        this.canvas.requestRenderAll();
        return img;
    },

    getCurrentFolioLabel: function(key) {
        var data = this.folioData[key];
        if (!data || !data.folios.length) return '';
        return data.folios[data.currentIndex] ? data.folios[data.currentIndex].label : '';
    },

    // === Snap Guides (CANV-08) ===

    setupSelectionSync: function() {
        var self = this;
        this.canvas.on('selection:created', function() { self._syncSelection(); });
        this.canvas.on('selection:updated', function() { self._syncSelection(); });
        this.canvas.on('selection:cleared', function() {
            self._emitEvent('puzzle-selection', { key: null, hasSelection: false });
        });
    },

    _syncSelection: function() {
        if (!this.canvas) return;
        var active = this.canvas.getActiveObject();
        if (!active) {
            this._emitEvent('puzzle-selection', { key: null, hasSelection: false });
            return;
        }
        var meta = active._fragmentMeta || {};
        var key = active._fragmentKey || null;
        this._emitEvent('puzzle-selection', {
            key: key,
            hasSelection: true,
            processed: meta.processed !== false,
            threshold: meta.threshold || 30,
            scale: active.scaleX || 1,
            rotation: active.angle || 0,
            folioLabel: key ? (this.getCurrentFolioLabel(key) || '') : ''
        });
    },

    /**
     * Cycle the canvas background through 6 modes in order:
     * dark gray (#333), black, white, checkerboard, light table (#F5F0E0),
     * and measurement grid. Updates bgModeIndex for round-robin cycling.
     */
    cycleBgMode: function() {
        if (!this.canvas) return;
        this.bgModeIndex = (this.bgModeIndex + 1) % this.BG_MODES.length;
        var mode = this.BG_MODES[this.bgModeIndex];

        if (mode === 'checker') {
            this._setCheckerBackground();
        } else if (mode === 'grid') {
            this._setGridBackground();
        } else {
            this.canvas.backgroundImage = null;
            this.canvas.backgroundColor = mode;
        }
        this.canvas.requestRenderAll();
    },

    _setCheckerBackground: function() {
        // Create a checkerboard pattern
        var size = 20;
        var patternCanvas = document.createElement('canvas');
        patternCanvas.width = size * 2;
        patternCanvas.height = size * 2;
        var ctx = patternCanvas.getContext('2d');
        ctx.fillStyle = '#cccccc';
        ctx.fillRect(0, 0, size * 2, size * 2);
        ctx.fillStyle = '#999999';
        ctx.fillRect(0, 0, size, size);
        ctx.fillRect(size, size, size, size);

        var pattern = new fabric.Pattern({
            source: patternCanvas,
            repeat: 'repeat'
        });
        this.canvas.backgroundColor = pattern;
        this.canvas.backgroundImage = null;
    },

    _setGridBackground: function() {
        // Create a 50px grid pattern
        var size = 50;
        var patternCanvas = document.createElement('canvas');
        patternCanvas.width = size;
        patternCanvas.height = size;
        var ctx = patternCanvas.getContext('2d');
        ctx.fillStyle = '#333333';
        ctx.fillRect(0, 0, size, size);
        ctx.strokeStyle = '#555555';
        ctx.lineWidth = 0.5;
        ctx.beginPath();
        ctx.moveTo(size, 0);
        ctx.lineTo(size, size);
        ctx.moveTo(0, size);
        ctx.lineTo(size, size);
        ctx.stroke();

        var pattern = new fabric.Pattern({
            source: patternCanvas,
            repeat: 'repeat'
        });
        this.canvas.backgroundColor = pattern;
        this.canvas.backgroundImage = null;
    },

    // === Crop Mode ===
    _cropMode: false,
    _cropTarget: null,
    _cropOffsets: null,  // {top, bottom, left, right}

    /**
     * Enter or exit crop mode on the currently selected fragment.
     * In crop mode, movement/rotation are locked, edge handles become crop
     * handles (scaling events are intercepted and converted to cropEdge calls),
     * and the border turns red-dashed. Arrow keys crop edges; Enter confirms,
     * Escape reverts.
     * @param {boolean} enable - True to enter crop mode, false to exit.
     * @returns {boolean} Whether crop mode is now active.
     */
    toggleCropMode: function(enable) {
        if (enable) {
            var active = this.canvas.getActiveObject();
            if (!active || !active._fragmentKey) return false;
            this._cropMode = true;
            this._cropTarget = active;
            // Edges are measured against the FULL picture, so a fragment
            // cropped before can be opened up again; Revert goes back to the
            // crop this session started from.
            var cropEl = (typeof active.getElement === 'function') ? active.getElement() : null;
            var fullW = (cropEl && (cropEl.naturalWidth || cropEl.width)) || active.width;
            var fullH = (cropEl && (cropEl.naturalHeight || cropEl.height)) || active.height;
            active._originalWidth = fullW;
            active._originalHeight = fullH;
            this._cropSessionStart = {
                cropX: active.cropX || 0, cropY: active.cropY || 0,
                width: active.width, height: active.height,
                left: active.left, top: active.top
            };
            this._cropOffsets = {
                top: active.cropY || 0,
                left: active.cropX || 0,
                right: Math.max(0, fullW - (active.cropX || 0) - active.width),
                bottom: Math.max(0, fullH - (active.cropY || 0) - active.height)
            };
            // Show only edge handles for crop (not corners for resize)
            // Do NOT lock scaling — we intercept scaling events as crop operations
            active.set({
                lockMovementX: true, lockMovementY: true,
                lockRotation: true,
                hasControls: true,
                borderColor: '#ff4444', borderDashArray: [5, 3]
            });
            active.setControlsVisibility({
                mt: true, mb: true, ml: true, mr: true,  // edge handles for crop
                tl: false, tr: false, bl: false, br: false, mtr: false  // no corners/rotation
            });

            // Override scaling to become cropping
            var self = this;
            active._lastScaleX = active.scaleX;
            active._lastScaleY = active.scaleY;
            active._lastWidth = active.width;
            active._lastHeight = active.height;

            this._cropScalingHandler = function(e) {
                if (!self._cropMode || !self._cropTarget) return;
                var obj = e.target || (e.transform && e.transform.target);
                if (obj !== self._cropTarget) return;

                var transform = e.transform;
                if (!transform) return;
                var corner = transform.corner;

                // Compute drag delta in image-space pixels
                var newW = obj.width * obj.scaleX;
                var oldW = obj._lastWidth * obj._lastScaleX;
                var newH = obj.height * obj.scaleY;
                var oldH = obj._lastHeight * obj._lastScaleY;

                // Revert the scale — all changes go through cropEdge
                obj.scaleX = obj._lastScaleX;
                obj.scaleY = obj._lastScaleY;

                // Positive delta = shrunk = crop inward; negative = expanded = un-crop
                var dw = Math.round((oldW - newW) / obj._lastScaleX);
                var dh = Math.round((oldH - newH) / obj._lastScaleY);

                if (corner === 'ml' && Math.abs(dw) > 3) { self.cropEdge('left', dw); }
                else if (corner === 'mr' && Math.abs(dw) > 3) { self.cropEdge('right', dw); }
                else if (corner === 'mt' && Math.abs(dh) > 3) { self.cropEdge('top', dh); }
                else if (corner === 'mb' && Math.abs(dh) > 3) { self.cropEdge('bottom', dh); }

                obj._lastWidth = obj.width;
                obj._lastHeight = obj.height;
            };
            this.canvas.on('object:scaling', this._cropScalingHandler);

            this.canvas.requestRenderAll();
            return true;
        } else {
            if (this._cropScalingHandler) {
                this.canvas.off('object:scaling', this._cropScalingHandler);
                this._cropScalingHandler = null;
            }
            if (this._cropTarget) {
                this._cropTarget.set({
                    lockMovementX: false, lockMovementY: false,
                    lockRotation: false,
                    hasControls: true,
                    borderColor: null, borderDashArray: null
                });
                this._cropTarget.setControlsVisibility({
                    mt: false, mb: false, ml: false, mr: false,
                    tl: true, tr: true, bl: true, br: true, mtr: true
                });
            }
            this._cropMode = false;
            this._cropTarget = null;
            this._cropOffsets = null;
            this._cropSessionStart = null;
            this.canvas.requestRenderAll();
            return false;
        }
    },

    /**
     * Crop a specific edge of the fragment in crop mode.
     * Positive amount crops inward (removes pixels), negative un-crops
     * (restores previously cropped pixels up to the original dimensions).
     * Minimum remaining dimension is 50px.
     * @param {string} edge - Which edge to crop: 'top', 'bottom', 'left', or 'right'.
     * @param {number} [amount=20] - Pixels to crop (positive) or restore (negative).
     */
    cropEdge: function(edge, amount) {
        // Positive amount = crop inward, negative = un-crop (restore)
        if (!this._cropMode || !this._cropTarget) return;
        amount = amount || 20;
        var obj = this._cropTarget;
        var origW = obj._originalWidth || obj.width;
        var origH = obj._originalHeight || obj.height;
        var cropX = obj.cropX || 0;
        var cropY = obj.cropY || 0;
        var w = obj.width;
        var h = obj.height;

        if (edge === 'top') {
            var newCropY = Math.max(0, Math.min(cropY + amount, cropY + h - 50));
            var delta = newCropY - cropY;
            if (delta !== 0) {
                obj.set({ cropY: newCropY, height: h - delta });
                this._cropOffsets.top += delta;
            }
        } else if (edge === 'bottom') {
            // Max we can crop: current height - 50. Un-crop limited by original.
            var maxH = origH - (obj.cropY || 0) - this._cropOffsets.bottom;
            var newBottom = Math.max(0, Math.min(this._cropOffsets.bottom + amount, origH - (obj.cropY || 0) - 50));
            var delta = newBottom - this._cropOffsets.bottom;
            if (delta !== 0) {
                obj.set({ height: h - delta });
                this._cropOffsets.bottom = newBottom;
            }
        } else if (edge === 'left') {
            var newCropX = Math.max(0, Math.min(cropX + amount, cropX + w - 50));
            var delta = newCropX - cropX;
            if (delta !== 0) {
                obj.set({ cropX: newCropX, width: w - delta });
                this._cropOffsets.left += delta;
            }
        } else if (edge === 'right') {
            var newRight = Math.max(0, Math.min(this._cropOffsets.right + amount, origW - (obj.cropX || 0) - 50));
            var delta = newRight - this._cropOffsets.right;
            if (delta !== 0) {
                obj.set({ width: w - delta });
                this._cropOffsets.right = newRight;
            }
        }
        obj.setCoords();
        this.canvas.requestRenderAll();
    },

    /**
     * Confirm the current crop, making it permanent.
     * Clears the original dimension references so cropRevert can no longer
     * undo, then exits crop mode.
     */
    cropConfirm: function() {
        if (!this._cropTarget) return;
        var key = this._cropTarget._fragmentKey || null;
        this._cropTarget._originalWidth = null;
        this._cropTarget._originalHeight = null;
        this.toggleCropMode(false);
        this._emitEvent('puzzle-object-modified', { key: key });
    },

    /**
     * Revert all crop changes on the current fragment, restoring original
     * dimensions and crop offsets, then exit crop mode.
     */
    cropRevert: function() {
        if (!this._cropTarget) return;
        var obj = this._cropTarget;
        var start = this._cropSessionStart;
        if (start) {
            // With its corner too: dragging the left or top handle moves it.
            obj.set({
                width: start.width, height: start.height, cropX: start.cropX, cropY: start.cropY,
                left: start.left, top: start.top
            });
            obj._originalWidth = null;
            obj._originalHeight = null;
            obj.setCoords();
        }
        this.toggleCropMode(false);
    },

    /**
     * Navigate each selected fragment to its recto/verso counterpart.
     * Even-indexed folios (0, 2, 4...) are recto; odd (1, 3, 5...) are verso.
     * Toggles each selected fragment to the opposite side by calling
     * navigateFolio with +1 or -1.
     */
    flipRectoVerso: function() {
        var self = this;
        var active = this.canvas.getActiveObjects();
        if (!active || active.length === 0) return;
        active.forEach(function(obj) {
            var key = obj._fragmentKey;
            if (!key) return;
            var data = self.folioData[key];
            if (!data || data.folios.length < 2) return;
            var ci = data.currentIndex;
            var newIdx = (ci % 2 === 0) ? Math.min(ci + 1, data.folios.length - 1) : Math.max(ci - 1, 0);
            if (newIdx !== ci) {
                self.navigateFolio(key, newIdx - ci);
            }
        });
    },

    /**
     * Flip the entire puzzle arrangement for verso viewing.
     * Mirrors all fragment positions horizontally around the group center axis,
     * negates rotation angles, and navigates each fragment to its recto/verso
     * counterpart image. This simulates turning over the assembled join.
     */
    flipAllPuzzle: function() {
        var self = this;
        var keys = Object.keys(this.fragments);
        if (keys.length === 0) return;
        if (this.canvas && typeof this.canvas.discardActiveObject === 'function') {
            this.canvas.discardActiveObject();
        }

        // 1. Snapshot visual centers BEFORE any changes
        var snapshots = {};
        var allCx = [];
        keys.forEach(function(key) {
            var obj = self.fragments[key];
            if (!obj) return;
            var cp = obj.getCenterPoint();
            snapshots[key] = { cx: cp.x, cy: cp.y, origAngle: obj.angle || 0 };
            allCx.push(cp.x);
        });

        // 2. Compute mirror axis
        var axisX = (Math.min.apply(null, allCx) + Math.max.apply(null, allCx)) / 2;

        // 3. Compute mirrored positions and new angles
        keys.forEach(function(key) {
            var s = snapshots[key];
            if (!s) return;
            s.mirroredCx = 2 * axisX - s.cx;
            s.newAngle = (360 - s.origAngle) % 360;
        });

        // 4. Apply mirror + angle to the objects on the canvas now. A picture
        //    of the other side that arrives later takes its place from the
        //    object it replaces (_swapFragmentImage), so flipping again before
        //    it arrives stays consistent.
        keys.forEach(function(key) {
            var obj = self.fragments[key];
            var s = snapshots[key];
            if (!obj || !s) return;

            var change = { angle: s.newAngle };
            s.direction = 0;
            if (obj._standIn) {
                // Shown mirrored in place of a side there was no picture
                // of: flipping back shows it as it is again.
                change.flipX = !obj.flipX;
                obj._standIn = false;
            } else {
                var data = self.folioData[key];
                var ci = data ? data.currentIndex : 0;
                var otherIdx = (ci % 2 === 0) ? ci + 1 : ci - 1;
                var hasOtherSide = !!(data && data.folios && otherIdx >= 0 && otherIdx < data.folios.length);
                if (hasOtherSide) {
                    s.direction = otherIdx - ci;
                } else {
                    // No picture of the other side (or its list of sides has
                    // not arrived): show this one mirrored, so its outline
                    // still fits its neighbours in the flipped puzzle.
                    change.flipX = !obj.flipX;
                    obj._standIn = true;
                }
            }
            obj.set(change);
            if (typeof obj.setPositionByOrigin === 'function') {
                var pt = (typeof fabric.Point === 'function')
                    ? new fabric.Point(s.mirroredCx, s.cy)
                    : { x: s.mirroredCx, y: s.cy };
                obj.setPositionByOrigin(pt, 'center', 'center');
            }
            obj.setCoords();
        });
        this.canvas.requestRenderAll();

        // 5. Navigate each fragment to recto/verso counterpart
        keys.forEach(function(key) {
            var s = snapshots[key];
            if (s && s.direction) {
                self.navigateFolio(key, s.direction, { standInOnFailure: true });
            }
        });
        // The new places are an edit. While other sides are still on their
        // way the canvas is half flipped and must not be saved: the last
        // picture to answer reports the edit (_swapEnded).
        if (!this.isBusy()) {
            this._emitEvent('puzzle-object-modified', { key: null });
        }
    },

    setSelectedScale: function(scale) {
        var active = this.canvas.getActiveObject();
        if (active) {
            active.set({ scaleX: scale, scaleY: scale });
            active.setCoords();         // its handles are at its corners
            this.canvas.requestRenderAll();
        }
    },

    setSelectedRotation: function(degrees) {
        var active = this.canvas.getActiveObject();
        if (active) {
            active.rotate(degrees);
            active.setCoords();
            this.canvas.requestRenderAll();
        }
    },

    /**
     * Zoom and pan the canvas viewport to fit all fragment objects within
     * 90% of the visible area. Caps zoom at 3x to avoid over-magnification.
     * Excludes placeholder text objects.
     */
    bringForward: function() {
        if (!this.canvas) return;
        var active = this.canvas.getActiveObject();
        if (active) {
            this.canvas.bringObjectForward(active);
            this.canvas.requestRenderAll();
        }
    },

    sendBackward: function() {
        if (!this.canvas) return;
        var active = this.canvas.getActiveObject();
        if (active) {
            this.canvas.sendObjectBackwards(active);
            this.canvas.requestRenderAll();
        }
    },

    fitAll: function() {
        if (!this.canvas) return;
        var objects = this.canvas.getObjects().filter(function(o) { return !o._isPlaceholder; });
        if (objects.length === 0) return;

        // Calculate bounding box of all objects
        var minX = Infinity, minY = Infinity, maxX = -Infinity, maxY = -Infinity;
        objects.forEach(function(obj) {
            var bounds = obj.getBoundingRect();
            minX = Math.min(minX, bounds.left);
            minY = Math.min(minY, bounds.top);
            maxX = Math.max(maxX, bounds.left + bounds.width);
            maxY = Math.max(maxY, bounds.top + bounds.height);
        });

        var groupWidth = maxX - minX;
        var groupHeight = maxY - minY;
        var canvasWidth = this.canvas.getWidth();
        var canvasHeight = this.canvas.getHeight();

        var zoom = Math.min(
            (canvasWidth * 0.9) / groupWidth,
            (canvasHeight * 0.9) / groupHeight,
            3  // max zoom
        );

        // Center the view
        var centerX = (minX + maxX) / 2;
        var centerY = (minY + maxY) / 2;

        // Set whole, not written into: setting it is what moves the selected fragment's handles too.
        this.canvas.setViewportTransform([zoom, 0, 0, zoom,
            canvasWidth / 2 - centerX * zoom, canvasHeight / 2 - centerY * zoom]);
        this.canvas.requestRenderAll();
    },

    /**
     * Serialize the spatial state of all fragments to a JSON string.
     * Captures position (x, y), rotation, scale (scaleX, scaleY), and
     * flip state (flipH, flipV) for each fragment key.
     * @returns {string} JSON string of fragment spatial states.
     */
    getState: function() {
        var stateObj = {};
        for (var key in this.fragments) {
            var obj = this.fragments[key];
            var el = (typeof obj.getElement === 'function') ? obj.getElement() : null;
            var center = (typeof obj.getCenterPoint === 'function')
                ? obj.getCenterPoint()
                : {
                    x: (obj.left || 0) + ((obj.width || 0) * (obj.scaleX || 1) / 2),
                    y: (obj.top || 0) + ((obj.height || 0) * (obj.scaleY || 1) / 2)
                };
            var own = obj;
            if (obj.group) {
                // Selected with others, its numbers are within the selection: those it has on the canvas.
                var whole = fabric.util.qrDecompose(obj.calcTransformMatrix());
                own = { angle: whole.angle, scaleX: whole.scaleX, scaleY: Math.abs(whole.scaleY), flipY: whole.scaleY < 0 };
            }
            stateObj[key] = {
                x: obj.left,
                y: obj.top,
                centerX: center.x,
                centerY: center.y,
                rotation: own.angle || 0,
                scaleX: own.scaleX || 1,
                scaleY: own.scaleY || 1,
                flipH: !!own.flipX,
                flipV: !!own.flipY,
                naturalWidth: obj.width || 800,
                naturalHeight: obj.height || 800,
                unscaledWidth: obj.width || 800,
                unscaledHeight: obj.height || 800,
                imageWidth: (el && (el.naturalWidth || el.width)) || 0,
            };
        }
        return JSON.stringify(stateObj);
    },

    restoreState: function(stateJson) {
        if (!stateJson) return;
        try {
            var parsed = typeof stateJson === 'string' ? JSON.parse(stateJson) : stateJson;
            for (var key in parsed) {
                if (this.fragments[key]) {
                    var s = parsed[key];
                    var obj = this.fragments[key];
                    obj.set({
                        angle: s.rotation || 0,
                        scaleX: s.scaleX || 1,
                        scaleY: s.scaleY || 1,
                        flipX: !!s.flipH,
                        flipY: !!s.flipV,
                    });
                    if (typeof obj.setPositionByOrigin === 'function' &&
                        s.centerX !== undefined && s.centerY !== undefined) {
                        var pt = (typeof fabric.Point === 'function')
                            ? new fabric.Point(s.centerX, s.centerY)
                            : { x: s.centerX, y: s.centerY };
                        obj.setPositionByOrigin(pt, 'center', 'center');
                    } else {
                        obj.set({
                            left: s.x,
                            top: s.y,
                        });
                    }
                    obj.setCoords();
                }
            }
            this.canvas.requestRenderAll();
        } catch(e) {
            console.error('Failed to restore puzzle state:', e);
        }
    },

    toggleSelectedBg: function() {
        var active = this.canvas.getActiveObject();
        if (active) this._toggleFragmentBg(active);
    },

    setSelectedOriginal: function(showOriginal) {
        if (!this.canvas) return;
        var active = this.canvas.getActiveObject();
        if (!active || !active._fragmentMeta) return;
        var processed = active._fragmentMeta.processed !== false;
        var desiredProcessed = !showOriginal;
        if (processed !== desiredProcessed) {
            this._toggleFragmentBg(active);
        }
    },

    /**
     * Reload a fragment's image in-place, preserving its position, rotation,
     * scale, and flip state. Used when toggling background removal or
     * changing the threshold.
     * @param {string} key - Fragment key to reload.
     * @param {string} newUrl - New image URL to load.
     * @param {Object} [newMeta] - Updated metadata to attach to the fragment.
     */
    _reloadFragment: function(key, newUrl, newMeta) {
        var obj = this.fragments[key];
        if (!obj) return;
        var self = this;
        // WHICH picture this is stays what the canvas shows now; the caller
        // only says how it is to be processed. (A caller that waited before
        // calling may name a folio the fragment has since left.)
        var m = Object.assign({}, obj._fragmentMeta || {});
        if (newMeta) {
            ['threshold', 'processed', 'size'].forEach(function(field) {
                if (newMeta[field] !== undefined) m[field] = newMeta[field];
            });
        }
        var seq = this._nextLoadSeq(key);
        var generation = this._generation;
        // This takes the place of a folio change still on its way, so the
        // folio wanted is again the one shown.
        var data = this.folioData[key];
        if (data && typeof obj._folioIndex === 'number') data.currentIndex = obj._folioIndex;

        this._swapsInFlight += 1;
        this._swapEpoch += 1;
        (async function() {
            try {
                var result = await self._loadImageWithFallbacks(m.fl_id, m, key);
                if (self._isStaleLoad(key, seq, generation)) return;
                var htmlImg = await self._loadHtmlImage(result);
                if (self._isStaleLoad(key, seq, generation) || !self.fragments[key]) return;
                if (!htmlImg) {
                    console.error('Reload failed:', key);
                    return;
                }
                var folioIndex = self.fragments[key]._folioIndex;
                var img = self._swapFragmentImage(key, htmlImg, result, m, 'keep');
                if (img) {
                    img._folioIndex = folioIndex;
                    self._emitEvent('puzzle-fragment-meta', {
                        key: key,
                        meta: img._fragmentMeta || null
                    });
                }
            } catch (err) {
                console.error('Failed to rebuild fragment:', key, err);
            } finally {
                self._swapEnded();
            }
        })();
    },

    /**
     * Toggle background removal on a specific fragment.
     * Switches between processed (transparent background) and original
     * (full IIIF image) by reloading via _reloadFragment with the
     * flipped 'processed' flag.
     * @param {fabric.Image} target - The Fabric image object to toggle.
     */
    clearAll: function() {
        // Also the fragments queued before the canvas existed (Fabric still
        // loading): they belong to the canvas being cleared.
        this._pendingAdds = [];
        if (!this.canvas) return;
        if (this._cropMode) this.toggleCropMode(false);
        // Everything goes: the fragments, and the "Loading..." texts of
        // pictures still on their way, which are dropped when they arrive.
        var canvas = this.canvas;
        canvas.getObjects().slice().forEach(function(obj) { canvas.remove(obj); });
        this._generation += 1;
        this._loadSeq = {};
        this._folioRequests = {};
        this.fragments = {};
        this.folioData = {};
        if (typeof this.canvas.discardActiveObject === 'function') {
            this.canvas.discardActiveObject();
        }
        this.canvas.setViewportTransform([1, 0, 0, 1, 0, 0]);
        this.canvas.requestRenderAll();
        this._emitEvent('puzzle-clear', {});
    },

    /**
     * Save the puzzle as a PNG, drawn from the canvas itself: every fragment
     * as it is shown (place, crop, flip, stacking order), on white, with the
     * shelfmark banner below. Nothing is fetched again, so a picture that
     * reached the canvas through the extension is in the file too.
     * @returns {Promise<string>} 'ok', 'empty', or 'tainted' when a picture
     *     shown straight from a library (no background removal) stops the
     *     browser from reading the canvas.
     */
    exportPng: async function(title, filename) {
        if (!this.canvas) return 'empty';
        var canvas = this.canvas;
        var isFragment = function(o) { return !!o._fragmentKey; };
        var objects = canvas.getObjects().filter(isFragment);
        if (objects.length === 0) return 'empty';
        // Nothing of the editing state is touched (a crop in progress, the
        // selection): Fabric draws no borders or handles into the file.
        var run = ++this._exportRun;

        var minX = Infinity, minY = Infinity, maxX = -Infinity, maxY = -Infinity;
        var minScale = Infinity;
        objects.forEach(function(obj) {
            obj.setCoords();
            var b = obj.getBoundingRect();
            minX = Math.min(minX, b.left);
            minY = Math.min(minY, b.top);
            maxX = Math.max(maxX, b.left + b.width);
            maxY = Math.max(maxY, b.top + b.height);
            minScale = Math.min(minScale, Math.abs(obj.scaleX || 1), Math.abs(obj.scaleY || 1));
        });
        var margin = 20;
        var left = Math.floor(minX) - margin;
        var top = Math.floor(minY) - margin;
        var width = Math.ceil(maxX - minX) + margin * 2;
        var height = Math.ceil(maxY - minY) + margin * 2;
        // One canvas unit per picture pixel of the most reduced fragment
        // (none loses detail), within what a browser canvas can hold.
        var multiplier = Math.min(4, Math.max(1, 1 / (minScale || 1)));
        var MAX_SIDE = 8000;
        if (Math.max(width, height) * multiplier > MAX_SIDE) {
            multiplier = MAX_SIDE / Math.max(width, height);
        }

        // toCanvasElement changes these on the live canvas and puts them back
        // itself only when drawing does not throw.
        var saved = {
            viewport: canvas.viewportTransform.slice(),
            background: canvas.backgroundColor,
            width: canvas.width,
            height: canvas.height,
            retina: canvas.enableRetinaScaling,
            skipControls: canvas.skipControlsDrawing
        };
        var drawn;
        try {
            canvas.setViewportTransform([1, 0, 0, 1, 0, 0]);
            canvas.backgroundColor = '';
            drawn = canvas.toCanvasElement(multiplier, {
                left: left, top: top, width: width, height: height, filter: isFragment
            });
        } catch (e) {
            console.error('Puzzle export: drawing failed:', e);
            drawn = null;
        } finally {
            canvas.backgroundColor = saved.background;
            canvas.enableRetinaScaling = saved.retina;
            canvas.skipControlsDrawing = saved.skipControls;
            if (canvas.width !== saved.width || canvas.height !== saved.height) {
                canvas.setDimensions({ width: saved.width, height: saved.height });
            }
            canvas.setViewportTransform(saved.viewport);
            canvas.requestRenderAll();
        }
        if (!drawn) return 'failed';
        if (this.trueSize) drawn = this.trueSize.withBar(drawn, multiplier);

        // Banner (the same three rows as the desktop export).
        var W = drawn.width;
        var s = Math.max(0.6, W / 800);
        var pad = Math.round(14 * s);
        var gap = Math.round(5 * s);
        var fontShelf = Math.round(18 * s) + 'px Arial, sans-serif';
        var fontAttr = Math.round(14 * s) + 'px Arial, sans-serif';
        var fontUrl = Math.round(12 * s) + 'px Arial, sans-serif';
        var measure = document.createElement('canvas').getContext('2d');
        measure.font = fontShelf;
        var lines = [];
        var current = '';
        String(title || '').split(' + ').forEach(function(part) {
            var candidate = current ? current + ' + ' + part : part;
            if (current && measure.measureText(candidate).width > W - pad * 2) {
                lines.push(current);
                current = part;
            } else {
                current = candidate;
            }
        });
        if (current) lines.push(current);
        var rows = lines.map(function(t) { return { text: t, font: fontShelf, px: Math.round(18 * s), color: '#505050' }; });
        rows.push({ text: 'Created by Dicta Genizah Search', font: fontAttr, px: Math.round(14 * s), color: '#505050' });
        rows.push({ text: 'www.GenizahSearch.com', font: fontUrl, px: Math.round(12 * s), color: '#787878' });
        var bannerH = pad * 2 - gap;
        rows.forEach(function(r) { bannerH += r.px + gap; });

        var out = document.createElement('canvas');
        out.width = W;
        out.height = drawn.height + bannerH;
        var ctx = out.getContext('2d');
        ctx.fillStyle = '#ffffff';
        ctx.fillRect(0, 0, out.width, out.height);
        ctx.drawImage(drawn, 0, 0);
        ctx.fillStyle = '#f0f0f0';
        ctx.fillRect(0, drawn.height, W, bannerH);
        ctx.fillStyle = '#d2d2d2';
        ctx.fillRect(0, drawn.height, W, 1);
        ctx.textAlign = 'center';
        ctx.textBaseline = 'top';
        ctx.direction = 'ltr';
        var y = drawn.height + pad;
        rows.forEach(function(r) {
            ctx.font = r.font;
            ctx.fillStyle = r.color;
            ctx.fillText(r.text, W / 2, y);
            y += r.px + gap;
        });

        var blob;
        try {
            blob = await new Promise(function(resolve, reject) {
                try { out.toBlob(resolve, 'image/png'); } catch (e) { reject(e); }
            });
        } catch (e) {
            console.warn('Puzzle export: the canvas cannot be read:', e);
            return 'tainted';
        }
        if (!blob) return 'tainted';
        // The page gave up waiting and made the file another way meanwhile.
        if (run !== this._exportRun) return 'cancelled';
        var url = URL.createObjectURL(blob);
        var link = document.createElement('a');
        link.href = url;
        link.download = filename || 'puzzle.png';
        document.body.appendChild(link);
        link.click();
        link.remove();
        setTimeout(function() { URL.revokeObjectURL(url); }, 60000);
        return 'ok';
    },

    /**
     * Full screen: the puzzle (toolbars and canvas) covers the whole window,
     * and the browser's own full screen is asked for where it is allowed.
     * Dialogs, menus and notices still show above it. Escape leaves both.
     * @returns {boolean} Whether full screen is now on.
     */
    toggleFullscreen: function(enable) {
        var body = document.body;
        var on = (typeof enable === 'boolean') ? enable : !body.classList.contains('puzzle-fullscreen');
        var self = this;
        if (!this._fullscreenChangeHandler) {
            this._fullscreenChangeHandler = function() {
                // Left the browser's full screen (Escape): leave ours too.
                if (!document.fullscreenElement && self._fullscreenAsked) {
                    self._fullscreenAsked = false;
                    self.toggleFullscreen(false);
                }
            };
            document.addEventListener('fullscreenchange', this._fullscreenChangeHandler);
        }
        body.classList.toggle('puzzle-fullscreen', on);
        try {
            if (on && !document.fullscreenElement && document.documentElement.requestFullscreen) {
                document.documentElement.requestFullscreen().then(function() {
                    self._fullscreenAsked = true;
                }).catch(function() {});
            } else if (!on && document.fullscreenElement && self._fullscreenAsked) {
                self._fullscreenAsked = false;
                document.exitFullscreen().catch(function() {});
            }
        } catch (e) { /* the window-filling layout works without it */ }
        var refit = function() {
            if (self._resizeHandler) self._resizeHandler();
            self.fitAll();
        };
        setTimeout(refit, 60);
        setTimeout(refit, 400);
        this._emitEvent('puzzle-fullscreen', { on: on });
        return on;
    },

    getCropState: function() {
        var cropState = {};
        for (var key in this.fragments) {
            var obj = this.fragments[key];
            // cropConfirm clears _originalWidth, so a confirmed crop is
            // measured against the full image (the element Fabric draws from).
            var el = (typeof obj.getElement === 'function') ? obj.getElement() : null;
            var fullW = (el && (el.naturalWidth || el.width)) || obj._originalWidth || 0;
            var fullH = (el && (el.naturalHeight || el.height)) || obj._originalHeight || 0;
            if (fullW && fullH && (
                (obj.cropX || 0) > 0 || (obj.cropY || 0) > 0 ||
                obj.width < fullW || obj.height < fullH
            )) {
                cropState[key] = {
                    cropX: obj.cropX || 0,
                    cropY: obj.cropY || 0,
                    width: obj.width,
                    height: obj.height,
                    originalWidth: fullW,
                    originalHeight: fullH
                };
            }
        }
        return JSON.stringify(cropState);
    },

    _toggleFragmentBg: function(target) {
        if (!target || !target._fragmentKey) return;
        var meta = target._fragmentMeta;
        if (!meta) return;

        var isProcessed = meta.processed !== false;
        var newProcessed = !isProcessed;
        var url = '/api/puzzle_image?fl_id=' + meta.fl_id +
                  '&threshold=' + (meta.threshold || 30) +
                  '&size=' + (meta.size || 800) +
                  '&processed=' + newProcessed +
                  '&is_cul=' + (meta.is_cul || false);
        var newMeta = Object.assign({}, meta, { processed: newProcessed });
        this._reloadFragment(target._fragmentKey, url, newMeta);
    }
};

// Auto-initialize canvas after Fabric.js CDN loads.
// This is independent of Python init_canvas — ensures the canvas works even if
// the NiceGUI async context is lost (slot stack empty error).
(function tryAutoInit(attempts) {
    if (typeof fabric !== "undefined") {
        // Wait for the canvas DOM element to appear (NiceGUI renders it slightly after scripts)
        var el = document.getElementById("puzzleCanvas");
        if (el) {
            if (!window.puzzleCanvas.canvas) {
                console.log("Auto-initializing puzzle canvas (Fabric.js ready)");
                window.puzzleCanvas.init("puzzleCanvas");
            }
        } else if (attempts < 50) {
            setTimeout(function() { tryAutoInit(attempts + 1); }, 200);
        }
    } else if (attempts < 50) {
        setTimeout(function() { tryAutoInit(attempts + 1); }, 200);
    } else {
        console.error("Fabric.js failed to load after 10s");
    }
})(0);
</script>
'''

# The Puzzle's Back button (.puzzle-back) shows when the reader came from another page of this site and the
# tab has a page to go back to; an attribute, not a style or a class, so that a redraw keeps it.
_BACK_SHOWN_JS = '''(function () {
    try {
        var from = document.referrer ? new URL(document.referrer) : null;
        if (!from || from.origin !== location.origin || from.pathname === location.pathname || history.length < 2) return;
        document.querySelectorAll('.puzzle-back').forEach(function (b) { b.setAttribute('data-back', ''); });
    } catch (e) { /* no way back shown */ }
})()'''

# Context menu styles
PUZZLE_STYLES = '''
<style>
.puzzle-container {
    display: flex;
    flex-direction: column;
    height: calc(100vh - 80px);
    background: #1a1a1a;
}
/* Full screen (puzzleCanvas.toggleFullscreen): over the page header and
   drawer, under dialogs, menus and notices (Quasar: 6000 and up). */
body.puzzle-fullscreen .puzzle-container {
    position: fixed;
    inset: 0;
    height: 100vh;
    height: 100dvh;
    z-index: 5000;
}
/* The toolbars and the extension's notice keep the height of what they hold; the canvas gives way (owner,
   2026-11-23: with min-height 32px a toolbar shrank to 32px in a short window and its wrapped lines lay
   over the next row). */
.puzzle-toolbar, #extBannerContainer {
    flex-shrink: 0;
}
.puzzle-back:not([data-back]) {
    display: none !important;
}
.puzzle-toolbar {
    display: flex;
    flex-wrap: wrap;
    gap: 4px;
    padding: 4px 8px;
    background: #2d2d2d;
    border-bottom: 1px solid #444;
    align-items: center;
    min-height: 32px;
    color: #e0e0e0 !important;
}
.puzzle-toolbar * {
    color: #e0e0e0 !important;
}
.puzzle-toolbar .q-btn {
    color: #90caf9 !important;
}
.puzzle-toolbar .q-field__native,
.puzzle-toolbar .q-field__input,
.puzzle-toolbar input {
    color: #e0e0e0 !important;
}
.puzzle-toolbar .q-checkbox__label {
    color: #e0e0e0 !important;
}
.puzzle-toolbar .q-field__control {
    background: rgba(255,255,255,0.1) !important;
}
.puzzle-toolbar .q-field--outlined .q-field__control:before {
    border-color: #666 !important;
}
.puzzle-toolbar .q-field__native::placeholder {
    color: #999 !important;
}
.puzzle-toolbar .q-input {
    max-width: 220px;
}
.puzzle-toolbar .q-slider {
    padding: 0;
    margin: 0;
}
.puzzle-canvas-wrap {
    flex: 1;
    /* The column does not stretch its children: without this the area stays
       as wide as the canvas inside it, and never grows with the window. */
    width: 100%;
    align-self: stretch;
    position: relative;
    overflow: hidden;
    min-height: 240px;
}
.puzzle-canvas-wrap canvas {
    display: block;
}
.puzzle-slider-group {
    display: flex;
    align-items: center;
    gap: 4px;
}
.puzzle-slider-group .q-slider {
    min-width: 120px;
}
</style>
'''


def _resolve_folios(sys_id: str, suffix: int = 1) -> list:
    """Resolve folio list from NLI IIIF manifest, or images_ext for non-NLI libraries.

    Tries NLI IIIF manifest first. Falls back to enrich_metadata images_ext for
    external libraries (Manchester, Oxford, JTS, Cambridge).

    ``suffix``: the volume's manifest (``PNX_MANUSCRIPTS<sys_id>-<suffix>``), for a page of a
    later volume (web/puzzle_add_link.py). Manchester's own list runs through all the volumes,
    so for a later volume it starts at that volume's first canvas, past the earlier volumes'
    pages, as Browse offsets it (web/components/image_resolution.py); another library's list
    is indexed as Browse indexes it.

    Args:
        sys_id: NLI system number (e.g. '990001234560205171').

    Returns:
        List of dicts with 'fl_id', 'label', and optionally 'image_url',
        'page_index', 'external_provider' for non-NLI folios.
        Empty list if resolution fails.
    """
    import re as _re
    import requests as _requests
    from shared.puzzle_image_service import RedirectNotFollowed, get_with_checked_redirects

    # Another library's own images, where the puzzle shows those (web/puzzle_folios.py).
    meta_data = None
    try:
        if state.meta_mgr:
            meta_data = state.meta_mgr.enrich_metadata(sys_id)
            folios = library_folios(state.meta_mgr, sys_id, meta_data, suffix)
            if folios is not None:
                return folios
    except Exception as e:
        logger.warning(f"_resolve_folios enrich_metadata for {sys_id}: {e}")

    # NLI path: try IIIF manifest for NLI-hosted manuscripts
    # Guarded by shared NLI circuit breaker; bounded timeout.
    # When the breaker is OPEN we skip the NLI fetch entirely and fall through
    # to the images_ext fallback below (still a useful downstream path).
    if not _nli_circuit_is_open():
        try:
            url = f"https://iiif.nli.org.il/IIIFv21/DOCID/PNX_MANUSCRIPTS{sys_id}-{int(suffix or 1)}/manifest"
            headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'}
            # Env-driven (connect, read) tuple — 5s default for JSON manifest.
            # NLI_IIIF_READ_TIMEOUT (not NLI_IMAGE_READ_TIMEOUT) because the response is JSON.
            # Each redirect hop is checked against the library hosts: the FL ids
            # found here name the images the puzzle loads and caches.
            resp = get_with_checked_redirects(
                url,
                headers=headers,
                timeout=(NLI_CONNECT_TIMEOUT, NLI_IIIF_READ_TIMEOUT),
            )
            if resp.status_code == 200:
                data = resp.json()
                fl_ids = []
                if 'sequences' in data and data['sequences']:
                    for canvas in data['sequences'][0].get('canvases', []):
                        images = canvas.get('images', [])
                        if images:
                            resource = images[0].get('resource', {})
                            service = resource.get('service', {})
                            service_id = service.get('@id', '')
                            m = _re.search(r'/FL(\d+)', service_id)
                            if m:
                                fl_ids.append(m.group(1))
                if fl_ids:
                    _nli_record_success(path='puzzle_resolve_folios')
                    return [
                        {'fl_id': fid, 'label': f'{(i // 2) + 1}{"r" if i % 2 == 0 else "v"}'}
                        for i, fid in enumerate(fl_ids)
                    ]
                # 200 but no fl_ids -> fall through to images_ext fallback (no breaker increment)
            elif resp.status_code == 429:
                _nli_record_failure(failure_type='429', path='puzzle_resolve_folios')
                logger.warning(f"NLI manifest 429 for {sys_id}")
            elif 500 <= resp.status_code < 600:
                _nli_record_failure(failure_type='5xx', path='puzzle_resolve_folios')
                logger.warning(f"NLI manifest {resp.status_code} for {sys_id}")
            # 404 / other -> fall through to images_ext fallback (no breaker increment)
        except RedirectNotFollowed as e:
            # A redirect off the library hosts: handled as a 404 (no breaker increment).
            logger.warning(f"NLI manifest redirect not followed for {sys_id}: {e}")
        except _requests.exceptions.Timeout as e:
            logger.error(f"NLI manifest timeout for {sys_id}: {e}")
            _nli_record_failure(failure_type='timeout', path='puzzle_resolve_folios')
        except _requests.exceptions.ConnectionError as e:
            logger.error(f"NLI manifest connection error for {sys_id}: {e}")
            _nli_record_failure(failure_type='connection_error', path='puzzle_resolve_folios')
        except Exception as e:
            # Catch-all for JSON decode / data structure errors. These are code-level
            # issues (malformed NLI response, schema drift), NOT upstream outages —
            # do NOT trip the breaker.
            logger.error(f"NLI manifest parse failed for {sys_id}: {e}")
    # else: breaker open -> skip NLI fetch entirely, fall through to images_ext fallback

    # Last fallback: images_ext without external_provider (shouldn't normally happen)
    return folios_of_last_resort(meta_data)


def _folios_and_place(sys_id: str, suffix: int, page: int) -> tuple[list, int]:
    """``_resolve_folios``, and where a page of Browse's is in it (``place_of_page``). BLOCKING."""
    folios = _resolve_folios(sys_id, suffix)
    return folios, place_of_page(state.meta_mgr, sys_id, page, folios)


def _beside_missing(state: dict) -> dict:
    """The canvas's state to be kept beside a saved fragment that is not drawn: as the others stood without the
    resizes of all together, which that one did not go through (web/static/js/puzzle_true_size.js)."""
    return {key: {**one, **(one.get('opened') or {})} for key, one in state.items()}


def _refresh_image_ids(fragments, browser_key=None) -> int:
    """Give saved fragments whose NLI id NLI no longer knows the id at their page now
    (shared/puzzle_image_ids.py, GS-318), and those with Manchester's image its place in the list now.
    BLOCKING: run it off the event loop, with the visitor's ``browser_key`` read on it (their own
    cached images count). The number changed."""
    from shared.library_images import places_now
    from shared.puzzle_image_ids import refresh_fragment_ids
    fragments = list(fragments)
    return len(places_now(fragments)) + len(refresh_fragment_ids(fragments, state.searcher, browser_key=browser_key))


async def _found_again(fragments) -> int:
    """``_refresh_image_ids`` in a worker thread, the visitor's browser key read here, on the
    event loop. The number of fragments given their id now."""
    from web.puzzle_image_access import browser_key_for_page
    return await run.io_bound(_refresh_image_ids, fragments, browser_key_for_page())


def _canvas_claim(doc_state: dict, openings: int = 0):
    """A check that the canvas is still the caller's, for one that waits (on NLI, on the
    browser): False once a document is asked to open beyond the caller's own ``openings``
    (the ``load_document`` calls it makes itself), or the canvas is replaced (New Puzzle,
    another document opened). The later one has the canvas."""
    request, epoch = doc_state['open_request'] + openings, doc_state['canvas_epoch']
    return lambda: doc_state['open_request'] == request and doc_state['canvas_epoch'] == epoch


def _opening(doc_state: dict):
    """Count a document asked to open (``doc_state['open_request']``); the claim on the canvas
    for it (``_canvas_claim``)."""
    doc_state['open_request'] += 1
    return _canvas_claim(doc_state)


async def _clear_canvas(doc_state: dict) -> bool:
    """Ask the browser to clear the canvas. False when, while it did, a later opening or New
    Puzzle took the canvas (its claim taken after the caller's own epoch bump)."""
    has_canvas = _canvas_claim(doc_state)
    await ui.run_javascript('window.puzzleCanvas.clearAll()')
    return has_canvas()


async def _tab_found_again(saved_meta, has_canvas):
    """The tab's fragments with their ids from before NLI renumbered found again (GS-318), and
    written back to the tab when any was; looked up on plain copies, in a worker thread. None
    when a later opening or New Puzzle took the canvas meanwhile (``has_canvas``)."""
    if not (saved_meta and isinstance(saved_meta, dict)):
        return saved_meta if has_canvas() else None
    copies = {k: dict(v) for k, v in saved_meta.items() if isinstance(v, dict)}
    refound = await _found_again(list(copies.values()))
    if not has_canvas():
        return None
    if refound:
        _put_in_tab('puzzle_fragments', copies)
    return copies


def _put_in_tab(key: str, value) -> None:
    """Write the tab's storage, if the tab still has it."""
    try:
        app.storage.tab[key] = value
    except RuntimeError:
        pass


def _invalidate_and_refetch(fl_id: str, new_threshold: float):
    """Pre-fetch the processed image at a new threshold.

    Called when the user adjusts the background removal threshold slider.
    Every threshold has its own cache file, so nothing already cached is
    removed: other thresholds, sizes and the original stay as they are, for
    this visitor and everyone else. Only the new threshold's image is made
    (if it is not cached yet).

    Args:
        fl_id: NLI folio leaf identifier.
        new_threshold: New HSV distance threshold for background removal.
    """
    try:
        from shared.puzzle_image_service import get_puzzle_image_service
        service = get_puzzle_image_service()
        # Pre-fetch at new threshold
        service.resolve_fragment_image(fl_id=fl_id, size=800, threshold=new_threshold, processed=True,
                                       web=True)
    except Exception as e:
        logger.error(f"Threshold refetch failed for {fl_id}: {e}")


def _parse_puzzle_event_args(args):
    """Parse CustomEvent payloads dispatched from the puzzle canvas JavaScript.

    NiceGUI delivers CustomEvent args in various forms depending on the
    event source. This normalizes them: extracts 'detail' from wrapper dicts,
    JSON-decodes strings, and passes through dicts/lists unchanged.

    Args:
        args: Raw event arguments from NiceGUI event handler.

    Returns:
        Parsed payload as dict, list, or string.
    """
    payload = args
    if isinstance(payload, dict) and 'detail' in payload:
        payload = payload['detail']
    if isinstance(payload, str):
        try:
            return json.loads(payload)
        except json.JSONDecodeError:
            return payload
    return payload


async def _add_fragment_by_sys_id(sys_id, shelfmark, puzzle_meta, pending_fragment_meta, threshold_slider,
                                  still_wanted=None, room_for=None, pair=0, page=-1):
    """Resolve a manuscript's folios and add the first folio image to the canvas.

    Fetches the NLI IIIF manifest to get FL IDs, determines the appropriate
    background removal threshold (150 for CUL/T-S blue backgrounds, 30 default),
    issues a JavaScript addFragment() call, and registers the fragment in
    pending_fragment_meta for confirmation tracking.

    Args:
        sys_id: Manuscript system number.
        shelfmark: Display shelfmark string (used for CUL detection and notifications).
        puzzle_meta: Dict of confirmed fragment metadata keyed by fragment key.
        pending_fragment_meta: Dict of fragments awaiting JS confirmation.
        threshold_slider: NiceGUI slider widget (unused here, passed for API compat).
        still_wanted: Optional callable asked after the folio lookup (which
            can take seconds): False means the canvas this fragment was meant
            for has been replaced meanwhile, and nothing is added.
        room_for: Optional callable asked with the fragment's key once it is
            known: False means the canvas has no room for it, and nothing is
            added (a key already on the canvas is drawn again in its place).
        pair: 1 or 2 for a fragment of a pair handed over together: on a canvas that has
            nothing else, the first is laid at the right and the second beside it.
        page: The image chosen, as Browse numbers its pages (from 0); -1: the first.

    Returns the fragment's key once its image is sent to the canvas (whose
    ``puzzle-add-result`` then says whether it drew), else None.
    """
    folios, page = await run.io_bound(_folios_and_place, sys_id, 1, page)
    if still_wanted is not None and not still_wanted():
        return
    if not folios:
        ui.notify(tr('No images found'), type='warning')
        return

    first = folios[page if 0 <= page < len(folios) else 0]
    fl_id = first.get('fl_id', '')
    folio_label = first.get('label', '1r')
    image_url = first.get('image_url', '')
    external_provider = first.get('external_provider', '')
    page_index = first.get('page_index', 0)
    key = f"{sys_id},{folio_label}"
    if room_for is not None and not room_for(key):
        return

    threshold = 30.0
    is_cul = False
    skip_bg = False
    if fl_id:
        # NLI path — per-library settings
        lib_code = ''
        if state.meta_mgr:
            lib_code = state.meta_mgr.get_library_for_id(sys_id) or ''
            if lib_code == 'CUL':
                is_cul = True
            elif lib_code == 'Oxford':
                skip_bg = True
        if not is_cul and not skip_bg and shelfmark:
            s = guide_shelfmark(sys_id, shelfmark)
            if s.startswith(('T-S', 'OR.', 'ADD.')):
                is_cul = True
            elif s.startswith(('MS HEB.', 'MS. HEB.')):
                skip_bg = True
        if is_cul:
            threshold = 150.0
        do_processed = not skip_bg
        url = puzzle_image_url(fl_id, threshold, do_processed, is_cul)
        meta = {
            'fl_id': fl_id, 'threshold': threshold,
            'size': 800, 'processed': do_processed,
            'sys_id': sys_id, 'is_cul': is_cul
        }
    elif external_provider:
        # External library path — skip bg removal for Oxford (ink/parchment too similar)
        ext_processed = external_provider != 'oxford'
        # Cambridge CUDL images (Mosseri etc.) have blue conservation mats like CUL T-S
        ext_is_cul = external_provider == 'cambridge'
        ext_threshold = 150.0 if ext_is_cul else threshold
        url = puzzle_ext_image_url(sys_id, page_index, external_provider, ext_threshold, ext_processed, EXT_IMAGE_VERSION)
        meta = {
            'fl_id': '', 'image_url': image_url, 'threshold': ext_threshold, 'size': 800,
            'processed': ext_processed, 'sys_id': sys_id, 'is_cul': ext_is_cul,
            'external_provider': external_provider, 'page_index': page_index
        }
    else:
        ui.notify(tr('No images found'), type='warning')
        return

    frag_offset = len(puzzle_meta) * 50
    if pair:
        meta['pair'] = pair
    ui.run_javascript(add_fragment_js(key, url, 100 + frag_offset, 100 + frag_offset, 0, 1.0, False, False, meta))

    pending_fragment_meta[key] = {
        'sys_id': sys_id,
        'shelfmark': shelfmark,
        'folio_label': folio_label,
        'fl_id': fl_id,
        'threshold': meta.get('threshold', 30.0),
        'processed': meta.get('processed', True),
        'size': 800,
        'image_url': image_url,
        'external_provider': external_provider,
        'page_index': page_index,
    }
    return key


def create_puzzle_page(initial_add: str = None, initial_doc: str = None):
    """Create the Fragment Puzzle page with Fabric.js canvas and toolbar.

    Builds the full puzzle UI: shelfmark input for adding fragments, action
    buttons (delete, flip, crop, background cycle, fit-all), folio navigation
    (prev/next), scale/rotation/threshold sliders, and the Fabric.js canvas.

    Handles session persistence via app.storage.tab: fragment metadata is saved
    to 'puzzle_fragments' and spatial state (positions/rotations) to 'puzzle_state'.
    The canvas is kept in the tab every STATE_SAVE_INTERVAL_S and restored on a
    revisit; an open saved join auto-saves after each edit (schedule_auto_save).

    Listens for JavaScript CustomEvents (puzzle-delete, puzzle-add-result,
    puzzle-fragment-meta, puzzle-selection) to keep Python-side state in sync
    with the Fabric.js canvas.

    Args:
        initial_add: Optional fragment to auto-add on page load. Format is
            'sys_id,fl_id' or just 'sys_id' (first folio resolved automatically).
            Passed via /puzzle?add=... query parameter from entry points.
        initial_doc: Optional document ID to load on page init. Passed via
            /puzzle?doc=... query parameter (used by fork flow and deep links).
    """
    # Add Fabric.js CDN and page-specific styles
    page_client = ui.context.client
    # This browser's own uploaded images are used for its thumbnails, exports
    # and publishing. Resolved here: worker threads have no page context.
    from web.puzzle_image_access import browser_key_for_page
    image_browser_key = browser_key_for_page()
    ui.add_head_html(FABRIC_JS_CDN)
    ui.add_head_html(PUZZLE_STYLES)
    ui.add_body_html(PUZZLE_CANVAS_JS.replace('__EXT_IMAGE_VERSION__', EXT_IMAGE_VERSION))

    # Inject banner texts synchronously (before tryInit WebSocket call)
    # so _updateExtensionBanner() always has the correct language
    is_he = get_language() == 'he'
    _banner_text = 'לחוויית פאזל מיטבית, ובמיוחד להסרת רקע, התקינו את תוסף GenizahSearch Image Helper.' if is_he else 'For the best puzzle experience, especially the crucial background removal, install the GenizahSearch Image Helper extension.'
    _indicator_text = 'תוסף פעיל' if is_he else 'Extension active'
    _install_text = 'התקינו את התוסף' if is_he else 'Install Extension'
    ui.add_body_html(f'<script>if(window.puzzleCanvas){{window.puzzleCanvas._bannerTexts={json.dumps({"banner": _banner_text, "indicator": _indicator_text, "install": _install_text})};}}</script>')
    if true_size := puzzle_true_size.body_html():
        ui.add_body_html(true_size + puzzle_line_guides.body_html())

    # Track fragment metadata (Python-side)
    # NOTE: app.storage.tab requires client connection, so start empty
    # and populate in init_canvas() after client connects
    puzzle_meta = {}
    pending_fragment_meta = {}
    control_sync = {'active': False}

    # Join document state tracking
    # Saved joins are kept per visitor (web/saved_joins.py): the account when
    # signed in, this browser when signed out. current_doc_id is only ever set
    # to a document the current visitor owns; anything else opens as an
    # unsaved canvas (current_doc_id = None), so Save creates the visitor's own.
    doc_state = {
        'current_doc_id': None,       # None = scratch pad
        'has_unsaved_changes': False,
        'auto_save_handle': None,     # for cancelling debounced auto-save
        'loading': False,             # True while fragment images are loading (guards auto-save)
        'load_pending': 0,            # Number of fragments still loading
        'loading_keys': set(),        # The fragments of that load not yet answered
        'edited_while_loading': False,  # an edit came in during a load: save once it ends
        'details': ('', ''),          # (title, notes) as last loaded or saved
        'pending_crops': {},          # Crop state to apply after each fragment loads {key: {cropX, cropY, width, height}}
        'is_published': False,        # Whether current doc is published to community
        'canvas_epoch': 0,            # +1 each time the canvas is replaced (a document opened, New Puzzle)
        'open_request': 0,            # +1 each time a document is asked to open (load_document)
        'load_failed': False,         # a picture of the load in progress (or just ended) failed
        # ?add= / ?doc= are still in the address and still say what this tab should hold.
        'url_add_live': bool(initial_add),
        'url_doc_live': bool(initial_doc),
    }

    same_scale = puzzle_true_size.SameScale(lambda: schedule_auto_save())   # the toolbar's switch

    # Fragment key -> futures a confirm of the shelf picker waits on: the canvas's
    # puzzle-add-result says whether the image drew (on_puzzle_add_result resolves them).
    add_waiters: dict = {}

    def _canvas_guard():
        """A check for an add that has to wait (a folio lookup can take seconds):
        is the canvas still the one the fragment was asked for? Without it, a
        fragment asked for on one canvas landed on the draft opened meanwhile,
        and was auto-saved there."""
        epoch = doc_state['canvas_epoch']
        return lambda: doc_state['canvas_epoch'] == epoch

    # The canvas this page starts with (the tab's own, restored): what ``?add=``
    # and a join handed over from another page were asked for. Restoring the
    # tab's canvas is not a replacement; anything the visitor opens after is.
    startup_canvas = _canvas_guard()

    def _drop_url_param(name):
        """Take ``?add=`` or ``?doc=`` out of the address, once."""
        if doc_state.get(f'url_{name}_live'):
            doc_state[f'url_{name}_live'] = False
            try:
                ui.run_javascript(drop_query_param_js(name))
            except Exception:
                pass  # no page to tell (already closed)

    def _forget_url_instructions():
        """The visitor replaced the canvas: the address no longer says what
        this tab holds, and a reload must restore the tab, not the address."""
        doc_state['url_doc_loaded'] = False
        doc_state['url_add_key'] = None
        _drop_url_param('add')
        _drop_url_param('doc')

    from shared.puzzle_export import auto_suggest_title
    from shared.puzzle_model import PuzzleDocument, PuzzleFragment
    from web import saved_joins as _saved_joins
    from web.saved_joins import NoVisitorKey, for_current_visitor

    # The visitor this page was opened for. The canvas kept in the tab
    # (fragments, positions, open document) belongs to this owner only: it is
    # discarded when the tab is reopened by someone else (sign-in, sign-out,
    # another account), and nothing is saved from this page once the visitor
    # has changed in another tab.
    try:
        page_owner = _saved_joins.owner_key()
    except Exception as e:
        logger.debug("puzzle: owner key unavailable at page build: %s", e)
        page_owner = None
    # This browser's signed-out owner key ('b:<session uuid>'). The session
    # uuid survives sign-in, so after signing in this still names the
    # signed-out owner of this browser -- used to carry an unsaved signed-out
    # canvas over into the account (never the other way round).
    try:
        from web.safe_storage import get_persisted_session_uuid
        _browser_uuid = get_persisted_session_uuid()
        browser_owner = (_saved_joins.BROWSER_PREFIX + _browser_uuid) if _browser_uuid else None
    except Exception as e:
        logger.debug("puzzle: browser key unavailable at page build: %s", e)
        browser_owner = None

    def _visitor_changed(joins) -> bool:
        """True when ``joins`` is not the visitor this page was opened for."""
        return page_owner is None or joins is None or joins.owner != page_owner

    def _visitor_joins():
        """This visitor's saved joins, or None (with a notice) if the visitor
        cannot be identified or is no longer the visitor this page was opened
        for. Must run in the page context, before io_bound."""
        try:
            joins = for_current_visitor()
            if _visitor_changed(joins):
                if page_owner is None:
                    message = tr('Saved joins are unavailable right now. Please reload the page.')
                else:
                    message = tr('You signed in or out since this page opened. Reload the page to continue.')
                try:
                    ui.notify(message, type='warning')
                except Exception:
                    pass  # no client context (e.g. page already closed)
                return None
            return joins
        except NoVisitorKey:
            logger.warning("puzzle: visitor could not be identified; saved joins unavailable")
            try:
                ui.notify(tr('Saved joins are unavailable right now. Please reload the page.'), type='warning')
            except Exception:
                pass  # no client context (e.g. page already closed)
            return None

    # ── Document management functions ──

    def _fragments_by_key(fragments):
        """{canvas key: PuzzleFragment} for a stored document's fragments."""
        return {f"{f.sys_id},{f.folio_label}": f for f in (fragments or [])}

    def _tab_canvas_state():
        """The canvas positions kept in the tab ({} when none or unreadable)."""
        try:
            saved = app.storage.tab.get('puzzle_state')
            data = json.loads(saved) if isinstance(saved, str) else saved
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    async def build_fragments_list(stored=None):
        """Build PuzzleFragment list from current canvas state.

        A fragment the canvas has not drawn (its image is still loading, or
        failed) keeps what is known of it rather than being written at the
        origin: the stored document's own copy (``stored``, {key: fragment})
        first, else the position this tab kept.
        """
        try:
            state_json = await ui.run_javascript(
                'window.puzzleCanvas.getState()', timeout=5.0
            )
            state_data = json.loads(state_json) if state_json else {}
        except TimeoutError:
            logger.warning("build_fragments_list: getState() JS timed out, using empty state")
            state_data = {}
        # Get crop state from per-object Fabric.js properties
        try:
            crop_json = await ui.run_javascript(
                'window.puzzleCanvas.getCropState()', timeout=5.0
            )
            crop_data = json.loads(crop_json) if crop_json else {}
        except TimeoutError:
            logger.warning("build_fragments_list: getCropState() JS timed out, using empty crop data")
            crop_data = {}

        stored = stored or {}
        if stored and any(key not in state_data for key in puzzle_meta):
            state_data = _beside_missing(state_data)
        tab_state = None
        fragments = []
        for key, meta in puzzle_meta.items():
            parts = key.split(',', 1)
            sys_id = parts[0]
            folio_label = meta.get('folio_label') or (parts[1] if len(parts) > 1 else '1r')
            spatial = state_data.get(key)
            crop = crop_data.get(key, {})
            if spatial is None:
                kept = stored.get(key) or stored.get(f"{sys_id},{folio_label}")
                if kept is not None:
                    fragments.append(kept)
                    continue
                if tab_state is None:
                    tab_state = _tab_canvas_state()
                spatial = tab_state.get(key) or {}
                crop = spatial.get('crop') or {}

            # Convert Fabric.js crop properties to crop_top/bottom/left/right.
            crop_x = crop.get('cropX', 0)
            crop_y = crop.get('cropY', 0)
            crop_w = crop.get('width', 0)
            crop_h = crop.get('height', 0)
            orig_w = crop.get('originalWidth', 0)
            orig_h = crop.get('originalHeight', 0)
            if orig_w > 0 and orig_h > 0:
                c_left = int(crop_x)
                c_top = int(crop_y)
                c_right = int(orig_w - (crop_x + crop_w))
                c_bottom = int(orig_h - (crop_y + crop_h))
            else:
                c_left = c_top = c_right = c_bottom = 0

            # Build export/save coordinates from the visual center rather than Fabric's
            # left/top translation. This matches the desktop/QGraphics model:
            #   center = pos + (unscaled cropped size / 2)
            center_x = spatial.get('centerX')
            center_y = spatial.get('centerY')
            sx = spatial.get('scaleX', 1.0)
            sy = spatial.get('scaleY', 1.0)
            nat_w = spatial.get('unscaledWidth', spatial.get('naturalWidth', 800))
            nat_h = spatial.get('unscaledHeight', spatial.get('naturalHeight', 800))
            if center_x is None or center_y is None:
                fab_x = spatial.get('x', 0)
                fab_y = spatial.get('y', 0)
                center_x = fab_x + nat_w * sx / 2.0
                center_y = fab_y + nat_h * sy / 2.0
            pos_x = center_x - nat_w / 2.0
            pos_y = center_y - nat_h / 2.0

            frag = PuzzleFragment(
                sys_id=sys_id,
                folio_label=folio_label,
                fl_id=meta.get('fl_id', ''),
                shelfmark=meta.get('shelfmark', ''),
                x=pos_x,
                y=pos_y,
                rotation=spatial.get('rotation', 0),
                scale=sx,
                flip_h=spatial.get('flipH', False),
                flip_v=spatial.get('flipV', False),
                bg_removal_threshold=meta.get('threshold', 30.0),
                crop_top=c_top,
                crop_bottom=c_bottom,
                crop_left=c_left,
                crop_right=c_right,
                processed=meta.get('processed', True),
                image_url=meta.get('image_url', ''),
                external_provider=meta.get('external_provider', ''),
                page_index=meta.get('page_index', -1),
                image_width=int(spatial.get('imageWidth') or 0) if meta.get('external_provider') else 0,
            )
            fragments.append(frag)
        return fragments

    def schedule_auto_save():
        """An edit was made: save the open draft after a short pause (debounced).

        Called only from real edits (a drag, a delete, an add, a folio change,
        a crop, a changed title or notes), never from loading or restoring a
        canvas. An edit made while a draft is still loading is saved once the
        load ends, so a half-drawn canvas is never written.
        """
        if not doc_state.get('loading'):
            # Edited: from here a reload must bring back the tab's canvas, not
            # open the address's document over it. (While still loading, the
            # address is the only thing that can bring the document back.)
            _drop_url_param('doc')
        if doc_state['current_doc_id'] is None:
            doc_state['has_unsaved_changes'] = True
            return
        if doc_state.get('loading'):
            doc_state['edited_while_loading'] = True
            return
        import asyncio
        if doc_state.get('auto_save_handle'):
            doc_state['auto_save_handle'].cancel()

        async def do_auto_save():
            await asyncio.sleep(1.5)
            if getattr(page_client, '_deleted', False):
                return
            # This task has no page of its own (NiceGUI keeps one per task):
            # enter it, or every browser call below raises and nothing is saved.
            with page_client:
                await _auto_save_now()

        loop = asyncio.get_event_loop()
        doc_state['auto_save_handle'] = loop.create_task(do_auto_save())

    async def _canvas_save_token():
        """The canvas's save token: None while pictures are being replaced.

        0 when the browser does not answer (the save then goes by what
        build_fragments_list could read, as before).
        """
        try:
            return await ui.run_javascript(
                'window.puzzleCanvas && window.puzzleCanvas.saveToken ? window.puzzleCanvas.saveToken() : 0',
                timeout=5.0)
        except Exception:
            return 0

    async def _auto_save_now():
        """Write the canvas into the open draft (the auto-save itself)."""
        doc_id = doc_state['current_doc_id']
        if not doc_id or doc_state.get('loading'):
            return
        try:
            joins = for_current_visitor()
        except NoVisitorKey:
            return  # visitor unknown this cycle; nothing is written
        if _visitor_changed(joins):
            return  # signed in or out in another tab: this canvas is not theirs
        # Only the visitor's own document is loaded (and so saved).
        doc = await run.io_bound(joins.load_document, doc_id)
        if not doc or doc_state['current_doc_id'] != doc_id:
            return
        # A canvas with pictures being replaced (a flip whose other sides are
        # still on their way) is between two states: the fragments already
        # stand at their new places and show their old sides. It is not
        # saved; it reports an edit itself once the last picture has answered.
        # The canvas is read in several calls, so the token is read before and
        # after them: a flip that began in between changes it.
        token = await _canvas_save_token()
        if token is None:
            return
        try:
            fragments = await build_fragments_list(stored=_fragments_by_key(doc.fragments))
        except Exception as e:
            logger.warning("puzzle auto-save: the canvas could not be read: %s", e)
            return
        if await _canvas_save_token() != token:
            return
        if doc_state['current_doc_id'] != doc_id:
            return  # another document was opened while the canvas was being read
        if not fragments and doc.fragments:
            # An empty canvas never empties a saved draft by itself (a canvas
            # that failed to come back looks the same as one cleared by hand).
            logger.info("puzzle auto-save: empty canvas not written over draft %s", doc_id)
            return
        doc.fragments = fragments
        doc.same_scale = same_scale.on
        doc.title = title_input.value or doc.title
        doc.notes = notes_input.value or ''
        from datetime import datetime
        doc.updated_at = datetime.now().isoformat()
        saved = await run.io_bound(lambda: _save_doc_with_thumbnail(joins, doc, fragments))
        if saved:
            doc_state['has_unsaved_changes'] = False
            doc_state['details'] = (doc.title, doc.notes)
        else:
            logger.warning("puzzle auto-save: draft %s was not saved", doc_id)

    def _drop_doc_param_if_done():
        """Take ``?doc=`` out of the address once its document is fully on the canvas.

        Not before: until every picture has answered and the positions are
        kept in the tab, a reload can only bring the document back through
        the address (a published join opens as an unsaved copy, which the tab
        alone would restore at default places). And not at all if a picture
        failed: the tab has no place for that fragment, the address still does.
        """
        if doc_state.get('load_failed'):
            return
        if doc_state.get('url_doc_loaded') and not doc_state.get('loading'):
            doc_state['url_doc_loaded'] = False
            _drop_url_param('doc')

    def _load_finished():
        """A draft or tab canvas has finished loading (every image answered)."""
        doc_state['loading'] = False
        doc_state['load_pending'] = 0
        doc_state['loading_keys'] = set()
        edited, doc_state['edited_while_loading'] = doc_state['edited_while_loading'], False
        if edited:
            schedule_auto_save()

    def _save_doc_with_thumbnail(joins, doc, fragments):
        """Save document with thumbnail (runs in thread via io_bound).

        ``joins`` is the visitor's SavedJoins, resolved in the page context
        before the thread started. Returns the saved id, or None when the
        document could not be saved for this visitor.
        """
        from shared.puzzle_export import generate_thumbnail
        from shared.puzzle_image_service import get_puzzle_image_service
        img_svc = get_puzzle_image_service().for_browser(image_browser_key)
        thumb = generate_thumbnail(fragments, img_svc, thumb_size=150)
        return joins.save_document(doc, thumbnail_b64=thumb)

    async def refresh_docs_list():
        """Refresh the saved documents list in the left drawer."""
        docs_container.clear()
        joins = _visitor_joins()
        docs = await run.io_bound(joins.list_documents) if joins is not None else []
        with docs_container:
            try:
                from web.auth_state import GlobalAuthState
                signed_in = GlobalAuthState.is_logged_in()
            except Exception:
                signed_in = False
            ui.label(
                tr('Only you can see your saved joins until you publish them.') if signed_in
                else tr('Saved in this browser only. Only you can see them. Sign in to keep them in your account.')
            ).classes('text-caption').style('color: var(--text-tertiary);')
            if not docs:
                ui.label(tr('No saved joins')).style('color: var(--text-secondary); font-style: italic;')
                return
            for d in docs:
                doc_id = d['id']
                title = d.get('title', '') or 'Untitled'
                shelfmarks = d.get('shelfmarks_summary', '')
                updated = d.get('updated_at', '')[:10]
                thumb_b64 = d.get('thumbnail_b64', '')

                with ui.card().classes('w-full cursor-pointer').style(
                    'background: var(--bg-secondary); padding: 8px;'
                ).on('click', lambda _, did=doc_id: load_document(did)):
                    with ui.row().classes('items-center gap-2 w-full no-wrap'):
                        if thumb_b64:
                            # Inline: the thumbnail comes from the visitor's own
                            # row, so no separate image route is needed.
                            ui.image(f'data:image/png;base64,{thumb_b64}').style(
                                'width: 48px; height: 48px; object-fit: contain; border-radius: 4px;'
                            )
                        else:
                            ui.icon('image', size='lg').style('color: var(--text-secondary);')
                        with ui.column().classes('gap-0').style('flex: 1; min-width: 0;'):
                            ui.label(title).classes('text-body2 ellipsis').style(
                                'color: var(--text-primary); max-width: 160px; font-weight: 500;'
                            )
                            # Only show shelfmarks if not already covered by title
                            sm_parts = [s.strip() for s in shelfmarks.split('+')]
                            shelfmarks_in_title = shelfmarks and all(p in title for p in sm_parts if p)
                            if shelfmarks and not shelfmarks_in_title:
                                ui.label(shelfmarks).classes('text-caption ellipsis').style(
                                    'color: var(--text-tertiary); max-width: 160px; font-size: 10px; font-family: monospace;'
                                )
                            ui.label(updated).classes('text-caption').style('color: var(--text-tertiary); font-size: 10px;')
                    with ui.row().classes('justify-end gap-1'):
                        ui.button(icon='delete', on_click=lambda _, did=doc_id, t=title: confirm_delete(did, t)).props(
                            'dense flat round size=xs color=negative'
                        ).tooltip(tr('Delete'))
                        is_active = doc_state['current_doc_id'] == doc_id
                        if is_active:
                            ui.icon('check_circle', size='xs').style('color: #4caf50;')

    async def _open_draft_fragments():
        """{key: fragment} of the open draft as stored, or {} (quietly)."""
        doc_id = doc_state['current_doc_id']
        if not doc_id:
            return {}
        try:
            joins = for_current_visitor()
            if _visitor_changed(joins):
                return {}
            doc = await run.io_bound(joins.load_document, doc_id)
        except Exception:
            return {}
        return _fragments_by_key(doc.fragments) if doc else {}

    async def save_join():
        """Save current canvas as a join document."""
        if not puzzle_meta:
            ui.notify(tr('Add fragments before saving'), type='warning')
            return
        fragments = await build_fragments_list(stored=await _open_draft_fragments())
        suggested_title = auto_suggest_title(fragments)

        with ui.dialog() as dlg, ui.card().classes('w-96 p-4').style(
            'background: var(--bg-card); color: var(--text-primary);'
        ):
            ui.label(tr('Save Puzzle Document')).classes('text-lg font-bold').style('color: var(--text-primary);')
            save_title = ui.input(
                label=tr('Title'), value=doc_state.get('current_doc_id') and title_input.value or suggested_title
            ).props('outlined dense').classes('w-full')
            save_notes = ui.textarea(
                label=tr('Notes'), value=doc_state.get('current_doc_id') and notes_input.value or ''
            ).props('outlined dense').classes('w-full')

            async def do_save():
                import uuid
                joins = _visitor_joins()
                if joins is None:
                    return
                doc_id = doc_state['current_doc_id'] or str(uuid.uuid4())
                doc = PuzzleDocument(
                    id=doc_id,
                    title=save_title.value or suggested_title,
                    notes=save_notes.value or '',
                    fragments=fragments,
                    same_scale=same_scale.on,
                )
                saved_id = await io_bound_result.io_bound(lambda: _save_doc_with_thumbnail(joins, doc, fragments))
                # INTERRUPTED (cancelled, or the app is stopping) is no answer, not
                # "not this visitor's document": a retry under a new id would leave
                # a second draft if the first save did complete in its thread.
                if (saved_id is not io_bound_result.INTERRUPTED and not saved_id
                        and doc_state['current_doc_id']):
                    # The open document is not this visitor's (for example they
                    # signed in or out since opening it): keep their work as a
                    # new document of their own instead.
                    doc.id = doc_id = str(uuid.uuid4())
                    saved_id = await io_bound_result.io_bound(lambda: _save_doc_with_thumbnail(joins, doc, fragments))
                if not saved_id:
                    ui.notify(tr('Could not save this join'), type='negative')
                    return
                doc_state['current_doc_id'] = doc_id
                doc_state['has_unsaved_changes'] = False
                doc_state['details'] = (doc.title, doc.notes)
                try:
                    app.storage.tab['puzzle_doc_id'] = doc_id
                except RuntimeError:
                    pass
                title_input.value = doc.title
                notes_input.value = doc.notes
                frag_text = '\n'.join(f"{f.shelfmark} ({f.folio_label})" for f in fragments)
                fragments_label.text = frag_text or tr('No fragments')
                details_container.style('display: block;')
                dlg.close()
                await refresh_docs_list()
                ui.notify(tr('Saved: {}').format(doc.title), type='positive')

            with ui.row().classes('w-full justify-end gap-2'):
                ui.button(tr('Save'), on_click=do_save).props('flat color=primary')
                ui.button(tr('Cancel'), on_click=dlg.close).props('flat')
        dlg.open()

    async def _load_published_copy(doc_id):
        """The PUBLISHED version of ``doc_id`` as an unsaved PuzzleDocument, or None.

        Used when a link (``?doc=``, a community-join card) names a document
        the visitor does not own: they get a copy of what was published, never
        the author's saved working copy.
        """
        try:
            from shared.puzzle_publish_service import get_published_join_detail, openable_published_document
            from web.supabase_client import get_client
            detail = await run.io_bound(get_published_join_detail, get_client(), doc_id)
        except Exception as e:
            logger.info("puzzle: published version lookup failed: %s", e)
            return None
        return openable_published_document(detail)   # None: unpublished, or no fragment passed the checks

    async def load_document(doc_id, *, restoring=False, from_url=False):
        """Load a document onto the canvas. True when it was loaded.

        The visitor's own saved document opens as itself (edits auto-save).
        Any other id opens the published version, if there is one, as an
        unsaved canvas: Save then creates the visitor's own document.

        ``restoring``: the tab's open draft, reopened on a reload. Only the
        visitor's own document, and quietly (False if it is not theirs).
        """
        has_canvas = _opening(doc_state)   # False too once a later opening or New Puzzle took it
        if restoring:
            try:
                joins = for_current_visitor()
            except NoVisitorKey:
                return False
            if _visitor_changed(joins):
                return False
        else:
            joins = _visitor_joins()
            if joins is None:
                return False
        doc = await run.io_bound(joins.load_document, doc_id)
        owned = doc is not None
        if not owned and restoring:
            return False
        if not owned:
            doc = await _load_published_copy(doc_id)
        if doc is None:
            ui.notify(tr('Could not load document'), type='warning')
            return False
        refound = await _found_again(doc.fragments)   # ids from before NLI renumbered (GS-318)
        if not has_canvas():
            return False

        if not restoring:
            doc_state['canvas_epoch'] += 1
        doc_state['load_failed'] = False
        if not restoring and not from_url:
            _forget_url_instructions()   # the visitor opened it from Saved Joins
        if not await _clear_canvas(doc_state):
            return False
        puzzle_meta.clear()
        pending_fragment_meta.clear()
        if doc_state.get('auto_save_handle'):
            doc_state['auto_save_handle'].cancel()  # a save pending for the canvas just cleared

        doc_state['current_doc_id'] = doc.id if owned else None
        doc_state['has_unsaved_changes'] = not owned
        same_scale.open(doc.same_scale)

        # Set loading guard to prevent auto-save from overwriting
        # a partially-loaded document with a subset of fragments.
        doc_state['loading'] = True
        doc_state['load_pending'] = len(doc.fragments)
        doc_state['loading_keys'] = {f"{f.sys_id},{f.folio_label}" for f in doc.fragments}
        doc_state['edited_while_loading'] = bool(refound and owned)   # saved with the ids now

        # Store pending crop state per fragment key.
        doc_state['pending_crops'] = {}

        for frag in doc.fragments:
            key = f"{frag.sys_id},{frag.folio_label}"
            threshold = frag.bg_removal_threshold
            processed = frag.processed
            frag_is_cul = guide_shelfmark(frag.sys_id, frag.shelfmark).startswith(('T-S', 'OR.', 'ADD.'))
            if not frag_is_cul and state.meta_mgr:
                frag_is_cul = (state.meta_mgr.get_library_for_id(frag.sys_id) or '') == 'CUL'
            ext_provider = getattr(frag, 'external_provider', '')
            frag_page_idx = getattr(frag, 'page_index', -1)
            frag_image_url = getattr(frag, 'image_url', '')

            if frag.fl_id:
                # NLI path
                url = puzzle_image_url(frag.fl_id, threshold, processed, frag_is_cul)
                js_meta = {
                    'fl_id': frag.fl_id, 'threshold': threshold,
                    'size': 800, 'processed': processed, 'sys_id': frag.sys_id,
                    'is_cul': frag_is_cul
                }
            elif ext_provider:
                # External library path — use puzzle_ext_image endpoint
                page_idx = frag_page_idx if frag_page_idx >= 0 else 0
                url = puzzle_ext_image_url(frag.sys_id, page_idx, ext_provider, threshold, processed, EXT_IMAGE_VERSION)
                ext_is_cul = ext_provider == 'cambridge'
                ext_processed = ext_provider != 'oxford'
                js_meta = {
                    'fl_id': '', 'threshold': threshold, 'size': 800,
                    'processed': ext_processed, 'sys_id': frag.sys_id, 'is_cul': ext_is_cul,
                    'external_provider': ext_provider, 'page_index': page_idx,
                    'image_url': frag_image_url, 'image_width': frag.image_width,
                }
            else:
                # Unknown — try puzzle_image anyway (may fail gracefully)
                url = puzzle_image_url(frag.fl_id, threshold, processed, frag_is_cul)
                js_meta = {
                    'fl_id': frag.fl_id, 'threshold': threshold,
                    'size': 800, 'processed': processed, 'sys_id': frag.sys_id,
                    'is_cul': frag_is_cul
                }

            ui.run_javascript(add_fragment_js(key, url, frag.x, frag.y, frag.rotation, frag.scale,
                                              frag.flip_h, frag.flip_v, js_meta, pos_origin=True))

            # If fragment has crop, store in pending_crops for on_puzzle_add_result
            if frag.crop_top or frag.crop_bottom or frag.crop_left or frag.crop_right:
                doc_state['pending_crops'][key] = {
                    'cropX': frag.crop_left,
                    'cropY': frag.crop_top,
                    'crop_right': frag.crop_right,
                    'crop_bottom': frag.crop_bottom,
                    'x': frag.x,
                    'y': frag.y,
                }

            puzzle_meta[key] = {
                'sys_id': frag.sys_id, 'shelfmark': frag.shelfmark,
                'folio_label': frag.folio_label, 'fl_id': frag.fl_id,
                'threshold': threshold, 'processed': processed, 'size': 800,
                'image_url': frag_image_url, 'external_provider': ext_provider,
                'page_index': frag_page_idx, 'is_cul': frag_is_cul,
            }

        # The tab now holds this canvas, so a reload brings back this
        # document and not the canvas the tab held before. The positions
        # are kept once every image has answered (see on_puzzle_add_result).
        try:
            app.storage.tab['puzzle_fragments'] = dict(puzzle_meta)
            app.storage.tab['puzzle_state'] = None
            app.storage.tab['puzzle_doc_id'] = doc.id if owned else None
        except RuntimeError:
            pass

        # If doc has zero fragments, clear loading guard immediately
        if not doc.fragments:
            _load_finished()

        title_input.value = doc.title
        notes_input.value = doc.notes
        doc_state['details'] = (doc.title or '', doc.notes or '')
        frag_text = '\n'.join(f"{f.shelfmark} ({f.folio_label})" for f in doc.fragments)
        fragments_label.text = frag_text or tr('No fragments')
        details_container.style('display: block;')
        joins_dialog.close()
        if owned and not restoring:
            ui.notify(tr('Loaded: {}').format(doc.title), type='info')
        elif not owned:
            ui.notify(tr('Opened the published version: {}. Save to keep your own copy.').format(doc.title),
                      type='info')
        await check_publish_state()
        return True

    async def new_puzzle():
        """Clear canvas and reset to scratch pad state."""
        doc_state['canvas_epoch'] += 1
        doc_state['load_failed'] = False
        _forget_url_instructions()
        await ui.run_javascript('window.puzzleCanvas.clearAll()')
        puzzle_meta.clear()
        pending_fragment_meta.clear()
        if doc_state.get('auto_save_handle'):
            doc_state['auto_save_handle'].cancel()
        doc_state['current_doc_id'] = None
        doc_state['has_unsaved_changes'] = False
        doc_state['loading'] = False
        doc_state['load_pending'] = 0
        doc_state['loading_keys'] = set()
        doc_state['edited_while_loading'] = False
        doc_state['details'] = ('', '')
        doc_state['pending_crops'] = {}
        same_scale.open(puzzle_true_size.image_scale_enabled())
        title_input.value = ''
        notes_input.value = ''
        fragments_label.text = ''
        details_container.style('display: none;')
        doc_state['is_published'] = False
        try:
            app.storage.tab['puzzle_fragments'] = {}
            app.storage.tab['puzzle_state'] = None
            app.storage.tab['puzzle_doc_id'] = None
        except RuntimeError:
            pass
        try:
            _refresh_fragment_select()
        except NameError:
            pass  # Not yet created during init

    async def check_publish_state():
        """Check if current doc is published (using anon client)."""
        if not doc_state['current_doc_id']:
            doc_state['is_published'] = False
            try:
                publish_btn.props('flat')
                publish_btn.props(remove='color')
                publish_btn.tooltip(tr('Publish to Community'))
            except Exception:
                pass  # Tooltip metadata optional; item still valid
            return
        try:
            from shared.puzzle_publish_service import get_published_join_detail
            from web.supabase_client import get_client
            detail = await run.io_bound(get_published_join_detail, get_client(), doc_state['current_doc_id'])
            if detail and detail.get('is_published'):
                doc_state['is_published'] = True
                publish_btn.props(remove='flat')
                publish_btn.props('color=green')
                publish_btn.tooltip(tr('Published -- click to unpublish'))
            else:
                doc_state['is_published'] = False
                publish_btn.props('flat')
                publish_btn.props(remove='color')
                publish_btn.tooltip(tr('Publish to Community'))
        except Exception:
            pass  # Tooltip metadata optional; item still valid

    async def toggle_publish():
        """Publish or unpublish current join."""
        from web.auth_state import GlobalAuthState, create_login_dialog
        if not GlobalAuthState.is_logged_in():
            create_login_dialog().open()
            return
        if not puzzle_meta:
            ui.notify(tr('Add fragments before publishing'), type='warning')
            return
        if not doc_state['current_doc_id']:
            ui.notify(tr('Save the puzzle first'), type='warning')
            return

        user_id = GlobalAuthState.get_user_id()

        # Only a document the visitor owns can be published or unpublished.
        joins = _visitor_joins()
        if joins is None:
            return
        owned = await io_bound_result.io_bound(joins.owns, doc_state['current_doc_id'])
        if owned is io_bound_result.INTERRUPTED:
            return  # no answer (cancelled, or the app is stopping): not "not saved"
        if not owned:
            ui.notify(tr('Save the puzzle first'), type='warning')
            return

        if doc_state['is_published']:
            # UNPUBLISH flow
            try:
                from shared.puzzle_publish_service import unpublish_join
                from web.community_feed import forget
                from web.supabase_client import get_user_client
                client = get_user_client()
                # unpublish_join answers None when it is done: only INTERRUPTED
                # (cancelled, or the app is stopping) says it may not be.
                done = await io_bound_result.io_bound(unpublish_join, client, user_id, doc_state['current_doc_id'])
                if done is io_bound_result.INTERRUPTED:
                    ui.notify(tr('The change could not be saved. Check your connection and try again.'),
                              type='negative')
                    return
                forget()  # the Community page reads again
                doc_state['is_published'] = False
                publish_btn.props('flat')
                publish_btn.props(remove='color')
                publish_btn.tooltip(tr('Publish to Community'))
                publish_btn.update()
                ui.notify(tr('Unpublished'), type='info')
            except Exception as e:
                logger.error(f"Unpublish failed: {e}")
                ui.notify(tr('Unpublish failed: {}').format(str(e)), type='negative')
            return

        # PUBLISH flow -- confirm dialog
        with ui.dialog() as dlg, ui.card().classes('w-96 p-4').style(
            'background: var(--bg-card); color: var(--text-primary);'
        ):
            ui.label(tr('Publish to Community')).classes('text-lg font-bold').style('color: var(--text-primary);')
            ui.label(tr('This will make your puzzle join visible to all users.')).classes('text-sm').style('color: var(--text-secondary);')

            async def do_publish():
                dlg.close()
                ui.notify(tr('Publishing...'), type='info')
                try:
                    from shared.puzzle_publish_service import publish_join
                    from shared.puzzle_image_service import get_puzzle_image_service
                    from web.community_feed import forget
                    from web.supabase_client import get_user_client

                    doc = await run.io_bound(joins.load_document, doc_state['current_doc_id'])
                    if not doc:
                        ui.notify(tr('Could not load document'), type='negative')
                        return
                    doc.fragments = await build_fragments_list()
                    doc.title = title_input.value or doc.title
                    doc.notes = notes_input.value or ''

                    img_svc = get_puzzle_image_service().for_browser(image_browser_key)
                    client = get_user_client()
                    published_id = await run.io_bound(publish_join, client, user_id, doc, img_svc)
                    forget()  # the Community page reads again
                    if published_id is None:
                        return  # cancelled or app stopping: never a /puzzle?doc=None link
                    doc_state['is_published'] = True
                    publish_btn.props(remove='flat')
                    publish_btn.props('color=green')
                    publish_btn.tooltip(tr('Published -- click to unpublish'))
                    publish_btn.update()
                    share_url = f'/puzzle?doc={published_id}'
                    # Show share dialog with copyable link
                    with ui.dialog() as share_dlg, ui.card().classes('w-96 p-4').style(
                        'background: var(--bg-card); color: var(--text-primary);'
                    ):
                        ui.label(tr('Published successfully!')).classes('text-lg font-bold').style('color: var(--text-primary);')
                        ui.label(tr('Share this link:')).classes('text-sm mt-2').style('color: var(--text-secondary);')
                        share_input = ui.input(value=share_url).props('readonly outlined dense').classes('w-full mt-1')
                        with ui.row().classes('w-full justify-end gap-2 mt-2'):
                            async def _copy_share_link(url=share_url):
                                await ui.run_javascript(f'navigator.clipboard.writeText(window.location.origin + {json.dumps(url)})')
                                ui.notify(tr('Link copied!'), type='positive')
                            ui.button(tr('Copy Link'), icon='content_copy', on_click=_copy_share_link).props('flat color=primary')
                            ui.button(tr('Close'), on_click=share_dlg.close).props('flat')
                    share_dlg.open()
                except Exception as e:
                    logger.error(f"Publish failed: {e}")
                    ui.notify(tr('Publish failed: {}').format(str(e)), type='negative')

            with ui.row().classes('w-full justify-end gap-2'):
                ui.button(tr('Publish'), on_click=do_publish).props('flat color=primary')
                ui.button(tr('Cancel'), on_click=dlg.close).props('flat')
        dlg.open()

    async def export_png():
        """Export current canvas as full-resolution PNG with metadata banner."""
        if not puzzle_meta:
            ui.notify(tr('Add fragments before exporting'), type='warning')
            return
        ui.notify(tr('Generating export...'), type='info')

        # The browser draws the file from the canvas itself, so it holds
        # exactly what is on screen. Composing it here instead means finding
        # every picture again in the server's cache, and one that reached the
        # canvas another way (the extension, a library fallback) was left out
        # of the file without a word.
        seen = []
        for meta in puzzle_meta.values():
            shelfmark = meta.get('shelfmark', '')
            if shelfmark and shelfmark not in seen:
                seen.append(shelfmark)
        title = ' + '.join(seen) if seen else 'Untitled Join'
        filename = title.replace(' ', '_').replace('+', '_') + '.png'
        try:
            outcome = await ui.run_javascript(
                f'window.puzzleCanvas.exportPng({json.dumps(title)}, {json.dumps(filename)})',
                timeout=60.0,
            )
        except Exception as e:
            logger.warning("puzzle export: the browser did not answer: %s", e)
            outcome = None
            # The browser may still be at it (the wait ended, not its work):
            # it must not hand over a second file after the one made below.
            ui.run_javascript('if (window.puzzleCanvas) { window.puzzleCanvas._exportRun += 1; }')
        if outcome == 'ok':
            ui.notify(tr('Export ready'), type='positive')
            return
        if outcome == 'empty':
            ui.notify(tr('Add fragments before exporting'), type='warning')
            return

        # The browser could not read its canvas (a picture shown straight from
        # a library, without background removal): compose it here.
        fragments = await build_fragments_list()
        scale = None
        if image_scale_enabled():
            try:
                scale = await ui.run_javascript(puzzle_true_size.SCALE_JS, timeout=5.0)
            except Exception as e:
                logger.warning("puzzle export: no scale: %s", e)

        def _do_export():
            from shared.puzzle_export import compose_puzzle_export, add_metadata_banner
            from shared.puzzle_image_service import get_puzzle_image_service
            import io
            img_svc = get_puzzle_image_service().for_browser(image_browser_key)
            result = compose_puzzle_export(fragments, img_svc, export_size=3000, margin=20)
            if result is None:
                return None
            result = add_metadata_banner(puzzle_true_size.add_scale_bar(result, scale), fragments, app_variant='web')
            buf = io.BytesIO()
            result.save(buf, 'PNG')
            return buf.getvalue()

        png_bytes = await run.io_bound(_do_export)
        if png_bytes:
            filename = auto_suggest_title(fragments).replace(' ', '_').replace('+', '_') + '.png'
            # The bytes go to this browser only, over its own connection;
            # nothing is written to disk or given a URL.
            ui.download(png_bytes, filename, 'image/png')
            ui.notify(tr('Export ready'), type='positive')
        else:
            ui.notify(tr('Export failed'), type='negative')

    async def confirm_delete(doc_id, title):
        """Delete a saved document with confirmation."""
        with ui.dialog() as dlg, ui.card().classes('p-4').style('background: var(--bg-card); color: var(--text-primary);'):
            ui.label(tr('Delete "{}"?').format(title)).classes('text-lg').style('color: var(--text-primary);')
            with ui.row().classes('w-full justify-end gap-2'):
                async def do_delete():
                    joins = _visitor_joins()
                    if joins is None:
                        dlg.close()
                        return
                    def _not_confirmed():
                        # No answer (cancelled, or the app is stopping), or a delete
                        # that removed nothing: never "Deleted".
                        dlg.close()
                        ui.notify(tr('The change could not be saved. Check your connection and try again.'),
                                  type='negative')

                    # Only the visitor's own document can be deleted (or,
                    # with it, unpublished).
                    owned = await io_bound_result.io_bound(joins.owns, doc_id)
                    if owned is io_bound_result.INTERRUPTED:
                        _not_confirmed()
                        return
                    if not owned:
                        dlg.close()
                        ui.notify(tr('Could not load document'), type='warning')
                        await refresh_docs_list()
                        return
                    # Auto-unpublish from Supabase if published
                    try:
                        from shared.puzzle_publish_service import unpublish_join
                        from web.community_feed import forget
                        from web.supabase_client import get_user_client
                        from web.auth_state import GlobalAuthState
                        if GlobalAuthState.is_logged_in():
                            client = get_user_client()
                            user_id = GlobalAuthState.get_user_id()
                            unpublished = await io_bound_result.io_bound(unpublish_join, client, user_id, doc_id)
                            if unpublished is io_bound_result.INTERRUPTED:
                                # A published copy may still be up: keep the saved one too.
                                _not_confirmed()
                                return
                            forget()
                    except Exception:
                        pass  # Not published or not logged in — fine
                    deleted = await io_bound_result.io_bound(joins.delete_document, doc_id)
                    if deleted is io_bound_result.INTERRUPTED:
                        _not_confirmed()
                        return
                    if not deleted:
                        # It ran and deleted no row (the database was unavailable or
                        # refused it): the document stays, open if it was. Its public
                        # copy may already be gone (unpublished above), so the open
                        # document's publish state is read again.
                        _not_confirmed()
                        if doc_state['current_doc_id'] == doc_id:
                            await check_publish_state()
                        await refresh_docs_list()
                        return
                    if doc_state['current_doc_id'] == doc_id:
                        doc_state['current_doc_id'] = None
                        doc_state['is_published'] = False
                        details_container.style('display: none;')
                        try:
                            app.storage.tab['puzzle_doc_id'] = None
                        except RuntimeError:
                            pass
                    dlg.close()
                    await refresh_docs_list()
                    ui.notify(tr('Deleted'), type='info')
                ui.button(tr('Delete'), on_click=do_delete).props('flat color=negative')
                ui.button(tr('Cancel'), on_click=dlg.close).props('flat')
        dlg.open()

    # ── Saved Joins dialog ──
    # A modal dialog for browsing, loading, and managing saved join documents.
    # Elements (title_input, notes_input, etc.) persist in the DOM even when
    # the dialog is closed, so auto-save can still read their values.
    joins_dialog = ui.dialog().props('maximized=false position=standard')
    with joins_dialog, ui.card().classes('w-96').style(
        'background: var(--bg-card); color: var(--text-primary); max-height: 80vh; overflow-y: auto;'
    ):
        with ui.row().classes('w-full items-center justify-between q-mb-sm'):
            ui.label(tr('Saved Joins')).classes('text-subtitle1 font-bold').style('color: var(--text-primary);')
            ui.button(icon='close', on_click=joins_dialog.close).props('flat dense round size=sm').style('color: var(--text-secondary);')
        docs_container = ui.column().classes('w-full gap-1')

        ui.separator().classes('q-my-sm')

        details_container = ui.column().classes('w-full').style('display: none;')
        with details_container:
            ui.label(tr('Details')).classes('text-subtitle2').style('color: var(--text-primary);')
            title_input = ui.input(label=tr('Title')).props('outlined dense').classes('w-full')
            notes_input = ui.textarea(label=tr('Notes')).props('outlined dense').classes('w-full').style('max-height: 80px;')
            fragments_label = ui.label('').classes('text-caption').style('color: var(--text-secondary); white-space: pre-wrap;')

            def on_details_blur():
                # Leaving the field is an edit only if the text changed: a blur
                # alone must not rewrite the draft.
                current = (title_input.value or '', notes_input.value or '')
                if doc_state['current_doc_id'] and current != doc_state['details']:
                    schedule_auto_save()
            title_input.on('blur', on_details_blur)
            notes_input.on('blur', on_details_blur)

    # ── Main container ──
    with ui.column().classes('puzzle-container w-full') as puzzle_main:

        # ── Toolbar Row 1: Add fragments + actions ──
        with ui.row().classes('puzzle-toolbar items-center gap-1'):
            # Back to the page the Puzzle was opened from (e.g. the Reading Desk; from
            # any other way in there is only the browser's back). Shown once the browser says the
            # reader came from another page of this site (_BACK_SHOWN_JS).
            back_btn = ui.button(
                icon='arrow_forward' if get_language() == 'he' else 'arrow_back'
            ).props('dense flat dark round size=sm').classes('puzzle-back').tooltip(tr('Back'))
            back_btn.props['aria-label'] = tr('Back')
            back_btn.on('click', js_handler='() => history.back()')
            ui.timer(0.2, lambda: ui.run_javascript(_BACK_SHOWN_JS), once=True)
            shelfmark_input = ui.input(
                placeholder=tr('Enter shelfmark...')
            ).props('dense outlined dark color=white').style(
                'width: 220px; --q-field-border-color: #666;'
            )

            async def on_add_shelfmark():
                """Resolve the shelfmark input to a sys_id and add that fragment to the canvas."""
                text = shelfmark_input.value
                if not text or not text.strip():
                    return
                text = text.strip()

                if not state.meta_mgr:
                    ui.notify(tr('Shelfmark not found'), type='warning')
                    return

                # Bound to the canvas as it is when Enter is pressed: the
                # shelfmark lookup below is the first wait, not the folio one.
                same_canvas = _canvas_guard()
                result = await io_bound_result.io_bound(
                    state.meta_mgr.resolve_system_by_shelfmark, text
                )
                if result is io_bound_result.INTERRUPTED:
                    return  # no answer (cancelled, or the app is stopping): not "not found"
                if not same_canvas():
                    return  # another document was opened meanwhile: not added to it
                result = result or {}
                sys_id = result.get('sys_id')
                options = result.get('options') or []
                if not sys_id and len(options) == 1:
                    sys_id, result = options[0]['sys_id'], {'selected_shelfmark': options[0]['shelfmark']}
                if not sys_id and options:
                    # Several records (this used to say "not found"): ask.
                    async def _add_picked(item):
                        shelfmark_input.value = ''
                        await _add_fragment_by_sys_id(
                            item['sys_id'], item['shelfmark'] or text, puzzle_meta,
                            pending_fragment_meta, threshold_slider, still_wanted=same_canvas
                        )
                    open_shelfmark_picker(puzzle_main, items_from_options(options, state.meta_mgr),
                                          _add_picked, text)
                    return
                if not sys_id:
                    ui.notify(tr('Shelfmark not found'), type='warning')
                    return

                shelfmark = result.get('selected_shelfmark') or text
                shelfmark_input.value = ''
                await _add_fragment_by_sys_id(
                    sys_id, shelfmark, puzzle_meta, pending_fragment_meta, threshold_slider,
                    still_wanted=same_canvas
                )

            shelfmark_input.on('keydown.enter', lambda: on_add_shelfmark()).props('enterkeyhint=done')

            ui.button(icon='add', on_click=on_add_shelfmark).props(
                'dense flat dark color=primary round size=sm'
            ).tooltip(tr('Add fragment'))

            # Pick from the shelf (shelf tree picker, with multiple choice): several
            # fragments at once, up to 30 on the canvas (limited when ticking;
            # shared/shelfmark_tree_limits.py; the rest stay chosen), bound to the canvas as it is
            # when the picker is opened, as the typed box and the lists are. Each goes through the
            # add the typed box uses.
            def _canvas_fragments() -> int:
                # the fragments on the canvas and on their way to it, each once: two folios of one
                # manuscript are two fragments
                return len(set(puzzle_meta) | set(pending_fragment_meta))

            def _puzzle_limit():
                return limit_for('puzzle', base_items=_canvas_fragments)

            def _shelf_pick_for_this_canvas():
                same_canvas = _canvas_guard()

                def still_wanted():
                    # the same canvas, in a tab still open (asked again after each folio lookup)
                    return same_canvas() and not client_gone(puzzle_main)

                async def _add_chosen(entries, _label):
                    # Taken: what the canvas drew (its puzzle-add-result), or what it has not
                    # answered for in PUZZLE_CONFIRM_WAIT (sent). Not taken, so still chosen: no
                    # images, an image that failed, a canvas replaced meanwhile, an error.
                    sent = []
                    limit = _puzzle_limit()
                    fits = set(limit.take([e['sys_id'] for e in entries]))
                    batch = [e for e in entries if e['sys_id'] in fits]
                    over = None
                    if len(batch) < len(entries):
                        over = limit.refusal(fits, fits | {entries[len(batch)]['sys_id']})
                    for entry in batch:
                        if not still_wanted():
                            break  # another document was opened meanwhile: the rest stay chosen
                        if not limit.take([entry['sys_id']]):
                            # the canvas filled meanwhile (another confirm): the rest stay
                            over = over or limit.refusal(frozenset(), {entry['sys_id']})
                            break

                        def wanted_with_room(sid=entry['sys_id']):
                            # asked again after the folio lookup, with no wait before the fragment is
                            # recorded: a typed add may have filled the canvas meanwhile
                            return still_wanted() and bool(limit.take([sid]))
                        try:
                            key = await _add_fragment_by_sys_id(
                                entry['sys_id'], entry['shelfmark'], puzzle_meta,
                                pending_fragment_meta, threshold_slider, still_wanted=wanted_with_room
                            )
                        except Exception as add_err:
                            logger.warning("Puzzle: %s not added from the shelf: %s", entry['sys_id'], add_err)
                            continue
                        if not key and still_wanted() and not limit.take([entry['sys_id']]):
                            over = over or limit.refusal(frozenset(), {entry['sys_id']})
                            break                      # the canvas filled during the lookup: the rest stay
                        if key and still_wanted():
                            drew = asyncio.get_running_loop().create_future()
                            add_waiters.setdefault(key, []).append(drew)
                            sent.append((entry['sys_id'], key, drew))
                    if sent:
                        await asyncio.wait([drew for _s, _k, drew in sent], timeout=PUZZLE_CONFIRM_WAIT)
                    for _sys_id, key, drew in sent:
                        waiters = add_waiters.get(key)
                        if waiters and drew in waiters:
                            waiters.remove(drew)
                            if not waiters:
                                add_waiters.pop(key, None)
                    if not still_wanted():
                        # Another puzzle was opened or begun meanwhile: the canvas now shown holds
                        # none of them, even those that drew on the one replaced. All stay chosen.
                        return []
                    taken = [sys_id for sys_id, _key, drew in sent if not drew.done() or drew.result()]
                    if over is not None:
                        ui.notify(refusal_message(over, tr), type='info')
                    return taken
                return _add_chosen

            shelf_pick_button(on_open=_shelf_pick_for_this_canvas, label='', multi=True, purpose='puzzle',
                              confirm_label=tr('Add them to the puzzle'),
                              lists_mgr=lambda: state.lists_mgr, limit=_puzzle_limit,
                              props='dense flat dark round size=sm', testid='puzzle-shelf-pick')

            async def on_add_from_list():
                """Show dialog to pick a manuscript from personal lists."""
                # For the canvas as it is when the dialog is asked for: what is
                # picked in it is not added to a document opened meanwhile.
                same_canvas = _canvas_guard()
                from web.supabase_client import get_user_client, get_user_lists, get_list_items
                from web.auth_state import GlobalAuthState
                logged_in = GlobalAuthState.is_logged_in()
                user_id = GlobalAuthState.get_user_id()
                logger.info(f"Add from list: logged_in={logged_in}, user_id={user_id}")
                if not user_id:
                    ui.notify(tr('Please log in to access lists'), type='warning')
                    return

                # Built here, on the loop, for both reads below: in a run.io_bound
                # worker there is no request, so get_user_client() would be
                # anonymous and the user's private lists and items would come back empty.
                client = get_user_client()
                lists = await run.io_bound(lambda: get_user_lists(user_id, client=client))
                if not lists:
                    ui.notify(tr('No lists found'), type='info')
                    return

                with ui.dialog() as dlg, ui.card().classes('w-96').style(
                    'background: #2d2d2d; color: #e0e0e0;'
                ):
                    ui.label(tr('Add from List')).classes('text-lg font-bold').style('color: #e0e0e0;')
                    list_select = ui.select(
                        {l['id']: l['name'] for l in lists},
                        label=tr('Select list')
                    ).props('dark outlined dense').classes('w-full')
                    items_container = ui.column().classes('w-full max-h-64 overflow-auto')

                    selected_items = []

                    async def on_list_selected(e):
                        items_container.clear()
                        selected_items.clear()
                        list_id = e.value if hasattr(e, 'value') else list_select.value
                        if not list_id:
                            return
                        # The account as of this pick, not of the dialog's opening:
                        # it may have stayed open across a sign-out (whose access
                        # token Supabase still honours until it expires) and a
                        # sign-in as someone else in another tab.
                        if GlobalAuthState.get_user_id() != user_id:
                            dlg.close()
                            return
                        items = await run.io_bound(get_list_items, int(list_id), client=get_user_client())
                        if GlobalAuthState.get_user_id() != user_id:
                            dlg.close()
                            return
                        with items_container:
                            if not items:
                                ui.label(tr('Empty list')).style('color: #999;')
                            else:
                                for item in items:
                                    sid = item.get('sys_id', '')
                                    if not sid:
                                        continue
                                    shelf = item.get('shelfmark', '')
                                    # Resolve shelfmark from metadata if not stored in list
                                    if not shelf and state.meta_mgr:
                                        resolved, _ = state.meta_mgr.get_meta_for_id(sid)
                                        shelf = resolved or ''
                                    if not shelf:
                                        shelf = sid  # last resort fallback
                                    cb = ui.checkbox(shelf).props('dark dense').style(
                                        'color: #e0e0e0;'
                                    )
                                    selected_items.append({'sys_id': sid, 'shelfmark': shelf, 'cb': cb})

                    list_select.on('update:model-value', on_list_selected)

                    with ui.row().classes('w-full justify-end gap-2'):
                        async def add_selected():
                            to_add = [(s['sys_id'], s['shelfmark']) for s in selected_items if s['cb'].value]
                            dlg.close()
                            for sid, shelf in to_add:
                                if not same_canvas():
                                    break
                                await _add_fragment_by_sys_id(
                                    sid, shelf, puzzle_meta, pending_fragment_meta, threshold_slider,
                                    still_wanted=same_canvas
                                )

                        async def add_all():
                            to_add = [(s['sys_id'], s['shelfmark']) for s in selected_items]
                            dlg.close()
                            for sid, shelf in to_add:
                                if not same_canvas():
                                    break
                                await _add_fragment_by_sys_id(
                                    sid, shelf, puzzle_meta, pending_fragment_meta, threshold_slider,
                                    still_wanted=same_canvas
                                )

                        ui.button(tr('Add Selected'), on_click=add_selected).props('flat dark color=primary')
                        ui.button(tr('Add All'), on_click=add_all).props('flat dark color=positive')
                        ui.button(tr('Close'), on_click=dlg.close).props('flat dark')
                dlg.open()

            ui.button(icon='list', on_click=on_add_from_list).props(
                'dense flat dark round size=sm'
            ).tooltip(tr('Add from List'))

            async def on_add_from_joins():
                """Show joined fragments for selected fragment and add them."""
                same_canvas = _canvas_guard()   # as in on_add_from_list
                from web.components.joins_panel import fetch_connected_fragments
                from shared.fjms_service import get_fjms_service

                # Get selected fragment's sys_id
                try:
                    key = await ui.run_javascript(
                        'window.puzzleCanvas && window.puzzleCanvas.canvas ? '
                        'window.puzzleCanvas.getSelectedKey() : null',
                        timeout=3.0
                    )
                except TimeoutError:
                    key = None

                if not key:
                    ui.notify(tr('Select a fragment first'), type='warning')
                    return

                sel_sys_id = key.split(',')[0] if key else ''
                if not sel_sys_id:
                    return

                # Resolve shelfmark from puzzle_meta or meta_mgr
                sel_shelfmark = ''
                if key in puzzle_meta:
                    sel_shelfmark = puzzle_meta[key].get('shelfmark', '')
                if not sel_shelfmark and state.meta_mgr:
                    sel_shelfmark, _ = state.meta_mgr.get_meta_for_id(sel_sys_id)
                    sel_shelfmark = sel_shelfmark or sel_sys_id

                # Fetch connected fragments OFF the event loop: it is blocking
                # Supabase + SQLite work, and force_refresh means it always goes
                # to the network. No per-user auth is involved (the joins read
                # is public, via the anonymous read client), so a worker gives
                # the same result. None = app stopping; the code below is None-safe.
                joins_data = await run.io_bound(
                    fetch_connected_fragments,
                    shelfmark=sel_shelfmark,
                    document_id=sel_sys_id,
                    pgpid=None,
                    force_refresh=True
                )

                total = joins_data.get('total_joins', 0) if joins_data else 0
                logger.info(f"Joins for {sel_sys_id} ({sel_shelfmark}): {total} user/PGP joins")

                # Also fetch FJMS scientific joins
                fjms_joins = []
                fjms_svc = get_fjms_service()
                if fjms_svc and fjms_svc.is_available():
                    fjms_joins = await run.io_bound(fjms_svc.get_join_group, sel_sys_id) or []

                # Build unique fragment map: sys_id -> shelfmark
                frag_map = {}
                if joins_data:
                    # Use fragment_details which has document_id + shelfmark
                    for fd in joins_data.get('fragment_details', []):
                        doc_id = fd.get('document_id', '')
                        shelf = fd.get('shelfmark', '')
                        if doc_id and doc_id != sel_sys_id and doc_id not in frag_map:
                            frag_map[doc_id] = shelf or doc_id

                    # Fallback: resolve shelfmarks from fragments list
                    for frag_shelf in joins_data.get('fragments', []):
                        if isinstance(frag_shelf, str):
                            # Check if already in frag_map by shelfmark
                            if frag_shelf in [v for v in frag_map.values()]:
                                continue
                            # Resolve to sys_id
                            if state.meta_mgr:
                                from genizah_core import normalize_shelfmark
                                norm = normalize_shelfmark(frag_shelf)
                                sid = state.meta_mgr._shelf_to_sys.get(norm) if hasattr(state.meta_mgr, '_shelf_to_sys') else None
                                if sid and sid != sel_sys_id and sid not in frag_map:
                                    frag_map[sid] = frag_shelf

                # Add FJMS joins
                for fj in fjms_joins:
                    alma_id = fj.get('alma_id', '')
                    if alma_id and alma_id != sel_sys_id and alma_id not in frag_map:
                        shelf = ''
                        if state.meta_mgr:
                            shelf, _ = state.meta_mgr.get_meta_for_id(alma_id)
                        scholars = ', '.join(fj.get('scholar_names', []))
                        label = (shelf or alma_id)
                        if scholars:
                            label += f' ({scholars})'
                        frag_map[alma_id] = label

                if not frag_map:
                    ui.notify(tr('No joins found for {}').format(sel_shelfmark), type='info')
                    return

                # Show dialog with checkboxes
                with ui.dialog() as dlg, ui.card().classes('w-96').style(
                    'background: #2d2d2d; color: #e0e0e0;'
                ):
                    ui.label(tr('Joins for: {}').format(sel_shelfmark)).classes(
                        'text-lg font-bold'
                    ).style('color: #e0e0e0;')

                    items_list = []
                    with ui.column().classes('w-full max-h-72 overflow-auto'):
                        # Skip fragments already on canvas
                        canvas_sys_ids = set(k.split(',')[0] for k in puzzle_meta)
                        for doc_id, label in frag_map.items():
                            if doc_id in canvas_sys_ids:
                                continue
                            cb = ui.checkbox(label, value=True).props('dark dense').style(
                                'color: #e0e0e0;'
                            )
                            # Extract clean shelfmark (strip scholar attribution)
                            clean_shelf = label.split(' (')[0] if ' (' in label else label
                            items_list.append({'sys_id': doc_id, 'shelfmark': clean_shelf, 'cb': cb})

                    if not items_list:
                        ui.label(tr('All joined fragments already on canvas')).style('color: #999;')

                    with ui.row().classes('w-full justify-end gap-2'):
                        async def add_joins():
                            to_add = [(s['sys_id'], s['shelfmark']) for s in items_list if s['cb'].value]
                            dlg.close()
                            for sid, shelf in to_add:
                                if not same_canvas():
                                    break
                                await _add_fragment_by_sys_id(
                                    sid, shelf, puzzle_meta, pending_fragment_meta, threshold_slider,
                                    still_wanted=same_canvas
                                )

                        ui.button(tr('Add Selected'), on_click=add_joins).props('flat dark color=primary')
                        ui.button(tr('Close'), on_click=dlg.close).props('flat dark')
                dlg.open()

            ui.button(icon='link', on_click=on_add_from_joins).props(
                'dense flat dark round size=sm'
            ).tooltip(tr('Add from Known Joins'))

            async def on_delete_selected():
                """Remove selected fragment(s) via JS and update session storage."""
                try:
                    removed = await ui.run_javascript(
                        'window.puzzleCanvas.removeSelected()',
                        timeout=3.0
                    )
                except TimeoutError:
                    return
                if removed and isinstance(removed, list):
                    for key in removed:
                        puzzle_meta.pop(key, None)
                    app.storage.tab['puzzle_fragments'] = puzzle_meta

            ui.separator().props('vertical').style('height: 20px')

            ui.button(icon='delete', on_click=on_delete_selected).props(
                'dense flat dark round size=sm color=negative'
            ).tooltip(tr('Remove Selected'))

            ui.separator().props('vertical').style('height: 20px')

            ui.button(tr('Flip'), icon='swap_horiz', on_click=lambda: ui.run_javascript(
                'window.puzzleCanvas.flipRectoVerso()'
            )).props('dense flat dark size=sm').tooltip(tr('Show other side (recto/verso)'))
            ui.button(tr('Flip Puzzle'), icon='sync_alt', on_click=lambda: ui.run_javascript(
                'window.puzzleCanvas.flipAllPuzzle()'
            )).props('dense flat dark size=sm').tooltip(tr('Flip all + mirror positions'))

            ui.separator().props('vertical').style('height: 20px')

            # Crop controls
            crop_btn = ui.button(tr('Crop'), icon='crop', on_click=lambda: _toggle_crop()).props(
                'dense flat dark size=sm'
            ).tooltip(tr('Crop edges of selected fragment'))
            crop_ok_btn = ui.button(icon='check', on_click=lambda: _crop_confirm()).props(
                'dense flat dark round size=sm color=positive'
            ).tooltip(tr('Apply crop'))
            crop_revert_btn = ui.button(icon='undo', on_click=lambda: _crop_revert()).props(
                'dense flat dark round size=sm color=warning'
            ).tooltip(tr('Revert crop'))
            crop_ok_btn.set_visibility(False)
            crop_revert_btn.set_visibility(False)

            def _toggle_crop():
                ui.run_javascript('''
                    var active = window.puzzleCanvas._cropMode;
                    if (active) {
                        window.puzzleCanvas.cropRevert();
                    } else {
                        window.puzzleCanvas.toggleCropMode(true);
                    }
                ''')
                is_cropping = not crop_ok_btn.visible
                crop_ok_btn.set_visibility(is_cropping)
                crop_revert_btn.set_visibility(is_cropping)

            def _crop_confirm():
                ui.run_javascript('window.puzzleCanvas.cropConfirm()')
                crop_ok_btn.set_visibility(False)
                crop_revert_btn.set_visibility(False)

            def _crop_revert():
                ui.run_javascript('window.puzzleCanvas.cropRevert()')
                crop_ok_btn.set_visibility(False)
                crop_revert_btn.set_visibility(False)

            ui.separator().props('vertical').style('height: 20px')

            ui.button(icon='flip_to_front', on_click=lambda: ui.run_javascript(
                'window.puzzleCanvas.bringForward()'
            )).props('dense flat dark round size=sm').tooltip(tr('Bring Forward'))
            ui.button(icon='flip_to_back', on_click=lambda: ui.run_javascript(
                'window.puzzleCanvas.sendBackward()'
            )).props('dense flat dark round size=sm').tooltip(tr('Send Backward'))

            ui.separator().props('vertical').style('height: 20px')

            ui.button(icon='palette', on_click=lambda: ui.run_javascript(
                'window.puzzleCanvas.cycleBgMode()'
            )).props('dense flat dark round size=sm').tooltip(tr('Cycle background'))
            ui.button(icon='fit_screen', on_click=lambda: ui.run_javascript(
                'window.puzzleCanvas.fitAll()'
            )).props('dense flat dark round size=sm').tooltip(tr('Fit All'))
            fullscreen_btn = ui.button(icon='fullscreen', on_click=lambda: ui.run_javascript(
                'window.puzzleCanvas.toggleFullscreen()'
            )).props('dense flat dark round size=sm').tooltip(tr('Full screen'))

            ui.separator().props('vertical').style('height: 20px')

            # Folio navigation
            folio_label_display = ui.label('').classes('text-grey-3 text-caption').style(
                'min-width: 24px; text-align: center;'
            )

            async def on_folio_prev():
                """Navigate the selected fragment to the previous folio page."""
                try:
                    key = await ui.run_javascript(
                        'window.puzzleCanvas && window.puzzleCanvas.canvas ? window.puzzleCanvas.getSelectedKey() : null',
                        timeout=3.0
                    )
                except TimeoutError:
                    return
                if key:
                    try:
                        label = await ui.run_javascript(
                            navigate_folio_js(key, -1),
                            timeout=15.0
                        )
                    except TimeoutError:
                        return
                    folio_label_display.text = label or ''
                    if key in puzzle_meta:
                        try:
                            new_fl_id = await ui.run_javascript(fragment_fl_id_js(key), timeout=3.0)
                        except TimeoutError:
                            new_fl_id = None
                        if new_fl_id:
                            puzzle_meta[key]['fl_id'] = new_fl_id
                            puzzle_meta[key]['folio_label'] = label or ''
                            app.storage.tab['puzzle_fragments'] = puzzle_meta
                            _refresh_fragment_select()

            async def on_folio_next():
                """Navigate the selected fragment to the next folio page."""
                try:
                    key = await ui.run_javascript(
                        'window.puzzleCanvas && window.puzzleCanvas.canvas ? window.puzzleCanvas.getSelectedKey() : null',
                        timeout=3.0
                    )
                except TimeoutError:
                    return
                if key:
                    try:
                        label = await ui.run_javascript(
                            navigate_folio_js(key, 1),
                            timeout=15.0
                        )
                    except TimeoutError:
                        return
                    folio_label_display.text = label or ''
                    # Update stored fl_id
                    if key in puzzle_meta:
                        try:
                            new_fl_id = await ui.run_javascript(fragment_fl_id_js(key), timeout=3.0)
                        except TimeoutError:
                            new_fl_id = None
                        if new_fl_id:
                            puzzle_meta[key]['fl_id'] = new_fl_id
                            puzzle_meta[key]['folio_label'] = label or ''
                            app.storage.tab['puzzle_fragments'] = puzzle_meta
                            _refresh_fragment_select()

            ui.button('<', on_click=on_folio_prev).props(
                'dense flat dark round size=sm'
            ).tooltip(tr('Previous Folio')).style('min-width: 28px; font-weight: bold;')
            ui.button('>', on_click=on_folio_next).props(
                'dense flat dark round size=sm'
            ).tooltip(tr('Next Folio')).style('min-width: 28px; font-weight: bold;')

            ui.separator().props('vertical').style('height: 20px')

            # Fragment selector combobox + Browse button
            fragment_select = ui.select(
                options={}, value=None
            ).props('dense dark outlined options-dense').style(
                'min-width: 180px; max-width: 260px; --q-field-border-color: #666;'
            ).tooltip(tr('Select fragment'))

            def _refresh_fragment_select():
                """Rebuild fragment selector options from puzzle_meta."""
                opts = {}
                for key, meta in puzzle_meta.items():
                    sm = meta.get('shelfmark', key.split(',')[0])
                    folio = meta.get('folio_label', '')
                    label = f"{sm} / {folio}" if folio else sm
                    opts[key] = label
                fragment_select.options = opts
                fragment_select.update()

            async def _on_fragment_select_change(e):
                """Select the fragment on the canvas when combo changes."""
                key = e.value if hasattr(e, 'value') else fragment_select.value
                if key and key in puzzle_meta:
                    try:
                        await ui.run_javascript(select_fragment_js(key), timeout=2.0)
                    except TimeoutError:
                        pass

            fragment_select.on('update:model-value', _on_fragment_select_change)

            def _browse_selected_fragment():
                """Open browse page for the selected fragment in a new tab."""
                key = fragment_select.value
                if not key or key not in puzzle_meta:
                    ui.notify(tr('Select a fragment first'), type='warning')
                    return
                sys_id = puzzle_meta[key].get('sys_id', '')
                if sys_id:
                    ui.run_javascript(open_browse_js(sys_id))

            ui.button(icon='open_in_new', on_click=_browse_selected_fragment).props(
                'dense flat dark round size=sm'
            ).tooltip(tr('Browse this fragment'))

            ui.separator().props('vertical').style('height: 20px')

            ui.button(icon='save', on_click=save_join).props(
                'dense flat dark color=primary round size=sm'
            ).tooltip(tr('Save Puzzle'))

            ui.button(icon='note_add', on_click=new_puzzle).props(
                'dense flat dark round size=sm'
            ).tooltip(tr('New Puzzle'))

            ui.button(icon='image', on_click=export_png).props(
                'dense flat dark round size=sm'
            ).tooltip(tr('Export PNG'))

            publish_btn = ui.button(icon='publish', on_click=toggle_publish).props(
                'dense flat dark round size=sm'
            ).tooltip(tr('Publish to Community'))

            def ask_or_share():
                """A question or a finding about the fragments on the canvas, on the Community page."""
                from web.components.comment_dialog import create_comment_dialog
                from web.pages.community_parts import describe
                laid = []
                for key, meta in puzzle_meta.items():
                    sys_id = meta.get('sys_id') or key.split(',', 1)[0]
                    laid.append((sys_id, describe(sys_id)[0] or meta.get('shelfmark') or ''))
                if not laid:
                    ui.notify(tr('Add a fragment first'), type='info')
                    return
                create_comment_dialog(laid[0][0], None, laid[0][1], others=laid[1:], can_comment=False).open()

            ui.button(icon='comment', on_click=ask_or_share).props(
                f'dense flat dark round size=sm aria-label="{tr("Ask or share with the community")}"'
            ).tooltip(tr('Ask or share with the community'))

            async def _open_joins_dialog():
                await refresh_docs_list()
                joins_dialog.open()
            ui.button(icon='folder_open', on_click=_open_joins_dialog).props(
                'dense flat dark round size=sm'
            ).tooltip(tr('Saved Joins'))

        # ── Toolbar Row 2: Sliders (compact) ──
        with ui.row().classes('puzzle-toolbar items-center gap-1'):
            ui.icon('zoom_in', size='xs').classes('text-grey-5')
            scale_slider = ui.slider(
                min=10, max=400, value=100, step=1
            ).props('dense dark').style('width: 120px')

            def on_scale_change(e):
                """Apply scale slider value to the selected fragment via JS."""
                if control_sync['active']:
                    return
                val = e.value if hasattr(e, 'value') else scale_slider.value
                ui.run_javascript(
                    f'window.puzzleCanvas.setSelectedScale({val / 100})'
                )
                schedule_auto_save()
            scale_slider.on('update:model-value', on_scale_change)
            same_scale.draw()
            puzzle_line_guides.draw_switch()

            ui.separator().props('vertical').style('height: 20px')

            ui.icon('rotate_right', size='xs').classes('text-grey-5')
            rotation_slider = ui.slider(
                min=-180, max=180, value=0, step=1
            ).props('dense dark').style('width: 120px')

            def on_rotation_change(e):
                """Apply rotation slider value to the selected fragment via JS."""
                if control_sync['active']:
                    return
                val = e.value if hasattr(e, 'value') else rotation_slider.value
                ui.run_javascript(
                    f'window.puzzleCanvas.setSelectedRotation({val})'
                )
                schedule_auto_save()
            rotation_slider.on('update:model-value', on_rotation_change)

            ui.separator().props('vertical').style('height: 20px')

            ui.icon('tune', size='xs').classes('text-grey-5')
            threshold_slider = ui.slider(
                min=10, max=150, value=30, step=1
            ).props('dense dark').style('width: 100px')

            async def on_threshold_change():
                """Re-fetch selected fragment image at new threshold."""
                if control_sync['active']:
                    return
                try:
                    key = await ui.run_javascript(
                        'window.puzzleCanvas && window.puzzleCanvas.canvas ? '
                        'window.puzzleCanvas.getSelectedKey() : null',
                        timeout=3.0
                    )
                except TimeoutError:
                    return
                if not key or key not in puzzle_meta:
                    return
                meta = puzzle_meta[key]
                new_threshold = threshold_slider.value
                fl_id = meta.get('fl_id', '')
                if not fl_id:
                    return
                processed = meta.get('processed', True)
                # Invalidate cache for old threshold
                await run.io_bound(
                    _invalidate_and_refetch, fl_id, new_threshold
                )
                meta_is_cul = meta.get('is_cul', False)
                url = puzzle_image_url(fl_id, new_threshold, bool(processed), bool(meta_is_cul))
                ui.run_javascript(reload_fragment_js(key, url, {
                    'fl_id': fl_id, 'threshold': new_threshold,
                    'size': 800, 'processed': processed,
                    'sys_id': meta.get('sys_id', ''),
                    'is_cul': meta_is_cul
                }))
                # Update Python storage
                meta['threshold'] = new_threshold
                app.storage.tab['puzzle_fragments'] = puzzle_meta

            threshold_slider.on('change', lambda: on_threshold_change())

        # ── Extension banner container (empty div, populated by JS) ──
        # Banner texts injected synchronously via add_body_html near line 2190
        ext_banner_container = ui.element('div').props('id=extBannerContainer')

        # ── Canvas area ──
        with ui.element('div').classes('puzzle-canvas-wrap') as canvas_wrap:
            ui.element('canvas').props('id=puzzleCanvas').style('width: 100%; height: 100%; display: block;')

        # Listen for JS delete events (keyboard, context menu, toolbar all dispatch this)
        def _sync_control_values(*, processed=None, threshold=None, scale=None, rotation=None, folio_label=None):
            """Update toolbar slider/label values from JS selection state without triggering change handlers."""
            control_sync['active'] = True
            try:
                if threshold is not None:
                    threshold_slider.value = int(round(threshold))
                    threshold_slider.update()
                if scale is not None:
                    scale_slider.value = int(round(scale * 100))
                    scale_slider.update()
                if rotation is not None:
                    rotation_slider.value = int(round(rotation))
                    rotation_slider.update()
                if folio_label is not None:
                    folio_label_display.text = folio_label
                    folio_label_display.update()
            finally:
                control_sync['active'] = False

        def _prune_saved_state(removed_keys):
            """Remove deleted fragment keys from the saved spatial state in session storage."""
            try:
                saved_state = app.storage.tab.get('puzzle_state')
            except RuntimeError:
                return
            if not saved_state:
                return
            try:
                state_data = json.loads(saved_state) if isinstance(saved_state, str) else saved_state
            except (json.JSONDecodeError, TypeError):
                return
            if not isinstance(state_data, dict):
                return
            changed = False
            for key in removed_keys:
                if key in state_data:
                    state_data.pop(key, None)
                    changed = True
            if changed:
                app.storage.tab['puzzle_state'] = json.dumps(state_data)

        def on_puzzle_delete(e):
            """Handle 'puzzle-delete' event: remove deleted keys from puzzle_meta and session."""
            try:
                removed = _parse_puzzle_event_args(e.args)
                if isinstance(removed, list):
                    for key in removed:
                        puzzle_meta.pop(key, None)
                        pending_fragment_meta.pop(key, None)
                    app.storage.tab['puzzle_fragments'] = puzzle_meta
                    _prune_saved_state(removed)
                    _refresh_fragment_select()
                    schedule_auto_save()
            except Exception:
                pass  # Browser storage operation failed; preference not persisted
        canvas_wrap.on('puzzle-delete', on_puzzle_delete)

        def on_puzzle_object_modified(e):
            """Handle Fabric.js object:modified -- trigger auto-save for saved documents."""
            schedule_auto_save()
        canvas_wrap.on('puzzle-object-modified', on_puzzle_object_modified)
        canvas_wrap.on('puzzle-same-scale', lambda e: same_scale.told(_parse_puzzle_event_args(e.args)))

        async def on_puzzle_add_result(e):
            """Handle 'puzzle-add-result' event: promote pending fragment to puzzle_meta on success."""
            payload = _parse_puzzle_event_args(e.args)
            if not isinstance(payload, dict):
                return
            key = payload.get('key')
            if not key:
                return
            for drew in add_waiters.pop(key, []):   # a confirm from the shelf waits for its answer
                if not drew.done():
                    drew.set_result(bool(payload.get('success')))
            pending = pending_fragment_meta.pop(key, None)
            loading_keys = doc_state['loading_keys']
            part_of_load = doc_state.get('loading') and key in loading_keys
            if not payload.get('success'):
                if pending:
                    ui.notify(f'Failed to load {pending.get("shelfmark", key)}', type='negative')
                # A failed image still answers for its part of the load. It
                # stays in puzzle_meta, so a save keeps its stored position.
                if part_of_load:
                    doc_state['load_failed'] = True
                    loading_keys.discard(key)
                    doc_state['load_pending'] = len(loading_keys)
                    if not loading_keys:
                        await _on_load_complete()
                return
            if not pending:
                # Fragment loaded but not from pending_fragment_meta (e.g. from load_document)
                # Still need to handle crop restore and loading counter
                pass
            else:
                js_meta = payload.get('meta') or {}
                if isinstance(js_meta, dict):
                    pending['fl_id'] = js_meta.get('fl_id', pending.get('fl_id', ''))
                    pending['threshold'] = js_meta.get('threshold', pending.get('threshold', 30))
                    pending['processed'] = js_meta.get('processed', pending.get('processed', True))
                    pending['size'] = js_meta.get('size', pending.get('size', 800))
                puzzle_meta[key] = pending
                app.storage.tab['puzzle_fragments'] = puzzle_meta
                if doc_state.get('url_add_key') == key:
                    # The tab now holds the fragment ?add= asked for, so a
                    # reload restores it and must not add it again.
                    doc_state['url_add_key'] = None
                    _drop_url_param('add')
                ui.notify(f'{pending.get("shelfmark", key)} ({pending.get("folio_label", "")})', type='positive')

            # Apply pending crop state for this fragment (from load_document).
            # Reliable because on_puzzle_add_result fires AFTER the image is fully loaded.
            pending_crop = doc_state.get('pending_crops', {}).get(key)
            if pending_crop:
                try:
                    await ui.run_javascript(apply_crop_js(key, pending_crop))
                except Exception:
                    pass  # Puzzle operation failed; continue with available data
                doc_state['pending_crops'].pop(key, None)

            # Clear the guard when every fragment of the load has answered.
            if part_of_load:
                loading_keys.discard(key)
                doc_state['load_pending'] = len(loading_keys)
                if not loading_keys:
                    try:
                        await ui.run_javascript('window.puzzleCanvas && window.puzzleCanvas.fitAll()')
                    except Exception:
                        pass  # JavaScript execution failed; non-fatal UI glitch
                    await _on_load_complete()

            _refresh_fragment_select()
            # A fragment the visitor added is an edit; one drawn by loading or
            # restoring a canvas is not.
            if pending:
                schedule_auto_save()
        canvas_wrap.on('puzzle-add-result', on_puzzle_add_result)

        async def _on_load_complete():
            # The guard first: a slow browser answering save_state's calls
            # must not hold back an edit made meanwhile.
            _load_finished()
            # Keep the loaded canvas's positions in the tab now, not at the
            # next periodic save, so a reload restores what is on screen.
            await save_state()
            _drop_doc_param_if_done()

        def on_puzzle_fragment_meta(e):
            """Handle 'puzzle-fragment-meta' event: update stored metadata after folio nav or bg toggle."""
            payload = _parse_puzzle_event_args(e.args)
            if not isinstance(payload, dict):
                return
            key = payload.get('key')
            meta = payload.get('meta')
            if not key or key not in puzzle_meta or not isinstance(meta, dict):
                return
            puzzle_meta[key]['fl_id'] = meta.get('fl_id', puzzle_meta[key].get('fl_id', ''))
            puzzle_meta[key]['threshold'] = meta.get('threshold', puzzle_meta[key].get('threshold', 30))
            puzzle_meta[key]['processed'] = meta.get('processed', puzzle_meta[key].get('processed', True))
            puzzle_meta[key]['size'] = meta.get('size', puzzle_meta[key].get('size', 800))
            # Another page of an external library's manuscript is another
            # address: without these a save kept the page left behind.
            for field in ('external_provider', 'page_index', 'image_url'):
                if meta.get(field) not in (None, ''):
                    puzzle_meta[key][field] = meta[field]
            if meta.get('fl_id') and meta.get('external_provider') == '':      # turned to an image of NLI's
                puzzle_meta[key].update(external_provider='', page_index=-1, image_url='')
            if meta.get('folio_label'):
                puzzle_meta[key]['folio_label'] = meta.get('folio_label')
            app.storage.tab['puzzle_fragments'] = puzzle_meta
            _refresh_fragment_select()
            schedule_auto_save()
        canvas_wrap.on('puzzle-fragment-meta', on_puzzle_fragment_meta)

        def on_puzzle_selection(e):
            """Handle 'puzzle-selection' event: sync toolbar controls with selected fragment state."""
            payload = _parse_puzzle_event_args(e.args)
            if not isinstance(payload, dict):
                return
            if not payload.get('hasSelection'):
                _sync_control_values(folio_label='')
                try:
                    fragment_select.value = None
                    fragment_select.update()
                except NameError:
                    pass
                return
            _sync_control_values(
                processed=payload.get('processed', True),
                threshold=payload.get('threshold', 30),
                scale=payload.get('scale', 1),
                rotation=payload.get('rotation', 0),
                folio_label=payload.get('folioLabel', '')
            )
            # Sync fragment selector combobox
            sel_key = payload.get('key')
            if sel_key:
                try:
                    fragment_select.set_value(sel_key)
                except (NameError, Exception):
                    pass
        canvas_wrap.on('puzzle-selection', on_puzzle_selection)

        def on_puzzle_fullscreen(e):
            """Handle 'puzzle-fullscreen' event: the button shows what a click will do."""
            payload = _parse_puzzle_event_args(e.args)
            on = isinstance(payload, dict) and bool(payload.get('on'))
            fullscreen_btn.props(f"icon={'fullscreen_exit' if on else 'fullscreen'}")
        canvas_wrap.on('puzzle-fullscreen', on_puzzle_fullscreen)

    # ── Initialize canvas after DOM is ready ──
    async def init_canvas():
        """Initialize the Fabric.js canvas and restore saved session state.

        Waits for Fabric.js CDN to load (retries up to 10 seconds), then
        initializes the canvas. Restores previously saved fragment metadata
        and spatial state from app.storage.tab, re-adding each fragment
        at its saved position/rotation/scale.
        """
        # Fire-and-forget: JS will retry until Fabric.js CDN loads
        ui.run_javascript('''
            (function tryInit(attempts) {
                if (typeof fabric !== "undefined") {
                    console.log("Fabric.js loaded:", fabric.version);
                    window.puzzleCanvas.init("puzzleCanvas");
                    if (window.puzzleCanvas.canvas) {
                        console.log("Canvas size:", window.puzzleCanvas.canvas.getWidth(), "x", window.puzzleCanvas.canvas.getHeight());
                    } else {
                        console.error("Canvas init failed — canvas element missing?");
                    }
                } else if (attempts < 50) {
                    setTimeout(function() { tryInit(attempts + 1); }, 200);
                } else {
                    console.error("Fabric.js failed to load after 10s");
                }
            })(0);
        ''')

        # The saved canvas is in tab storage, which can be read only once the
        # browser is connected. This task starts a fixed 0.5 s after the page
        # is built; on a slower page (right after signing in, for example) the
        # browser was not connected yet, the read failed quietly, and the
        # canvas came back empty. Wait for the connection instead.
        try:
            await _puzzle_client.connected(timeout=30.0)
        except Exception as e:
            logger.warning("puzzle: the browser did not connect; canvas not restored: %s", e)
            return

        # Signed in: the drafts this browser saved while signed out move into
        # the account, so a draft left open in this
        # tab is still the visitor's own after signing in.
        try:
            to_move = _saved_joins.browser_drafts_to_move()
            if to_move and to_move[1] == page_owner:
                ids = await run.io_bound(_saved_joins.browser_draft_ids, to_move[0])
                # Move only if this browser is still signed in to the same
                # account after the list was read, and only the drafts listed.
                moved = 0
                if ids and _saved_joins.browser_drafts_to_move() == to_move:
                    moved = await run.io_bound(_saved_joins.move_browser_drafts, *to_move, ids)
                if moved:
                    logger.info("puzzle: moved %d signed-out draft(s) into the account", moved)
                    ui.notify(tr('Drafts saved in this browser were added to your account ({}).').format(moved),
                              type='info')
        except Exception as e:
            logger.warning("puzzle: moving this browser's drafts into the account failed: %s", e)

        # Restore saved fragments. The tab's canvas is restored only for the
        # visitor who left it, with one carry-over: a canvas this browser made
        # while signed out follows the visitor into the account they sign in
        # to, with its open draft (moved into the account just above; if the
        # move failed, the draft does not load below and the canvas opens
        # unsaved). Every other owner change (another account, signing out,
        # an unknown owner) drops the whole tab state first, so an account's
        # canvas never reaches anyone else.
        try:
            tab_store = app.storage.tab
            recorded_owner = tab_store.get('puzzle_owner')
            if page_owner is not None and recorded_owner == page_owner:
                pass  # same visitor: restore as left
            elif (page_owner is not None
                  and page_owner.startswith(_saved_joins.USER_PREFIX)
                  and browser_owner is not None
                  and recorded_owner == browser_owner):
                pass  # signed-out canvas kept, with its draft (now the account's)
            else:
                tab_store['puzzle_fragments'] = {}
                tab_store['puzzle_state'] = None
                tab_store['puzzle_doc_id'] = None
            tab_store['puzzle_owner'] = page_owner
        except RuntimeError:
            pass
        if initial_doc:
            # auto_load_doc opens that document; this tab's canvas comes back
            # only if it cannot (restoring it first raced the document's load).
            return
        await _restore_tab_canvas()

    async def _restore_tab_canvas():
        """Bring back the canvas this tab held (after init_canvas's owner check).

        The tab's open draft is reopened from its saved copy, which every edit
        updates; the tab's own copy of it can be up to STATE_SAVE_INTERVAL_S
        older. Only a canvas with no draft of the visitor's is rebuilt from
        the tab.
        """
        try:
            saved_meta = app.storage.tab.get('puzzle_fragments', {})
            saved_state = app.storage.tab.get('puzzle_state')
            saved_doc_id = app.storage.tab.get('puzzle_doc_id')
        except RuntimeError:
            saved_meta = {}
            saved_state = None
            saved_doc_id = None
        has_canvas = _canvas_claim(doc_state, openings=1 if saved_doc_id else 0)
        if saved_doc_id:
            try:
                if await load_document(saved_doc_id, restoring=True):
                    return
            except Exception as e:
                logger.warning("puzzle: reopening the tab's draft failed: %s", e)
            if not has_canvas():
                return
            try:
                app.storage.tab['puzzle_doc_id'] = None  # not this visitor's (any more): open unsaved
            except RuntimeError:
                pass
        saved_meta = await _tab_found_again(saved_meta, has_canvas)
        if saved_meta is None:
            return
        same_scale.reopen(app.storage.tab, saved_meta)
        # Populate outer puzzle_meta so callbacks can find existing fragments
        if saved_meta and isinstance(saved_meta, dict):
            puzzle_meta.update(saved_meta)
            doc_state['loading'] = True
            doc_state['load_pending'] = len(saved_meta)
            doc_state['loading_keys'] = set(saved_meta)
        else:
            doc_state['loading'] = False
            doc_state['load_pending'] = 0

        if saved_meta and isinstance(saved_meta, dict):
            restorable_count = 0
            doc_state['pending_crops'] = {}
            for key, meta in saved_meta.items():
                fl_id = meta.get('fl_id', '')
                threshold = meta.get('threshold', 30)
                processed = meta.get('processed', True)
                ext_provider = meta.get('external_provider', '')
                meta_is_cul = meta.get('is_cul', False)

                if fl_id:
                    # NLI path
                    url = puzzle_image_url(fl_id, threshold, bool(processed), bool(meta_is_cul))
                elif ext_provider and meta.get('sys_id'):
                    # External library path (Oxford, Manchester, JTS, Cambridge CUDL)
                    page_idx = meta.get('page_index', 0) or 0
                    url = puzzle_ext_image_url(meta['sys_id'], page_idx, ext_provider, threshold, bool(processed), EXT_IMAGE_VERSION)
                else:
                    logger.warning(f"Session restore: skipping fragment {key} — no fl_id or external_provider")
                    continue

                restorable_count += 1

                # Default positions if no saved state
                x, y = 100, 100
                rotation, scaleX, scaleY = 0, 1.0, 1.0
                flipH, flipV = False, False

                if saved_state:
                    try:
                        state_data = json.loads(saved_state) if isinstance(saved_state, str) else saved_state
                        if key in state_data:
                            s = state_data[key]
                            x = s.get('x', 100)
                            y = s.get('y', 100)
                            rotation = s.get('rotation', 0)
                            scaleX = s.get('scaleX', 1.0)
                            scaleY = s.get('scaleY', 1.0)
                            flipH = s.get('flipH', False)
                            flipV = s.get('flipV', False)
                            crop = s.get('crop') or {}
                            if (crop.get('originalWidth') and crop.get('originalHeight')
                                    and s.get('centerX') is not None and s.get('centerY') is not None):
                                # Applied once the image is drawn (on_puzzle_add_result).
                                doc_state['pending_crops'][key] = {
                                    'cropX': crop.get('cropX', 0),
                                    'cropY': crop.get('cropY', 0),
                                    'crop_right': crop['originalWidth'] - crop.get('cropX', 0) - crop.get('width', 0),
                                    'crop_bottom': crop['originalHeight'] - crop.get('cropY', 0) - crop.get('height', 0),
                                    'centerX': s['centerX'],
                                    'centerY': s['centerY'],
                                }
                            if s.get('centerX') is not None and s.get('centerY') is not None:
                                x = s.get('centerX', x)
                                y = s.get('centerY', y)
                                center_origin = True
                            else:
                                center_origin = False
                        else:
                            center_origin = False
                    except (json.JSONDecodeError, TypeError):
                        center_origin = False
                else:
                    center_origin = False

                sys_id = meta.get('sys_id', '')
                js_meta = {
                    'fl_id': fl_id, 'threshold': threshold,
                    'size': 800, 'processed': processed,
                    'sys_id': sys_id,
                    'is_cul': meta_is_cul,
                    'external_provider': ext_provider,
                    'page_index': meta.get('page_index', 0),
                    'image_url': meta.get('image_url', ''),
                }
                ui.run_javascript(add_fragment_js(key, url, x, y, rotation, scaleX, flipH, flipV, js_meta,
                                                  pos_origin=False, center_origin=center_origin))
            # Fix load_pending to match actually restored count (not saved_meta count)
            if restorable_count != len(saved_meta):
                # Remove skipped entries from puzzle_meta so save/export stays in sync
                restored_keys = {k for k, m in saved_meta.items()
                                 if m.get('fl_id') or (m.get('external_provider') and m.get('sys_id'))}
                for ghost_key in list(puzzle_meta):
                    if ghost_key not in restored_keys:
                        del puzzle_meta[ghost_key]
                app.storage.tab['puzzle_fragments'] = puzzle_meta
                doc_state['loading_keys'] = set(restored_keys)
                doc_state['load_pending'] = restorable_count
                if restorable_count == 0:
                    _load_finished()

        # Saved documents list is refreshed on-demand when dialog opens

    # Capture the NiceGUI client so delayed tasks can use UI functions.
    # asyncio.ensure_future loses the slot stack, so we must re-enter it.
    from nicegui import context as _nicegui_ctx
    _puzzle_client = _nicegui_ctx.client

    async def _after_delay(delay, coro_func, *args):
        await asyncio.sleep(delay)
        try:
            with _puzzle_client:
                await coro_func(*args)
        except Exception as e:
            logger.exception(f"Puzzle _after_delay error in {coro_func.__name__}")

    # Set once init_canvas has finished or given up. The ?add= / ?doc= start-up
    # steps wait for it instead of relying on their fixed delays, which a slow
    # browser connection can outrun: after signing in, ?doc= then looked the
    # draft up before it had moved into the account.
    canvas_ready = asyncio.Event()

    async def _init_canvas_then_signal():
        try:
            await init_canvas()
        finally:
            canvas_ready.set()

    async def _wait_for_canvas() -> bool:
        """True once init_canvas has finished; False if the page went away
        first. No time cap: a step that ran while the restore was still going
        (a slow lookup, say) could mix the restored canvas into the one it
        opens."""
        while not canvas_ready.is_set():
            if getattr(page_client, '_deleted', False):
                return False
            try:
                await asyncio.wait_for(canvas_ready.wait(), timeout=5.0)
            except asyncio.TimeoutError:
                pass
        return True

    asyncio.ensure_future(_after_delay(0.5, _init_canvas_then_signal))

    # ── Handle initial_add query parameter ──
    if initial_add:
        add_sys_id, add_fl_id, add_page_index, add_suffix = parse_puzzle_add(initial_add)
        async def auto_add():
            """Auto-add a fragment from the initial_add query parameter after canvas init."""
            import asyncio
            if not await _wait_for_canvas():
                return
            await asyncio.sleep(1.0)

            fl_id = add_fl_id
            folio_label = '1r'
            image_url = ''
            external_provider = ''
            page_index = add_page_index

            # Always resolve folios to detect external providers (Oxford, Manchester, etc.)
            # even when FL ID is provided — NLI stub FL IDs for external libraries return 503,
            # so using them directly causes a ~20s fallback chain before the image loads.
            same_canvas = startup_canvas
            if not same_canvas():
                return  # the visitor opened something else while the page was starting
            folios, page_index = await run.io_bound(_folios_and_place, add_sys_id, add_suffix, page_index)
            if not same_canvas():
                return  # another document was opened meanwhile: not added to it
            if folios:
                # If _resolve_folios found an external provider, use that path
                # (much faster than waiting for NLI timeouts)
                if folios[0].get('external_provider'):
                    # Match the provided FL ID to a folio, or use first
                    matched = None
                    if fl_id:
                        for f in folios:
                            if f.get('fl_id') == fl_id:
                                matched = f
                                break
                    if page_index >= 0 and page_index < len(folios):
                        first = folios[page_index]
                    elif matched:
                        first = matched
                    else:
                        first = folios[0]
                    fl_id = ''  # clear NLI stub FL ID — use external path
                    folio_label = first.get('label', '1r')
                    image_url = first.get('image_url', '')
                    external_provider = first.get('external_provider', '')
                    page_index = first.get('page_index', 0)
                elif not fl_id:
                    # No FL ID provided and NLI path — use first folio
                    if page_index >= 0 and page_index < len(folios):
                        first = folios[page_index]
                    else:
                        first = folios[0]
                    fl_id = first.get('fl_id', '')
                    folio_label = first.get('label', '1r')
                    image_url = first.get('image_url', '')
                    external_provider = first.get('external_provider', '')
                    if page_index < 0:
                        page_index = first.get('page_index', 0)

            if not fl_id and not external_provider:
                ui.notify(tr('No images found for this manuscript'), type='warning')
                return
            key = f"{add_sys_id},{folio_label}"
            # CUL/T-S threshold matching desktop defaults
            threshold = 30.0
            is_cul = False

            if fl_id:
                if state.meta_mgr:
                    lib_code = state.meta_mgr.get_library_for_id(add_sys_id) or ''
                    if lib_code == 'CUL':
                        is_cul = True
                if not is_cul:
                    sm = ''
                    if state.meta_mgr:
                        sm, _ = state.meta_mgr.get_meta_for_id(add_sys_id)
                    if sm:
                        s = guide_shelfmark(add_sys_id, sm)
                        if s.startswith(('T-S', 'OR.', 'ADD.')):
                            is_cul = True
                if is_cul:
                    threshold = 150.0
                url = puzzle_image_url(fl_id, threshold, True, is_cul)
                js_meta = {
                    'fl_id': fl_id, 'threshold': threshold,
                    'size': 800, 'processed': True,
                    'sys_id': add_sys_id, 'is_cul': is_cul
                }
            else:
                # External library path
                pg = page_index if page_index >= 0 else 0
                # Cambridge CUDL images (Mosseri etc.) have blue mats like CUL T-S
                ext_is_cul = external_provider == 'cambridge'
                ext_processed = external_provider != 'oxford'
                ext_threshold = 150.0 if ext_is_cul else threshold
                url = puzzle_ext_image_url(add_sys_id, pg, external_provider, ext_threshold, ext_processed, EXT_IMAGE_VERSION)
                js_meta = {
                    'fl_id': '', 'image_url': image_url, 'threshold': ext_threshold, 'size': 800,
                    'processed': ext_processed, 'sys_id': add_sys_id, 'is_cul': ext_is_cul,
                    'external_provider': external_provider, 'page_index': pg
                }

            frag_offset = len(puzzle_meta) * 50
            ui.run_javascript(add_fragment_js(key, url, 100 + frag_offset, 100 + frag_offset, 0, 1.0, False, False, js_meta))

            shelfmark = ''
            if state.meta_mgr:
                sm, _ = state.meta_mgr.get_meta_for_id(add_sys_id)
                shelfmark = sm or ''

            # ?add= leaves the address when this fragment is on the canvas
            # (on_puzzle_add_result): dropped earlier, a reload while its
            # picture was loading lost it; never dropped, every reload added it again.
            doc_state['url_add_key'] = key

            # Use effective values (ext_threshold/ext_processed set for external path)
            eff_threshold = ext_threshold if external_provider else threshold
            eff_processed = ext_processed if external_provider else True
            pending_fragment_meta[key] = {
                'sys_id': add_sys_id,
                'shelfmark': shelfmark,
                'folio_label': folio_label,
                'fl_id': fl_id,
                'threshold': eff_threshold,
                'processed': eff_processed,
                'size': 800,
                'image_url': image_url,
                'external_provider': external_provider,
                'page_index': page_index if page_index >= 0 else 0,
            }

        asyncio.ensure_future(_after_delay(1.5, auto_add))

    # ── Consume puzzle_staging bulk handoff from Joins Lab ──
    # POP + VALIDATE synchronously on the event loop (one-shot — safe_user_pop
    # reads + deletes atomically; the page body runs on the event loop so storage
    # context is available; NEVER pop inside a run.io_bound closure — Pitfall 4).
    # create_puzzle_page is SYNC (def, not async def) — so no await here.
    # The deferred bulk-add runs inside auto_add_bulk, scheduled via _after_delay
    # (mirrors the existing single-fragment auto_add pattern at :3779-3911 — B2).
    bulk = safe_user_pop('puzzle_staging', None)
    if isinstance(bulk, dict) and bulk.get('schema_version') == 1 and bulk.get('fragments'):
        # the Puzzle's limit, as the handoff writes it (web/joins_lab_storage.py::PUZZLE_STAGING_MAX)
        bulk_fragments = list(bulk.get('fragments', []))[:PUZZLE_MAX_ITEMS]

        async def auto_add_bulk():
            """Deferred sequential bulk-add from puzzle_staging.

            Runs AFTER canvas init (mirroring auto_add at :3794).  Awaits
            _add_fragment_by_sys_id for each staged sys_id SEQUENTIALLY —
            anchor (index 0) first.  Scheduled via asyncio.ensure_future(
            _after_delay(1.5, auto_add_bulk)) so it runs after init_canvas
            completes.

            B2 / V3: this is an inner async def; create_puzzle_page is SYNC —
            there is no await in the sync body.
            """
            if not await _wait_for_canvas():
                return
            if not startup_canvas():
                return  # the visitor opened something else while the page was starting
            _same_canvas = startup_canvas
            clear_first = False
            if bulk.get('source') == 'join':
                if set(bulk_fragments) == {k.split(',', 1)[0] for k in (*puzzle_meta, *pending_fragment_meta)}:
                    return  # the join that is already there, and as the visitor laid it
                if doc_state['current_doc_id']:
                    # A whole join or document opens as a puzzle of its own,
                    # not inside the saved draft this tab had open (which
                    # would then auto-save with these fragments added). The
                    # draft stays saved.
                    clear_first = True
                elif puzzle_meta or pending_fragment_meta:
                    # An unsaved canvas exists only in this tab: the join
                    # neither mixes into it nor replaces it without a word.
                    with ui.dialog() as ask, ui.card().classes('w-96 p-4').style(
                        'background: var(--bg-card); color: var(--text-primary);'
                    ):
                        ui.label(tr('There is an unsaved puzzle on screen.')).classes(
                            'text-lg font-bold').style('color: var(--text-primary);')
                        ui.label(tr("Replace it with this join, or add the join's fragments to it?")
                                 ).classes('text-sm').style('color: var(--text-secondary);')
                        with ui.row().classes('w-full justify-end gap-2'):
                            ui.button(tr('Replace'), on_click=lambda: ask.submit('replace')
                                      ).props('flat color=primary')
                            ui.button(tr('Add to it'), on_click=lambda: ask.submit('add')).props('flat')
                            ui.button(tr('Cancel'), on_click=lambda: ask.submit(None)).props('flat')
                    # None: cancelled or dismissed. If the page is closed with
                    # the question still open no answer ever comes, so the
                    # wait also ends when the page has gone.
                    async def _answer():
                        return await ask
                    waiting = asyncio.ensure_future(_answer())
                    while not waiting.done():
                        if getattr(page_client, '_deleted', False):
                            waiting.cancel()
                            return
                        await asyncio.wait([waiting], timeout=2.0)
                    choice = waiting.result()
                    if choice is None or not startup_canvas():
                        return
                    clear_first = choice == 'replace'
            if clear_first:
                own_canvas = doc_state['canvas_epoch'] + 1   # what new_puzzle makes it
                await new_puzzle()
                if doc_state['canvas_epoch'] != own_canvas:
                    return  # replaced again while it was being cleared
                _same_canvas = _canvas_guard()
            # The join is for this canvas. If another document is opened (or
            # a new puzzle started) while its fragments are still being looked
            # up, the rest are not added there: they would be auto-saved into
            # a draft that has nothing to do with this join.

            # What fits the canvas's room (the Puzzle's limit, PUZZLE_MAX_ITEMS,
            # with what it holds): the rest are not added, and the reader is
            # told how many. Each fragment is charged once its key is known
            # (room_for): one whose key is on the canvas is drawn again in its
            # place, free. Every one handed over is tried in its order while
            # there is room (one without an image leaves its place to the
            # next); when the canvas looks full, the images still loading are
            # waited for first (one that fails frees its place),
            # and then only a manuscript already on it is looked up (its
            # fragment may be the one there).
            def _on_canvas():
                return set(puzzle_meta) | set(pending_fragment_meta)

            async def _loading_answered():
                keys = list(pending_fragment_meta)
                if not keys:
                    return
                loop = asyncio.get_running_loop()
                waits = []
                for key in keys:
                    drew = loop.create_future()
                    add_waiters.setdefault(key, []).append(drew)
                    waits.append((key, drew))
                await asyncio.wait([drew for _key, drew in waits], timeout=PUZZLE_CONFIRM_WAIT)
                for key, drew in waits:
                    waiting = add_waiters.get(key)
                    if waiting and drew in waiting:
                        waiting.remove(drew)
                        if not waiting:
                            add_waiters.pop(key, None)

            left_out = 0

            def _room_for(key):
                nonlocal left_out
                held = _on_canvas()
                if key in held or len(held) < PUZZLE_MAX_ITEMS:
                    return True
                left_out += 1
                return False

            for entry in bulk_fragments:
                sys_id, _fl_id, page, _volume = parse_puzzle_add(entry)     # the shelf picker names the image chosen
                if not _same_canvas():
                    return
                if not sys_id:
                    continue
                held = _on_canvas()
                if len(held) >= PUZZLE_MAX_ITEMS and not any(k.split(',', 1)[0] == sys_id for k in held):
                    await _loading_answered()
                    if not _same_canvas():
                        return
                    held = _on_canvas()
                if len(held) >= PUZZLE_MAX_ITEMS and not any(k.split(',', 1)[0] == sys_id for k in held):
                    left_out += 1                  # full: not looked up at all
                    continue
                shelfmark = ''
                try:
                    if state.meta_mgr:
                        sm, _ = state.meta_mgr.get_meta_for_id(sys_id)
                        shelfmark = sm or ''
                except Exception:
                    pass
                await _add_fragment_by_sys_id(
                    sys_id, shelfmark, puzzle_meta,
                    pending_fragment_meta, threshold_slider,
                    still_wanted=_same_canvas, room_for=_room_for,
                    pair=bulk_fragments.index(entry) + 1 if len(bulk_fragments) == 2 else 0, page=page,
                )
            if left_out and _same_canvas():
                ui.notify(tr('The puzzle holds up to {n} fragments. Not added: {m}').format(
                    n=f"{PUZZLE_MAX_ITEMS:,}", m=f"{left_out:,}"), type='warning')

        # Schedule via the SAME _after_delay wrapper the single-add uses —
        # it re-enters the client context with ``with _puzzle_client:`` and
        # try/excepts (mirror: asyncio.ensure_future(_after_delay(1.5, auto_add))).
        asyncio.ensure_future(_after_delay(1.5, auto_add_bulk))

    # ── Handle initial_doc query parameter (load saved document by ID) ──
    if initial_doc:
        async def auto_load_doc():
            """Auto-load a saved document from the initial_doc query parameter."""
            import asyncio
            if not await _wait_for_canvas():
                return
            await asyncio.sleep(1.0)
            has_canvas = _canvas_claim(doc_state, openings=1)
            if await load_document(initial_doc, from_url=True):
                # Once it is fully drawn the tab itself restores it, and the
                # address must not open it again over what the tab holds
                # later. A document that did not open keeps its address: it
                # may open after signing in.
                doc_state['url_doc_loaded'] = True
                _drop_doc_param_if_done()   # at once for a document with no fragments
            elif has_canvas():   # not after a later opening or New Puzzle: that one has the canvas
                await _restore_tab_canvas()

        asyncio.ensure_future(_after_delay(1.5, auto_load_doc))

    # ── Periodic state save ──
    async def save_state():
        """Keep the canvas positions in the tab (every STATE_SAVE_INTERVAL_S).

        Only this tab's restore reads them (and discards them for another
        visitor); no saved join is written here.
        """
        try:
            # Not while pictures are being replaced, and not if a replacement
            # began between the two reads below (as in _auto_save_now): the
            # tab would keep the places from before a flip beside the sides
            # from after it.
            token = await _canvas_save_token()
            if token is None:
                return
            state_json = await ui.run_javascript(
                'window.puzzleCanvas && window.puzzleCanvas.canvas && !window.puzzleCanvas.isBusy()'
                ' ? window.puzzleCanvas.getState() : null',
                timeout=5.0
            )
            if not state_json:
                return
            state = json.loads(state_json) if isinstance(state_json, str) else dict(state_json)
            crop_json = await ui.run_javascript(
                'window.puzzleCanvas && window.puzzleCanvas.canvas ? window.puzzleCanvas.getCropState() : null',
                timeout=5.0
            )
            if await _canvas_save_token() != token:
                return
            crops = json.loads(crop_json) if isinstance(crop_json, str) and crop_json else {}
            for key, crop in (crops if isinstance(crops, dict) else {}).items():
                if key in state:
                    state[key]['crop'] = crop
            # A fragment on this canvas but not drawn (still loading, or its
            # image failed) keeps the position it had, rather than going back
            # to the default.
            previous = app.storage.tab.get('puzzle_state')
            if previous:
                previous = json.loads(previous) if isinstance(previous, str) else previous
                kept = {key: previous[key] for key in puzzle_meta if key not in state and key in previous}
                if kept:
                    state = {**_beside_missing(state), **kept}
            app.storage.tab['puzzle_state'] = json.dumps(state)
        except Exception:
            pass  # Page may not be active or JS not ready

    async def _periodic_save_loop():
        while True:
            await asyncio.sleep(STATE_SAVE_INTERVAL_S)
            if getattr(page_client, '_deleted', False):
                break
            try:
                # This task has no page of its own (NiceGUI keeps one per
                # task): without it nothing was ever saved, and a reload put
                # every fragment back at the default position.
                with page_client:
                    await save_state()
            except Exception:
                if getattr(page_client, '_deleted', False):
                    break
                await asyncio.sleep(1.0)

    asyncio.ensure_future(_periodic_save_loop())


def _get_port():
    """Get the app port for internal API calls."""
    import os
    return int(os.environ.get('GENIZAH_PORT', 8081))
