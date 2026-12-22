// The Reading Desk's image viewer: zoom, rotate, drag, brightness, contrast, gamma and invert,
// one view per image id -- rd-viewer-<fragment>-<page> on the desk (web/pages/browse_desk_images.py),
// rd-page-viewer-<n> in All pages (web/pages/browse_all_pages.py), the puzzle images' own.
//
// Loaded once with the page by web/pages/browse.py (it used to be sent with every drawing of the
// desk). Each drawing of the desk or of All pages calls rdViewerDrawn(): it makes every image anew,
// unzoomed, under ids that are used again, so the views kept for the old ones go (or the first
// zoom or drag on a new image would jump to where an old one had been left), and dragging is set
// up on the new ones.
//
// An image drawn smaller first (data-zoom-src: All pages) is replaced by its full image when the
// reader zooms in past 100%: loaded aside, and swapped in once it has come.
//
// Checked by tests/js/reading_desk_viewer_check.js.
(function () {
    'use strict';
    if (window.__rdViewerInstalled) return;
    window.__rdViewerInstalled = true;
    window.rdViewers = {};

    function rdInitState(viewerId) {
        if (!window.rdViewers[viewerId]) window.rdViewers[viewerId] = {scale: 1, rotation: 0, x: 0, y: 0, isDragging: false, brightness: 0, contrast: 0, gamma: 1.0, invert: false};
        return window.rdViewers[viewerId];
    }

    function rdTransform(img, state) {
        img.style.transform = 'translate(' + state.x + 'px, ' + state.y + 'px) rotate(' + state.rotation + 'deg) scale(' + state.scale + ')';
    }

    function rdApplyFilters(viewerId) {
        const s = window.rdViewers[viewerId];
        if (!s) return;
        const img = document.getElementById(viewerId);
        if (!img) return;
        const b = 1 + s.brightness / 100;
        const c = 1 + s.contrast / 100;
        const inv = s.invert ? 1 : 0;
        let f = 'brightness(' + b + ') contrast(' + c + ') invert(' + inv + ')';
        if (s.gamma !== 1.0) {
            const filterId = 'gamma-' + viewerId;
            let svgFilter = document.getElementById(filterId);
            if (!svgFilter) {
                const svgNS = 'http://www.w3.org/2000/svg';
                const svg = document.createElementNS(svgNS, 'svg');
                svg.style.cssText = 'position:absolute;width:0;height:0';
                const filter = document.createElementNS(svgNS, 'filter');
                filter.setAttribute('id', filterId);
                const ct = document.createElementNS(svgNS, 'feComponentTransfer');
                ['R', 'G', 'B'].forEach(function (ch) {
                    const fn = document.createElementNS(svgNS, 'feFunc' + ch);
                    fn.setAttribute('type', 'gamma');
                    fn.setAttribute('amplitude', '1');
                    fn.setAttribute('exponent', '1.0');
                    ct.appendChild(fn);
                });
                filter.appendChild(ct);
                svg.appendChild(filter);
                document.body.appendChild(svg);
                svgFilter = filter;
            }
            const exp = 1.0 / s.gamma;
            svgFilter.querySelectorAll('feFuncR, feFuncG, feFuncB').forEach(function (fn) { fn.setAttribute('exponent', exp); });
            f += ' url(#' + filterId + ')';
        }
        img.style.filter = f;
    }

    // The full image of one drawn smaller first, once the reader zooms in. Not over an image a
    // fallback put there (handleImageError: its address is the one that answered), and not for an
    // image no longer on the page or no longer showing what it was drawn with.
    function rdFullImage(img) {
        const full = img.dataset ? img.dataset.zoomSrc : '';
        if (!full || img.dataset.zoomFull) return;
        if (img.dataset.triedOxford || img.dataset.triedManifest || img.dataset.triedServerProxy) return;
        img.dataset.zoomFull = 'loading';
        const drawn = img.getAttribute('src');
        const aside = new Image();
        aside.onload = function () {
            img.dataset.zoomFull = 'done';
            if (img.isConnected !== false && img.getAttribute('src') === drawn) img.src = full;
        };
        aside.onerror = function () { img.dataset.zoomFull = 'failed'; };
        aside.src = full;
    }

    window.rdZoom = function (viewerId, delta) {
        const state = rdInitState(viewerId);
        state.scale = Math.max(0.25, Math.min(4, state.scale + delta));
        const img = document.getElementById(viewerId);
        if (img) {
            rdTransform(img, state);
            if (state.scale > 1) rdFullImage(img);
        }
        const label = document.getElementById(viewerId + '-zoom-label');
        if (label) label.textContent = Math.round(state.scale * 100) + '%';
    };

    window.rdRotate = function (viewerId, degrees) {
        const state = rdInitState(viewerId);
        state.rotation = (state.rotation + degrees + 360) % 360;
        const img = document.getElementById(viewerId);
        if (img) rdTransform(img, state);
    };

    window.rdResetView = function (viewerId) {
        if (!window.rdViewers[viewerId]) return;
        const state = window.rdViewers[viewerId];
        state.scale = 1; state.rotation = 0; state.x = 0; state.y = 0;
        state.brightness = 0; state.contrast = 0; state.gamma = 1.0; state.invert = false;
        const img = document.getElementById(viewerId);
        if (img) { img.style.transform = 'translate(0px, 0px) rotate(0deg) scale(1)'; img.style.filter = ''; }
        const label = document.getElementById(viewerId + '-zoom-label');
        if (label) label.textContent = '100%';
    };

    window.rdSetBrightness = function (viewerId, val) { rdInitState(viewerId).brightness = val; rdApplyFilters(viewerId); };
    window.rdSetContrast = function (viewerId, val) { rdInitState(viewerId).contrast = val; rdApplyFilters(viewerId); };
    window.rdSetGamma = function (viewerId, val) { rdInitState(viewerId).gamma = val; rdApplyFilters(viewerId); };
    window.rdToggleInvert = function (viewerId) { const s = rdInitState(viewerId); s.invert = !s.invert; rdApplyFilters(viewerId); };
    window.rdResetAdjustments = function (viewerId) {
        const s = rdInitState(viewerId);
        s.brightness = 0; s.contrast = 0; s.gamma = 1.0; s.invert = false;
        rdApplyFilters(viewerId);
    };

    // One pair of window listeners for every image: the image being dragged is found by its id.
    // (A pair per image, added at each init and never removed, piled up as the filmstrip view
    // redraws its image on every thumbnail -- with the replaced <img> kept alive by them.)
    window.rdDragging = null;
    window.addEventListener('mousemove', function (e) {
        const id = window.rdDragging;
        if (!id) return;
        const state = window.rdViewers[id];
        const img = document.getElementById(id);
        if (!state || !img) { window.rdDragging = null; return; }
        state.x = e.clientX - state.startX;
        state.y = e.clientY - state.startY;
        rdTransform(img, state);
    });
    window.addEventListener('mouseup', function () {
        const id = window.rdDragging;
        if (!id) return;
        window.rdDragging = null;
        const state = window.rdViewers[id];
        if (state) state.isDragging = false;
        const img = document.getElementById(id);
        if (img) img.style.cursor = 'grab';
    });

    window.rdInitDrag = function (viewerId) {
        const img = document.getElementById(viewerId);
        if (!img || img.dataset.rdDragInit) return;
        img.dataset.rdDragInit = 'true';
        rdInitState(viewerId);
        img.style.cursor = 'grab';
        img.ondragstart = function (e) { e.preventDefault(); };
        img.onmousedown = function (e) {
            if (e.button !== 0) return;
            e.preventDefault();
            const state = rdInitState(viewerId);
            state.isDragging = true;
            state.startX = e.clientX - state.x;
            state.startY = e.clientY - state.y;
            window.rdDragging = viewerId;
            img.style.cursor = 'grabbing';
        };
        img.onwheel = function (e) {
            // All pages: its images are a scrolling stack, each the pane's height. The wheel
            // scrolls it, and zooms with Ctrl (as a trackpad's pinch comes).
            if (!e.ctrlKey && !e.metaKey && img.closest && img.closest('.rd-pages-image-pane')) return;
            e.preventDefault();
            window.rdZoom(viewerId, e.deltaY > 0 ? -0.25 : 0.25);
        };
    };

    // A drawing of the desk or of All pages: the views of the images it replaced go, and
    // dragging is set up on its images once they are on the page.
    window.rdViewerDrawn = function (delay) {
        window.rdViewers = {};
        setTimeout(function () {
            document.querySelectorAll('.rd-zoomable').forEach(function (img) {
                if (img.id) window.rdInitDrag(img.id);
            });
        }, delay === undefined ? 300 : delay);
    };
})();
