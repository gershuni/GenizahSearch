// The Reading Desk keeps the reader's place on the page when it is redrawn.
//
// 1. A control that redraws the desk (class "rd-redraws": the image and text views, a fragment's
//    up, down and remove) is destroyed by the redraw it asks for. A mouse click leaves the focus
//    in it, and when the focused element leaves the page the browser takes the page to its top
//    (2026-11-22: "switching between One at a time and the other options jumps the page to
//    top"). The focus is let go as soon as the control is clicked, before the server answers.
//
// 2. The two panes of "All images" scroll in step (rdSyncPanes). They used scrollIntoView, which
//    also scrolls the page, and the observers report where the panes already are as soon as they
//    are set up: every redraw moved the page to the top of the text side. Each pane is now
//    scrolled on its own, and the first report is not followed.
//
// 3. All pages (web/pages/browse_all_pages.py) is the same pair of panes for one manuscript, in
//    step page by page: rdSyncPanes with its own panes and ids, following the panes' scrolling
//    itself. An observer sees only the headings that cross its line while it looks, so a fast
//    scroll, a dragged scroll bar or a page of text longer than the pane went unfollowed.
//    Its images hidden and shown again: they come back at the page the text is on
//    (rdPanesRejoin), not where they were left.
//
// Loaded by web/pages/browse.py; checked by tests/js/reading_desk_place_check.js.
(function () {
    'use strict';
    if (window.__rdPlaceInstalled) return;
    window.__rdPlaceInstalled = true;

    document.addEventListener('click', function (event) {
        var target = event.target;
        var control = target && target.closest ? target.closest('.rd-redraws') : null;
        if (!control) return;
        setTimeout(function () {
            var active = document.activeElement;
            if (active && active !== document.body && control.contains(active) && active.blur) active.blur();
        }, 0);
    }, true);

    // The pane's own scroll that brings ``target`` to its top (never the page's); ``instant``:
    // there at once, not gliding.
    function scrollPaneTo(pane, target, instant) {
        var top = pane.scrollTop + target.getBoundingClientRect().top - pane.getBoundingClientRect().top;
        pane.scrollTo({ top: Math.max(0, top), behavior: instant ? 'auto' : 'smooth' });
    }

    function follow(fromPrefix, toPrefix, toPane, state) {
        var first = true;
        return function (entries) {
            if (first) { first = false; return; }  // where the panes already are: nothing to follow
            if (state.syncing) return;
            for (var i = 0; i < entries.length; i++) {
                var entry = entries[i];
                if (!entry.isIntersecting) continue;
                var idx = entry.target.id.replace(fromPrefix, '');
                var other = document.getElementById(toPrefix + idx);
                if (other) {
                    state.syncing = true;
                    scrollPaneTo(toPane, other);
                    setTimeout(function () { state.syncing = false; }, 600);
                }
                break;
            }
        };
    }

    // All pages: the page being read in ``pane`` is the last one whose heading has reached the
    // line ``band`` of the pane's height from its top; the first page while the pane is at its
    // top (a short first page has the next heading in the band already), the last once it is at
    // its end.
    function pageAt(pane, heads, prefix, band) {
        if (!heads.length) return null;
        if (pane.scrollTop <= 2) return heads[0].id.slice(prefix.length);
        if (pane.scrollTop + pane.clientHeight >= pane.scrollHeight - 2) {
            return heads[heads.length - 1].id.slice(prefix.length);
        }
        var line = pane.getBoundingClientRect().top + pane.clientHeight * band;
        var at = heads[0];
        for (var i = 1; i < heads.length; i++) {
            if (heads[i].getBoundingClientRect().top > line) break;
            at = heads[i];
        }
        return at.id.slice(prefix.length);
    }

    function syncByScroll(imgPane, textPane, imgPrefix, textPrefix, band) {
        function heads(prefix) {
            return Array.prototype.slice.call(document.querySelectorAll('[id^="' + prefix + '"]'));
        }
        var imgHeads = heads(imgPrefix), textHeads = heads(textPrefix);
        // ``driven``: the pane this script is scrolling; its own scrolling is not followed back
        // until it has stopped.
        var state = { page: pageAt(textPane, textHeads, textPrefix, band), driven: null, settle: null };
        function settleIn(ms) {
            if (state.settle !== null) clearTimeout(state.settle);
            state.settle = setTimeout(function () { state.driven = null; state.settle = null; }, ms);
        }
        function watch(pane, paneHeads, prefix, other, otherPrefix) {
            var queued = false;
            function look() {
                queued = false;
                var page = pageAt(pane, paneHeads, prefix, band);
                if (page === null || page === state.page) return;
                state.page = page;
                var target = document.getElementById(otherPrefix + page);
                if (!target) return;
                state.driven = other;
                scrollPaneTo(other, target);
                settleIn(800);
            }
            function onScroll() {
                if (state.driven === pane) { settleIn(200); return; }
                if (!queued) { queued = true; setTimeout(look, 100); }
            }
            pane.addEventListener('scroll', onScroll, { passive: true });
            return { disconnect: function () { pane.removeEventListener('scroll', onScroll); } };
        }
        current.observers = [
            watch(imgPane, imgHeads, imgPrefix, textPane, textPrefix),
            watch(textPane, textHeads, textPrefix, imgPane, imgPrefix),
        ];
        // The images shown again after being hidden: a hidden pane cannot be scrolled, so they
        // are taken to the page the text is on now.
        current.rejoin = function () {
            var page = pageAt(textPane, textHeads, textPrefix, band);
            var target = page === null ? null : document.getElementById(imgPrefix + page);
            if (!target) return;
            state.page = page;
            state.driven = imgPane;
            scrollPaneTo(imgPane, target, true);
            settleIn(800);
        };
    }

    // One pair of observers at a time: each drawing of the desk replaces the last one's (which
    // watched panes now gone), and a setup still waiting is not made (GitHub Codex, #97).
    var current = { observers: [], timer: null, rejoin: null };

    function stopSync() {
        if (current.timer !== null) { clearTimeout(current.timer); current.timer = null; }
        current.observers.forEach(function (o) { o.disconnect(); });
        current.observers = [];
        current.rejoin = null;
    }

    // All pages: its images shown again. Takes them to the page the text is on.
    window.rdPanesRejoin = function () {
        if (current.rejoin) current.rejoin();
    };

    // The image pane and the text pane of a desk of ``fragCount`` fragments scroll in step, by
    // the fragments' headers (rd-img-frag-<n>, rd-text-frag-<n>). Called after each drawing of
    // the desk; the panes are looked for once they are on the page.
    // ``options`` (All pages): the panes (imagePane, textPane: selectors), the ids' prefixes
    // (imagePrefix, textPrefix), and ``band``: follow the panes' scrolling, a page being the one
    // read once its heading reaches that part of its pane's height (syncByScroll).
    window.rdSyncPanes = function (fragCount, delay, options) {
        stopSync();
        if (!(fragCount > 1)) return;
        var o = options || {};
        var imgPrefix = o.imagePrefix || 'rd-img-frag-';
        var textPrefix = o.textPrefix || 'rd-text-frag-';
        current.timer = setTimeout(function () {
            current.timer = null;
            var imgPane = document.querySelector(o.imagePane || '.rd-image-pane .q-scrollarea__container');
            var textPane = document.querySelector(o.textPane || '.rd-text-pane .q-scrollarea__container');
            if (!imgPane || !textPane) return;
            if (o.band) { syncByScroll(imgPane, textPane, imgPrefix, textPrefix, o.band); return; }
            var state = { syncing: false };
            var imgObserver = new IntersectionObserver(
                follow(imgPrefix, textPrefix, textPane, state), { root: imgPane, threshold: 0.3 });
            var textObserver = new IntersectionObserver(
                follow(textPrefix, imgPrefix, imgPane, state), { root: textPane, threshold: 0.3 });
            current.observers = [imgObserver, textObserver];
            document.querySelectorAll('[id^="' + imgPrefix + '"]').forEach(function (h) { imgObserver.observe(h); });
            document.querySelectorAll('[id^="' + textPrefix + '"]').forEach(function (h) { textObserver.observe(h); });
        }, delay === undefined ? 500 : delay);
    };
})();
