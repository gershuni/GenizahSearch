/* The tour of What's New: on the page a stop is on, a small card at the screen's foot says what is new
 * and a ring marks the control. The reader can put it aside (web/static/js/whats_new_tab.js) or close it.
 *
 * Only a page opened by a tour's address loads this (web/components/whats_new_tour.py, which also
 * writes the steps as JSON in #gs-tour-data and the styles). It points and never acts: no menu is
 * opened, no setting changed, and nothing on the page is covered against clicks but the strip's own
 * place. The control carries data-tour="<key>"; where it is off the screen (the closed side menu)
 * the button that leads to it carries data-tour-opener="<key>".
 */
(function () {
  'use strict';
  var source = document.getElementById('gs-tour-data');
  if (!source) return;
  var data = JSON.parse(source.textContent);
  var words = data.words;
  var FROM_KEY = 'gs-tour-from', MOVING_KEY = 'gs-tour-moving', LATER_KEY = 'gs-tour-later';
  var MISSING_MS = 2000;       // without the control this long on a page at rest, the strip says why
  var MISSING_MOST_MS = 20000; // and at the latest then, whatever still turns on the page
  var RING_GAP = 4, RING_EDGE = 5;  // off the control; the ring's own width
  var calm = window.matchMedia('(prefers-reduced-motion: reduce)').matches;

  var index = data.index, target = null, over = false;
  var strip, heading, ring, missing, missingTimer;
  var tab = null;              // the card is put aside, and this small tab is in its place
  var readerMoved = false;     // the reader scrolled: the page is theirs, no more scrolling to the control
  var wantsFocus = false;      // the step's heading could not take the focus yet: the page is still hidden
  var settledUntil = 0;        // a smooth scroll of ours is on its way until then

  // --- the address, and where the tour started from ------------------------------------------

  var PARAMS = ['tour', 'since', 'tour_all', 'tour_look'];

  // A reload, a bookmark or a copied address is the plain page.
  (function cleanAddress() {
    var url = new URL(window.location.href);
    PARAMS.forEach(function (name) { url.searchParams.delete(name); });
    window.history.replaceState(window.history.state, '', url.pathname + url.search + url.hash);
  })();

  function keep(name, value) { try { sessionStorage.setItem(name, value); } catch (e) { /* no storage */ } }
  function kept(name) { try { return sessionStorage.getItem(name); } catch (e) { return null; } }
  function forget(name) { try { sessionStorage.removeItem(name); } catch (e) { /* no storage */ } }

  function cameFrom() {
    try {
      var url = new URL(document.referrer);
      if (url.origin === window.location.origin) return url.href;
    } catch (e) { /* no referrer */ }
    return '/';
  }
  // Within a tour the previous page is the previous stop; the first one's is where it started.
  if (!kept(MOVING_KEY) || !kept(FROM_KEY)) keep(FROM_KEY, cameFrom());
  forget(MOVING_KEY);
  forget(LATER_KEY);
  var startedFrom = kept(FROM_KEY) || cameFrom();

  // The language switch (web/language_address.py) opens this page again: with the stop, which the address
  // no longer has. Put aside, the tour is the tab's, which is on every page.
  window.gsTourKeep = function (url) {
    if (over || tab) return;
    var at = new URL(data.steps[index].href, window.location.origin).searchParams;
    PARAMS.forEach(function (name) { if (at.has(name)) url.searchParams.set(name, at.get(name)); });
    keep(MOVING_KEY, '1');
  };

  // --- analytics: PostHog starts late (web/static/js/ux_timing.js waits the same way) ----------

  function send(action) {
    var properties = { key: data.steps[index].key, action: action }, tries = 60;
    (function attempt() {
      if (window.posthog && window.posthog.capture) window.posthog.capture('whats_new_step', properties);
      else if (tries-- > 0) setTimeout(attempt, 250);
    })();
  }

  // --- the strip ---------------------------------------------------------------------------

  function make(tag, className, text) {
    var el = document.createElement(tag);
    if (className) el.className = className;
    if (text) el.textContent = text;
    return el;
  }
  function button(className, text, onClick) {
    var el = make('button', 'gs-tour-btn ' + className, text);
    el.type = 'button';
    el.addEventListener('click', onClick);
    return el;
  }
  function link(className, text, href, onClick) {
    var el = make('a', 'gs-tour-btn ' + className, text);
    el.href = href;
    if (onClick) el.addEventListener('click', onClick);
    return el;
  }

  function buildStrip() {
    strip = make('section', 'gs-tour print-hide');
    strip.setAttribute('role', 'dialog');
    strip.setAttribute('aria-describedby', 'gs-tour-text');
    // Esc is Search's, Browse's reading mode's, the dictionaries' and the Puzzle's too: here it
    // puts the card aside only from inside it.
    strip.addEventListener('keydown', function (e) {
      if (e.key !== 'Escape') return;
      e.preventDefault();
      e.stopPropagation();
      putAside();
    });
    ring = make('div', 'gs-tour-ring print-hide');
    ring.setAttribute('aria-hidden', 'true');
    ring.hidden = true;
    document.body.appendChild(ring);
    document.body.appendChild(strip);
    document.body.classList.add('gs-tour-on');
  }

  function drawStep() {
    var step = data.steps[index], last = index === data.steps.length - 1;
    strip.textContent = '';
    strip.setAttribute('aria-label', step.name);
    document.body.setAttribute('data-gs-tour-stop', step.key);

    var top = make('div', 'gs-tour-top');
    var area = make('span', 'gs-tour-area');
    area.innerHTML = step.icon;                       // the site's own drawing (web/tool_icons.py)
    area.title = step.area;
    area.setAttribute('aria-hidden', 'true');
    heading = make('h2', 'gs-tour-title', step.title);
    heading.tabIndex = -1;
    top.appendChild(area);
    top.appendChild(heading);
    [['gs-tour-later', '\u2212', words.later, putAside],
     ['gs-tour-close', '\u2715', words.close, function () { end('end'); }]].forEach(function (of) {
      var small = button('gs-tour-small ' + of[0], of[1], of[3]);
      small.setAttribute('aria-label', of[2]);
      small.title = of[2];
      top.appendChild(small);
    });
    var text = make('div', 'gs-tour-text');
    text.id = 'gs-tour-text';
    text.appendChild(make('p', '', step.text));
    if (step.was) text.appendChild(make('p', 'gs-tour-was', step.was));
    if (step.looks) text.appendChild(drawLooks(step.looks));
    missing = make('p', 'gs-tour-missing', step.missing);
    missing.hidden = true;
    text.appendChild(missing);

    var actions = make('div', 'gs-tour-actions');
    if (index > 0) actions.appendChild(button('', words.previous, function () { go(index - 1, 'back'); }));
    if (step.count) actions.appendChild(make('span', 'gs-tour-count', step.count));
    if (last) {
      actions.appendChild(link('gs-tour-main', words.back, startedFrom, function () { leave('done'); }));
      actions.appendChild(link('', data.more, data.page, function () { leave('done'); }));
    } else {
      actions.appendChild(button('gs-tour-main', words.next, function () { go(index + 1, 'next'); }));
    }
    [top, text, actions].forEach(function (part) { strip.appendChild(part); });
    measureStrip();
    wantsFocus = true;
    takeFocus();
  }

  // The main item's examples: each opens its page or its search, and the tour stays at this step.
  function drawLooks(looks) {
    var row = make('div', 'gs-tour-looks');
    row.appendChild(make('b', '', words.looks));
    looks.forEach(function (look) {
      var one;
      if (look.href) {
        one = link('gs-tour-look', look.label, look.href, function () { send('look'); keep(MOVING_KEY, '1'); });
      } else {
        one = make('span', 'gs-tour-btn gs-tour-look', look.label);
        one.setAttribute('aria-current', 'true');
      }
      one.dir = 'auto';
      row.appendChild(one);
    });
    return row;
  }

  function takeFocus() {
    heading.focus({ preventScroll: true });
    wantsFocus = document.activeElement !== heading;
  }

  // What floats at the screen's foot rises over the strip, and the page's end clears it (the styles).
  function measureStrip() {
    document.documentElement.style.setProperty('--gs-tour-room', ((tab || strip).offsetHeight + 12) + 'px');
  }

  // --- moving through the tour ----------------------------------------------------------------

  function go(to, action) {
    send(action);
    var here = data.steps[index].page, step = data.steps[to];
    if (step.page !== here) {
      keep(MOVING_KEY, '1');
      window.location.assign(step.href);
      return;
    }
    index = to;
    startStep();
  }

  function startStep() {
    target = null;
    readerMoved = false;
    paneShown = false;
    settledUntil = 0;
    ring.hidden = true;
    drawn = '';                      // the next control may be this one again: a phone's menu
    drawStep();
    send('shown');
    clearTimeout(missingTimer);
    missingTimer = 0;
    lookAgain();
  }

  function leave(action) {
    send(action);
    forget(FROM_KEY);
    forget(LATER_KEY);
  }

  // Put aside, the page is the reader's, and so is every page they go on to: the tab stays on them all.
  function putAside() {
    if (over || tab) return;
    var step = data.steps[index];
    send('later');
    clearTimeout(missingTimer);
    missingTimer = 0;
    strip.hidden = ring.hidden = true;
    drawn = '';
    var later = { key: step.key, href: step.href, words: step.tab };
    keep(LATER_KEY, JSON.stringify(later));
    tab = window.gsTourTab(later, bringBack, function () { end('end'); });
    tab.firstChild.focus({ preventScroll: true });
    giveBack();
  }
  function bringBack() {
    send('again');
    forget(LATER_KEY);
    tab.remove();
    tab = null;
    strip.hidden = false;
    measureStrip();
    readerMoved = false;
    settledUntil = 0;
    wantsFocus = true;
    takeFocus();
    changed();
  }

  function end(action) {
    if (over) return;
    over = true;
    leave(action);
    observer.disconnect();
    sizes.disconnect();
    clearTimeout(missingTimer);
    listen(false);
    strip.remove();
    ring.remove();
    if (tab) tab.remove();
    document.body.classList.remove('gs-tour-on');
    document.documentElement.style.removeProperty('--gs-tour-room');
    focusOn(target && target.isConnected ? target : document.querySelector('h1'));
    giveBack();
  }

  // The page keeps to itself what it does on its own (web/whats_new.py). From the reader's first act on
  // it, or once the tour is closed, it is theirs, and the server saves for them again. This can come
  // before the site's own script has loaded, or before its page is up (emitEvent throws): then ask until it is.
  var given = false;
  function giveBack() {
    if (given) return;
    given = true;
    ACTS.forEach(function (type) { window.removeEventListener(type, acted, true); });
    (function ask(tries) {
      try { window.emitEvent('whats_new_give_back'); }
      catch (e) { if (tries > 0) setTimeout(function () { ask(tries - 1); }, 250); }
    })(240);
  }
  // Heard on the window before the page's own handlers, so the server knows before it gets the click.
  // A click comes alone from some assistive technology. A finger that scrolls ends in no pointerup, and a
  // mouse on the scroll bar presses the root element.
  var ACTS = ['pointerdown', 'pointerup', 'keydown', 'input', 'click'];
  function acted(e) {
    if (!e.isTrusted || e.target === document.documentElement || strip.contains(e.target)) return;
    if (/^pointer/.test(e.type) && (e.type === 'pointerdown') !== (e.pointerType === 'mouse')) return;
    if (e.type === 'keydown' && /^(Tab|Escape|Shift|Control|Alt|AltGraph|Meta|CapsLock|NumLock|Fn)$/.test(e.key)) return;
    giveBack();
  }

  function focusOn(el) {
    if (!el) return;
    var inner = el.matches('a[href], button, input, select, textarea, [tabindex]') ? el
      : el.querySelector('input, button, a[href], select, textarea, [tabindex="0"]');
    if (!inner) {
      inner = el;
      el.tabIndex = -1;
    }
    inner.focus({ preventScroll: true });
  }

  // --- finding the control ----------------------------------------------------------------------

  function onScreen(el) {
    if (!el.getClientRects().length) return false;
    var box = el.getBoundingClientRect();
    // A closed side menu keeps its place beside the window.
    return box.width > 0 && box.height > 0 && box.right > 0 && box.left < window.innerWidth &&
      window.getComputedStyle(el).visibility !== 'hidden';
  }
  function first(attribute) {
    var step = data.steps[index];
    var all = document.querySelectorAll('[' + attribute + '~="' + (step.ring || step.key) + '"]');
    for (var i = 0; i < all.length; i++) {
      var el = all[i];
      // A field's attribute lands on a part of it; a button in a field is itself.
      if (!el.matches('button, a')) el = el.closest('.q-field') || el;
      if (onScreen(el)) return el;
    }
    return null;
  }

  // The control is in a pane of Browse that is not in sight (a phone shows one: browse_panes.js): the pane is
  // shown, once a step, so that the reader can turn to another.
  var paneShown = false;
  function showItsPane() {
    if (paneShown || !window.browsePanes) return null;
    var step = data.steps[index], all = document.querySelectorAll('[data-tour~="' + (step.ring || step.key) + '"]');
    for (var i = 0; i < all.length; i++) {
      var pane = all[i].closest('.browse-image-card, .browse-text-card');
      if (!pane || pane.getClientRects().length) continue;
      paneShown = true;
      window.browsePanes.show(pane.classList.contains('browse-image-card') ? 'image' : 'text');
      return first('data-tour');
    }
    return null;
  }

  function lookAgain() {
    if (over || tab) return;
    var found = first('data-tour');
    if (found) paneShown = true;      // seen: a pane turned away from it is the reader's doing
    found = found || showItsPane() || first('data-tour-opener');
    if (found !== target) {
      if (target) sizes.unobserve(target);
      target = found;
      if (target) sizes.observe(target);
    }
    if (target) {
      clearTimeout(missingTimer);
      missingTimer = 0;
      if (!missing.hidden) { missing.hidden = true; measureStrip(); }
      bringIntoView();
    } else if (!missingTimer) {
      awaitControl();
    }
    drawRing();
  }

  // The page is not at rest: not connected yet, or a sign of loading or searching turns on it.
  function busy() {
    if (!window.did_handshake) return true;
    var signs = document.querySelectorAll('.main-content .q-spinner, .main-content .q-linear-progress');
    return Array.prototype.some.call(signs, function (el) {
      return onScreen(el) && window.getComputedStyle(el).opacity !== '0';
    });
  }
  function awaitControl() {
    var began = performance.now(), quiet = began;
    (function tick() {
      var now = performance.now();
      if (busy()) quiet = now;
      if (now - quiet < MISSING_MS && now - began < MISSING_MOST_MS) {
        missingTimer = setTimeout(tick, 200);
        return;
      }
      lookAgain();
      if (over || target || !data.steps[index].missing) return;
      missing.hidden = false;
      measureStrip();
    })();
  }

  // --- the ring, and the control between the header and the strip ----------------------------------

  function header() { return document.querySelector('.q-header'); }

  function freeArea(box) {
    var head = header(), top = head ? Math.max(0, head.getBoundingClientRect().bottom) : 0;
    var foot = strip.getBoundingClientRect(), beside = box.right < foot.left || box.left > foot.right;
    return { top: top + 12, bottom: (beside ? window.innerHeight : foot.top) - 12 };
  }

  function scrollerOf(el) {
    for (var up = el.parentElement; up && up !== document.body; up = up.parentElement) {
      var style = window.getComputedStyle(up);
      if (/auto|scroll/.test(style.overflowY) && up.scrollHeight > up.clientHeight + 1) return up;
      if (style.position === 'fixed') return null;
    }
    return window;
  }

  function bringIntoView() {
    if (readerMoved || performance.now() < settledUntil) return;
    var box = target.getBoundingClientRect(), free = freeArea(box);
    if (box.top >= free.top && box.bottom <= free.bottom) return;
    if (box.height > free.bottom - free.top && Math.abs(box.top - free.top) < 2) return;
    var scroller = scrollerOf(target);
    if (!scroller) {
      if (header() && header().contains(target)) window.scrollTo({ top: 0, behavior: 'instant' });
      return;
    }
    // The centre of the free part; what is taller than it, from its top.
    var tall = box.height > free.bottom - free.top;
    var by = tall ? box.top - free.top : (box.top + box.bottom) / 2 - (free.top + free.bottom) / 2;
    var end = scroller === window ? document.scrollingElement : scroller;
    var room = by > 0 ? end.scrollHeight - end.clientHeight - end.scrollTop : end.scrollTop;
    if (room < 2) return;                             // at its end: this is as near as it comes
    settledUntil = performance.now() + (calm ? 50 : 900);
    scroller.scrollBy({ top: by, behavior: calm ? 'instant' : 'smooth' });
  }

  var drawn = '';
  function drawRing() {
    var box = target && target.isConnected && onScreen(target) ? target.getBoundingClientRect() : null;
    var head = header();
    // Scrolled under the header or the strip, the control is not on the screen: no ring over them.
    var foot = strip.getBoundingClientRect();
    if (box && ((box.top >= foot.top && box.top < foot.bottom && box.left < foot.right && box.right > foot.left) ||
        (head && !head.contains(target) && box.bottom <= head.getBoundingClientRect().bottom))) box = null;
    var next = '';
    if (box) {
      var off = RING_GAP + RING_EDGE;
      var left = Math.max(RING_EDGE, box.left - RING_GAP);
      var right = Math.min(document.documentElement.clientWidth - RING_EDGE, box.right + RING_GAP);
      var ceiling = head && !head.contains(target) ? head.getBoundingClientRect().bottom : 0;
      var top = Math.max(RING_EDGE + ceiling, box.top - RING_GAP);
      var bottom = Math.min(window.innerHeight + off, box.bottom + RING_GAP);
      next = [left, top, right - left, bottom - top].map(Math.round).join(' ');
    }
    if (next === drawn) return;
    drawn = next;
    ring.hidden = !next;
    if (next) {
      var at = next.split(' ');
      ring.style.transform = 'translate(' + at[0] + 'px,' + at[1] + 'px)';
      ring.style.width = at[2] + 'px';
      ring.style.height = at[3] + 'px';
    }
  }

  // One frame per change, and frames only while the control still moves.
  var waiting = false, still = 0;
  function frame() {
    waiting = false;
    if (over || tab) return;
    var before = drawn;
    if (wantsFocus && !readerMoved) takeFocus();
    lookAgain();
    still = drawn === before ? still + 1 : 0;
    if (still < 8 || performance.now() < settledUntil + 50 || (wantsFocus && !readerMoved)) ask();
  }
  function ask() {
    if (waiting || over || tab) return;
    waiting = true;
    window.requestAnimationFrame(frame);
  }
  function changed() { still = 0; ask(); }
  function moved(e) {
    if (strip.contains(e.target)) return;
    if (e.type === 'keydown' && !/^(Arrow|Page|Home|End| )/.test(e.key)) return;
    readerMoved = true;
  }

  function listen(on) {
    var act = on ? 'addEventListener' : 'removeEventListener';
    window[act]('scroll', changed, { capture: true, passive: true });
    window[act]('resize', changed);
    document[act]('transitionend', changed, true);
    ['wheel', 'touchmove', 'keydown', 'mousedown'].forEach(function (type) {
      window[act](type, moved, { capture: true, passive: true });
    });
  }

  var observer = new MutationObserver(changed);
  var sizes = new ResizeObserver(function () { measureStrip(); changed(); });

  function start() {
    buildStrip();
    observer.observe(document.body, {
      childList: true, subtree: true, attributes: true, attributeFilter: ['class', 'style', 'hidden']
    });
    sizes.observe(strip);
    sizes.observe(document.body);
    listen(true);
    ACTS.forEach(function (type) { window.addEventListener(type, acted, { capture: true, passive: true }); });
    startStep();
  }
  start();
})();
