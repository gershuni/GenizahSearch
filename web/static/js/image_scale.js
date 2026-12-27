/* A scale bar on Browse's image, and a measuring tool: a line between two points, its length and angle.
 *
 * window.imageScale.show({page, size}): the page now drawn and what its photograph covers, in
 * millimetres ({w, h}, or null where it is not known; web/components/image_scale.py). The bar and the
 * line are drawn over the image, in the frame round it, and follow whatever manuscript_viewer.js does to
 * it: they are placed by the image's transform as the browser has it at each frame.
 *
 * Fail closed, for a wrong scale is worse than none. The size is the photograph's, and the image that
 * loaded may be another: the bar is drawn only on an image the website said is the page's own
 * (Server-Timing: page-image, web/api.py) and whose proportions are the photograph's, or the same turned a
 * quarter. Without a size the tool says so and measures angles, and the reader may set the scale from a
 * ruler in the photograph: kept in this browser, for that image only.
 */
(function () {
  'use strict';
  var ASPECT_TOLERANCE = 0.015;                 // as shared/word_positions.py::aspect_agrees
  var LENGTHS = [1, 2, 5, 10, 20, 50, 100];     // what a bar may stand for, in millimetres
  var SITE = typeof location === 'undefined' ? 'https://genizahsearch.com' : location.origin;

  // ---- pure parts (tests/js/image_scale_check.js) ----

  function aspectAgrees(expected, width, height) {
    if (!(expected > 0 && width > 0 && height > 0)) return false;
    return Math.abs(width / height / expected - 1) <= ASPECT_TOLERANCE;
  }

  // How many millimetres the width of an image of these proportions covers, or null: not this photograph.
  function widthOf(size, width, height) {
    if (!size) return null;
    if (aspectAgrees(size.w / size.h, width, height)) return size.w;
    if (aspectAgrees(size.h / size.w, width, height)) return size.h;      // a quarter turn
    return null;
  }

  // The longest bar that fits in *room*, else the shortest there is; null where even that is over *most*.
  function barFor(pixelsPerMm, room, most) {
    var fits = LENGTHS.filter(function (mm) { return mm * pixelsPerMm <= room; });
    var mm = fits.length ? fits[fits.length - 1] : LENGTHS[0];
    return pixelsPerMm > 0 && mm * pixelsPerMm <= most ? { mm: mm, px: mm * pixelsPerMm } : null;
  }

  // A view: the image's centre on the frame (x, y), its size untransformed (w, h), its transform's a b c d.
  function toFrame(view, at) {
    var x = (at[0] - 0.5) * view.w, y = (at[1] - 0.5) * view.h;
    return [view.x + view.a * x + view.c * y, view.y + view.b * x + view.d * y];
  }

  // The point of the image, as fractions of it, under a point of the frame; the nearest one from outside.
  function toImage(view, x, y) {
    var dx = x - view.x, dy = y - view.y, det = view.a * view.d - view.b * view.c;
    function inside(v) { return Math.min(1, Math.max(0, v)); }
    return [inside((view.d * dx - view.c * dy) / det / view.w + 0.5),
            inside((view.a * dy - view.b * dx) / det / view.h + 0.5)];
  }

  function zoomOf(view) { return Math.sqrt(Math.abs(view.a * view.d - view.b * view.c)); }

  // A line's length as a share of the image's width, and its angle to the horizontal as it is seen, 0 to 90.
  function lineOf(view, line) {
    var a = toFrame(view, line[0]), b = toFrame(view, line[1]);
    return { share: Math.hypot((line[1][0] - line[0][0]) * view.w, (line[1][1] - line[0][1]) * view.h) / view.w,
             angle: Math.atan2(Math.abs(b[1] - a[1]), Math.abs(b[0] - a[0])) * 180 / Math.PI };
  }

  function lengthText(mm, words) {
    return (mm < 10 ? (mm / 10).toFixed(2) : (mm / 10).toFixed(1)) + ' ' + words.cm;
  }

  function barText(mm, words) { return mm < 10 ? mm + ' ' + words.mm : mm / 10 + ' ' + words.cm; }

  // A typed length in centimetres, as millimetres; null for anything else.
  function typedMm(text) {
    var typed = String(text).trim().replace(',', '.');
    return /^\d*\.?\d+$/.test(typed) && parseFloat(typed) > 0 ? parseFloat(typed) * 10 : null;
  }

  // What an image address asks for, without its size and its cache's part: the same for a page's small
  // preview and its full image.
  function addressOf(src) {
    if (!src) return '';
    var url = new URL(src, SITE);
    return [url.origin + url.pathname, url.searchParams.get('page') || 0, url.searchParams.get('suffix') || 1].join(' ');
  }

  // What the website said of the image in a load's record: whose it is; '' for one it does not answer for.
  function saidOf(entry) {
    var said = (entry.serverTiming || []).filter(function (one) { return one.name === 'page-image'; })[0];
    return said ? said.description : '';
  }

  // The scales set by hand: {image: {mm, aspect, at}}. The oldest go first.
  function Kept(store, name, most) {
    function read() { try { return JSON.parse(store.getItem(name)) || {}; } catch (e) { return {}; } }
    function write(all) {
      Object.keys(all).sort(function (a, b) { return all[b].at - all[a].at; }).slice(most)
        .forEach(function (key) { delete all[key]; });
      try { store.setItem(name, JSON.stringify(all)); } catch (e) { /* the storage is full */ }
    }
    this.get = function (key, aspect) {
      var one = read()[key];
      return one && one.mm > 0 && aspectAgrees(one.aspect, aspect, 1) ? one.mm : null;
    };
    this.set = function (key, mm, aspect) { var all = read(); all[key] = { mm: mm, aspect: aspect, at: Date.now() }; write(all); };
    this.drop = function (key) { var all = read(); delete all[key]; write(all); };
  }

  if (typeof module !== 'undefined' && module.exports) {
    module.exports = { widthOf: widthOf, barFor: barFor, toFrame: toFrame, toImage: toImage, zoomOf: zoomOf, lineOf: lineOf,
                       lengthText: lengthText, barText: barText, typedMm: typedMm, addressOf: addressOf, saidOf: saidOf, Kept: Kept };
  }
  if (typeof document === 'undefined') return;

  // ---- the page ----

  var FRAME = '.image-container', IMAGE = '.image-container img[data-scale-page]', ROW = '.image-scale-row';
  var SETTLE = 300;                 // milliseconds in which a load's record comes, if there is one
  var FOLLOW = 400;                 // for how long after a change the image may still be moving (its transition)
  var REACH = { mouse: 12, touch: 30 };         // how near an end of the line takes hold of it, in pixels

  var memory = {}, inMemory = { getItem: function (k) { return memory[k] || null; }, setItem: function (k, v) { memory[k] = v; } };
  var LOOSE = new Kept(inMemory, 'loose', 300), KEPT = LOOSE;
  try { KEPT = new Kept(window.localStorage, 'gs-image-scale', 300); } catch (e) { /* storage refused: until the page is left */ }

  var S = { page: null, size: null, img: null, frame: null, at: '', aspect: 0, unsure: true, mm: null, by: '',
            on: false, marking: false, line: null, drag: null, over: null, until: 0, following: false,
            settling: null, watch: null, sizes: null };

  var said = {};                    // the image's address -> what the website said of it
  var watcher = window.PerformanceObserver && new PerformanceObserver(function (list) { hear(list.getEntries()); });
  if (watcher) watcher.observe({ type: 'resource', buffered: true });

  function source() { return S.img.src; }     // not currentSrc, which is still the last image's as another is asked for

  function hear(entries) {
    var mine = false;
    entries.forEach(function (one) {
      if (one.initiatorType !== 'img' || one.name.indexOf(SITE + '/api/') !== 0) return;
      said[one.name] = saidOf(one);
      mine = mine || !!(S.img && one.name === source());
    });
    if (mine && S.img.complete) settle();
  }

  function settle() { clearTimeout(S.settling); S.unsure = false; read(); }

  function loaded(event) {
    if (event && event.target !== S.img) return;
    if (source() in said) { settle(); return; }
    clearTimeout(S.settling);
    S.unsure = true;
    S.settling = setTimeout(function () { if (watcher) hear(watcher.takeRecords()); settle(); }, SETTLE);
    read();
  }

  function whose() { return said[source()] || ''; }
  function store() { return whose() ? KEPT : LOOSE; }     // an image that only stands in may be another one tomorrow
  function name() { return addressOf(source()) + ' ' + whose(); }

  // The image that is there now, and what its width covers.
  function read() {
    var img = S.img;
    S.mm = null; S.by = '';
    if (img && !S.unsure && img.complete && img.naturalWidth) {
      S.aspect = img.naturalWidth / img.naturalHeight;
      S.mm = whose() ? widthOf(S.size, img.naturalWidth, img.naturalHeight) : null;
      S.by = S.mm ? 'fgp' : '';
      if (!S.mm) { S.mm = store().get(name(), S.aspect); S.by = S.mm ? 'hand' : ''; }
      if (S.mm) S.marking = false;
    }
    follow();
  }

  // Where the image is in its frame, as the browser has it now; null while there is none to be seen.
  function view() {
    var img = S.img;
    if (!img || !img.isConnected || !S.aspect || !img.offsetWidth || !img.offsetHeight) return null;
    var width = Math.min(img.offsetWidth, img.offsetHeight * S.aspect);       // `object-fit: contain`
    var m = new DOMMatrix(getComputedStyle(img).transform), box = img.getBoundingClientRect(), frame = S.frame.getBoundingClientRect();
    return { x: box.left + box.width / 2 - frame.left - S.frame.clientLeft, y: box.top + box.height / 2 - frame.top - S.frame.clientTop,
             w: width, h: width / S.aspect, a: m.a, b: m.b, c: m.c, d: m.d };
  }

  function follow() {
    S.until = performance.now() + FOLLOW;
    draw();
    if (S.following) return;
    S.following = true;
    requestAnimationFrame(function step() {
      draw();
      if (performance.now() < S.until) requestAnimationFrame(step); else S.following = false;
    });
  }

  function words() {
    var row = document.querySelector(ROW);
    return row ? row.dataset : { cm: 'cm', mm: 'mm', bar: '{length}' };
  }

  // ---- drawing ----

  function over() {
    if (!S.over) {
      S.over = document.createElement('div');
      S.over.className = 'image-scale';
      S.over.innerHTML = '<svg aria-hidden="true"><path class="is-under"/><path class="is-line"/><circle/><circle/></svg>'
        + '<div class="image-scale-length" dir="auto" aria-hidden="true"></div>'
        + '<div class="image-scale-bar" role="img"><span dir="auto"></span><i></i></div>';
    }
    if (S.over.parentNode !== S.frame) S.frame.appendChild(S.over);
    return S.over;
  }

  function draw() {
    var v = view();
    set(document.documentElement, 'data-image-scale', v && S.mm ? S.by : '');
    set(document.documentElement, 'data-image-scale-on', S.on && v ? 'yes' : 'no');
    drawRow(v);
    if (!v) { if (S.over) S.over.remove(); return; }
    over();
    drawBar(v);
    drawLine(v);
  }

  function drawBar(v) {
    var el = S.over.querySelector('.image-scale-bar'), wide = S.frame.clientWidth;
    var bar = S.mm ? barFor(v.w * zoomOf(v) / S.mm, Math.min(wide * 0.4, 220), wide * 0.8) : null;
    el.hidden = !bar;
    if (!bar) return;
    var text = barText(bar.mm, words());
    if (el.dataset.mm !== String(bar.mm)) {
      el.dataset.mm = bar.mm;
      el.firstChild.textContent = text;
      el.setAttribute('aria-label', words().bar.replace('{length}', text));
    }
    el.lastChild.style.width = bar.px.toFixed(1) + 'px';
  }

  function drawLine(v) {
    var svg = S.over.firstChild, label = svg.nextSibling, line = S.on ? S.line : null;
    svg.style.display = line ? '' : 'none';
    label.hidden = !line || S.marking;        // its length is the reader's to say
    if (!line) return;
    var a = toFrame(v, line[0]), b = toFrame(v, line[1]), path = 'M' + a.join(' ') + 'L' + b.join(' ');
    svg.children[0].setAttribute('d', path); svg.children[1].setAttribute('d', path);
    [a, b].forEach(function (p, i) {
      svg.children[2 + i].setAttribute('cx', p[0]); svg.children[2 + i].setAttribute('cy', p[1]);
    });
    label.textContent = resultText(v, line);
    // Beside the middle of the line, on its upper side, and inside the frame.
    var far = Math.hypot(b[0] - a[0], b[1] - a[1]) || 1, nx = (b[1] - a[1]) / far, ny = -(b[0] - a[0]) / far;
    if (ny > 0) { nx = -nx; ny = -ny; }
    var w = label.offsetWidth, h = label.offsetHeight, off = 10 + Math.abs(nx) * w / 2 + Math.abs(ny) * h / 2;
    label.style.left = Math.max(4, Math.min(S.frame.clientWidth - w - 4, (a[0] + b[0]) / 2 + nx * off - w / 2)) + 'px';
    label.style.top = Math.max(4, Math.min(S.frame.clientHeight - h - 4, (a[1] + b[1]) / 2 + ny * off - h / 2)) + 'px';
  }

  function resultText(v, line) {
    var got = lineOf(v, line), angle = got.angle.toFixed(1) + '°';
    return S.mm ? lengthText(got.share * S.mm, words()) + ' · ' + angle : angle;
  }

  // The row under the image's tools: what to do, the measurement, and the scale by hand. During a drag its
  // height must not change, for the image is under it: it keeps its state, and the result has its room.
  function drawRow(v) {
    var state = S.unsure ? 'wait' : S.marking ? 'mark' : S.by || 'none';
    document.querySelectorAll('[data-action="measure"]').forEach(function (b) { set(b, 'aria-pressed', S.on ? 'true' : 'false'); });
    document.querySelectorAll(ROW).forEach(function (row) {
      row.hidden = !(S.on && v);
      if (!S.drag) set(row, 'data-state', state);
      var out = row.querySelector('output'), text = S.on && v && S.line && !S.marking ? resultText(v, S.line) : '';
      if (out.textContent !== text) out.textContent = text;
      row.querySelector('[data-scale-do="set"]').disabled = !(S.line && typedMm(row.querySelector('input').value));
    });
  }

  function set(el, name, value) { if (el.getAttribute(name) !== value) el.setAttribute(name, value); }

  // ---- the reader ----

  function setOn(on) {
    S.on = on;
    S.line = S.drag = null; S.marking = false;
    follow();
  }

  function clearInput() { document.querySelectorAll(ROW + ' input').forEach(function (i) { i.value = ''; }); }

  // The line is a known length: the image's width follows from it.
  function setByHand(row) {
    var mm = typedMm(row.querySelector('input').value), v = view();
    if (!mm || !v || !S.line || S.unsure) return;
    store().set(name(), mm / lineOf(v, S.line).share, S.aspect);
    clearInput();
    read();
  }

  document.addEventListener('click', function (event) {
    var button = event.target.closest && event.target.closest('[data-scale-do]');
    if (!button) return;
    var act = button.dataset.scaleDo;
    if (act === 'close') setOn(false);
    else if (act === 'mark') { S.marking = true; S.line = null; clearInput(); follow(); }
    else if (act === 'cancel') { S.marking = false; follow(); }
    else if (act === 'set') setByHand(button.closest(ROW));
    else if (act === 'forget') { store().drop(name()); read(); }
  });
  document.addEventListener('input', function (event) { if (event.target.closest(ROW)) draw(); });
  document.addEventListener('keydown', function (event) {
    var row = event.target.closest && event.target.closest(ROW);
    if (!row || event.target.tagName !== 'INPUT') return;
    if (event.key === 'Enter') setByHand(row);
    else if (event.key === 'Escape') { S.marking = false; follow(); }
    else return;
    event.preventDefault();
    event.stopPropagation();        // Escape is also full screen's
  }, true);

  // While the tool is on, a drag on the image draws a line. The viewer's own drag, its double click and the
  // words' places (word_positions.js) do not hear of it; the wheel, and two fingers, still zoom.
  function measuring(event) { return S.on && S.frame && S.frame.contains(event.target) && view(); }

  function at(event) {
    var frame = S.frame.getBoundingClientRect();
    return [event.clientX - frame.left - S.frame.clientLeft, event.clientY - frame.top - S.frame.clientTop];
  }

  document.addEventListener('pointerdown', function (event) {
    var v = measuring(event);
    if (!v) return;
    if (!event.isPrimary) { dropDrag(); return; }          // a second finger: a pinch
    if (event.button !== 0) return;
    event.stopPropagation();
    var p = at(event), reach = event.pointerType === 'mouse' ? REACH.mouse : REACH.touch, held = -1, off = [0, 0];
    (S.line || []).forEach(function (end, i) {
      var q = toFrame(v, end), far = Math.hypot(q[0] - p[0], q[1] - p[1]);
      if (far <= reach) { reach = far; held = i; off = [q[0] - p[0], q[1] - p[1]]; }
    });
    S.drag = { id: event.pointerId, from: p, off: off, before: S.line, moved: false,
               fixed: held < 0 ? toImage(v, p[0], p[1]) : S.line[1 - held], first: held === 0 };
  }, true);

  document.addEventListener('pointermove', function (event) {
    var drag = S.drag;
    if (!drag) { if (measuring(event)) event.stopPropagation(); return; }
    if (event.pointerId !== drag.id) return;
    event.stopPropagation();
    var v = view(), p = at(event);
    if (!v || !(drag.moved = drag.moved || Math.hypot(p[0] - drag.from[0], p[1] - drag.from[1]) > 4)) return;
    var end = toImage(v, p[0] + drag.off[0], p[1] + drag.off[1]);
    S.line = drag.first ? [end, drag.fixed] : [drag.fixed, end];
    draw();
  }, true);

  document.addEventListener('pointerup', function (event) {
    if (!S.drag || event.pointerId !== S.drag.id) return;
    var moved = S.drag.moved, input = document.querySelector(ROW + ':not([hidden]) input');
    S.drag = null;
    draw();
    if (moved && S.marking && input) input.focus();
  }, true);
  document.addEventListener('pointercancel', function (event) { if (S.drag && event.pointerId === S.drag.id) dropDrag(); }, true);

  function dropDrag() { if (S.drag) { S.line = S.drag.before; S.drag = null; draw(); } }

  ['mousedown', 'click', 'dblclick'].forEach(function (type) {
    document.addEventListener(type, function (event) {
      if (event.button !== 0 || !measuring(event)) return;
      event.stopPropagation();
      event.preventDefault();
    }, true);
  });
  document.addEventListener('touchstart', function (event) {
    if (event.touches.length !== 1 || !measuring(event)) return;
    event.stopPropagation();
    event.preventDefault();
  }, { capture: true, passive: false });

  // ---- the image ----

  function adopt(img, payload) {
    var same = S.page === payload.page && S.at === addressOf(img.src);
    if (!same) { S.line = null; S.marking = false; S.aspect = 0; }
    S.page = payload.page; S.size = payload.size; S.drag = null;
    S.img = img; S.frame = img.closest(FRAME); S.at = addressOf(source());
    [S.watch, S.sizes].forEach(function (o) { if (o) o.disconnect(); });
    S.watch = new MutationObserver(function (list) {
      if (list.some(function (r) { return r.attributeName === 'src'; }) && addressOf(source()) !== S.at) {
        S.at = addressOf(source());         // another image in its place: nothing until it has loaded
        S.line = null; S.marking = false; S.mm = null; S.by = ''; S.unsure = true;
      }
      follow();
    });
    S.watch.observe(img, { attributes: true, attributeFilter: ['style', 'src'] });
    S.sizes = new ResizeObserver(follow);
    S.sizes.observe(img); S.sizes.observe(S.frame);
    img.addEventListener('load', loaded);
    // A zoom's movement begins with the first frame after it, which on a busy page comes later than FOLLOW.
    img.addEventListener('transitionrun', follow);
    img.addEventListener('transitionend', follow);
    S.unsure = true;
    if (img.complete && img.naturalWidth) loaded(); else read();
  }

  function show(payload, tries) {
    var img = [].filter.call(document.querySelectorAll(IMAGE), function (one) { return one.dataset.scalePage === payload.page; })[0];
    if (img) adopt(img, payload);
    else if (tries) setTimeout(function () { show(payload, tries - 1); }, 150);       // the page is still being drawn
  }

  window.imageScale = {
    show: function (payload) { show(payload, 20); },
    toggle: function () { setOn(!S.on); },
    // How many millimetres the width of the image shown now covers, and who says so ('fgp' or 'hand'); null
    // where that is not known.
    scaleOf: function (img) { return img && img === S.img && S.mm ? { mm: S.mm, by: S.by } : null; }
  };
})();
