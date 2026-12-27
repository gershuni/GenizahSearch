/* A scale bar on an image, and a measuring tool: a line between two points, its length and angle. And two
 * images at one scale.
 *
 * window.imageScale.show({page, size, root}): the page now drawn and what its photograph covers, in
 * millimetres ({w, h}, or null where it is not known; web/components/image_scale.py). The bar and the
 * line are drawn over the image, in the frame round it, and follow whatever manuscript_viewer.js does to
 * it: they are placed by the image's transform as the browser has it at each frame.
 *
 * Browse has one image and no *root*. Where a page has several (the Joins Lab: its fragment's, and Compare's
 * two), each stands in an element of its own, named by its class, with its own row and Measure button, and
 * has a Scale of its own here. Two of them inside one [data-scale-pair] are shown at one scale (Pair).
 *
 * What a line measures is a tag on the image (image_tag.js): the reader may drag it elsewhere, or close it. Then it is
 * in the row alone, on every page, until it is asked for there: <html data-image-scale-number="off">, for
 * line_measure.js too, whose tag it closes with this one.
 *
 * window.imageScale.scaleOf(img): {mm, by}, the millimetres the image's width covers now and who said so
 * ('fgp', or 'hand': the reader), or null.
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

  // The point of the image, as fractions of it, under a point of the frame: over 1 or under 0 beside the image.
  function beside(view, x, y) {
    var dx = x - view.x, dy = y - view.y, det = view.a * view.d - view.b * view.c;
    return [(view.d * dx - view.c * dy) / det / view.w + 0.5, (view.a * dy - view.b * dx) / det / view.h + 0.5];
  }

  // The same, or the nearest point of the image from outside.
  function toImage(view, x, y) {
    return beside(view, x, y).map(function (v) { return Math.min(1, Math.max(0, v)); });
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

  // How many gaps between lines a line drawn over them covers, as typed: two at least, for one alone may be
  // a third off. 0 for anything else.
  function typedGaps(text) {
    var typed = String(text).trim();
    return /^\d{1,2}$/.test(typed) && +typed >= 2 ? +typed : 0;
  }

  // The lines of writing drawn on to the edge of the frame *wide* by *high*, as an SVG path. *ends*: where each
  // line's writing ends and the way it goes on, [x, y, dx, dy] in shares of the image's width.
  function guidesPath(view, ends, wide, high) {
    var aspect = view.w / view.h;
    return ends.map(function (e) {
      var a = toFrame(view, [e[0], e[1] * aspect]), b = toFrame(view, [e[0] + e[2], (e[1] + e[3]) * aspect]);
      var far = (wide + high + Math.hypot(a[0] - wide / 2, a[1] - high / 2)) / (Math.hypot(b[0] - a[0], b[1] - a[1]) || 1);
      return 'M' + a[0].toFixed(1) + ' ' + a[1].toFixed(1) + 'L' + (a[0] + (b[0] - a[0]) * far).toFixed(1) + ' ' + (a[1] + (b[1] - a[1]) * far).toFixed(1);
    }).join('');
  }

  // The same ends on the image turned upside down.
  function turnedRound(ends, aspect) {
    return ends.map(function (e) { return [1 - e[0], 1 / aspect - e[1], -e[2], -e[3]]; });
  }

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

  // The pixels to the millimetre for a pair of images. Each side: one, its pixels to the millimetre at the
  // viewer's zoom 1; fit, the zoom at which the whole of it is in its frame; least and most, the viewer's
  // zooms. For *wanted* undefined: the most at which both are whole. Never past what either viewer can show.
  function together(sides, wanted) {
    function each(fn) { return sides.map(fn); }
    var k = wanted > 0 ? wanted : Math.min.apply(null, each(function (s) { return s.fit * s.one; }));
    k = Math.min.apply(null, [k].concat(each(function (s) { return s.most * s.one; })));
    return Math.max.apply(null, [k].concat(each(function (s) { return s.least * s.one; })));
  }

  if (typeof module !== 'undefined' && module.exports) {
    module.exports = { together: together, widthOf: widthOf, barFor: barFor, toFrame: toFrame, toImage: toImage, zoomOf: zoomOf, lineOf: lineOf,
                       lengthText: lengthText, barText: barText, typedMm: typedMm, typedGaps: typedGaps, guidesPath: guidesPath, turnedRound: turnedRound, addressOf: addressOf, saidOf: saidOf, Kept: Kept };
  }
  if (typeof document === 'undefined') return;

  // ---- the page ----

  var FRAME = '.image-container', IMAGE = '.image-container img[data-scale-page]', ROW = '.image-scale-row';
  var PAIR = '[data-scale-pair]';
  var SETTLE = 300;                 // milliseconds in which a load's record comes, if there is one
  var UNIT = 10000;                 // as UNIT in line_guides.py
  var FOLLOW = 400;                 // for how long after a change the image may still be moving (its transition)
  var COARSE = window.matchMedia('(pointer: coarse)');
  var REACH = { mouse: 12, touch: 30 };         // how near an end of the line takes hold of it, in pixels

  var memory = {}, inMemory = { getItem: function (k) { return memory[k] || null; }, setItem: function (k, v) { memory[k] = v; } };
  var LOOSE = new Kept(inMemory, 'loose', 300), KEPT = LOOSE;
  try { KEPT = new Kept(window.localStorage, 'gs-image-scale', 300); } catch (e) { /* storage refused: until the page is left */ }

  var all = [], pairs = [];         // the Scales and the Pairs on the page
  var said = {};                    // an image's address -> what the website said of it
  var watcher = window.PerformanceObserver && new PerformanceObserver(function (list) { hear(list.getEntries()); });
  if (watcher) watcher.observe({ type: 'resource', buffered: true });

  function hear(entries) {
    var names = {};
    entries.forEach(function (one) {
      if (one.initiatorType !== 'img' || one.name.indexOf(SITE + '/api/') !== 0) return;
      said[one.name] = saidOf(one);
      names[one.name] = true;
    });
    all.forEach(function (one) { one.said(names); });
  }

  function set(el, name, value) { if (el.getAttribute(name) !== value) el.setAttribute(name, value); }

  var number = new window.imageTag.Closed('gs-scale-number'), OFF = 'data-image-scale-number';     // the tags on the images
  if (number.on) document.documentElement.setAttribute(OFF, 'off');
  function closeNumber(on) {
    number.set(on);
    if (on) document.documentElement.setAttribute(OFF, 'off'); else document.documentElement.removeAttribute(OFF);
    all.forEach(function (one) { one.untie(); one.draw(); });
  }

  // ---- one image ----

  // *root*: the element with the image, its row and its Measure button; the document on Browse. *name*: its
  // class, by which its viewer is known (anchor_viewer.py); '' on Browse.
  function Scale(root, name) {
    var S = { page: null, size: null, img: null, frame: null, at: '', aspect: 0, unsure: true, mm: null, by: '',
              on: false, marking: false, asked: false, counting: false, line: null, drag: null, over: null, until: 0, following: false,
              settling: null, watch: null, sizes: null, writing: {}, ends: null, endsOf: '', boxes: [], tag: new window.imageTag.Tag() };
    var flags = root === document ? document.documentElement : root;
    var pair = root === document ? null : pairOf(root.closest(PAIR));

    function source() { return S.img.src; }     // not currentSrc, which is still the last image's as another is asked for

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
    function key() { return addressOf(source()) + ' ' + whose(); }

    // The image that is there now, and what its width covers.
    function read() {
      var img = S.img;
      S.mm = null; S.by = '';
      if (img && !S.unsure && img.complete && img.naturalWidth) {
        S.aspect = img.naturalWidth / img.naturalHeight;
        S.mm = whose() ? widthOf(S.size, img.naturalWidth, img.naturalHeight) : null;
        S.by = S.mm ? 'fgp' : '';
        if (!S.mm) { S.mm = store().get(key(), S.aspect); S.by = S.mm ? 'hand' : ''; }
        if (S.mm) S.marking = false;
      }
      changed();
    }

    // The reader draws along a known length, to set the scale. Before the gaps between lines are measured (counting)
    // it has to be known.
    function marking() { return S.marking || (S.counting && !S.mm); }

    // The distance between two lines of writing, in millimetres: the line drawn, over the gaps typed; or null.
    function spacingOf(v, row) {
      var input = row.querySelector('[data-in="lines"] input'), gaps = input ? typedGaps(input.value) : 0;
      var mm = gaps && v && S.line && S.mm ? lineOf(v, S.line).share * S.mm / gaps : 0;
      return mm > 1 && mm < 40 ? mm : null;
    }

    // Where the image is in its frame, as the browser has it now; null while there is none to be seen.
    function view() {
      var img = S.img;
      if (!img || !img.isConnected || !S.aspect || !img.offsetWidth || !img.offsetHeight) return null;
      var style = getComputedStyle(img), across = img.offsetHeight * S.aspect;
      // `object-fit`: the whole image inside its box; or, on a phone, its box filled and the rest out of sight
      var width = style.objectFit === 'cover' ? Math.max(img.offsetWidth, across) : Math.min(img.offsetWidth, across);
      var m = new DOMMatrix(style.transform), box = img.getBoundingClientRect(), frame = S.frame.getBoundingClientRect();
      return { x: box.left + box.width / 2 - frame.left - S.frame.clientLeft, y: box.top + box.height / 2 - frame.top - S.frame.clientTop,
               w: width, h: width / S.aspect, a: m.a, b: m.b, c: m.c, d: m.d };
    }

    function changed() {
      if (pair) pair.heard(self);
      follow();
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
      var row = root.querySelector(ROW);
      return row ? row.dataset : { cm: 'cm', mm: 'mm', bar: '{length}' };
    }

    // ---- drawing ----

    function over() {
      if (!S.over) {
        S.over = document.createElement('div');
        S.over.className = 'image-scale';
        // The lines first: they pass under the bar, the measuring line and what is said on the image.
        S.over.innerHTML = (pair ? '<svg class="image-scale-guides" aria-hidden="true"><path class="is-under"/><path class="is-line"/></svg>' : '')
          + '<svg class="image-scale-tool" aria-hidden="true"><path class="is-under"/><path class="is-line"/><circle/><circle/></svg>'
          + '<div class="image-scale-length image-tag"><span dir="auto" aria-hidden="true"></span></div>'
          + '<div class="image-scale-bar" role="img"><span dir="auto"></span><i></i>' + (root === document ? '' : '<small dir="auto"></small>') + '</div>'
          + (pair ? '<div class="image-scale-ask" hidden><span></span><button type="button" data-scale-do="mark"></button>' + shutter('ask') + '</div>'
            + '<div class="image-scale-note" hidden><span></span>' + shutter('note') + '</div>' : '');
      }
      var tag = S.over.querySelector('.image-scale-length'), hide = root.querySelector(ROW + ' .image-tag-hide');
      if (hide && tag.children.length < 2) tag.insertAdjacentHTML('beforeend', hide.innerHTML);
      if (S.over.parentNode !== S.frame) S.frame.appendChild(S.over);
      return S.over;
    }

    function draw() {
      var v = view();
      set(flags, 'data-image-scale', v && S.mm ? S.by : '');
      set(flags, 'data-image-scale-on', S.on && v ? 'yes' : 'no');
      drawRow(v);
      if (!v) { if (S.over) S.over.remove(); return; }
      over();
      drawBar(v);
      drawAsk();
      drawGuides(v);
      drawLine(v);
    }

    function drawBar(v) {
      var bar = S.over.querySelector('.image-scale-bar'), whose = bar.querySelector('small');
      showBar(bar, S.mm && !(pair && pair.hasBar()) ? v.w * zoomOf(v) / S.mm : 0, S.frame.clientWidth, words());
      if (whose && S.by && whose.textContent !== words()[S.by]) whose.textContent = words()[S.by];
    }

    function shutter(what) {
      return '<button type="button" class="image-scale-shut" data-scale-do="shut" data-what="' + what + '"><i class="material-icons" aria-hidden="true">close</i></button>';
    }

    function say(el, text) {
      if (el.firstChild.textContent) return;
      el.firstChild.textContent = text;
      el.lastChild.setAttribute('aria-label', words().close);
    }

    // Compare says on the image itself that its scale is not known, and offers to set it.
    function drawAsk() {
      var el = S.over.querySelector('.image-scale-ask');
      if (!el) return;
      el.hidden = S.unsure || !!S.mm || S.on || !!shut.ask;
      if (el.hidden) return;
      say(el, words().unknown);
      if (!el.children[1].textContent) el.children[1].textContent = words().ask;
    }

    // The ends of the lines of writing on the image that is there now (line_guides.py): [] where they are not
    // known, null while that is not known yet. Another library's photograph, or one in other proportions, is
    // not the one they were found on.
    function ends() {
      var got = S.writing[S.page], words = window.wordPositions, now = S.page + ' ' + source();
      if (!got || S.unsure || !S.img.complete || !S.img.naturalWidth) return null;
      if (S.endsOf === now) return S.ends;
      S.endsOf = now; S.ends = []; S.boxes = [];
      var from = whose() === 'own' ? got.from : whose(), one = from && Object.prototype.hasOwnProperty.call(got.images, from) ? got.images[from] : null;
      if (!one || !words || Math.abs(S.aspect / one.aspect - 1) > 0.015) return S.ends;
      var way = words.wayUp(one.boxes.map(function (b, n) {
        return { word: true, key: String(n), p: [b[0], b[1], b[2], b[1], b[2], b[3], b[0], b[3]] };
      }), S.img);
      var there = one.ends.map(function (e) { return e.map(function (n) { return n / UNIT; }); });
      S.ends = way > 0 ? there : way ? turnedRound(there, S.aspect) : [];
      S.boxes = !way ? [] : one.boxes.map(function (b) {
        return [[b[0], b[1]], [b[2], b[1]], [b[2], b[3]], [b[0], b[3]]].map(function (p) {
          return p.map(function (n) { return way > 0 ? n / UNIT : 1 - n / UNIT; });
        });
      });
      return S.ends;
    }
    // Kept by page: the answers come in any order, and may come before the page itself is known here.
    this.writing = function (payload) { S.writing[payload.page] = payload; S.endsOf = ''; follow(); };

    function drawGuides(v) {
      var svg = S.over.querySelector('.image-scale-guides');
      if (!svg) return;
      var known = pair.guides() ? ends() : null, note = S.over.querySelector('.image-scale-note');
      var path = known ? guidesPath(v, known, S.frame.clientWidth, S.frame.clientHeight) : '';
      set(svg.children[0], 'd', path); set(svg.children[1], 'd', path);
      note.hidden = !known || !!known.length || !!shut.note;
      if (!note.hidden) say(note, pair.noLines());
    }

    // The boxes on the frame of the lines of writing that are known, which the tag keeps off, and of the bar.
    function written(v) {
      var known = pair ? ends() && S.boxes : window.lineMeasure ? window.lineMeasure.places(S.img) : null, bar = S.over.querySelector('.image-scale-bar');
      var out = (known || []).map(function (places) { return window.imageTag.boxOf(places.map(function (p) { return toFrame(v, p); })); });
      return bar.hidden ? out : out.concat([[bar.offsetLeft, bar.offsetTop, bar.offsetLeft + bar.offsetWidth, bar.offsetTop + bar.offsetHeight]]);
    }

    function drawing() { return !!S.drag && S.drag.moved && !S.drag.tag; }

    function drawLine(v) {
      var svg = S.over.querySelector('.image-scale-tool'), label = svg.nextSibling, line = S.on ? S.line : null;
      svg.style.display = line ? '' : 'none';
      label.hidden = !line || marking() || (number.on && !drawing());       // marking: its length is the reader's to say
      if (!line) return;
      var a = toFrame(v, line[0]), b = toFrame(v, line[1]), path = 'M' + a.join(' ') + 'L' + b.join(' ');
      svg.children[0].setAttribute('d', path); svg.children[1].setAttribute('d', path);
      [a, b].forEach(function (p, i) {
        svg.children[2 + i].setAttribute('cx', p[0]); svg.children[2 + i].setAttribute('cy', p[1]);
      });
      var end = COARSE.matches ? 10 : 6, frame = [S.frame.clientWidth, S.frame.clientHeight];       // the circle at an end
      if (label.hidden || (label.hidden = !window.imageTag.inSight([a, b], end, frame))) return;
      window.imageTag.say(label.firstChild, resultText(v, line));
      S.tag.put(label, [a, b], end, { frame: frame, toFrame: function (p) { return toFrame(v, p); }, words: written(v), past: end + 6, far: !drawing() });
    }
    this.untie = function () { S.tag.anew(); };

    function resultText(v, line) {
      var got = lineOf(v, line), angle = got.angle.toFixed(1) + '°';
      return S.mm ? lengthText(got.share * S.mm, words()) + ' · ' + angle : angle;
    }

    // The row of the image's tools: what to do, the measurement, and the scale by hand. During a drag its
    // height must not change, for on Browse the image is under it: it keeps its state, and the result has its room.
    function drawRow(v) {
      var state = S.unsure ? 'wait' : marking() ? 'mark' : S.counting ? 'lines' : S.by || 'none';
      root.querySelectorAll('[data-action="measure"]').forEach(function (b) { set(b, 'aria-pressed', S.on ? 'true' : 'false'); });
      root.querySelectorAll(ROW).forEach(function (row) {
        row.hidden = !(S.on && v);
        if (!S.drag) set(row, 'data-state', state);
        var spacing = S.counting && spacingOf(v, row), sum = row.querySelector('[data-scale-do="lines"]');
        var out = row.querySelector('output'), text = !(S.on && v && S.line) || marking() ? ''
          : !S.counting ? resultText(v, S.line) : spacing ? spacing.toFixed(1) + ' ' + words().mm : '';
        if (out.textContent !== text) out.textContent = text;
        if (sum) sum.disabled = !spacing;
        row.querySelector('[data-scale-do="set"]').disabled = !(S.line && typedMm(row.querySelector('input').value));
      });
    }

    // ---- the reader ----

    function setOn(on) {
      S.on = on;
      S.line = S.drag = null; S.marking = S.asked = S.counting = false;
      follow();
    }

    // The tool opens to measure how far apart the lines of writing stand, and the page hears of it (line_spacing.py).
    this.lines = function () { setOn(true); S.counting = true; clearInput(); follow(); };
    function sendSpacing(row) {
      var mm = S.counting && spacingOf(view(), row);
      if (!mm) return;
      window.emitEvent('line_spacing', { page: S.page, mm: mm });
      setOn(false);
    }

    function clearInput() { root.querySelectorAll(ROW + ' input').forEach(function (i) { i.value = ''; }); }

    // The line is a known length: the image's width follows from it.
    function setByHand(row) {
      var mm = typedMm(row.querySelector('input').value), v = view(), asked = S.asked;
      if (!mm || !v || !S.line || S.unsure) return;
      store().set(key(), mm / lineOf(v, S.line).share, S.aspect);
      clearInput();
      if (S.counting) S.line = null;        // it was the ruler's
      if (pair) pair.want(true);
      kept();
      if (asked) setOn(false);              // the offer on the image opened the tool: its work is done
    }

    // The scale by hand is the photograph's: Compare's image and the lab's own can be the same one.
    function kept() {
      read();
      all.forEach(function (one) { if (one !== self) one.reread(key()); });
    }
    this.reread = function (which) { if (S.img && !S.unsure && key() === which) read(); };

    function leaveMarking() { if (S.asked || S.counting) setOn(false); else { S.marking = false; follow(); } }

    this.act = function (act, button) {
      if (act === 'close') setOn(false);
      else if (act === 'mark') { S.asked = !S.on; S.on = S.marking = true; S.counting = false; S.line = null; clearInput(); follow(); }
      else if (act === 'cancel') leaveMarking();
      else if (act === 'set') setByHand(button.closest(ROW));
      else if (act === 'lines') sendSpacing(button.closest(ROW));
      else if (act === 'forget') { store().drop(key()); kept(); }
    };
    this.key = function (row, pressed) {
      if (pressed !== 'Enter') leaveMarking(); else if (marking()) setByHand(row); else sendSpacing(row);
    };
    this.toggle = function () { setOn(!S.on); };
    this.draw = draw;

    // While the tool is on, a drag on the image draws a line. The viewer's own drag, its double click and the
    // words' places (word_positions.js) do not hear of it; the wheel, and two fingers, still zoom. A button on the
    // image, which closes what is said there, is pressed as ever.
    function measuring(event) {
      return S.on && S.frame && S.frame.contains(event.target) && !event.target.closest('[data-scale-do]') && view();
    }

    function at(event) {
      var frame = S.frame.getBoundingClientRect();
      return [event.clientX - frame.left - S.frame.clientLeft, event.clientY - frame.top - S.frame.clientTop];
    }

    this.pointerdown = function (event) {
      var v = measuring(event);
      if (!v) return;
      if (!event.isPrimary) { dropDrag(); return; }          // a second finger: a pinch
      if (event.button !== 0) return;
      event.stopPropagation();
      var p = at(event), reach = event.pointerType === 'mouse' ? REACH.mouse : REACH.touch, held = -1, off = [0, 0], tag = event.target.closest('.image-scale-length');
      if (tag) {
        S.drag = { id: event.pointerId, from: p, off: window.imageTag.grip(tag, p), before: S.line, moved: false, tag: true, at: S.tag.at };
        return;
      }
      (S.line || []).forEach(function (end, i) {
        var q = toFrame(v, end), far = Math.hypot(q[0] - p[0], q[1] - p[1]);
        if (far <= reach) { reach = far; held = i; off = [q[0] - p[0], q[1] - p[1]]; }
      });
      S.drag = { id: event.pointerId, from: p, off: off, before: S.line, moved: false,
                 fixed: held < 0 ? toImage(v, p[0], p[1]) : S.line[1 - held], first: held === 0, anew: held < 0, at: S.tag.at };
    };

    this.pointermove = function (event) {
      var drag = S.drag;
      if (!drag) { if (measuring(event)) event.stopPropagation(); return; }
      if (event.pointerId !== drag.id) return;
      event.stopPropagation();
      var v = view(), p = at(event);
      if (!v || !(drag.moved = drag.moved || Math.hypot(p[0] - drag.from[0], p[1] - drag.from[1]) > 4)) return;
      if (drag.tag) { S.tag.at = beside(v, p[0] + drag.off[0], p[1] + drag.off[1]); draw(); return; }
      if (drag.anew) { S.tag.anew(); drag.anew = false; }       // another line: what is said of it finds its own place
      var end = toImage(v, p[0] + drag.off[0], p[1] + drag.off[1]);
      S.line = drag.first ? [end, drag.fixed] : [drag.fixed, end];
      draw();
    };

    this.pointerup = function (event) {
      if (!S.drag || event.pointerId !== S.drag.id) return;
      var moved = S.drag.moved && !S.drag.tag, input = root.querySelector(ROW + ':not([hidden]) [data-in="' + (marking() ? 'mark' : 'lines') + '"] input');
      S.drag = null;
      draw();
      if (moved && (marking() || S.counting) && input) input.focus();
    };
    this.pointercancel = function (event) { if (S.drag && event.pointerId === S.drag.id) dropDrag(); };

    function dropDrag() { if (S.drag) { S.line = S.drag.before; S.tag.at = S.drag.at; S.drag = null; draw(); } }

    this.press = function (event) {
      if (event.button !== 0 || !measuring(event)) return;
      event.stopPropagation();
      event.preventDefault();
    };
    this.touch = function (event) {
      if (event.touches.length !== 1 || !measuring(event)) return;
      event.stopPropagation();
      event.preventDefault();
    };

    // ---- the image ----

    this.adopt = function (img, payload) {
      var same = S.page === payload.page && S.at === addressOf(img.src);
      if (!same) { S.line = null; S.marking = false; S.aspect = 0; }
      if (S.asked && !same) S.on = S.asked = false;         // opened for the image that was there
      S.page = payload.page; S.size = payload.size; S.drag = null;
      S.img = img; S.frame = img.closest(FRAME); S.at = addressOf(source());
      disconnect();
      S.watch = new MutationObserver(function (list) {
        if (list.some(function (r) { return r.attributeName === 'src'; }) && addressOf(source()) !== S.at) {
          S.at = addressOf(source());         // another image in its place: nothing until it has loaded
          S.line = null; S.marking = false; S.mm = null; S.by = ''; S.unsure = true;
        }
        changed();
      });
      S.watch.observe(img, { attributes: true, attributeFilter: ['style', 'src'] });
      S.sizes = new ResizeObserver(changed);
      S.sizes.observe(img); S.sizes.observe(S.frame);
      img.addEventListener('load', loaded);
      // A zoom's movement begins with the first frame after it, which on a busy page comes later than FOLLOW.
      img.addEventListener('transitionrun', follow);
      img.addEventListener('transitionend', follow);
      S.unsure = true;
      if (img.complete && img.naturalWidth) loaded(); else read();
    };

    function disconnect() { [S.watch, S.sizes].forEach(function (o) { if (o) o.disconnect(); }); }

    this.said = function (names) { if (S.img && names[source()] && S.img.complete) settle(); };
    this.has = function (el) { return root !== document && root.contains(el); };
    this.is = function (el) { return root === el; };
    this.inside = function (el) { return el.contains(root); };
    this.gone = function () { return !root.isConnected; };
    this.leave = function () { disconnect(); clearTimeout(S.settling); };
    this.scaleOf = function (img) { return S.img === img && S.mm ? { mm: S.mm, by: S.by } : null; };

    // ---- for a pair ----

    this.pair = pair;
    this.by = function () { return S.by; };
    this.waits = function () { return !!S.img && (S.unsure || !S.img.isConnected); };       // another image is on its way
    // The page has no image: nothing is on its way.
    this.none = function () {
      disconnect(); clearTimeout(S.settling);
      S.img = null; S.page = null; S.mm = null; S.by = ''; S.unsure = false; S.on = S.counting = false;
      changed();
    };
    // What `together` asks of a side, and the zoom it has now; null while its scale is not known.
    this.side = function () {
      var viewer = (window.__msViewers || {})[name], v = S.mm && S.img.isConnected ? view() : null;
      if (!v || !viewer) return null;
      if (viewer.el !== S.img) viewer.init();
      // The room it needs is found by the quarter turn: a tilt, by which a line is laid level, zooms and moves neither.
      var turned = Math.round((viewer.state.rotation || 0) / 90) % 2 !== 0, cos = turned ? 0 : 1, sin = turned ? 1 : 0;
      return { image: S.at + ' ' + S.mm, one: v.w / S.mm, zoom: viewer.state.scale,
               fit: Math.min(S.frame.clientWidth / (v.w * cos + v.h * sin), S.frame.clientHeight / (v.w * sin + v.h * cos)),
               least: viewer.clampZoom(0), most: viewer.clampZoom(Infinity) };
    };
    this.holds = function (el) { return el.contains(root) || root.contains(el); };
    // *whole*: with the image back in the middle of its frame; else about the middle of what is seen.
    this.zoomTo = function (zoom, whole) {
      var viewer = window.__msViewers[name];
      if (!whole) { viewer.zoomBy(zoom / viewer.state.scale); return; }
      viewer.setTransform(0, 0, zoom, viewer.state.rotation);
      viewer.updateLabel(false);
    };

    var self = this;
  }

  // The bar of so many pixels to the millimetre, in *el*: as long as the frame *wide* allows; hidden for none.
  function showBar(el, pixelsPerMm, wide, words) {
    var bar = pixelsPerMm ? barFor(pixelsPerMm, Math.min(wide * 0.4, 220), wide * 0.8) : null;
    el.hidden = !bar;
    if (!bar) return;
    var text = barText(bar.mm, words);
    if (el.dataset.mm !== String(bar.mm)) {
      el.dataset.mm = bar.mm;
      el.querySelector('span').textContent = text;
      el.setAttribute('aria-label', words.bar.replace('{length}', text));
    }
    el.querySelector('i').style.width = bar.px.toFixed(1) + 'px';
  }

  // ---- two images at one scale ----

  // *el*, a [data-scale-pair], holds the two, the switches [data-scale-do="same"] and one bar for both. While
  // the scale of both is known, and the reader has not turned it off, a zoom of either is a zoom of both; the
  // drag and the rotation stay each its own.
  function Pair(el) {
    // k: pixels to the millimetre. whole: as first shown, both images whole; the reader has not zoomed. of, ones:
    // the images k was found for, and the room they had.
    var P = { on: true, linked: false, k: 0, whole: true, of: '', ones: '', busy: false, guides: false };

    function members() { return all.filter(function (one) { return one.pair === self; }); }

    function to(k, sides, whole) {
      P.k = together(sides, k);
      P.busy = true;
      members().forEach(function (one, i) {
        var zoom = P.k / sides[i].one;
        if (whole || Math.abs(zoom / sides[i].zoom - 1) > 1e-6) one.zoomTo(zoom, whole);
      });
      P.busy = false;
    }

    // Something of *who* changed: its image, its scale, its zoom, or the room it has.
    this.heard = function (who) {
      if (P.busy) return;
      var two = members(), sides = two.map(function (one) { return one.side(); });
      var known = sides.length === 2 && !!sides[0] && !!sides[1], full = document.fullscreenElement;
      if (full && el.contains(full)) {                       // one of them alone, till it is back beside the other
        if (P.linked && P.whole) apart(two.filter(function (one) { return one.holds(full); }));
        P.linked = false;
      } else if (known && P.on) {
        same(two, sides, who);
      } else if (P.linked && !(P.on && two.some(function (one) { return one.waits(); }))) {
        if (P.whole) apart(two);                             // each to its own size, as it is without the other
        P.linked = false; P.of = '';
      }
      tell(known, two);
    };

    function same(two, sides, who) {
      function both(what) { return sides.map(function (s) { return what.map(function (w) { return s[w]; }).join(' '); }).join(' '); }
      var of = both(['image']), ones = both(['one', 'fit']), mine = sides[two.indexOf(who)];
      if (of !== P.of) { P.whole = true; to(0, sides, true); }
      else if (!P.linked || ones !== P.ones) to(P.whole ? 0 : P.k, sides, P.whole);      // the window's size, not a zoom
      else if (mine && Math.abs(mine.zoom * mine.one / P.k - 1) > 1e-3) { P.whole = false; to(mine.zoom * mine.one, sides); }
      P.linked = true; P.of = of; P.ones = ones;
    }

    // Each of *these* whole in its own frame.
    function apart(these) {
      P.busy = true;
      these.forEach(function (one) { if (one.side()) one.zoomTo(1, true); });
      P.busy = false;
    }

    function tell(known, two) {
      el.querySelectorAll('[data-scale-do="same"]').forEach(function (b) {
        set(b, 'aria-pressed', known && P.on ? 'true' : 'false');
        b.disabled = !known;
      });
      var by = known ? (two.some(function (one) { return one.by() === 'hand'; }) ? 'hand' : 'fgp') : '';
      set(el, 'data-scale-same', P.linked && known ? by : '');
      var strip = el.querySelector('.image-scale-pair');
      if (strip) showBar(strip.querySelector('.image-scale-bar'), P.linked && known ? P.k : 0, el.clientWidth / 2, strip.dataset);
      two.forEach(function (one) { one.draw(); });
    }

    // The lines of writing drawn on to the edge of each image: the reader's switch.
    this.guides = function () { return P.guides; };
    this.noLines = function () { return el.querySelector('[data-none]').dataset.none; };
    this.toggleGuides = function () {
      P.guides = !P.guides;
      shut.note = false;
      el.querySelectorAll('[data-scale-do="guides"]').forEach(function (b) { set(b, 'aria-pressed', P.guides ? 'true' : 'false'); });
      members().forEach(function (one) { one.draw(); });
    };

    this.want = function (on) { P.on = on; };
    this.toggle = function () {
      P.on = !P.on;
      if (P.on) { P.of = ''; P.whole = true; }
      this.heard(null);
    };
    // Both images again as they were first shown.
    this.reset = function () { P.whole = true; P.of = ''; this.heard(null); return P.linked; };
    // Whether the bar of both is in sight (a phone has no room for it, and each image keeps its own).
    this.hasBar = function () {
      var bar = P.linked && el.querySelector('.image-scale-pair .image-scale-bar');
      return !!bar && bar.offsetParent !== null;
    };
    this.is = function (other) { return other === el; };
    this.gone = function () { return !el.isConnected; };

    var self = this;
  }

  function pairOf(el) {
    if (!el) return null;
    pairs = pairs.filter(function (one) { return !one.gone(); });
    var found = pairs.filter(function (one) { return one.is(el); })[0];
    if (!found) pairs.push(found = new Pair(el));
    return found;
  }

  // ---- all of them ----

  // The Scale of *root*, made when it is first asked for. Those whose image has left the page go.
  function scaleIn(root, name) {
    all = all.filter(function (one) { if (one.gone()) one.leave(); return !one.gone(); });
    var found = all.filter(function (one) { return one.is(root); })[0];
    if (!found) all.push(found = new Scale(root, name));
    return found;
  }

  function rootOf(name) { return name ? document.querySelector('.' + name) : document; }

  // Whose a button or a row is: the image's in the same element, else Browse's.
  function owner(el) {
    return all.filter(function (one) { return one.has(el); })[0] || all.filter(function (one) { return one.is(document); })[0];
  }

  // What the reader closed of the words on Compare's images. It is not said again on the next image either: the lines',
  // till their switch is turned again; the scale's, till the page is loaded again.
  var shut = {};

  document.addEventListener('click', function (event) {
    var button = event.target.closest && event.target.closest('[data-scale-do]');
    if (!button) return;
    if (button.dataset.scaleDo === 'shut') { shut[button.dataset.what] = true; all.forEach(function (one) { one.draw(); }); return; }
    if (button.dataset.scaleDo === 'hide' || button.dataset.scaleDo === 'number') { closeNumber(button.dataset.scaleDo === 'hide'); return; }
    if (button.dataset.scaleDo === 'guides') { pairOf(button.closest(PAIR)).toggleGuides(); return; }
    if (button.dataset.scaleDo === 'same') { pairOf(button.closest(PAIR)).toggle(); return; }
    var one = owner(button);
    if (one) one.act(button.dataset.scaleDo, button);
  });
  document.addEventListener('input', function (event) {
    var one = event.target.closest(ROW) && owner(event.target);
    if (one) one.draw();
  });
  document.addEventListener('keydown', function (event) {
    var row = event.target.closest && event.target.closest(ROW), one = row && owner(row);
    if (!one || event.target.tagName !== 'INPUT' || (event.key !== 'Enter' && event.key !== 'Escape')) return;
    one.key(row, event.key);
    event.preventDefault();
    event.stopPropagation();        // Escape is also full screen's
  }, true);

  function each(act) { return function (event) { all.forEach(function (one) { one[act](event); }); }; }

  ['pointerdown', 'pointermove', 'pointerup', 'pointercancel'].forEach(function (type) {
    document.addEventListener(type, each(type), true);
  });
  ['mousedown', 'click', 'dblclick'].forEach(function (type) { document.addEventListener(type, each('press'), true); });
  document.addEventListener('touchstart', each('touch'), { capture: true, passive: false });
  document.addEventListener('fullscreenchange', function () { pairs.forEach(function (one) { one.heard(null); }); });

  function show(payload, tries) {
    var root = rootOf(payload.root);
    if (!payload.page) { if (root) scaleIn(root, payload.root).none(); return; }
    var img = root && [].filter.call(root.querySelectorAll(IMAGE), function (one) { return one.dataset.scalePage === payload.page; })[0];
    if (img) scaleIn(root, payload.root).adopt(img, payload);
    else if (tries) setTimeout(function () { show(payload, tries - 1); }, 150);       // the page is still being drawn
  }

  window.imageScale = {
    show: function (payload) { show(payload, 20); },
    toggle: function (name) { var root = rootOf(name); if (root) scaleIn(root, name).toggle(); },
    // Where the lines of writing are on the image of the viewer *payload.root* (line_guides.py).
    writing: function (payload) { var root = rootOf(payload.root); if (root) scaleIn(root, payload.root).writing(payload); },
    // Measure the distance between the lines of writing on the image inside *el*.
    lines: function (el) { all.filter(function (one) { return one.inside(el); }).forEach(function (one) { one.lines(); }); },
    scaleOf: function (img) {
      return all.reduce(function (found, one) { return found || one.scaleOf(img); }, null);
    },
    // The viewer *name* was reset: an image of a pair is whole again with the other, not alone. False: it is not in one.
    reset: function (name) {
      var one = all.filter(function (one) { return one.is(rootOf(name)); })[0];
      return !!(one && one.pair && one.pair.reset());
    }
  };
})();
