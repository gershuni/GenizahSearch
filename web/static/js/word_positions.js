/* The place of a word of the transcription on the photograph, and back.
 *
 * window.wordPositions.show(payload): the places of the text now shown (web/components/word_positions.py).
 * A pointer over a word marks its place on the image; over the image, the word in the text. Nothing is
 * added to the text or to the image: the word is marked with a CSS highlight over a Range, the place with
 * what is laid over the image and takes its own transform (manuscript_viewer.js moves it): a light band along
 * the line, the word in the yellow it has in the text, and the word enlarged, there or in a corner. The
 * reader chooses (setLook); the desktop draws the same (desktop/word_place_mark.py).
 *
 * Fail closed: the text on the page must have the payload's lines, and the image that loaded must be the
 * page's, from a provider the payload has places for, in the proportions they were made for. The viewer
 * replaces a failed image with another provider's by itself; that image is checked again when it loads.
 */
(function () {
  'use strict';
  var UNIT = 10000;                 // the payload's image coordinates: ten-thousandths of width and height
  var ASPECT_TOLERANCE = 0.015;     // as shared/word_positions.py::aspect_agrees
  // Browse's text and image, unless the payload names others (`where`: Quick View's).
  var BROWSE = { text: '.browse-print-text-body', image: '.image-container img.zoomable-image', frame: '.image-container',
                 viewer: 'manuscriptViewer' };
  var SVG = 'http://www.w3.org/2000/svg';

  // ---- pure parts (tests/js/word_positions_check.js) ----

  var SITE = typeof location === 'undefined' ? 'https://genizahsearch.com' : location.origin;

  // What an image address asks for: its path, the image's number and the volume. The rest is size and cache.
  function addressOf(src) {
    if (!src) return null;
    var url = new URL(src, SITE);
    return [url.origin + url.pathname, url.searchParams.get('page') || 0, url.searchParams.get('suffix') || 1].join(' ');
  }

  // Whose image of the page *src* is. A library may number its images across volumes or by leaf, so an
  // address alone does not tell whose page it is: Browse chose this one (*page*), or the viewer turned to
  // it by itself (*turned*, manuscript_viewer.js). The website may send another image than its address
  // names; *said* is what it said of this one. Another site's address names the image itself.
  function providerOf(src, page, turned, said) {
    var asked = addressOf(src);
    var known = asked && [page, turned].filter(function (one) { return one.src && asked === addressOf(one.src); })[0];
    if (!known || !known.from) return null;
    if (asked.indexOf(SITE + '/')) return known.from;
    return said === 'own' ? known.from : said || null;
  }

  // What the website said of the image in a load's record (web/api.py::_image_cache_headers): whose it
  // is; '' for another page's image, or one that only stands in.
  function saidOf(entry) {
    var said = (entry.serverTiming || []).filter(function (one) { return one.name === 'page-image'; })[0];
    return said ? said.description : '';
  }

  function aspectAgrees(expected, width, height) {
    if (!(expected > 0 && width > 0 && height > 0)) return false;
    return Math.abs(width / height / expected - 1) <= ASPECT_TOLERANCE;
  }

  // ---- is the image the right way up? As shared/word_positions.py::standing, which says why. ----

  function inkOf(grey, width, height) {
    var R = 9, W1 = width + 1, sums = new Float64Array(W1 * (height + 1)), ink = new Float64Array(width * height);
    for (var y = 0; y < height; y++) {
      for (var x = 0, row = 0; x < width; x++) {
        row += grey[y * width + x];
        sums[(y + 1) * W1 + x + 1] = sums[y * W1 + x + 1] + row;
      }
    }
    for (y = 0; y < height; y++) {
      var top = Math.max(0, y - R), bottom = Math.min(height, y + R + 1);
      for (x = 0; x < width; x++) {
        var left = Math.max(0, x - R), right = Math.min(width, x + R + 1);
        var around = (sums[bottom * W1 + right] - sums[top * W1 + right] - sums[bottom * W1 + left] + sums[top * W1 + left])
          / ((bottom - top) * (right - left));
        ink[y * width + x] = Math.min(40, Math.max(0, around - grey[y * width + x]));
      }
    }
    return ink;
  }

  function inkUnder(ink, width, height, boxes, turned) {
    var sum = 0, count = 0;
    boxes.forEach(function (b) {
      var q = turned ? [UNIT - b[2], UNIT - b[3], UNIT - b[0], UNIT - b[1]] : b, trim = (q[3] - q[1]) / 5;
      var x0 = Math.max(0, Math.round(q[0] / UNIT * width)), x1 = Math.min(width, Math.round(q[2] / UNIT * width));
      var y0 = Math.max(0, Math.round((q[1] + trim) / UNIT * height)), y1 = Math.min(height, Math.round((q[3] - trim) / UNIT * height));
      for (var y = y0; y < y1; y++) for (var x = x0; x < x1; x++) { sum += ink[y * width + x]; count++; }
    });
    return count ? sum / count : 0;
  }

  // 1: as the places have it. -1: turned upside down. 0: cannot be told, though it does not look right.
  function standing(marks, grey, width, height) {
    var words = {};
    marks.forEach(function (m) { if (m.word) words[m.key] = box(m); });
    var boxes = Object.keys(words).map(function (k) { return words[k]; });
    if (boxes.length < 5) return 1;
    var ink = inkOf(grey, width, height);
    var ratio = inkUnder(ink, width, height, boxes, false) / (inkUnder(ink, width, height, boxes, true) + 0.1);
    if (!ink.some(function (v) { return v > 0; })) return 1;      // a browser that hides the pixels
    return ratio >= 1 ? 1 : ratio < 0.75 ? -1 : 0;
  }

  function turnedRound(marks) {
    return marks.map(function (m) {
      return Object.assign({}, m, { p: m.p.map(function (v) { return UNIT - v; }), box: null });
    });
  }

  // Where a screen point falls on the untransformed image, as fractions of it. `centre` is the image's
  // centre on the screen: turning and scaling about the centre leave it where it is.
  function toFraction(x, y, centre, width, height, rotation, scale) {
    var a = -rotation * Math.PI / 180, dx = x - centre.x, dy = y - centre.y;
    return [(dx * Math.cos(a) - dy * Math.sin(a)) / scale / width + 0.5,
            (dx * Math.sin(a) + dy * Math.cos(a)) / scale / height + 0.5];
  }

  function fromFraction(u, v, centre, width, height, rotation, scale) {
    var a = rotation * Math.PI / 180, dx = (u - 0.5) * width * scale, dy = (v - 0.5) * height * scale;
    return [centre.x + dx * Math.cos(a) - dy * Math.sin(a), centre.y + dx * Math.sin(a) + dy * Math.cos(a)];
  }

  function inside(u, v, polygon) {
    var hit = false;
    for (var i = 0, j = polygon.length - 2; i < polygon.length; j = i, i += 2) {
      var xi = polygon[i], yi = polygon[i + 1], xj = polygon[j], yj = polygon[j + 1];
      if ((yi > v) !== (yj > v) && u < (xj - xi) * (v - yi) / (yj - yi) + xi) hit = !hit;
    }
    return hit;
  }

  // The marks under a point of the image: the word there, else the words known only by the line there.
  function samePlace(marks, k) {           // two words of the text can share one place
    return marks.map(function (_, i) { return i; }).filter(function (i) { return marks[i].key === marks[k].key; });
  }

  function marksAt(marks, u, v) {
    var x = u * UNIT, y = v * UNIT, line = [], word = -1, least = Infinity;
    for (var i = 0; i < marks.length; i++) {
      if (!inside(x, y, marks[i].p)) continue;
      if (!marks[i].word) { line.push(i); continue; }
      var b = box(marks[i]), off = Math.abs(2 * x - b[0] - b[2]) / (b[2] - b[0]) + Math.abs(2 * y - b[1] - b[3]) / (b[3] - b[1]);
      if (off < least) { least = off; word = i; }      // boxes overlap: the word whose middle is nearest
    }
    if (word >= 0) return samePlace(marks, word);
    if (line.length) return samePlace(marks, line[0]);
    return nearest(marks, x, y);
  }

  // Between two lines, or between two words: the word within half its own height of the point.
  function nearest(marks, x, y) {
    var best = -1, least = 1;
    for (var i = 0; i < marks.length; i++) {
      if (!marks[i].word) continue;
      var b = box(marks[i]), reach = Math.min(b[2] - b[0], b[3] - b[1]) / 2 || 1;
      var far = Math.max(b[0] - x, x - b[2], b[1] - y, y - b[3], 0) / reach;
      if (far < least) { least = far; best = i; }
    }
    return best < 0 ? [] : samePlace(marks, best);
  }

  function box(mark) {
    if (mark.box) return mark.box;
    var b = mark.box = [Infinity, Infinity, -Infinity, -Infinity], polygon = mark.p;
    for (var i = 0; i < polygon.length; i += 2) {
      b[0] = Math.min(b[0], polygon[i]); b[1] = Math.min(b[1], polygon[i + 1]);
      b[2] = Math.max(b[2], polygon[i]); b[3] = Math.max(b[3], polygon[i + 1]);
    }
    return b;
  }

  // The next mark for an arrow key: along the text, or the nearest on the line above or below.
  function step(marks, at, key) {
    if (!marks.length) return -1;
    if (at < 0) return 0;
    if (key === 'ArrowLeft') return Math.min(marks.length - 1, at + 1);
    if (key === 'ArrowRight') return Math.max(0, at - 1);
    if (key === 'Home') return 0;
    if (key === 'End') return marks.length - 1;
    var down = key === 'ArrowDown', here = marks[at], goal = null, best = -1;
    for (var i = down ? at + 1 : at - 1; i >= 0 && i < marks.length; i += down ? 1 : -1) {
      if (marks[i].line === here.line) continue;
      if (goal === null) goal = marks[i].line;
      if (marks[i].line !== goal) break;
      if (best < 0 || Math.abs(marks[i].s - here.s) < Math.abs(marks[best].s - here.s)) best = i;
    }
    return best < 0 ? at : best;
  }

  // The outline of a place with its corners rounded, on an image of this width and height, as the
  // steps of a path: [point to go to, corner to bend round, point after it] for each corner.
  function rounded(polygon, width, height) {
    var pts = [], area = 0, round = 0, n = polygon.length / 2;
    for (var k = 0; k < n; k++) pts.push([polygon[2 * k] / UNIT * width, polygon[2 * k + 1] / UNIT * height]);
    pts.forEach(function (p, i) {
      var q = pts[(i + 1) % n];
      area += (p[0] * q[1] - q[0] * p[1]) / 2;
      round += Math.hypot(q[0] - p[0], q[1] - p[1]);
    });
    var radius = round ? 0.6 * Math.abs(area) / round : 0;
    return pts.map(function (p, i) {
      function toward(q) {
        var far = Math.hypot(q[0] - p[0], q[1] - p[1]), t = far ? Math.min(radius / far, 0.5) : 0;
        return [p[0] + (q[0] - p[0]) * t, p[1] + (q[1] - p[1]) * t];
      }
      return [toward(pts[(i + n - 1) % n]), p, toward(pts[(i + 1) % n])];
    });
  }

  // ---- how a place is shown: as shared/word_positions.py::growth and line_band, which say why ----

  function growth(width, height, room, zoom) {
    if (!(width > 0 && height > 0)) return 1;
    var times = Math.min(zoom, zoom * 36 / height, 0.95 * room / width);
    return times >= 1.15 ? times : 1;
  }

  function lineBand(boxes, at) {
    var line = [boxes[at]];
    [1, -1].forEach(function (way) {
      for (var last = boxes[at], i = at + way; i >= 0 && i < boxes.length; i += way) {
        var b = boxes[i], tall = Math.max(last[3] - last[1], b[3] - b[1]);
        if (Math.abs(b[1] + b[3] - last[1] - last[3]) > tall || Math.max(b[0] - last[2], last[0] - b[2]) > 5 * tall) break;
        line.push(b);
        last = b;
      }
    });
    var n = line.length, x0 = 0, y0 = 0, spread = 0, both = 0;
    line.forEach(function (b) { x0 += (b[0] + b[2]) / 2 / n; y0 += (b[1] + b[3]) / 2 / n; });
    line.forEach(function (b) {
      var dx = (b[0] + b[2]) / 2 - x0;
      spread += dx * dx; both += dx * ((b[1] + b[3]) / 2 - y0);
    });
    var slope = n > 1 && spread ? Math.max(-0.3, Math.min(0.3, both / spread)) : 0;
    var half = 0.55 * line.map(function (b) { return b[3] - b[1]; }).sort(function (a, b) { return a - b; })[Math.floor(n / 2)];
    var left = Math.min.apply(null, line.map(function (b) { return b[0]; })) - half / 2;
    var right = Math.max.apply(null, line.map(function (b) { return b[2]; })) + half / 2;
    var a = y0 + slope * (left - x0), z = y0 + slope * (right - x0);
    return [left, a - half, right, z - half, right, z + half, left, a + half];
  }

  // What the website said of each image, kept for the load it said it of. The record comes just before or
  // after the load; an image the page still has in memory is shown again without one. So a record counts
  // at once for one load, and for a later one only when no new record comes (settle).
  function Records() {
    var all = {};
    this.hear = function (src, said) { all[src] = { said: said, used: false }; };
    this.said = function (src) { return all[src] && all[src].said; };
    this.take = function (src) {
      var fresh = !!all[src] && !all[src].used;
      if (fresh) all[src].used = true;
      return fresh;
    };
  }

  if (typeof module !== 'undefined' && module.exports) {
    module.exports = { providerOf: providerOf, saidOf: saidOf, Records: Records, aspectAgrees: aspectAgrees, standing: standing, turnedRound: turnedRound, toFraction: toFraction,
                       fromFraction: fromFraction, inside: inside, rounded: rounded, growth: growth, lineBand: lineBand, marksAt: marksAt, step: step, UNIT: UNIT };
  }
  if (typeof document === 'undefined') return;

  // ---- the page ----

  var S = { payload: null, on: true, marks: [], lines: [], nodes: null, text: null, img: null, layers: [],
            active: [], cursor: -1, wait: null, watchText: null, watchImage: null, sizes: null, peeking: null,
            unsure: true, seen: null, settling: null, where: BROWSE,
            look: { enlarge: 'no', zoom: 2.5, line: true }, held: null, lens: null, drawnAt: '' };

  function textLines(root) {
    var lines = [], nodes = new Map();
    function add(node) {
      var line = lines[lines.length - 1];
      nodes.set(node, { line: lines.length - 1, at: line.length });
      line.parts.push({ node: node, at: line.length });
      line.length += node.data.length;
    }
    function walk(el) {
      for (var n = el.firstChild; n; n = n.nextSibling) {
        if (n.nodeType === 3) add(n);
        else if (n.nodeName === 'BR') lines.push({ length: 0, parts: [] });
        else if (n.nodeType === 1) walk(n);
      }
    }
    var rows = root.querySelectorAll('.line-numbered-body-row');
    if (rows.length) rows.forEach(function (row) { lines.push({ length: 0, parts: [] }); walk(row); });
    else {
      var plain = root.querySelector('.transcription-text, .word-places-text');
      if (plain) { lines.push({ length: 0, parts: [] }); walk(plain); }
    }
    return { lines: lines, nodes: nodes };
  }

  function readText() {
    S.lines = []; S.nodes = null;
    if (!S.text || !S.payload) return;
    var got = textLines(S.text), want = S.payload.lines;
    if (got.lines.length !== want.length) return;
    for (var i = 0; i < want.length; i++) if (got.lines[i].length !== want[i]) return;
    S.lines = got.lines; S.nodes = got.nodes;
  }

  function rangeOf(mark) { return rangeIn(S.lines, mark); }

  function rangeIn(lines, mark) {
    var line = lines[mark.line];
    if (!line) return null;
    function spot(offset, end) {
      for (var i = line.parts.length - 1; i >= 0; i--) {
        var p = line.parts[i];
        if (end ? offset > p.at : offset >= p.at) return [p.node, Math.min(offset - p.at, p.node.data.length)];
      }
      return null;
    }
    var a = spot(mark.s, false), b = spot(mark.e, true);
    if (!a || !b) return null;
    var range = document.createRange();
    try { range.setStart(a[0], a[1]); range.setEnd(b[0], b[1]); } catch (err) { return null; }
    return range;
  }

  function has(rect, x, y) { return x >= rect.left && x <= rect.right && y >= rect.top && y <= rect.bottom; }

  // The mark under the pointer; NONE on a word without a place; GAP between words, where the last one
  // stays marked.
  var NONE = -1, GAP = -2;
  function markAtText(x, y) { return markIn(S, S.marks, x, y); }

  function markIn(text, marks, x, y) {          // *text*: as textLines gives it
    var node, offset;
    if (document.caretPositionFromPoint) {
      var c = document.caretPositionFromPoint(x, y);
      if (c) { node = c.offsetNode; offset = c.offset; }
    } else if (document.caretRangeFromPoint) {
      var r = document.caretRangeFromPoint(x, y);
      if (r) { node = r.startContainer; offset = r.startOffset; }
    }
    var at = text.nodes && node ? text.nodes.get(node) : null;
    if (!at) return GAP;
    for (var i = 0; i < marks.length; i++) {
      var m = marks[i];
      if (m.line !== at.line || at.at + offset < m.s || at.at + offset > m.e) continue;
      var range = rangeIn(text.lines, m);
      if (range && [].some.call(range.getClientRects(), function (q) { return has(q, x, y); })) return i;
    }
    return /\S/.test(node.data.slice(Math.max(0, offset - 1), offset + 1)) ? NONE : GAP;
  }

  // The picture inside the image's box, untransformed: `object-fit: contain` may leave bands round it.
  function pictureBox() {
    var w = S.img.offsetWidth, h = S.img.offsetHeight, k = Math.min(w / S.img.naturalWidth, h / S.img.naturalHeight);
    var pw = S.img.naturalWidth * k, ph = S.img.naturalHeight * k;
    return { left: S.img.offsetLeft + (w - pw) / 2, top: S.img.offsetTop + (h - ph) / 2, width: pw, height: ph };
  }

  function turnAndScale() {
    var t = S.img.style.transform || '';
    var r = /rotate\(\s*(-?[\d.]+)deg/.exec(t), s = /scale\(\s*([\d.]+)/.exec(t);
    return { rotation: r ? parseFloat(r[1]) : 0, scale: s ? parseFloat(s[1]) || 1 : 1 };
  }

  function centreOnScreen() {
    var q = S.img.getBoundingClientRect();
    return { x: q.left + q.width / 2, y: q.top + q.height / 2 };
  }

  // As standing(), for the image on the page. 1 where its pixels cannot be read: the fit is all there is.
  function wayUp(marks, img) {
    try {
      var canvas = document.createElement('canvas'), w = canvas.width = 400;
      var h = canvas.height = Math.max(1, Math.round(w * img.naturalHeight / img.naturalWidth));
      var pen = canvas.getContext('2d', { willReadFrequently: true });
      pen.fillStyle = '#c8c8c8';        // where the background was taken away: a ground, not ink
      pen.fillRect(0, 0, w, h);
      pen.drawImage(img, 0, 0, w, h);
      var rgba = pen.getImageData(0, 0, w, h).data, grey = new Float64Array(w * h);
      for (var i = 0; i < grey.length; i++) grey[i] = 0.299 * rgba[4 * i] + 0.587 * rgba[4 * i + 1] + 0.114 * rgba[4 * i + 2];
      return standing(marks, grey, w, h);
    } catch (e) { return 1; }
  }

  function upright(places, img) {
    var src = img.currentSrc || img.src;
    if (places.of !== src) {
      places.of = src;
      var way = wayUp(places.marks, img);
      places.right = way > 0 ? places.marks : way ? turnedRound(places.marks) : [];
      if (way < 0) places.right.forEach(function (m) { m.turned = true; });
    }
    return places.right;
  }

  // Whose image of the page *img* shows now (*page*: {src, from}, the one Browse chose), or null.
  function whose(img, page) {
    var src = img.currentSrc || img.src;
    return providerOf(src, page, { src: img.dataset.turnedTo, from: img.dataset.turnedToOf }, records.said(src));
  }

  var SETTLE = 300;                 // milliseconds in which a load's record comes, if there is one
  var records = new Records();
  var watcher = window.PerformanceObserver && new PerformanceObserver(function (list) { hear(list.getEntries()); });
  if (watcher) watcher.observe({ type: 'resource', buffered: true });

  function address() { return S.img.currentSrc || S.img.src; }

  function hear(entries) {
    entries.forEach(function (one) {
      if (one.initiatorType === 'img' && one.name.indexOf(SITE + '/api/') === 0) records.hear(one.name, saidOf(one));
    });
    if (S.img && S.seen === address() && records.take(S.seen)) settle();      // not loaded yet: loaded() takes it
  }

  function settle() { clearTimeout(S.settling); S.unsure = false; readImage(); }

  // An image has loaded: whose it is, is known from the record of this load.
  function loaded(event) {
    if (event && event.target !== S.img) return;       // an image of a page left behind
    S.seen = address();
    if (records.take(S.seen)) { settle(); return; }
    clearTimeout(S.settling);
    S.unsure = true;
    S.settling = setTimeout(function () { if (watcher) hear(watcher.takeRecords()); settle(); }, SETTLE);
    readImage();
  }

  function readImage() {
    var was = S.marks, img = S.img, p = S.payload, provider = null, places = null;
    S.marks = [];
    if (img && p && !S.unsure && img.complete && img.naturalWidth) {
      provider = whose(img, p.image);
      places = provider && Object.prototype.hasOwnProperty.call(p.images, provider) ? p.images[provider] : null;
      if (places && aspectAgrees(places.aspect, img.naturalWidth, img.naturalHeight)) S.marks = upright(places, img);
    }
    if (S.marks !== was) mark([], true);
    layOver();
    // While an image settles nothing is marked, and the switch stays as it is.
    if (!S.unsure) document.documentElement.toggleAttribute('data-word-places', !!(S.marks.length && S.nodes));
  }

  function ready() { return !!(S.on && S.marks.length && S.nodes); }

  function layOver() {
    if (!S.img || !S.img.isConnected || !S.marks.length) { S.layers.forEach(function (svg) { svg.remove(); }); dropLens(); return; }
    var host = S.img.closest(S.where.frame), box = pictureBox(), timing = getComputedStyle(S.img).transition, pixel = 1 / turnAndScale().scale + 'px';
    if (!S.layers.length) {
      S.layers = ['band', 'edge'].map(function (name) {
        var svg = document.createElementNS(SVG, 'svg');
        svg.setAttribute('class', 'word-places word-places-' + name);
        svg.setAttribute('viewBox', '0 0 ' + UNIT + ' ' + UNIT);
        svg.setAttribute('preserveAspectRatio', 'none');
        svg.setAttribute('aria-hidden', 'true');
        return svg;
      });
    }
    S.layers.forEach(function (svg) {
      if (svg.parentNode !== host) host.appendChild(svg);
      svg.style.left = box.left + 'px'; svg.style.top = box.top + 'px';
      svg.style.width = box.width + 'px'; svg.style.height = box.height + 'px';
      svg.style.transition = timing;             // together with the image, never ahead of it
      svg.style.transform = S.img.style.transform;
      svg.style.setProperty('--word-places-pixel', pixel);
    });
    // Moving the image moves what is on it; another size or turn is drawn anew.
    if (S.lens && S.lens.classList.contains('is-word')) S.lens.style.transform = S.img.style.transform;
    if (S.active.length && S.drawnAt !== sizeNow()) draw();
  }

  function sizeNow() {
    var box = pictureBox(), t = turnAndScale();
    return [box.left, box.top, box.width, box.height, t.scale, t.rotation, S.img.style.filter].join(' ');
  }

  function pathOf(polygon) {
    var w = S.img.naturalWidth, h = S.img.naturalHeight;
    function at(p) { return (p[0] / w * UNIT).toFixed(1) + ' ' + (p[1] / h * UNIT).toFixed(1); }
    return rounded(polygon, w, h).map(function (c, i) {
      return (i ? 'L' : 'M') + at(c[0]) + 'Q' + at(c[1]) + ' ' + at(c[2]);
    }).join('') + 'Z';
  }

  function dropLens() { if (S.lens) S.lens.remove(); S.lens = null; }

  function shape(layer, d, kind) {
    var path = document.createElementNS(SVG, 'path');
    path.setAttribute('d', d);
    path.setAttribute('class', kind);
    S.layers[layer].appendChild(path);
  }

  // While a tool that measures on the image is on (image_scale.js, and the one that fills a gap) no word is
  // enlarged: the lens would cover what is measured.
  var MEASURING = ['data-image-scale-on', 'data-gap-tool-on'];
  function measuring() { return MEASURING.some(function (one) { return document.documentElement.getAttribute(one) === 'yes'; }); }
  new MutationObserver(function () { if (S.active.length) draw(); }).observe(
    document.documentElement, { attributes: true, attributeFilter: MEASURING });

  // The marked words on the image, as the reader chose.
  function draw() {
    var drawn = {}, held = S.held && same(S.active, found(S.held));
    var enlarged = measuring() ? 'no' : held ? 'corner' : S.look.enlarge;
    S.layers.forEach(function (svg) { svg.replaceChildren(); });
    dropLens();
    if (!S.active.length || !S.layers.length || !S.img.offsetWidth) return;      // a phone's other tab: no size
    S.drawnAt = sizeNow();
    S.active.forEach(function (i) {
      var m = S.marks[i];
      if (!m || drawn[m.key]) return;
      drawn[m.key] = true;
      if (S.look.line) shape(0, m.word ? bandOf(m) : pathOf(m.p), 'is-band');
      if (enlarged === 'word' && !S.lens && enlarge(m)) return;
      shape(1, pathOf(m.p), m.word ? 'is-word' : 'is-line');
      if (enlarged === 'corner' && !S.lens) corner(m, held ? along(m, S.held) : null);
    });
  }

  function bandOf(m) {
    var w = S.img.naturalWidth, h = S.img.naturalHeight;
    var line = S.marks.filter(function (o) { return o.word && o.line === m.line; });
    var band = lineBand(line.map(function (o) {
      var b = box(o);
      return [b[0] / UNIT * w, b[1] / UNIT * h, b[2] / UNIT * w, b[3] / UNIT * h];
    }), line.indexOf(m));
    return pathOf(band.map(function (v, k) { return v / (k % 2 ? h : w) * UNIT; }));
  }

  function canvas(kind, width, height, sharp) {
    var el = document.createElement('canvas');
    el.className = 'word-places-lens ' + kind;
    el.setAttribute('aria-hidden', 'true');
    el.width = Math.max(1, Math.round(width * sharp)); el.height = Math.max(1, Math.round(height * sharp));
    el.style.width = width + 'px'; el.style.height = height + 'px';
    el.style.filter = S.img.style.filter;         // the reader's brightness and contrast
    S.lens = el;
    return el;
  }

  // The word enlarged where it stands, inside the image; false where growing would hardly show.
  function enlarge(m) {
    var b = box(m), pic = pictureBox(), t = turnAndScale();
    var x = b[0] / UNIT * pic.width, y = b[1] / UNIT * pic.height;
    var w = (b[2] - b[0]) / UNIT * pic.width, h = (b[3] - b[1]) / UNIT * pic.height, room = 0.12 * h;
    var times = growth(w * t.scale, h * t.scale, pic.width * t.scale, S.look.zoom);
    if (times === 1) return false;
    var width = (w + 2 * room) * times, height = (h + 2 * room) * times;
    var left = Math.max(0, Math.min(pic.width - width, x + w / 2 - width / 2));
    var top = Math.max(0, Math.min(pic.height - height, y + h / 2 - height / 2));
    var el = canvas('is-word', width, height, t.scale * (window.devicePixelRatio || 1)), pen = el.getContext('2d');
    var k = S.img.naturalWidth / pic.width;
    pen.fillStyle = '#fff'; pen.fillRect(0, 0, el.width, el.height);
    pen.imageSmoothingQuality = 'high';
    pen.drawImage(S.img, (x - room) * k, (y - room) * k, (w + 2 * room) * k, (h + 2 * room) * k, 0, 0, el.width, el.height);
    el.style.left = pic.left + left + 'px'; el.style.top = pic.top + top + 'px';
    el.style.transformOrigin = (pic.width / 2 - left) + 'px ' + (pic.height / 2 - top) + 'px';
    el.style.transition = getComputedStyle(S.img).transition;
    el.style.transform = S.img.style.transform;
    el.style.setProperty('--word-places-pixel', 1 / t.scale + 'px');
    S.img.closest(S.where.frame).appendChild(el);
    return true;
  }

  // The word and what is round it, enlarged, in the top corner of the image's window it is not in.
  // *across*: which part of the place stands in its middle (``along``).
  function corner(m, across) {
    var host = S.img.closest(S.where.frame), pic = pictureBox(), t = turnAndScale(), b = box(m);
    var W = S.img.naturalWidth, H = S.img.naturalHeight, zoom = t.scale * S.look.zoom;
    var wide = (b[2] - b[0]) / UNIT * pic.width * zoom, high = (b[3] - b[1]) / UNIT * pic.height * zoom;
    var width = Math.min(Math.max(300, wide + 60), 0.6 * host.clientWidth);
    var height = Math.min(Math.max(110, high * 2.2), 0.4 * host.clientHeight);
    var u = (b[0] + (b[2] - b[0]) * (across === null ? 0.5 : across)) / UNIT, v = (b[1] + b[3]) / 2 / UNIT, sharp = window.devicePixelRatio || 1;
    var at = fromFraction(u, v, centreOnScreen(), pic.width, pic.height, t.rotation, t.scale), frame = host.getBoundingClientRect();
    var el = canvas('is-corner', width, height, sharp), pen = el.getContext('2d'), k = zoom * pic.width / W;
    pen.fillStyle = '#222'; pen.fillRect(0, 0, el.width, el.height);
    pen.imageSmoothingQuality = 'high';
    pen.scale(sharp, sharp);
    pen.translate(width / 2, height / 2);
    pen.rotate(t.rotation * Math.PI / 180);
    pen.scale(k, k);
    pen.translate(-u * W, -v * H);
    pen.drawImage(S.img, 0, 0);
    light(pen, m);
    el.style.top = '10px';
    el.style[at[0] - frame.left > frame.width / 2 ? 'left' : 'right'] = '10px';
    host.appendChild(el);
  }

  // The word in yellow, as in the text; its line, where only that is known, in a paler one (_STYLE's own).
  function light(pen, m) {
    pen.beginPath();
    rounded(m.p, S.img.naturalWidth, S.img.naturalHeight).forEach(function (c, i) {
      pen[i ? 'lineTo' : 'moveTo'](c[0][0], c[0][1]);
      pen.quadraticCurveTo(c[1][0], c[1][1], c[2][0], c[2][1]);
    });
    pen.closePath();
    pen.globalCompositeOperation = 'multiply'; pen.fillStyle = m.word ? '#ffd84d' : '#ffefb0';
    pen.fill();
  }

  function same(a, b) { return a.length === b.length && a.every(function (v, i) { return v === b[i]; }); }

  // The marks of a piece of the text; for a space, those of the words beside it. The line's where only its place
  // is known.
  function found(at) {
    var line = S.marks.map(function (_, i) { return i; }).filter(function (i) { return S.marks[i].line === at.line; });
    var its = line.filter(function (i) { return S.marks[i].s < at.e && S.marks[i].e > at.s; });
    if (its.length) return its;
    return [line.filter(function (i) { return S.marks[i].e <= at.s; }).pop(), line.filter(function (i) { return S.marks[i].s >= at.e; })[0]]
      .filter(function (i) { return i !== undefined; });
  }

  // How far across its line's place, from the left, a piece of the text stands by its letters' count: near
  // enough to look there. null for a word that has a place of its own.
  function along(m, at) {
    var b = box(m);
    if (m.word || !S.img || (b[2] - b[0]) * S.img.naturalWidth < 3 * (b[3] - b[1]) * S.img.naturalHeight) return null;
    var before = Math.min(1, (at.s + at.e) / 2 / lengthOf(m));
    return m.turned ? before : 1 - before;
  }

  function lengthOf(m) { return Math.max(1, m.e, (S.payload.lines || [])[m.line] || 0); }      // of its line of text

  // With none to mark, the word held (``hold``) is marked. *anew*: the text or the image was drawn again.
  function mark(list, anew) {
    if (!list.length && S.held && ready()) list = found(S.held);
    if (same(list, S.active) && !(anew && list.length)) return;
    S.active = list;
    draw();
    var ranges = list.map(function (i) { return S.marks[i] && rangeOf(S.marks[i]); }).filter(Boolean);
    if (window.CSS && CSS.highlights && window.Highlight) {
      if (ranges.length) CSS.highlights.set('word-place', new Highlight(...ranges));
      else CSS.highlights.delete('word-place');
    }
    if (!list.length) peek(null);
  }

  // Zoomed in, the word's place may be out of the image's window: it is brought there.
  function bringImage(i) {
    var viewer = window[S.where.viewer], m = S.marks[i];
    if (!m || !S.img || !viewer || viewer.el !== S.img) return;
    var host = S.img.closest(S.where.frame).getBoundingClientRect(), box = pictureBox(), t = turnAndScale(), u = 0, v = 0;
    for (var k = 0; k < m.p.length; k += 2) { u += m.p[k]; v += m.p[k + 1]; }
    var n = m.p.length / 2 * UNIT, c = centreOnScreen();
    var at = fromFraction(u / n, v / n, c, box.width, box.height, t.rotation, t.scale);
    var margin = Math.min(40, host.width / 6, host.height / 6);
    if (at[0] > host.left + margin && at[0] < host.right - margin && at[1] > host.top + margin && at[1] < host.bottom - margin) return;
    viewer.state.x += host.left + host.width / 2 - at[0];
    viewer.state.y += host.top + host.height / 2 - at[1];
    viewer.applyTransform();
  }

  function bringText(i) {
    var range = S.marks[i] && rangeOf(S.marks[i]), scroller = '.q-scrollarea__container';
    var pane = S.text && (S.text.querySelector(scroller) || S.text.closest(scroller));
    if (!range || !pane || pane.scrollHeight <= pane.clientHeight + 1) return;
    var r = range.getBoundingClientRect(), p = pane.getBoundingClientRect();
    if (r.top < p.top + 8 || r.bottom > p.bottom - 8) pane.scrollTop += r.top - p.top - p.height / 3;
  }

  function onScreen(rect) {
    return rect.width > 0 && rect.bottom > 60 && rect.top < window.innerHeight - 20;
  }

  // The part *cw* by *ch* of the image round (*cx*, *cy*), turned as the image is, *k* times its size: the canvas
  // and its pen, which draws in the image's own pixels.
  function picture(cx, cy, cw, ch, k) {
    var canvas = document.createElement('canvas'), pen = canvas.getContext('2d');
    var turn = ((turnAndScale().rotation % 360) + 360) % 360, sideways = turn === 90 || turn === 270;
    canvas.width = (sideways ? ch : cw) * k; canvas.height = (sideways ? cw : ch) * k;
    pen.translate(canvas.width / 2, canvas.height / 2);
    if (turn % 90 === 0) pen.rotate(turn * Math.PI / 180);
    pen.scale(k, k);
    pen.drawImage(S.img, cx - cw / 2, cy - ch / 2, cw, ch, -cw / 2, -ch / 2, cw, ch);
    pen.translate(-cx, -cy);
    return { canvas: canvas, pen: pen };
  }

  // The box round *marks* in the image's own pixels.
  function boxOf(marks) {
    var xs = [], ys = [], W = S.img.naturalWidth / UNIT, H = S.img.naturalHeight / UNIT;
    marks.forEach(function (m) { m.p.forEach(function (v, k) { if (k % 2) ys.push(v * H); else xs.push(v * W); }); });
    var x0 = Math.min.apply(null, xs), x1 = Math.max.apply(null, xs), y0 = Math.min.apply(null, ys), y1 = Math.max.apply(null, ys);
    return { x: (x0 + x1) / 2, y: (y0 + y1) / 2, w: x1 - x0, h: y1 - y0 };
  }

  // A piece of the text (``found``) cut from the image, at most *high* by *most* pixels on the page. null while the
  // image has no places.
  function cut(at, high, most) {
    if (!S.img || !S.marks.length) return null;
    var list = found(at).map(function (i) { return S.marks[i]; });
    if (!list.length) return null;
    var b = boxOf(list), m = list[0], across = along(m, at);
    if (m.s >= at.e || m.e <= at.s) b.w += 4 * b.h;         // beside the words with a place: the room round them too
    if (across !== null) {                          // of a whole line, the part where the word should be, large enough to read
      b.x += (across - 0.5) * b.w;
      b.w = Math.min(b.w, b.w * (at.e - at.s) / lengthOf(m) + 2 * b.h, 1.7 * b.h * most / high - 0.7 * b.h);
    }
    var pad = 0.35 * Math.min(b.w, b.h), turn = Math.abs(turnAndScale().rotation % 180) === 90;
    var cw = b.w + 2 * pad, ch = b.h + 2 * pad, dots = window.devicePixelRatio || 1;
    var k = Math.min(high / (turn ? cw : ch), most / (turn ? ch : cw)), out = picture(b.x, b.y, cw, ch, k * dots).canvas;
    out.style.width = out.width / dots + 'px'; out.style.height = out.height / dots + 'px';
    out.setAttribute('role', 'img');
    out.setAttribute('aria-label', S.payload.peek);
    return out;
  }

  // Where one pane is out of sight (a phone: the image is above the text), its part of the pair is shown
  // at the foot of the window: the word cut from the image, or the word's line of text.
  function peek(from, i) {
    var el = document.getElementById('word-places-peek');
    S.peeking = from;
    if (!from) { if (el) el.hidden = true; return; }
    var m = S.marks[i];
    if (!el) {
      el = document.createElement('div');
      el.id = 'word-places-peek';
      document.body.appendChild(el);
      el.addEventListener('click', function () { mark([]); });
    }
    el.replaceChildren();
    if (from === 'text') {
      var b = boxOf([m]), high = b.h, wide = Math.max(b.w + 2 * high, 5 * high), sideways = Math.abs(turnAndScale().rotation % 180) === 90;
      var k = Math.min(3, Math.min(window.innerWidth - 32, 460) * (window.devicePixelRatio || 1) / wide);
      var drawn = picture(b.x, b.y, sideways ? high * 2.2 : wide, sideways ? wide : high * 2.2, k);
      light(drawn.pen, m);
      drawn.canvas.setAttribute('role', 'img');
      drawn.canvas.setAttribute('aria-label', S.payload.peek);
      el.appendChild(drawn.canvas);
    } else {
      var line = S.lines[m.line], words = document.createElement('div'), bold = document.createElement('mark');
      var text = line.parts.map(function (p) { return p.node.data; }).join('');
      bold.textContent = text.slice(m.s, m.e);
      words.dir = 'auto'; words.setAttribute('translate', 'no');
      words.append(text.slice(0, m.s), bold, text.slice(m.e));
      el.appendChild(words);
    }
    el.hidden = false;
  }

  function chooseFromText(i, bring) {
    if (i === GAP) return;
    mark(i < 0 ? [] : [i]);
    if (i < 0) return;
    if (bring) bringImage(i);
    if (bring && !onScreen(S.img.closest(S.where.frame).getBoundingClientRect())) peek('text', i); else peek(null);
  }

  function atImage(event) {
    var box = pictureBox(), t = turnAndScale();
    var at = toFraction(event.clientX, event.clientY, centreOnScreen(), box.width, box.height, t.rotation, t.scale);
    return marksAt(S.marks, at[0], at[1]);
  }

  function dragging() { var viewer = window[S.where.viewer]; return !!(viewer && viewer.state.isDragging); }

  var pressed = null;
  document.addEventListener('pointermove', function (event) {
    if (!ready() || event.pointerType === 'touch' || dragging()) return;
    var t = event.target;
    if (S.text && S.text.contains(t)) chooseFromText(markAtText(event.clientX, event.clientY), false);
    else if (t === S.img) mark(atImage(event));
    else if (S.active.length && S.cursor < 0) mark([]);
  }, { passive: true });
  document.addEventListener('pointerdown', function (event) { pressed = [event.clientX, event.clientY]; }, { passive: true, capture: true });
  document.addEventListener('click', function (event) {
    if (!ready() || (event.target.closest && event.target.closest('#word-places-peek'))) return;
    if (pressed && Math.hypot(event.clientX - pressed[0], event.clientY - pressed[1]) > 6) return;
    if (S.text && S.text.contains(event.target)) {
      if (String(window.getSelection && window.getSelection())) return;
      chooseFromText(markAtText(event.clientX, event.clientY), true);
    } else if (event.target === S.img) {
      var hit = atImage(event);
      mark(hit);
      if (!hit.length) return;
      bringText(hit[0]);
      var range = rangeOf(S.marks[hit[0]]);
      if (range && !onScreen(range.getBoundingClientRect())) peek('image', hit[0]); else peek(null);
    }
  });

  // From the keyboard: the text has the focus (Tab), the arrows walk its words. Only for a focus the
  // keyboard gave: after a click in the text the arrows go on turning the manuscript's pages.
  document.addEventListener('keydown', function (event) {
    if (!ready() || event.target !== S.text || event.ctrlKey || event.altKey || event.metaKey) return;
    if (!S.text.matches(':focus-visible')) return;
    if (event.key === 'Escape' && S.cursor >= 0) { S.cursor = -1; mark([]); }
    else if (/^(Arrow(Left|Right|Up|Down)|Home|End)$/.test(event.key)) {
      S.cursor = step(S.marks, S.cursor, event.key);
      chooseFromText(S.cursor, true);
      bringText(S.cursor);
      var said = document.getElementById('word-places-said'), range = rangeOf(S.marks[S.cursor]);
      if (said && range) said.textContent = range.toString();
    } else return;
    event.preventDefault();
    event.stopPropagation();
  }, true);
  document.addEventListener('focusout', function (event) {
    if (event.target === S.text && S.cursor >= 0) { S.cursor = -1; mark([]); }
  });

  // Once the reader has scrolled to the other pane, the strip has nothing to add.
  document.addEventListener('scroll', function () {
    if (!S.peeking || !S.active.length) return;
    var there = S.peeking === 'text' ? S.img.closest(S.where.frame) : rangeOf(S.marks[S.active[0]]);
    var r = there && there.getBoundingClientRect(), middle = r && (r.top + r.bottom) / 2;
    if (r && middle > 60 && middle < window.innerHeight * 0.75) peek(null);
  }, { passive: true, capture: true });

  function watch() {
    [S.watchText, S.watchImage, S.sizes].forEach(function (o) { if (o) o.disconnect(); });
    S.watchText = new MutationObserver(function () { mark([], true); S.cursor = -1; readText(); readImage(); });
    S.watchText.observe(S.text, { childList: true, subtree: true, characterData: true });
    S.watchImage = new MutationObserver(function (list) {
      if (!list.some(function (r) { return r.attributeName === 'src'; })) { layOver(); return; }
      S.seen = null;
      S.unsure = !S.img.complete;       // until it has loaded; complete already: it was in memory
      readImage();
    });
    S.watchImage.observe(S.img, { attributes: true, attributeFilter: ['style', 'src'] });
    S.img.addEventListener('load', loaded);
    S.img.addEventListener('error', settle);
    if (window.ResizeObserver) { S.sizes = new ResizeObserver(layOver); S.sizes.observe(S.img); S.sizes.observe(S.img.closest(S.where.frame)); }
  }

  function clear() {
    clearTimeout(S.wait);
    S.held = null;
    mark([]);
    S.payload = null; S.marks = []; S.lines = []; S.nodes = null; S.cursor = -1;
    S.layers.forEach(function (svg) { svg.remove(); });
    dropLens();
    document.documentElement.removeAttribute('data-word-places');
  }

  function show(payload, tries) {
    if (!tries) {
      clear();
      Object.keys(payload.images).forEach(function (name) {
        payload.images[name].marks = payload.images[name].marks.map(function (m) {
          return { line: m[0], s: m[1], e: m[2], word: !m[3], p: m[4], key: m[4].join(' ') };
        });
      });
      S.payload = payload;
      S.where = payload.where || BROWSE;
    }
    S.text = document.querySelector(S.where.text);
    var img = document.querySelector(S.where.image);
    if (!S.text || !img) {          // the page is still being drawn, or it has no image
      if ((tries || 0) < 20) S.wait = setTimeout(function () { show(payload, (tries || 0) + 1); }, 150);
      return;
    }
    var known = S.img === img && S.seen === (img.currentSrc || img.src);
    if (S.img !== img) S.seen = null;
    S.img = img;
    watch(); readText();
    if (!known && img.complete) { loaded(); return; }
    S.unsure = S.unsure || !img.complete;
    readImage();
  }

  window.wordPositions = {
    show: function (payload) { show(payload, 0); },
    clear: clear,
    setLook: function (look) { S.look = look; if (S.active.length) draw(); },
    setOn: function (on) { S.on = !!on; mark([]); readImage(); },
    whose: whose,                     // these two: for line_measure.js, image_scale.js, puzzle_line_guides.js
    wayUp: wayUp,
    textLines: textLines,             // these: for reading_differences.js
    rangeIn: rangeIn,
    markIn: markIn,
    cut: cut,
    unpeek: function () { peek(null); },
    hold: function (at) {             // a piece of the text stays marked, enlarged in a corner of the image; null: no more
      var was = S.held;
      S.held = at;
      if (at || was) mark(at ? [] : S.active, true);
    },
    current: function () { return S.marks[S.active[0]] || null; },
    point: function (mark) {          // a word of the text, as if it were pressed
      if (!ready()) return;
      for (var i = 0; i < S.marks.length; i++) {
        var m = S.marks[i];
        if (m.line === mark.line && m.s < mark.e && m.e > mark.s) { chooseFromText(i, true); return; }
      }
      chooseFromText(NONE, false);
    }
  };
})();
