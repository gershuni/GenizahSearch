/* What could have stood in a gap of the manuscript, on Browse's image: about how many letters a hole, a stain or a
 * torn edge took, whether some words fit it, and copies of the scribe's own words to lay over it.
 *
 * A drag across the gap gives the number; a press on a word, or a box round any piece, gives a copy, which is
 * moved with the pointer. The arithmetic is shared/gap_letters.py's, which says what the numbers mean and how
 * they were measured; the numbers themselves come with the row (web/components/gap_tool.py). The page's hand
 * and its words come from the website when they are first wanted, for each image the page may show; on another
 * image the reader shows the hand, by a stretch of clear writing.
 *
 * Lengths are shares of the image's width, across and down. Everything is drawn over the image, in the frame
 * round it, by the image's transform as the browser has it at each frame. The photograph is never changed: a
 * copy is the ink of its place in another colour, in a dashed outline, and is there while the tool is on. What
 * the reader laid is kept in this browser until the tab is closed, for that image alone.
 *
 * The number on the image is a tag (image_tag.js): the reader may drag it elsewhere, or close it, and then it is in
 * the row alone, on every page, until it is asked for there.
 *
 * One tool at a time holds the drag: this one turns Measure (image_scale.js) off, and closes when that opens.
 */
(function () {
  'use strict';
  var UNIT = 10000;                 // the payload's lengths: ten-thousandths of the image's width
  var FITS = 'fits', SHORT = 'short', LONG = 'long';
  var SITE = typeof location === 'undefined' ? 'https://genizahsearch.com' : location.origin;

  // ---- pure parts (tests/js/gap_tool_check.js) ----
  // The estimate, as shared/gap_letters.py: *m* is its MODEL.

  function hasLetters(text) { return /\p{L}/u.test(text); }
  function counted(text) { return (text.match(/[\p{L}\s]/gu) || []); }             // its letters, and every space in it

  function usualWidth(m, text) {
    return counted(text).reduce(function (sum, c) { return sum + (/\s/.test(c) ? m.space : m.usual[c] || m.other); }, 0);
  }

  // The hand from a stretch of writing *width* long, by what is written there or how many letters it has.
  function handBy(m, width, shown) {
    shown = shown.trim();
    if (!(width > 0)) return null;
    if (/^\d+$/.test(shown)) return parseInt(shown, 10) ? { scale: width / (parseInt(shown, 10) * m.mix), mix: m.mix, spread: 1, learned: parseInt(shown, 10) } : null;
    return hasLetters(shown) ? { scale: width / usualWidth(m, shown), mix: m.mix, spread: 1, learned: counted(shown).length } : null;
  }

  function half(numbers, x, hand) {
    var own = numbers[0] + numbers[1] * Math.max(x, 1);
    if (hand.learned) own += Math.pow(x / hand.learned, 2) * (numbers[0] + numbers[1] * hand.learned);
    return hand.spread * Math.sqrt(own);
  }

  function lettersIn(m, width, hand) {
    var x = width / (hand.scale * hand.mix), about = x > 0.5 ? m.part * x + m.ends : 0, off = half(m.range, x, hand);
    var low = Math.max(0, Math.ceil(about - off)), high = Math.max(0, Math.floor(about + off));
    if (low > high) low = high = Math.floor(about + 0.5);
    return { low: high ? Math.max(low, 1) : 0, high: high };
  }

  function fits(m, text, width, hand) {
    if (!hasLetters(text)) return null;
    var usual = usualWidth(m, text), beside = !/^\s/.test(text) + !/\s$/.test(text);        // spaces that may have been there, and were not typed
    var n = usual / hand.mix, gap = width / (hand.scale * hand.mix), room = half(m.fit, n, hand);
    var over = n - gap, under = gap - n - beside * m.space / hand.mix, off = Math.max(over, under), long = usual * hand.scale;
    if (off <= room) return { how: FITS, sure: true, by: 0, width: long };
    return { how: over > 0 ? LONG : SHORT, sure: off > m.far * room, by: Math.max(1, Math.floor(off + 0.5)), width: long };
  }

  function say(text, values) { return text.replace(/\{(\w+)\}/g, function (_, name) { return values[name]; }); }

  function countText(got, words) {
    if (!got.high) return words.none;
    if (got.high === 1) return words.one;
    return say(got.low === got.high ? words.about : got.low < 2 ? words.upto : words.range, { n: got.high, low: got.low, high: got.high });
  }

  function fitText(fit, words) {
    if (!fit) return '';
    if (fit.how === FITS) return words.fits;
    if (!fit.sure) return fit.how === LONG ? words.maylong : words.mayshort;
    return say(words[fit.how + (fit.by === 1 ? '1' : '')], { n: fit.by });
  }

  // ---- places. A point is [x, y] in shares of the image's width; a view: the image's centre on the frame
  // (x, y), its size untransformed (w, h), its transform's a b c d.

  function toFrame(view, p) {
    var x = p[0] * view.w - view.w / 2, y = p[1] * view.w - view.h / 2;
    return [view.x + view.a * x + view.c * y, view.y + view.b * x + view.d * y];
  }

  function toImage(view, x, y) {
    var dx = x - view.x, dy = y - view.y, det = view.a * view.d - view.b * view.c;
    return [((view.d * dx - view.c * dy) / det + view.w / 2) / view.w, ((view.a * dy - view.b * dx) / det + view.h / 2) / view.w];
  }

  function onImage(p, aspect) { return [Math.min(1, Math.max(0, p[0])), Math.min(1 / aspect, Math.max(0, p[1]))]; }
  function zoomOf(view) { return Math.sqrt(Math.abs(view.a * view.d - view.b * view.c)); }
  function minus(a, b) { return [a[0] - b[0], a[1] - b[1]]; }
  function plus(a, b, times) { return [a[0] + b[0] * times, a[1] + b[1] * times]; }
  function dot(a, b) { return a[0] * b[0] + a[1] * b[1]; }
  function long(v) { return Math.hypot(v[0], v[1]); }
  function unit(v) { var far = long(v); return far ? [v[0] / far, v[1] / far] : [1, 0]; }
  function degrees(v) { return Math.atan2(v[1], v[0]) * 180 / Math.PI; }
  function mean(points) {
    return points.reduce(function (sum, p) { return plus(sum, p, 1 / points.length); }, [0, 0]);
  }

  // The payload's rows: a line's middle from left to right, its height and its scale; a word's outline and line.
  function readHand(raw) {
    function points(row, n) {
      var out = [];
      for (var i = 0; i < n; i += 2) out.push([row[i] / UNIT, row[i + 1] / UNIT]);
      return out;
    }
    return { mix: raw.mix, spread: raw.spread, learned: 0, loose: !!raw.loose,
             lines: raw.lines.map(function (l) { return { path: points(l.p, l.p.length), tall: l.t / UNIT, scale: l.s / UNIT }; }),
             words: raw.words.map(function (w, n) { return { poly: points(w, w.length - 1), line: w[w.length - 1], text: raw.said[n] }; }) };
  }

  // The same on an image that is upside down.
  function turnedRound(hand, aspect) {
    function turn(p) { return [1 - p[0], 1 / aspect - p[1]]; }
    return Object.assign({}, hand, {
      lines: hand.lines.map(function (l) { return Object.assign({}, l, { path: l.path.map(turn) }); }),
      words: hand.words.map(function (w) { return Object.assign({}, w, { poly: w.poly.map(turn) }); }) });
  }

  // How far a point is from a line of writing, which goes on past its ends as it ran there; where it is on it,
  // and which way the writing runs there, to the right.
  function offLine(path, p) {
    var best = { far: Infinity };
    for (var i = 1; i < path.length; i++) {
      var way = unit(minus(path[i], path[i - 1])), size = long(minus(path[i], path[i - 1])), t = dot(minus(p, path[i - 1]), way);
      var kept = Math.min(Math.max(t, i === 1 ? -Infinity : 0), i === path.length - 1 ? Infinity : size);
      var at = plus(path[i - 1], way, kept), past = Math.max(0, -kept, kept - size), far = long(minus(p, at)) + 0.1 * past;
      if (far < best.far) best = { far: far, at: at, way: way };
    }
    return best;
  }

  // The line of writing a stretch from *a* to *b* is on.
  function lineOf(lines, a, b) {
    var best = null, least = Infinity, points = [a, mean([a, b]), b];
    lines.forEach(function (l) {
      var far = points.reduce(function (sum, p) { return sum + offLine(l.path, p).far; }, 0);
      if (far < least) { least = far; best = l; }
    });
    return best;
  }

  // A gap as it is measured: the hand there, the width along the writing, and the gap's right end and left end.
  // *way*: to the right along the writing. *hand*: the page's, with its lines, or the one the reader showed ({scale, right}).
  function gapOf(hand, gap) {
    if (!hand || !gap) return null;
    var line = hand.lines ? lineOf(hand.lines, gap[0], gap[1]) : null, across = minus(gap[1], gap[0]), size = long(across);
    var way = line ? offLine(line.path, mean(gap)).way : hand.right, along = dot(across, way);
    var ends = along > 0 ? [gap[1], gap[0]] : gap.slice();
    return { hand: { scale: line ? line.scale : hand.scale, mix: hand.mix, spread: hand.spread, learned: hand.learned },
             width: Math.abs(along) > 0.7 * size ? Math.abs(along) : size, right: ends[0], left: ends[1], line: line,
             way: line && Math.abs(along) > 0.7 * size ? way : unit(minus(ends[0], ends[1])),
             tall: line ? line.tall : 2.2 * hand.scale };
  }

  function inside(p, poly) {
    var hit = false;
    poly.forEach(function (a, i) {
      var b = poly[(i + poly.length - 1) % poly.length];
      if ((a[1] > p[1]) !== (b[1] > p[1]) && p[0] < (b[0] - a[0]) * (p[1] - a[1]) / (b[1] - a[1]) + a[0]) hit = !hit;
    });
    return hit;
  }

  // The word at a point: outlines overlap, so the one whose middle is nearest.
  function wordAt(words, p) {
    var best = null, least = Infinity;
    words.forEach(function (w) {
      var far = long(minus(p, mean(w.poly)));
      if (far < least && inside(p, w.poly)) { least = far; best = w; }
    });
    return best;
  }

  // The words of the page under a stretch from *a* to *b*: of the line it is on, those whose middle it passes. Their
  // text, and the stretch from the end of the first to the end of the last; null where there are none.
  function under(hand, a, b) {
    var line = hand.lines.indexOf(lineOf(hand.lines, a, b)), way = offLine(hand.lines[line].path, mean([a, b])).way;
    var from = Math.min(dot(a, way), dot(b, way)), to = Math.max(dot(a, way), dot(b, way));
    if (offLine(hand.lines[line].path, mean([a, b])).far > hand.lines[line].tall) return null;
    var some = hand.words.filter(function (w) { var u = dot(mean(w.poly), way); return w.line === line && u > from && u < to; });
    if (!some.length) return null;
    var last = some[some.length - 1].poly;
    return { text: some.map(function (w) { return w.text; }).join(' '), ends: [mean([some[0].poly[2], some[0].poly[3]]), mean([last[0], last[1]])] };
  }

  // A word's outline (top left, bottom left, bottom right, top right), a little higher and lower: tall strokes.
  function grown(poly, by) {
    var up = minus(poly[0], poly[1]), other = minus(poly[3], poly[2]);
    return [plus(poly[0], up, by), plus(poly[1], up, -by), plus(poly[2], other, -by), plus(poly[3], other, by)];
  }

  // A copy: the outline it was taken from, its middle now, and how many degrees it is turned from how it stood.
  function boxOf(poly) {
    var xs = poly.map(function (p) { return p[0]; }), ys = poly.map(function (p) { return p[1]; });
    return [Math.min.apply(null, xs), Math.min.apply(null, ys), Math.max.apply(null, xs), Math.max.apply(null, ys)];
  }

  function middleOf(poly) { var b = boxOf(poly); return [(b[0] + b[2]) / 2, (b[1] + b[3]) / 2]; }

  function pieceNow(piece) {           // its outline where it lies
    var from = middleOf(piece.poly), a = piece.turn * Math.PI / 180;
    return piece.poly.map(function (p) {
      var d = minus(p, from);
      return [piece.at[0] + d[0] * Math.cos(a) - d[1] * Math.sin(a), piece.at[1] + d[0] * Math.sin(a) + d[1] * Math.cos(a)];
    });
  }

  function reach(points, way) { var u = points.map(function (p) { return dot(p, way); }); return [Math.min.apply(null, u), Math.max.apply(null, u)]; }

  // Where a new copy goes: into the gap, after those that are in it already, on the line of the writing and
  // turned as it runs; without a gap, or for a piece much higher than a line, beside the place it came from.
  function laid(poly, way, gap, space, pieces, aspect) {
    var piece = { poly: poly, at: middleOf(poly), turn: 0 }, box = boxOf(poly), tall = box[3] - box[1];
    if (!gap || tall > 3 * gap.tall) {
      piece.at = onImage([piece.at[0] - 0.3 * tall, piece.at[1] + (box[3] + 0.8 * tall < 1 / aspect ? 0.8 : -0.8) * tall], aspect);
      return piece;
    }
    var run = gap.way, down = [-run[1], run[0]], ends = [dot(gap.left, run), dot(gap.right, run)];
    var here = gap.line ? offLine(gap.line.path, mean([gap.left, gap.right])).at : mean([gap.left, gap.right]), level = dot(here, down);
    var free = ends[1];
    pieces.forEach(function (p) {
      var at = reach(pieceNow(p), run);
      if (Math.abs(dot(p.at, down) - level) < 0.6 * gap.tall && at[1] > ends[0] && at[0] < ends[1]) free = Math.min(free, at[0] - space);
    });
    if (way) piece.turn = degrees(run) - degrees(way);
    if (piece.turn > 180) piece.turn -= 360; else if (piece.turn < -180) piece.turn += 360;
    var own = reach(pieceNow(piece), run), centre = dot(piece.at, run), at = free - (own[1] - centre);
    piece.at = [run[0] * at + down[0] * level, run[1] * at + down[1] * level];
    return piece;
  }

  // ---- the ink of a piece. *rgba*: its pixels, changed in place: the parchment goes, the ink stays in *colour*.
  function inkOnly(rgba, colour) {
    var n = rgba.length / 4, grey = new Float64Array(n), bins = new Float64Array(256), seen = 0, i;
    for (i = 0; i < n; i++) {
      grey[i] = 0.299 * rgba[4 * i] + 0.587 * rgba[4 * i + 1] + 0.114 * rgba[4 * i + 2];
      if (rgba[4 * i + 3] > 250) { bins[Math.min(255, Math.round(grey[i]))]++; seen++; }
    }
    function at(share) { for (var v = 0, sum = 0; v < 256; v++) { sum += bins[v]; if (sum >= share * seen) return v; } return 255; }
    var ink = at(0.02), paper = at(0.8), light = paper - 0.25 * (paper - ink), dark = paper - 0.65 * (paper - ink);
    for (i = 0; i < n; i++) {
      var much = light > dark ? Math.min(1, Math.max(0, (light - grey[i]) / (light - dark))) : 0;
      rgba[4 * i + 3] = Math.round(rgba[4 * i + 3] * much);
      rgba[4 * i] = colour[0]; rgba[4 * i + 1] = colour[1]; rgba[4 * i + 2] = colour[2];
    }
  }

  // What an image address asks for, without its size: the same for a page's small preview and its full image.
  function addressOf(src) {
    if (!src) return '';
    var url = new URL(src, SITE);
    return [url.origin + url.pathname, url.searchParams.get('page') || 0, url.searchParams.get('suffix') || 1].join(' ');
  }

  // What the reader did on each image, the last forty of them.
  function Kept(store, name) {
    function read() { try { return JSON.parse(store.getItem(name)) || {}; } catch (e) { return {}; } }
    this.get = function (key) { return read()[key] || {}; };
    this.set = function (key, one) {
      var all = read();
      delete all[key];
      if (one) all[key] = one;
      Object.keys(all).slice(0, -40).forEach(function (old) { delete all[old]; });
      try { store.setItem(name, JSON.stringify(all)); } catch (e) { /* the storage is full */ }
    };
  }

  if (typeof module !== 'undefined' && module.exports) {
    module.exports = { usualWidth: usualWidth, handBy: handBy, lettersIn: lettersIn, fits: fits, countText: countText, fitText: fitText, toFrame: toFrame,
                       toImage: toImage, readHand: readHand, turnedRound: turnedRound, offLine: offLine, lineOf: lineOf, gapOf: gapOf, wordAt: wordAt, under: under, grown: grown,
                       pieceNow: pieceNow, laid: laid, inkOnly: inkOnly, addressOf: addressOf, Kept: Kept, UNIT: UNIT };
  }
  if (typeof document === 'undefined') return;

  // ---- the page ----

  var ROW = '.gap-tool-row', CARD = '.browse-image-card', FRAME = '.image-container', IMAGE = '.image-container img.zoomable-image', ROOT = document.documentElement;
  var FONT = 2.5;                   // the typed words' font size, in letters of the hand: about their own proportions
  var DARK = 115, MUCH = 0.4;       // of 255: a shade darker than this is dark; and so is a ground with more than this share of them
  var FOLLOW = 400;                 // milliseconds after a change in which the image may still be moving (its transition)
  var REACH = { mouse: 12, touch: 30 };         // how near an end of the gap takes hold of it, in pixels
  var STILL = 4;                    // pixels a press may move
  var INK = [18, 58, 188], PALE = [255, 226, 120];      // a copy's ink, and over a dark ground
  var STEP = 1;                     // degrees a press on Turn turns a copy

  var memory = {}, inMemory = { getItem: function (k) { return memory[k] || null; }, setItem: function (k, v) { memory[k] = v; } };
  var kept = new Kept(inMemory, 'gaps');
  try { window.sessionStorage.getItem('gs-gaps'); kept = new Kept(window.sessionStorage, 'gs-gaps'); } catch (e) { /* refused: until the page is left */ }

  var S = { on: false, payload: null, img: null, frame: null, of: '', key: '', aspect: 0, page: null, hand: null, wait: true, showing: false, boxing: false,
            gap: null, stretch: null, filled: '', typed: '', pieces: [], picked: -1, drag: null, box: null, over: null, until: 0, following: false, waiting: null,
            watch: null, sizes: null, model: null, ground: null,
            tag: new window.imageTag.Tag(), closed: new window.imageTag.Closed('gs-gap-number') };       // the number on the image

  function row() { return document.querySelector(ROW); }
  function words() { return row().dataset; }
  function address() { return S.img.currentSrc || S.img.src; }
  function key() { return row().dataset.page + ' ' + addressOf(address()); }
  // The hand that measures: the one the reader showed on this image, else the page's.
  function hand() { return S.hand || S.page; }
  function measured() { return S.showing ? null : gapOf(hand(), S.gap); }

  function later(ms, tries) {
    clearTimeout(S.waiting);
    S.waiting = setTimeout(function () { look(tries === undefined ? 30 : tries); }, ms || 0);
  }

  // The page as it is now: its row and its image, which the website may have drawn anew.
  function look(tries) {
    var here = row(), card = here && here.closest(CARD), img = (card || document).querySelector(IMAGE);
    if (!here || !S.on) { follow(); return; }
    S.model = S.model || JSON.parse(here.dataset.model);
    if (!img || !img.complete || !img.naturalWidth) { if (tries) later(100, tries - 1); return; }
    if (img !== S.img) adopt(img);
    if (!S.payload || S.payload.row !== here.dataset.row) {
      if (!here.dataset.asked) { here.dataset.asked = 'yes'; here.dispatchEvent(new CustomEvent('wanted', { bubbles: true })); }
    } else if (S.of !== address() || S.wait) readImage(tries);
    follow();
  }

  function adopt(img) {
    [S.watch, S.sizes].forEach(function (o) { if (o) o.disconnect(); });
    S.img = img; S.frame = img.closest(FRAME);
    forget();
    S.watch = new MutationObserver(function () {
      if (S.of && S.of !== address()) { forget(); later(0); }       // another image in its place
      follow();
    });
    S.watch.observe(img, { attributes: true, attributeFilter: ['style', 'src'] });
    S.sizes = new ResizeObserver(follow);
    S.sizes.observe(img); S.sizes.observe(S.frame);
    img.addEventListener('load', function () { if (img === S.img) { forget(); later(0); } });
    // A zoom's movement begins with the first frame after it, which on a busy page comes later than FOLLOW.
    ['transitionrun', 'transitionend'].forEach(function (kind) {
      img.addEventListener(kind, function () { if (img === S.img) follow(); });
    });
  }

  function forget() {
    S.of = ''; S.wait = true; S.page = S.hand = S.gap = S.stretch = S.drag = S.box = S.ground = null;
    S.pieces = []; S.picked = -1; S.showing = S.boxing = false; S.tag.anew();
  }

  // The image that is there now: the hand of the page on it, where the website knows whose image it is and the
  // words' places are made for it, and what the reader did on it before.
  function readImage(tries) {
    S.of = address();
    S.aspect = S.img.naturalWidth / S.img.naturalHeight;
    var places = window.wordPositions, any = Object.keys(S.payload.images).length > 0;
    var whose = any && places && places.whose ? places.whose(S.img, S.payload.image) : null;
    if (any && places && !whose && tries > 20) { later(100, tries - 1); return; }        // whose it is may be told after the load
    S.wait = false;
    var raw = whose && Object.prototype.hasOwnProperty.call(S.payload.images, whose) ? S.payload.images[whose] : null;
    if (raw && Math.abs(S.aspect / raw.aspect - 1) <= 0.015) {
      var page = readHand(raw), way = places.wayUp(boxes(page.words), S.img);
      if (!way && page.loose) { page.words = []; way = 1; }      // an edition's words that lie beside the writing: their widths are right
      S.page = way > 0 ? page : way ? turnedRound(page, S.aspect) : null;
    }
    var here = key(), was = kept.get(here);
    if (S.key !== here) S.typed = '';                         // another page; the same one drawn anew keeps the words
    S.key = here;
    row().querySelector('.gap-tool-typed').value = S.typed;
    S.hand = was.hand || null; S.gap = was.gap || null; S.pieces = (was.pieces || []).map(function (p) { return Object.assign({}, p); });
  }

  function known() { return !!S.page && S.page.words.length > 0; }          // where the words of the page are

  // For wordPositions.wayUp: the words' outlines in fractions of the image's width and of its height.
  function boxes(list) {
    return list.map(function (w, n) {
      return { word: true, key: String(n), p: [].concat.apply([], w.poly.map(function (p) { return [p[0] * UNIT, p[1] * S.aspect * UNIT]; })) };
    });
  }

  function keep() {
    if (S.wait) return;
    var some = S.hand || S.gap || S.pieces.length;
    kept.set(key(), some ? { hand: S.hand, gap: S.gap, pieces: S.pieces.map(function (p) { return { poly: p.poly, at: p.at, turn: p.turn }; }) } : null);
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

  // ---- drawing ----

  function over() {
    if (!S.over) {
      S.over = document.createElement('div');
      S.over.className = 'gap-tool';
      S.over.innerHTML = '<div class="gap-tool-pieces"></div><svg aria-hidden="true"><path class="is-under"/><path class="is-line"/><path class="is-box"/></svg>'
        + '<div class="gap-tool-text" dir="rtl" aria-hidden="true"></div><div class="gap-tool-count image-tag"><span dir="auto" aria-hidden="true"></span></div>'
        + '<div class="gap-tool-tools" role="toolbar" hidden></div>';
    }
    if (S.over.parentNode !== S.frame) {
      S.frame.appendChild(S.over);
      S.over.querySelector('.gap-tool-tools').innerHTML = row().querySelector('template').innerHTML;
      var tag = S.over.querySelector('.gap-tool-count');
      while (tag.children.length > 1) tag.lastChild.remove();
      tag.insertAdjacentHTML('beforeend', row().querySelector('template.image-tag-hide').innerHTML);
    }
    return S.over;
  }

  // Do copies lie in the gap: then they are seen alone there, without its line and the typed words over them.
  function covered(gap) {
    return !!gap && S.pieces.some(function (piece) {
      var u = dot(minus(piece.at, gap.left), gap.way), off = Math.abs(dot(minus(piece.at, gap.left), [-gap.way[1], gap.way[0]]));
      return u > 0 && u < gap.width && off < gap.tall;
    });
  }

  function set(el, name, value) { if (el.getAttribute(name) !== value) el.setAttribute(name, value); }
  function write(el, text) { if (el.textContent !== text) el.textContent = text; }

  function draw() {
    var v = S.on ? view() : null, here = row();
    set(ROOT, 'data-gap-tool-on', v ? 'yes' : 'no');
    document.querySelectorAll('[data-action="gap"]').forEach(function (b) { set(b, 'aria-pressed', S.on ? 'true' : 'false'); });
    if (here) here.hidden = !v;
    if (!v || !here) { if (S.over) S.over.remove(); return; }
    var gap = measured(), fit = gap && S.typed ? fits(S.model, S.typed, gap.width, gap.hand) : null;
    drawRow(here, gap, fit);
    over();
    var full = covered(gap);
    drawLine(v, gap, full || !!fit);
    drawTag(v, gap, full);
    drawText(v, gap, full ? null : fit);
    drawPieces(v);
  }

  function drawRow(here, gap, fit) {
    set(here, 'data-state', S.wait ? 'wait' : S.showing || !hand() ? (known() ? 'check' : 'show') : S.hand ? 'hand' : 'page');
    here.classList.toggle('is-asked', S.showing && !!hand());                       // there is a hand to go back to
    here.classList.toggle('has-pieces', S.pieces.length > 0);
    here.classList.toggle('has-words', known());
    here.classList.toggle('is-quiet', S.closed.on && !!gap);
    write(here.querySelector('.gap-tool-letters'), gap ? countText(lettersIn(S.model, gap.width, gap.hand), here.dataset) : '');
    write(here.querySelector('.gap-tool-fit'), fitText(fit, here.dataset));
    set(here.querySelector('.gap-tool-fit'), 'data-how', fit ? fit.sure ? fit.how : 'may' : '');
    set(here.querySelector('[data-gap-do="cut"]'), 'aria-pressed', S.boxing ? 'true' : 'false');
    here.querySelector('[data-gap-do="shown"]').disabled = !(S.stretch && handBy(S.model, 1, here.querySelector('.gap-tool-shown').value));
  }

  // Half as high as a line of writing there, on the screen: the stroke across an end of the gap.
  function strokeOf(v, gap) { return Math.max(7, (gap ? gap.tall * v.w * zoomOf(v) : 20) / 2); }

  // The gap, or the stretch the reader shows: a line with a stroke across each end; the strokes alone when the gap
  // is *full*. And the box being drawn.
  function drawLine(v, gap, full) {
    var paths = S.over.querySelectorAll('svg path'), line = S.showing || !hand() ? S.stretch : S.gap, d = '';
    if (line) {
      var a = toFrame(v, line[0]), b = toFrame(v, line[1]), way = unit(minus(b, a)), high = strokeOf(v, gap);
      [[a, high], [b, high]].forEach(function (end) {
        d += 'M' + plus(end[0], [-way[1], way[0]], end[1]).join(' ') + 'L' + plus(end[0], [-way[1], way[0]], -end[1]).join(' ');
      });
      if (!full) d += 'M' + a.join(' ') + 'L' + b.join(' ');
    }
    set(paths[0], 'd', d); set(paths[1], 'd', d);
    set(paths[2], 'd', S.box ? 'M' + corners(S.box).map(function (p) { return p.join(' '); }).join('L') + 'Z' : '');
  }

  // The gap's number, beside it. It is left to the row when copies lie there (*bare*), when the gap is out of sight, and
  // where the reader closed it, but for the time the gap is drawn.
  function drawTag(v, gap, bare) {
    var tag = S.over.querySelector('.gap-tool-count'), frame = [S.frame.clientWidth, S.frame.clientHeight];
    var ends = gap && S.gap.map(function (p) { return toFrame(v, p); }), high = strokeOf(v, gap);
    tag.hidden = !gap || bare || (S.closed.on && !(S.drag && S.drag.kind === 'line')) || !window.imageTag.inSight(ends, high, frame);
    if (tag.hidden) return;
    window.imageTag.say(tag.firstChild, countText(lettersIn(S.model, gap.width, gap.hand), words()));
    S.tag.put(tag, ends, high, { frame: frame, toFrame: function (p) { return toFrame(v, p); }, words: (S.page ? S.page.words : []).map(function (w) {
      return boxOf(w.poly.map(function (p) { return toFrame(v, p); }));
    }) });
  }

  // The number on the image is closed, or asked for again: on every page, and the next time too.
  function setQuiet(on) {
    S.closed.set(on);
    S.tag.anew();
  }

  function corners(box) { return [box[0], [box[0][0], box[1][1]], box[1], [box[1][0], box[0][1]]]; }

  // The words that were typed, as wide as this hand would write them, from the gap's right end: a space away from
  // it where there is room for one and none was typed.
  function drawText(v, gap, fit) {
    var el = S.over.querySelector('.gap-tool-text');
    el.hidden = !fit;
    if (!fit) return;
    var k = v.w * zoomOf(v), a = toFrame(v, gap.right), way = unit(minus(a, toFrame(v, plus(gap.right, gap.way, -1))));
    var start = plus(a, way, /^\s/.test(S.typed) ? 0 : -k * Math.max(0, Math.min((gap.width - fit.width) / 2, S.model.space * gap.hand.scale)));
    write(el, S.typed);
    el.style.fontSize = Math.max(6, FONT * gap.hand.scale * k).toFixed(1) + 'px';
    set(el, 'data-how', fit.sure ? fit.how : 'may');
    el.style.transform = 'translate(' + start[0] + 'px,' + start[1] + 'px) rotate(' + degrees(way) + 'deg) scaleX(' + fit.width * k / (el.offsetWidth || 1) + ') translate(-100%,-50%)';
  }

  function drawPieces(v) {
    var host = S.over.firstChild, tools = S.over.querySelector('.gap-tool-tools');
    while (host.children.length > S.pieces.length) host.lastChild.remove();
    S.pieces.forEach(function (piece, n) {
      var el = host.children[n], b = boxOf(piece.poly);
      if (!el) {
        el = host.appendChild(document.createElement('div'));
        el.className = 'gap-tool-piece'; el.tabIndex = 0; el.setAttribute('role', 'img');
        el.innerHTML = '<canvas></canvas><svg viewBox="0 0 1 1" preserveAspectRatio="none" aria-hidden="true"><polygon class="is-under"/><polygon/></svg>';
      }
      set(el, 'aria-label', say(words().copy, { n: n + 1 }));
      el.classList.toggle('is-picked', n === S.picked);
      el.style.setProperty('--px', 1 / zoomOf(v));
      el.style.width = (b[2] - b[0]) * v.w + 'px'; el.style.height = (b[3] - b[1]) * v.w + 'px';
      var at = toFrame(v, piece.at);
      el.style.transform = 'translate(' + at[0] + 'px,' + at[1] + 'px) matrix(' + [v.a, v.b, v.c, v.d, 0, 0].join(',') + ') rotate(' + piece.turn + 'deg) translate(-50%,-50%)';
      paint(el, piece, b);
    });
    var picked = S.pieces[S.picked];
    tools.hidden = !picked;
    if (!picked || (S.drag && S.drag.moved)) { tools.hidden = true; return; }
    var now = pieceNow(picked).map(function (p) { return toFrame(v, p); }), box = boxOf(now), w = tools.offsetWidth, h = tools.offsetHeight;
    tools.style.left = Math.max(4, Math.min(S.frame.clientWidth - w - 4, (box[0] + box[2]) / 2 - w / 2)) + 'px';
    tools.style.top = (box[3] + h + 10 < S.frame.clientHeight ? Math.max(4, box[3] + 8) : Math.max(4, box[1] - h - 8)) + 'px';
  }

  // A copy's picture: the ink of its place on the image, pale where it lies on a dark ground.
  function paint(el, piece, b) {
    var pale = isDark(piece), name = S.of + ' ' + S.img.naturalWidth + (pale ? ' pale ' : ' ') + b.join(' ');
    if (el.dataset.of === name) return;
    el.dataset.of = name;
    var n = S.img.naturalWidth, w = Math.max(1, Math.round((b[2] - b[0]) * n)), h = Math.max(1, Math.round((b[3] - b[1]) * n)), k = Math.min(1, 1600 / Math.max(w, h));
    var canvas = el.firstChild, pen, shape = piece.poly.map(function (p) { return [(p[0] - b[0]) / (b[2] - b[0]), (p[1] - b[1]) / (b[3] - b[1])]; });
    canvas.width = Math.ceil(w * k); canvas.height = Math.ceil(h * k);
    pen = canvas.getContext('2d');
    pen.beginPath();
    shape.forEach(function (p) { pen.lineTo(p[0] * canvas.width, p[1] * canvas.height); });
    pen.clip();
    pen.drawImage(S.img, b[0] * n, b[1] * n, w, h, 0, 0, canvas.width, canvas.height);
    try {
      var pixels = pen.getImageData(0, 0, canvas.width, canvas.height);
      inkOnly(pixels.data, pale ? PALE : INK);
      pen.putImageData(pixels, 0, 0);
      el.classList.remove('is-whole');
    } catch (e) { el.classList.add('is-whole'); }          // the pixels cannot be read: the browser blends it (multiply)
    el.querySelectorAll('polygon').forEach(function (one) { one.setAttribute('points', shape.map(function (p) { return p.join(','); }).join(' ')); });
  }

  // Is the image dark under a copy: the hole shows a dark table, or Cambridge's blue ground, on which blue ink is not
  // seen. A good part of it is enough: the rest of the copy, on the parchment, can be read in either colour.
  function isDark(piece) {
    if (!S.ground) {
      S.ground = { w: 200, h: Math.max(1, Math.round(200 / S.aspect)), grey: null };
      try {
        var canvas = document.createElement('canvas');
        canvas.width = S.ground.w; canvas.height = S.ground.h;
        var pen = canvas.getContext('2d', { willReadFrequently: true });
        pen.drawImage(S.img, 0, 0, S.ground.w, S.ground.h);
        S.ground.grey = pen.getImageData(0, 0, S.ground.w, S.ground.h).data;
      } catch (e) { /* cannot be read: taken as light */ }
    }
    var g = S.ground, b = boxOf(pieceNow(piece)), dark = 0, count = 0;
    if (!g.grey) return false;
    for (var y = Math.max(0, Math.floor(b[1] * g.w)); y <= Math.min(g.h - 1, Math.floor(b[3] * g.w)); y++) {
      for (var x = Math.max(0, Math.floor(b[0] * g.w)); x <= Math.min(g.w - 1, Math.floor(b[2] * g.w)); x++) {
        var i = 4 * (y * g.w + x);
        if (0.299 * g.grey[i] + 0.587 * g.grey[i + 1] + 0.114 * g.grey[i + 2] < DARK) dark++;
        count++;
      }
    }
    return count > 0 && dark / count > MUCH;
  }

  // ---- the reader ----

  function setOn(on) {
    if (on && ROOT.getAttribute('data-image-scale-on') === 'yes' && window.imageScale) window.imageScale.toggle();
    S.on = on; S.drag = S.box = S.stretch = null; S.boxing = S.showing = false; S.picked = -1;
    if (on) { later(0); hands(); } else clearTimeout(S.waiting);
    follow();
  }

  // The font of the typed words (gap_tool.py names it) comes with the tool, and what is typed already is drawn anew.
  function hands() {
    if (document.fonts) document.fonts.load('16px "Keter Aram Tsova"', '\u05d0').then(draw, function () {});
  }

  function add(poly, way) {
    var gap = measured(), space = gap ? S.model.space * gap.hand.scale : 0;
    S.pieces.push(laid(poly, way, gap, space, S.pieces, S.aspect));
    S.picked = S.pieces.length - 1;
    keep();
  }

  function drop(n) { S.pieces.splice(n, 1); S.picked = -1; keep(); }

  function show(here) {
    var input = here.querySelector('.gap-tool-shown'), v = view(), got = S.stretch && handBy(S.model, long(minus(S.stretch[1], S.stretch[0])), input.value);
    if (!got || !v) return;
    // to the right as the reader sees it
    var a = toFrame(v, S.stretch[0]), b = toFrame(v, S.stretch[1]);
    got.right = unit(a[0] < b[0] ? minus(S.stretch[1], S.stretch[0]) : minus(S.stretch[0], S.stretch[1]));
    S.hand = got; S.stretch = null; S.showing = false; input.value = '';
    keep();
  }

  var DO = {
    close: function () { setOn(false); },
    cut: function () { S.boxing = !S.boxing; },
    show: function () { S.showing = true; S.boxing = false; S.stretch = null; },
    cancel: function () { S.showing = false; S.stretch = null; },
    shown: show,
    forget: function () { S.hand = null; keep(); },
    clear: function () { S.pieces = []; S.picked = -1; keep(); },
    hide: function () { setQuiet(true); },
    number: function () { setQuiet(false); },
    left: function () { turn(-STEP); },
    right: function () { turn(STEP); },
    remove: function () { if (S.pieces[S.picked]) drop(S.picked); }
  };

  function turn(by) { if (S.pieces[S.picked]) { S.pieces[S.picked].turn += by; keep(); } }

  function buttonOf(event) { return event.target.closest && event.target.closest('[data-gap-do]'); }

  document.addEventListener('click', function (event) {
    var button = buttonOf(event);
    if (!button) return;
    event.stopPropagation();
    DO[button.dataset.gapDo](button.closest(ROW));
    follow();
  }, true);

  // A turning button that is held goes on turning.
  var holding = null;
  function letGo() { clearTimeout(holding); holding = null; }
  document.addEventListener('pointerdown', function (event) {
    var button = buttonOf(event), act = button && button.dataset.gapDo;
    if (act !== 'left' && act !== 'right') return;
    letGo();
    holding = setTimeout(function again() { DO[act](); draw(); holding = setTimeout(again, 60); }, 400);
  }, true);
  ['pointerup', 'pointercancel', 'blur'].forEach(function (type) { window.addEventListener(type, letGo, true); });

  document.addEventListener('input', function (event) {
    if (!event.target.closest(ROW)) return;
    if (event.target.classList.contains('gap-tool-typed')) S.typed = event.target.value;
    draw();
  });

  document.addEventListener('keydown', function (event) {
    var here = event.target.closest && event.target.closest(ROW), piece = event.target.closest && event.target.closest('.gap-tool-piece');
    if (here && event.target.tagName === 'INPUT') {
      if (event.key === 'Enter' && event.target.classList.contains('gap-tool-shown')) show(here);
      else if (event.key === 'Escape') { event.target.value = ''; S.typed = event.target.classList.contains('gap-tool-typed') ? '' : S.typed; }
      else return;
    } else if (piece && S.on) {
      var way = { ArrowLeft: [-1, 0], ArrowRight: [1, 0], ArrowUp: [0, -1], ArrowDown: [0, 1] }[event.key], n = S.picked = [].indexOf.call(piece.parentNode.children, piece), v = view();
      if (way && v) {
        var at = toFrame(v, S.pieces[n].at), far = event.shiftKey ? 10 : 1;
        S.pieces[n].at = onImage(toImage(v, at[0] + far * way[0], at[1] + far * way[1]), S.aspect);
        keep();
      } else if (event.key === 'Delete' || event.key === 'Backspace') drop(n);
      else if (event.key === 'Escape') { S.picked = -1; piece.blur(); }
      else return;
    } else return;
    event.preventDefault();
    event.stopPropagation();        // the arrows and Escape are the page's as well
    follow();
  }, true);

  document.addEventListener('focusin', function (event) {
    if (!event.target.classList || !event.target.classList.contains('gap-tool-piece')) return;
    S.picked = [].indexOf.call(event.target.parentNode.children, event.target);
    draw();
  });

  // While the tool is on, the image is its own: the viewer's drag and double click, and the words' places
  // (word_positions.js), do not hear of the pointer; the wheel, and two fingers, still zoom.
  function holds(event) { return S.on && S.frame && S.frame.contains(event.target) && !buttonOf(event) && !S.wait && view(); }

  function at(event) {
    var frame = S.frame.getBoundingClientRect();
    return [event.clientX - frame.left - S.frame.clientLeft, event.clientY - frame.top - S.frame.clientTop];
  }

  function holdOf(event) { return event.pointerType === 'mouse' ? REACH.mouse : REACH.touch; }

  function pieceAt(p) {
    for (var n = S.pieces.length - 1; n >= 0; n--) if (inside(p, pieceNow(S.pieces[n]))) return n;
    return -1;
  }

  document.addEventListener('pointerdown', function (event) {
    var v = holds(event);
    if (!v) return;
    if (!event.isPrimary) { undo(); return; }                 // a second finger: a pinch
    if (event.button !== 0) return;
    event.stopPropagation();
    var tag = event.target.closest('.gap-tool-count');
    var p = at(event), q = toImage(v, p[0], p[1]), n = tag || S.boxing ? -1 : pieceAt(q), showing = S.showing || !hand();
    S.drag = { id: event.pointerId, from: p, moved: false, kind: tag ? 'tag' : S.boxing ? 'box' : n >= 0 ? 'piece' : 'line', tag: S.tag.at };
    if (tag) {
      S.drag.off = window.imageTag.grip(tag, p);
    } else if (n >= 0) {
      S.pieces.push(S.pieces.splice(n, 1)[0]);                 // on top of the others
      S.picked = S.pieces.length - 1;
      S.drag.off = minus(S.pieces[S.picked].at, q); S.drag.before = S.pieces[S.picked].at;
    } else if (!S.boxing) {
      var line = showing ? S.stretch : S.gap, least = holdOf(event);
      S.drag.name = showing ? 'stretch' : 'gap'; S.drag.before = line; S.drag.fixed = q; S.drag.off = [0, 0]; S.drag.anew = 0;
      (line || []).forEach(function (end, i) {
        var there = toFrame(v, end), far = long(minus(there, p));
        if (far <= least) { least = far; S.drag.fixed = line[1 - i]; S.drag.off = minus(there, p); S.drag.start = q; }
      });
      // an end that is brought to the other end: the same gap, drawn anew from there
      if (S.drag.start) S.drag.anew = Math.min(holdOf(event), long(minus(toFrame(v, line[0]), toFrame(v, line[1]))) / 2);
    }
    draw();
  }, true);

  document.addEventListener('pointermove', function (event) {
    var drag = S.drag;
    if (!drag) { if (holds(event)) event.stopPropagation(); return; }
    if (event.pointerId !== drag.id) return;
    event.stopPropagation();
    var v = view(), p = at(event);
    if (!v || !(drag.moved = drag.moved || long(minus(p, drag.from)) > STILL)) return;
    if (drag.name === 'gap' && !drag.start) { S.tag.at = null; if (!S.gap) S.tag.anew(); }     // another gap: its number finds its own place
    if (drag.kind === 'box') S.box = [drag.from, p];
    else if (drag.kind === 'tag') S.tag.at = toImage(v, p[0] + drag.off[0], p[1] + drag.off[1]);
    else if (drag.kind === 'piece') S.pieces[S.picked].at = onImage(plus(toImage(v, p[0], p[1]), drag.off, 1), S.aspect);
    else if (long(minus(p, toFrame(v, drag.fixed))) < drag.anew) S[drag.name] = [drag.start, onImage(toImage(v, p[0], p[1]), S.aspect)];
    else S[drag.name] = [drag.fixed, onImage(toImage(v, p[0] + drag.off[0], p[1] + drag.off[1]), S.aspect)];
    draw();
  }, true);

  document.addEventListener('pointerup', function (event) {
    var drag = S.drag, v = view();
    if (!drag || event.pointerId !== drag.id) return;
    S.drag = null;
    if (v && drag.kind === 'box' && S.box) {
      var box = corners(S.box).map(function (p) { return onImage(toImage(v, p[0], p[1]), S.aspect); });
      S.box = null; S.boxing = false;
      if (long(minus(box[0], box[2])) * v.w * zoomOf(v) > 8) add(box, null);
    } else if (drag.kind === 'line' && !drag.moved) {
      var q = v && toImage(v, drag.from[0], drag.from[1]), word = v && drag.name === 'gap' && S.page ? wordAt(S.page.words, q) : null;
      S.picked = -1;
      if (word) add(grown(word.poly, 0.12), offLine(S.page.lines[word.line].path, mean(word.poly)).way);
    } else if (drag.moved) {
      if (drag.name === 'gap') S.picked = -1;
      keep();
      if (drag.name === 'stretch') ask(row().querySelector('.gap-tool-shown'));
    }
    draw();
  }, true);
  document.addEventListener('pointercancel', function (event) { if (S.drag && event.pointerId === S.drag.id) undo(); }, true);

  // What is written along the stretch: the words the page is known to have there, for the reader to correct.
  function ask(input) {
    var found = S.page && under(S.page, S.stretch[0], S.stretch[1]);
    if (found) S.stretch = found.ends;
    if (!input.value || input.value === S.filled) input.value = S.filled = found ? found.text : '';
    input.focus();
  }

  function undo() {
    if (!S.drag) return;
    if (S.drag.kind === 'piece') S.pieces[S.picked].at = S.drag.before;
    else if (S.drag.kind === 'line') S[S.drag.name] = S.drag.before;
    S.tag.at = S.drag.tag;
    S.drag = S.box = null;
    draw();
  }

  ['mousedown', 'click', 'dblclick'].forEach(function (type) {
    document.addEventListener(type, function (event) {
      if (event.button !== 0 || !holds(event)) return;
      event.stopPropagation();
      event.preventDefault();
    }, true);
  });
  document.addEventListener('touchstart', function (event) {
    if (event.touches.length !== 1 || !holds(event)) return;
    event.stopPropagation();
    event.preventDefault();
  }, { capture: true, passive: false });

  // Measure was turned on: this tool lets go of the drag.
  new MutationObserver(function () {
    if (S.on && ROOT.getAttribute('data-image-scale-on') === 'yes') setOn(false);
  }).observe(ROOT, { attributes: true, attributeFilter: ['data-image-scale-on'] });

  // An image that comes after look() stopped waiting for it. (A load does not bubble, but it is seen on its way down.)
  document.addEventListener('load', function (event) {
    if (S.on && event.target !== S.img && event.target.matches && event.target.matches(IMAGE)) later(0);
  }, true);

  window.gapTool = {
    toggle: function () { setOn(!S.on); },
    set: function (payload) {                  // an answer to a row that is gone is late: another image, or page
      var here = row();
      if (!here || payload.row !== here.dataset.row) return;
      S.payload = payload; S.wait = true; later(0);
    },
    drawn: function () { later(0); }           // the page was drawn, or drawn anew
  };
})();
