/* A press on a line of writing measures it: its length, its letters' height, the distance to the next line.
 *
 * Works beside the measuring tool of image_scale.js and only while that is on: a drag stays that tool's, and
 * a press that does not move is taken here. The lines come from the website when they are first wanted
 * (web/components/line_measure.py), for each image the page may show, in shares of that image's width. What
 * the width covers is asked of window.imageScale.scaleOf(img); whose image it is, and whether it is the right
 * way up, of window.wordPositions. In any doubt no line is marked, and the row under the image says so.
 *
 * What it measured is a tag on the image (image_tag.js), dragged and closed as image_scale.js's is, and with it: then it
 * is said in the row.
 *
 * The height of the letters is measured here, on the image's own pixels: the outlines the lines come from
 * run from the highest stroke to the lowest.
 */
(function () {
  'use strict';
  var UNIT = 10000;                 // the payload's lengths: ten-thousandths of the image's width
  var STILL = 4;                    // pixels a press may move: as the drag of image_scale.js

  // ---- pure parts (tests/js/line_measure_check.js) ----

  function median(values) {
    var v = values.slice().sort(function (a, b) { return a - b; });
    return v.length ? v[v.length >> 1] : 0;
  }

  // From the payload's row to a line: its middle as points, its length, its outline's height.
  function lineOf(row) {
    var path = [];
    for (var i = 0; i < row.p.length; i += 2) path.push([row.p[i] / UNIT, row.p[i + 1] / UNIT]);
    return { path: path, tall: row.t / UNIT, long: row.l / UNIT, next: row.d ? row.d / UNIT : 0, below: row.n };
  }

  // The same on an image that is upside down.
  function turnedRound(lines, aspect) {
    return lines.map(function (l) {
      return Object.assign({}, l, { path: l.path.map(function (p) { return [1 - p[0], 1 / aspect - p[1]]; }) });
    });
  }

  // The point of a path nearest to (x, y), and how far it is.
  function nearestOn(path, x, y) {
    var best = { far: Infinity };
    for (var i = 1; i < path.length; i++) {
      var a = path[i - 1], dx = path[i][0] - a[0], dy = path[i][1] - a[1], size = dx * dx + dy * dy;
      var t = size ? Math.max(0, Math.min(1, ((x - a[0]) * dx + (y - a[1]) * dy) / size)) : 0;
      var at = [a[0] + t * dx, a[1] + t * dy], far = Math.hypot(at[0] - x, at[1] - y);
      if (far < best.far) best = { far: far, at: at };
    }
    return best;
  }

  // The line under a point, or -1: the nearest, where the point is on its outline or a little off it.
  function lineAt(lines, x, y) {
    var best = -1, least = Infinity;
    lines.forEach(function (l, i) {
      var far = nearestOn(l.path, x, y).far;
      if (far <= 0.65 * l.tall && far < least) { least = far; best = i; }
    });
    return best;
  }

  function along(path, share) {
    var sizes = path.slice(1).map(function (p, i) { return Math.hypot(p[0] - path[i][0], p[1] - path[i][1]); });
    var left = share * sizes.reduce(function (a, b) { return a + b; }, 0);
    for (var i = 0; i < sizes.length; i++) {
      if (left <= sizes[i] || i === sizes.length - 1) {
        var t = sizes[i] ? Math.min(1, left / sizes[i]) : 0;
        return [path[i][0] + t * (path[i + 1][0] - path[i][0]), path[i][1] + t * (path[i + 1][1] - path[i][1])];
      }
      left -= sizes[i];
    }
  }

  // The outline drawn round a line: its middle, half its height to either side.
  function bandOf(path, half) {
    var up = [], down = [];
    path.forEach(function (p, i) {
      var a = path[Math.max(0, i - 1)], b = path[Math.min(path.length - 1, i + 1)], far = Math.hypot(b[0] - a[0], b[1] - a[1]) || 1;
      var nx = -(b[1] - a[1]) / far * half, ny = (b[0] - a[0]) / far * half;
      up.push([p[0] - nx, p[1] - ny]); down.unshift([p[0] + nx, p[1] + ny]);
    });
    return up.concat(down);
  }

  // The lines in short straight pieces, each the four corners round it: what a tag on the image keeps off.
  function piecesOf(lines) {
    return [].concat.apply([], lines.map(function (l) {
      return l.path.slice(1).map(function (p, i) { return bandOf([l.path[i], p], l.tall / 2); });
    }));
  }

  // How far the corners of a band are from the straight line between *ends*.
  function reachOf(ends, band) {
    var x = ends[1][0] - ends[0][0], y = ends[1][1] - ends[0][1], far = Math.hypot(x, y) || 1;
    return Math.max.apply(null, band.map(function (p) { return Math.abs((p[0] - ends[0][0]) * y - (p[1] - ends[0][1]) * x) / far; }));
  }

  // Where the distance to the next line is shown: from a point of this one to the nearest of that one, near
  // the start of the line, where that one stands under it. Null where it hardly does.
  function stepTo(path, other) {
    var best = null, least = 0.3, end = path[path.length - 1], dx = end[0] - path[0][0], dy = end[1] - path[0][1];
    for (var share = 0.9; share > 0.05 && least > 0.1; share -= 0.1) {
      var from = along(path, share), to = nearestOn(other, from[0], from[1]).at, x = to[0] - from[0], y = to[1] - from[1];
      var skew = Math.abs(x * dx + y * dy) / (Math.hypot(x, y) * Math.hypot(dx, dy) || 1);
      if (skew < least) { least = skew; best = [from, to]; }
    }
    return best;
  }

  // ---- the height of the letters ----

  // The value that best parts dark from light.
  function threshold(values) {
    var low = Infinity, high = -Infinity, bins = new Float64Array(64), sum = 0, i;
    values.forEach(function (v) { if (v < low) low = v; if (v > high) high = v; });
    if (!(high > low)) return null;
    values.forEach(function (v) { var b = Math.min(63, Math.floor((v - low) / (high - low) * 64)); bins[b]++; sum += b; });
    var n = 0, part = 0, best = 0, at = 0;
    for (i = 0; i < 63; i++) {
      n += bins[i]; part += i * bins[i];
      if (!n || n === values.length) continue;
      var apart = part / n - (sum - part) / (values.length - n), worth = n * (values.length - n) * apart * apart;
      if (worth > best) { best = worth; at = i; }
    }
    return low + (at + 1) * (high - low) / 64;
  }

  // The height of a line's letters, in pixels of the image; 0 where there is no telling. *path* and *tall* are
  // the line's, in those pixels. The line is made level and taken in pieces five times as long as it is high:
  // in each, the rows between which the ink is dense, as it is between the tops and the feet of most letters.
  // The strokes above and below them are few, and stay out. On 160 photographs the median of a page was 0.97
  // of the height FGP measured, and for half the pages between 0.90 and 1.02.
  var PIECE = 5, REACH = 0.9, DENSE = 0.2, FLOOR = 0.2;
  function lettersHeight(grey, width, height, path, tall) {
    var reach = Math.round(REACH * tall), rows = 2 * reach + 1, columns = [], heights = [];
    for (var i = 1; i < path.length; i++) {
      var a = path[i - 1], far = Math.hypot(path[i][0] - a[0], path[i][1] - a[1]);
      if (!far) continue;
      var dx = (path[i][0] - a[0]) / far, dy = (path[i][1] - a[1]) / far;
      for (var s = 0; s < far; s++) {
        var column = [];
        for (var v = -reach; v <= reach; v++) {
          var x = Math.round(a[0] + dx * s - dy * v), y = Math.round(a[1] + dy * s + dx * v);
          column.push(x >= 0 && y >= 0 && x < width && y < height ? grey[y * width + x] : NaN);
        }
        columns.push(column);
      }
    }
    var wide = Math.max(1, Math.min(columns.length, Math.round(PIECE * tall)));
    for (var from = 0; from + wide / 2 <= columns.length; from += wide) heights.push(rowsOfInk(columns.slice(from, from + wide), rows));
    return median(heights.filter(Boolean));
  }

  function rowsOfInk(columns, rows) {
    var values = [], count = new Float64Array(rows), ink = 0;
    columns.forEach(function (c) { c.forEach(function (v) { if (v === v) values.push(v); }); });
    var dark = threshold(values);
    if (dark === null) return 0;
    columns.forEach(function (c) { for (var k = 0; k < rows; k++) if (c[k] < dark) { count[k]++; ink++; } });
    if (ink < 0.03 * values.length || ink > 0.45 * values.length) return 0;      // no writing, or an edge, or a stain
    var even = [].map.call(count, function (c, k) { return (count[Math.max(0, k - 1)] + 2 * c + count[Math.min(rows - 1, k + 1)]) / 4; });
    var low = even.slice().sort(function (a, b) { return a - b; })[Math.floor(rows * FLOOR)];
    var least = low + DENSE * (Math.max.apply(null, even) - low), most = 0, high = 0, sum = 0, long = 0;
    even.concat(-1).forEach(function (c) {
      if (c > least) { sum += c; long++; return; }
      if (sum > most) { most = sum; high = long; }
      sum = long = 0;
    });
    return high;
  }

  // ---- in words ----

  function cm(mm) { return mm < 10 ? (mm / 10).toFixed(2) : (mm / 10).toFixed(1); }

  function say(text, values) { return text.replace(/\{(\w+)\}/g, function (_, name) { return values[name]; }); }

  // What is said of a pressed line: *mm* is what the image's width covers, or 0; *letters* in shares of it.
  function lineText(line, letters, mm, words) {
    if (!mm) return words.unknown;
    return [say(words.long, { cm: cm(line.long * mm) }), letters ? say(words.letters, { mm: (letters * mm).toFixed(1) }) : '',
            line.next ? say(words.next, { mm: (line.next * mm).toFixed(1) }) : ''].filter(Boolean).join(' · ');
  }

  // The page in figures, *blocks* in millimetres: [lines, spacing, letters, width, height] for each column or
  // page of two. The spacing and the letters are the whole page's, each block with its lines' weight.
  function pageFigures(blocks, words) {
    function mean(k) {
      var got = blocks.filter(function (b) { return b[k]; }), n = got.reduce(function (sum, b) { return sum + b[0]; }, 0);
      return n ? got.reduce(function (sum, b) { return sum + b[0] * b[k]; }, 0) / n : 0;
    }
    function each(k) { return blocks.map(function (b) { return k ? cm(b[k]) : b[k]; }).join(' + '); }
    var spacing = mean(1), letters = mean(2), out = [];
    if (blocks.length) out.push(blocks.length === 1 && blocks[0][0] === 1 ? words.one : say(words.lines, { n: each(0) }));
    if (spacing) out.push(say(words.spacing, { mm: spacing.toFixed(1) }));
    if (letters) out.push(say(words.letters, { mm: letters.toFixed(1) }));
    if (blocks.length && blocks[0][3]) out.push(say(words.area, { width: each(3), height: each(4) }));
    return out;
  }

  if (typeof module !== 'undefined' && module.exports) {
    module.exports = { lineOf: lineOf, turnedRound: turnedRound, lineAt: lineAt, along: along, bandOf: bandOf, piecesOf: piecesOf, reachOf: reachOf, stepTo: stepTo,
                       lettersHeight: lettersHeight, lineText: lineText, pageFigures: pageFigures, UNIT: UNIT };
  }
  if (typeof document === 'undefined') return;

  // ---- the page ----

  var ROW = '.line-measure-row', SCALE_ROW = '.image-scale-row', ROOT = document.documentElement;
  var FOLLOW = 400;                 // for how long after a change the image may still be moving (its transition)
  var S = { payload: null, img: null, frame: null, of: '', lines: [], pieces: [], blocks: [], letters: [], picked: -1, over: -1,
            press: null, drawn: null, until: 0, following: false, waiting: null, tries: 0, watch: null, sizes: null,
            tag: new window.imageTag.Tag(), held: null };       // what is said on the image; where the reader holds it

  function row() { return document.querySelector(ROW); }
  function scaleRow() { return document.querySelector(SCALE_ROW + ':not([hidden])'); }
  function isOn() { return ROOT.getAttribute('data-image-scale-on') === 'yes'; }
  function byHand() { var r = scaleRow(); return !!r && r.dataset.state === 'mark'; }        // the reader is setting the scale
  function address() { return S.img.currentSrc || S.img.src; }
  function scale() { return S.img && window.imageScale && window.imageScale.scaleOf ? window.imageScale.scaleOf(S.img) : null; }

  // Look at the page again, soon: the scripts beside this one hear of a change in the same moment.
  function later(ms, tries) {
    clearTimeout(S.waiting);
    S.tries = tries === undefined ? 40 : tries;
    S.waiting = setTimeout(look, ms || 0);
  }

  function look() {
    var here = row(), scaled = scaleRow();
    if (!here) return;
    if (!isOn()) { close(); return; }
    var img = [].filter.call(document.querySelectorAll('img[data-scale-page]'), function (one) { return one.dataset.scalePage === here.dataset.page; })[0];
    if (!img || !scaled || scaled.dataset.state === 'wait' || !img.complete || !img.naturalWidth) {      // still settling
      if (S.tries) later(100, S.tries - 1);
      return;
    }
    if (img !== S.img) adopt(img);
    if (!S.payload || S.payload.row !== here.dataset.row) {
      if (!here.dataset.asked) { here.dataset.asked = 'yes'; here.dispatchEvent(new CustomEvent('wanted', { bubbles: true })); }
      return;                                           // set() looks again
    }
    if (S.of !== address()) readImage();
    drawRow(here);
    follow();
  }

  function close() {
    var here = row();
    if (here) here.hidden = true;
    pick(-1);
  }

  function adopt(img) {
    [S.watch, S.sizes].forEach(function (o) { if (o) o.disconnect(); });
    S.img = img; S.frame = img.closest('.image-container');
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

  function forget() { S.of = ''; S.lines = []; S.pieces = []; S.blocks = []; S.letters = []; pick(-1); }

  // The lines of the image that is there now.
  function readImage() {
    forget();
    S.of = address();
    var words = window.wordPositions, whose = words && words.whose(S.img, S.payload.image);
    var places = whose && Object.prototype.hasOwnProperty.call(S.payload.images, whose) ? S.payload.images[whose] : null;
    var aspect = S.img.naturalWidth / S.img.naturalHeight;
    if (!places || Math.abs(aspect / places.aspect - 1) > 0.015) return;
    var lines = places.lines.map(lineOf), way = words.wayUp(boxes(lines, aspect), S.img);
    if (!way) return;
    S.lines = way < 0 ? turnedRound(lines, aspect) : lines;
    S.pieces = piecesOf(S.lines);
    S.blocks = places.blocks;
    var of = S.of;
    setTimeout(function () { if (of === S.of) readLetters(); }, 0);
  }

  // The lines in short boxes, for wordPositions.wayUp: fractions of the image's width and height there. As thick as
  // the letters, whichever way the line runs: on a photograph taken sideways it runs down.
  function boxes(lines, aspect) {
    var out = [];
    lines.forEach(function (l, n) {
      for (var i = 1; i < l.path.length; i++) {
        var a = l.path[i - 1], b = l.path[i], x = b[0] - a[0], y = b[1] - a[1], half = l.tall / 2 / (Math.hypot(x, y) || 1);
        var aside = Math.abs(y) * half, over = Math.abs(x) * half;
        var left = (Math.min(a[0], b[0]) - aside) * UNIT, right = (Math.max(a[0], b[0]) + aside) * UNIT;
        var up = (Math.min(a[1], b[1]) - over) * aspect * UNIT, down = (Math.max(a[1], b[1]) + over) * aspect * UNIT;
        out.push({ word: true, key: n + ' ' + i, p: [left, up, right, up, right, down, left, down] });
      }
    });
    return out;
  }

  // The letters of every line, on the image drawn so that a line's outline is forty pixels high.
  function readLetters() {
    var tall = median(S.lines.map(function (l) { return l.tall; })), w = Math.round(Math.min(40 / tall, S.img.naturalWidth, 4000));
    if (!S.lines.length || w * tall < 14) return;             // too small to tell: the small image that comes first
    try {
      var canvas = document.createElement('canvas'), h = Math.round(w * S.img.naturalHeight / S.img.naturalWidth);
      canvas.width = w; canvas.height = h;
      var pen = canvas.getContext('2d', { willReadFrequently: true });
      pen.drawImage(S.img, 0, 0, w, h);
      var rgba = pen.getImageData(0, 0, w, h).data, grey = new Uint8Array(w * h);
      for (var i = 0; i < grey.length; i++) grey[i] = 0.299 * rgba[4 * i] + 0.587 * rgba[4 * i + 1] + 0.114 * rgba[4 * i + 2];
      S.letters = S.lines.map(function (l) {
        return lettersHeight(grey, w, h, l.path.map(function (p) { return [p[0] * w, p[1] * w]; }), l.tall * w) / w;
      });
    } catch (e) { return; }                                   // the pixels cannot be read: no height is given
    var here = row();
    if (here) drawRow(here);
    follow();
  }

  // ---- drawing ----

  // The row under the image: what a press does, and the page in figures. Nothing in it follows the pointer.
  function drawRow(here) {
    var known = scale(), mm = known ? known.mm : 0, marked = S.lines.length > 0, blocks = [], by = '';
    if (marked) {
      var usual = median(S.letters.filter(Boolean));
      blocks = S.blocks.map(function (b) {
        return mm ? [b[0], b[1] / UNIT * mm, usual * mm, b[2] / UNIT * mm, b[3] / UNIT * mm] : [b[0], 0, 0, 0, 0];
      });
      by = 'kraken';
    } else if (known && known.by === 'fgp') {
      blocks = S.payload.fgp;
      by = blocks.length ? 'fgp' : '';
    }
    here.dataset.state = !marked ? 'none' : mm ? 'lines' : 'unknown';
    here.dataset.by = by;
    var figures = here.querySelector('.line-measure-page');
    figures.replaceChildren.apply(figures, pageFigures(blocks, here.dataset).map(function (text) {
      var one = document.createElement('span');
      one.textContent = text;
      return one;
    }));
    here.hidden = false;
  }

  // From shares of the image's width, along and down it, to pixels of the frame.
  function place() {
    var img = S.img;
    if (!img || !img.isConnected || !img.offsetWidth || !img.naturalWidth) return null;
    var aspect = img.naturalWidth / img.naturalHeight, wide = Math.min(img.offsetWidth, img.offsetHeight * aspect);   // `object-fit: contain`
    var m = new DOMMatrix(getComputedStyle(img).transform), box = img.getBoundingClientRect(), frame = S.frame.getBoundingClientRect();
    return new DOMMatrix([m.a, m.b, m.c, m.d, box.left + box.width / 2 - frame.left - S.frame.clientLeft,
                          box.top + box.height / 2 - frame.top - S.frame.clientTop]).scale(wide).translate(-0.5, -0.5 / aspect);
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

  function pick(i) {
    if (S.picked === i && S.over === -1) return;
    if (S.picked !== i) { S.tag.anew(); S.held = null; }
    S.picked = i; S.over = -1;
    draw();
  }

  // What was measured, in the row: read out, and in sight where the tag is closed.
  function tell(here, text) {
    var said = here.querySelector('[role="status"]');
    if (said.textContent !== text) said.textContent = text;
  }

  function draw() {
    var m = isOn() && !byHand() && (S.picked >= 0 || S.over >= 0) ? place() : null, here = row();
    if (!m || !here) { if (S.drawn) S.drawn.remove(); if (here) tell(here, ''); return; }
    if (!S.drawn) {
      S.drawn = document.createElement('div');
      S.drawn.className = 'line-measure';
      S.drawn.innerHTML = '<svg aria-hidden="true"><path class="is-over"/><path class="is-under"/><path class="is-line"/><path class="is-next"/></svg><div class="image-tag"><span dir="auto" aria-hidden="true"></span></div>';
    }
    if (S.drawn.lastChild.children.length < 2) S.drawn.lastChild.insertAdjacentHTML('beforeend', here.querySelector('.image-tag-hide').innerHTML);
    if (S.drawn.parentNode !== S.frame) S.frame.appendChild(S.drawn);
    function pixel(p) { var q = m.transformPoint(new DOMPoint(p[0], p[1])); return [q.x, q.y]; }
    function path(points) { return 'M' + points.map(function (p) { return p[0].toFixed(1) + ' ' + p[1].toFixed(1); }).join('L'); }
    var svg = S.drawn.firstChild.children, label = S.drawn.lastChild, line = S.lines[S.picked], over = S.over !== S.picked && S.lines[S.over];
    svg[0].setAttribute('d', over ? path(bandOf(over.path, over.tall / 2).map(pixel)) + 'Z' : '');
    label.hidden = !line || ROOT.getAttribute('data-image-scale-number') === 'off';
    if (!line) { [1, 2, 3].forEach(function (k) { svg[k].setAttribute('d', ''); }); tell(here, ''); return; }
    var band = bandOf(line.path, line.tall / 2).map(pixel), next = line.next && S.lines[line.below], step = next ? stepTo(line.path, next.path) : null, d = path(band) + 'Z';
    if (step) d += path(step.map(pixel));
    svg[1].setAttribute('d', d); svg[2].setAttribute('d', d);
    svg[3].setAttribute('d', step ? path(next.path.map(pixel)) : '');
    var known = scale(), text = lineText(line, S.letters[S.picked], known ? known.mm : 0, here.dataset);
    tell(here, text);
    var ends = [pixel(line.path[0]), pixel(line.path[line.path.length - 1])], high = reachOf(ends, band) + 2, frame = [S.frame.clientWidth, S.frame.clientHeight];
    if (label.hidden || (label.hidden = !window.imageTag.inSight(ends, high, frame))) return;
    window.imageTag.say(label.firstChild, text);
    // It keeps off the writing, off the scale bar, and most of all off the next line, which is drawn too.
    function boxed(places) { return window.imageTag.boxOf(places.map(pixel)); }
    var words = S.pieces.map(boxed).concat(step ? piecesOf([next]).map(boxed) : []), bar = S.frame.querySelector('.image-scale-bar:not([hidden])');
    if (bar) words.push([bar.offsetLeft, bar.offsetTop, bar.offsetLeft + bar.offsetWidth, bar.offsetTop + bar.offsetHeight]);
    S.tag.put(label, ends, high, { frame: frame, toFrame: pixel, words: words, past: 8, far: true, parts: true });
  }

  // ---- the reader ----

  function at(event) {
    var frame = S.frame.getBoundingClientRect();
    return [event.clientX - frame.left - S.frame.clientLeft, event.clientY - frame.top - S.frame.clientTop];
  }

  // A point of the frame as a place of the image; null while there is no image to be seen.
  function placeOf(p) {
    var m = place(), q = m && m.inverse().transformPoint(new DOMPoint(p[0], p[1]));
    return q && [q.x, q.y];
  }

  function hit(event) {
    var p = S.lines.length ? placeOf(at(event)) : null;
    return p ? lineAt(S.lines, p[0], p[1]) : -1;
  }

  // A press on a tag, this one's or image_scale.js's, is not one on the writing under it.
  function armed(event) {
    return isOn() && !byHand() && S.frame && S.frame.isConnected && S.frame.contains(event.target) && !event.target.closest('.image-tag');
  }

  // Heard before image_scale.js, whose listeners are the document's, and never kept from it.
  window.addEventListener('pointerdown', function (event) {
    var tag = S.drawn && S.drawn.contains(event.target) && event.target.closest('.image-tag');
    if (S.held && !event.isPrimary) { S.tag.at = S.held.before; S.held = null; draw(); }       // a second finger: a pinch
    if (tag && event.isPrimary && event.button === 0 && !event.target.closest('button')) {
      S.held = { id: event.pointerId, off: window.imageTag.grip(tag, at(event)), before: S.tag.at };
      S.press = null;
      event.stopPropagation();
      return;
    }
    S.press = armed(event) && event.isPrimary && event.button === 0 ? { id: event.pointerId, x: event.clientX, y: event.clientY } : null;
  }, true);
  window.addEventListener('pointermove', function (event) {
    var press = S.press;
    if (S.held && event.pointerId === S.held.id) {
      var p = at(event), to = placeOf([p[0] + S.held.off[0], p[1] + S.held.off[1]]);
      if (to) { S.tag.at = to; draw(); }
      event.stopPropagation();
      return;
    }
    if (press && event.pointerId === press.id) {
      if (Math.hypot(event.clientX - press.x, event.clientY - press.y) > STILL) { S.press = null; pick(-1); }       // a drag
    } else if (event.pointerType === 'mouse' && !event.buttons) {
      var over = armed(event) ? hit(event) : -1;
      if (over !== S.over) { S.over = over; draw(); }
    }
  }, true);
  window.addEventListener('pointerup', function (event) {
    var press = S.press;
    S.press = null;
    if (S.held && event.pointerId === S.held.id) { S.held = null; event.stopPropagation(); return; }
    if (!press || event.pointerId !== press.id || !armed(event)) return;
    var line = hit(event), dragged = document.querySelector(SCALE_ROW + ':not([hidden]) output');
    if (line >= 0 && dragged && dragged.textContent) {        // one result at a time: off and on again drops the drag's line
      window.imageScale.toggle();
      window.imageScale.toggle();
    }
    pick(line);
  }, true);
  window.addEventListener('pointercancel', function () { S.press = S.held = null; }, true);

  window.addEventListener('click', function (event) {         // the scale is to be set by hand: after image_scale.js
    if (event.target.closest && event.target.closest('[data-scale-do="mark"]')) pick(-1);
  });

  new MutationObserver(function () { if (isOn()) later(0); else close(); })
    .observe(ROOT, { attributes: true, attributeFilter: ['data-image-scale', 'data-image-scale-on', 'data-image-scale-number'] });

  window.lineMeasure = {
    drawn: function () { later(0); },                         // a page was drawn
    // The pieces of the lines on *img*, in shares of its width and height: what image_scale.js's tag keeps off.
    places: function (img) {
      var aspect = img === S.img && S.of && img.naturalHeight ? img.naturalWidth / img.naturalHeight : 0;
      return !aspect ? [] : S.pieces.map(function (piece) { return piece.map(function (p) { return [p[0], p[1] * aspect]; }); });
    },
    set: function (payload) {                                 // an answer to a row that is gone is late: another image, or page
      var here = row();
      if (!here || payload.row !== here.dataset.row) return;
      S.payload = payload; S.of = ''; later(0);
    }
  };
})();
