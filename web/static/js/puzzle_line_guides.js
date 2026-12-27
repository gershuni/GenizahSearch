/* The Fragment Puzzle: "Extend the lines". Each fragment's lines of writing, drawn thin over the canvas and
 * on past its two sides.
 *
 * Loaded after puzzle_true_size.js, which knows of each picture on the canvas what it was asked for as
 * (o._photoOf). For that photograph the lines are asked of /api/puzzle_lines
 * (web/components/puzzle_line_guides.py): the points along each, in shares of the picture's width, and the
 * way it goes on at each end. They hold for a picture of the photograph's proportions only. A library's
 * photograph is sometimes upside down: word_positions.js tells, as in the Joins Lab's Compare.
 *
 * All is drawn with the canvas, from where each fragment is at that moment, so the lines move and turn with
 * it and are in an exported picture while the switch is on. Nothing of it is written on a fragment: a saved
 * puzzle knows nothing of the lines, and turning the switch is not an edit.
 *
 * On the fragment itself a line is faint. It is strong from where the fragment ends: where its picture
 * becomes transparent, its background having been removed, or where the picture or the crop ends.
 *
 * For a fragment whose lines are not known the reader may draw one, by dragging along the writing. It is
 * kept while the page is open.
 */
(function () {
  'use strict';
  var ASPECT_TOLERANCE = 0.015;     // as web/static/js/puzzle_true_size.js
  var STEP = 0.005, GAP = 0.015;    // shares of the picture's width: how closely a line is followed; so much of nothing is the fragment's end
  var SHORTEST = 0.08;              // of the picture's width: a line drawn by hand
  var COLOURS = ['#ff9f1c', '#2ec4ff', '#5fd068', '#ff6fb5', '#c39bff', '#ffd93d', '#ff6b5e', '#20d6c7'];

  // ---- pure parts (tests/js/puzzle_line_guides_check.js) ----

  // Points along a path [x, y, x, y ...], no further apart than STEP.
  function follow(p) {
    var out = [[p[0], p[1]]];
    for (var i = 2; i < p.length; i += 2) {
      var dx = p[i] - p[i - 2], dy = p[i + 1] - p[i - 1], n = Math.max(1, Math.ceil(Math.hypot(dx, dy) / STEP));
      for (var k = 1; k <= n; k++) out.push([p[i - 2] + dx * k / n, p[i - 1] + dy * k / n]);
    }
    return out;
  }

  // A line as it is drawn. *box*: what is shown of the picture, [left, top, right, bottom]; *clear*: whether
  // the picture is transparent at a point. {on: points on the fragment, l, r: {from, way} or null}, or null
  // when nothing of the line is shown.
  function shape(line, box, clear) {
    function shown(at) { return at[0] >= box[0] && at[0] <= box[2] && at[1] >= box[1] && at[1] <= box[3]; }
    var all = follow(line.p), on = all.filter(shown);
    if (!on.length) return null;
    var out = { on: on.slice() };
    [['l', all[0], on[0], 'unshift'], ['r', all[all.length - 1], on[on.length - 1], 'push']].forEach(function (side) {
      var way = line[side[0]], from = side[2];
      out[side[0]] = null;
      if (!way) return;
      if (from === side[1]) {               // the writing's own end is shown: on to where the fragment ends
        var empty = 0, at = from;
        while (empty < GAP) {
          at = [at[0] + way[0] * STEP, at[1] + way[1] * STEP];
          if (!shown(at)) break;
          if (clear(at[0], at[1])) { empty += STEP; continue; }
          empty = 0;
          from = at;
        }
        if (from !== side[1]) out.on[side[3]](from);
      }
      out[side[0]] = { from: from, way: way };
    });
    return out;
  }

  // The lines' answer for a picture of this size, or null: not known, or not of this picture.
  function linesFor(said, width, height) {
    if (!said || !said.lines || !said.lines.length || !(width > 0 && height > 0)) return null;
    return Math.abs(width / height / said.aspect - 1) <= ASPECT_TOLERANCE ? said.lines : null;
  }

  // Boxes around the writing, as word_positions.js takes its places: ten-thousandths of the picture's width and
  // height. *aspect*: its width to its height.
  function boxes(lines, aspect) {
    var out = [];
    lines.forEach(function (line) {
      if (line.t) for (var i = 2; i < line.p.length; i += 2) {
        var x0 = line.p[i - 2], x1 = line.p[i], a = line.p[i - 1], b = line.p[i + 1];
        var y0 = (Math.min(a, b) - line.t / 2) * aspect, y1 = (Math.max(a, b) + line.t / 2) * aspect;
        out.push({ word: true, key: String(out.length), p: [x0, y0, x1, y0, x1, y1, x0, y1].map(function (v) { return v * 10000; }) });
      }
    });
    return out;
  }

  // The same lines on the picture turned upside down. *high*: its height, in shares of its width.
  function upsideDown(lines, high) {
    function way(of) { return of && [-of[0], -of[1]]; }
    return lines.map(function (line) {
      var p = [];
      for (var i = line.p.length - 2; i >= 0; i -= 2) p.push(1 - line.p[i], high - line.p[i + 1]);
      return { p: p, l: way(line.r), r: way(line.l), t: line.t };
    });
  }

  // Each key's colour: kept while it is there, and the least used one for a new key.
  function colour(given, keys) {
    var out = {}, used = COLOURS.map(function () { return 0; });
    keys.forEach(function (key) { if (key in given) { out[key] = given[key]; used[given[key]]++; } });
    keys.forEach(function (key) {
      if (key in out) return;
      out[key] = used.indexOf(Math.min.apply(null, used));
      used[out[key]]++;
    });
    return out;
  }

  function byHand(a, b) {                   // two points of the picture, as a line that goes on at both ends
    if (a[0] > b[0]) { var c = a; a = b; b = c; }
    var long = Math.hypot(b[0] - a[0], b[1] - a[1]), way = [(b[0] - a[0]) / long, (b[1] - a[1]) / long];
    return long < SHORTEST ? null : { p: a.concat(b), l: [-way[0], -way[1]], r: way };
  }

  if (typeof module !== 'undefined' && module.exports) {
    module.exports = { follow: follow, shape: shape, linesFor: linesFor, boxes: boxes, upsideDown: upsideDown, colour: colour, byHand: byHand, COLOURS: COLOURS };
  }
  if (typeof window === 'undefined' || !window.puzzleCanvas || !window.puzzleCanvas.trueSize) return;

  // ---- the canvas ----

  var pc = window.puzzleCanvas, on = false, watched = null, asked = {}, own = {}, colours = {}, pen = null;
  var kept = new WeakMap();                 // a fragment's shapes, and what they were worked out from
  var stood = new WeakMap();                // a picture's lines as they lie on it, and the answer they are from

  function fragments() { return Object.keys(pc.fragments).map(function (key) { return pc.fragments[key]; }); }
  function sizeOf(o) { var el = o.getElement(); return [el.naturalWidth || el.width, el.naturalHeight || el.height]; }
  function redraw() { if (pc.canvas) pc.canvas.requestRenderAll(); }

  // What is known of the photograph a fragment shows; undefined until it is.
  function saidOf(o) {
    var address = (o._photoOf || '').replace('/puzzle_photo_size/', '/puzzle_lines/');
    if (!address) return null;
    if (!(address in asked)) {
      asked[address] = undefined;
      fetch(address).then(function (answer) { return answer.ok ? answer.json() : null; }).catch(function () { return null; })
        .then(function (said) { asked[address] = said && !said.again ? said : null; redraw(); });
    }
    return asked[address];
  }

  function nameOf(o) { return o._fragmentKey + ' ' + (o._photoOf || ''); }      // whose the hand-drawn line is

  // Where the picture is transparent. A picture straight from a library is not to be read: nowhere.
  function clearOf(o) {
    try {
      var size = sizeOf(o), canvas = document.createElement('canvas'), w = canvas.width = Math.min(400, size[0]);
      var h = canvas.height = Math.max(1, Math.round(w * size[1] / size[0]));
      var ctx = canvas.getContext('2d', { willReadFrequently: true });
      ctx.drawImage(o.getElement(), 0, 0, w, h);
      var rgba = ctx.getImageData(0, 0, w, h).data;
      return function (x, y) {
        var at = Math.min(h - 1, Math.max(0, Math.floor(y * w))) * w + Math.min(w - 1, Math.max(0, Math.floor(x * w)));
        return rgba[4 * at + 3] < 128;
      };
    } catch (e) { return function () { return false; }; }
  }

  // The lines on the picture there is, or null: not known, or the writing does not lie under them either way.
  function linesOn(o, said) {
    var size = sizeOf(o), lines = linesFor(said, size[0], size[1]), el = o.getElement(), was = stood.get(el);
    if (!lines) return null;
    if (!was || was.said !== said) {
      var way = window.wordPositions ? window.wordPositions.wayUp(boxes(lines, size[0] / size[1]), el) : 1;
      was = { said: said, lines: way > 0 ? lines : way ? upsideDown(lines, size[1] / size[0]) : null };
      stood.set(el, was);
    }
    return was.lines;
  }

  // {shapes, known}; shapes null while the answer is awaited, or when there are none.
  function shapesOf(o) {
    var said = saidOf(o), size = sizeOf(o), lines = linesOn(o, said);
    var drawn = lines || (own[nameOf(o)] ? [own[nameOf(o)]] : null);
    var state = { known: !!lines, waiting: said === undefined, drawn: !!drawn, shapes: null };
    if (!drawn) return state;
    var before = kept.get(o) || {}, crop = [o.cropX || 0, o.cropY || 0, o.width, o.height].join();
    if (before.el !== o.getElement()) before = { el: o.getElement(), clear: clearOf(o) };
    if (before.lines !== (lines || drawn[0]) || before.crop !== crop) {
      var w = size[0], box = [(o.cropX || 0) / w, (o.cropY || 0) / w, ((o.cropX || 0) + o.width) / w, ((o.cropY || 0) + o.height) / w];
      before.lines = lines || drawn[0];
      before.crop = crop;
      before.shapes = drawn.map(function (line) { return shape(line, box, before.clear); }).filter(Boolean);
      kept.set(o, before);
    }
    state.shapes = before.shapes;
    return state;
  }

  // From shares of a fragment's picture to the pixels drawn on, and back.
  function matrixOf(o, view) { return fabric.util.multiplyTransformMatrices(view, o.calcTransformMatrix()); }
  function toCanvas(o, m, at) {
    var w = sizeOf(o)[0], x = at[0] * w - (o.cropX || 0) - o.width / 2, y = at[1] * w - (o.cropY || 0) - o.height / 2;
    return [m[0] * x + m[2] * y + m[4], m[1] * x + m[3] * y + m[5]];
  }
  function toPicture(o, m, at) {
    var p = fabric.util.transformPoint(new fabric.Point(at[0], at[1]), fabric.util.invertTransform(m)), w = sizeOf(o)[0];
    return [(p.x + (o.cropX || 0) + o.width / 2) / w, (p.y + (o.cropY || 0) + o.height / 2) / w];
  }

  // After each drawing of the canvas, on the page or into a file: *event.ctx* is what it was drawn on.
  function draw(event) {
    if (!on || !event.ctx || event.ctx === watched.contextTop || pc.canvas !== watched) return;
    var ctx = event.ctx, view = watched.viewportTransform, here = ctx === watched.getContext(), all = fragments();
    var thin = here ? 1 : view[0];              // a file's lines are as thick beside the fragments as at no zoom
    var reach = Math.max.apply(null, [0].concat(all.map(function (o) {
      var by = o.getObjectScaling();
      return Math.max(o.width * by.x, o.height * by.y);
    }))) * view[0];
    var states = all.map(shapesOf);
    colours = colour(colours, all.map(function (o) { return o._fragmentKey; }));
    ctx.save();
    ctx.lineCap = 'round';
    all.forEach(function (o, n) {
      if (!states[n].shapes) return;
      var m = matrixOf(o, view), ink = COLOURS[colours[o._fragmentKey]];
      function stroke(points, width, style, alpha) {
        ctx.beginPath();
        points.forEach(function (at, i) { ctx[i ? 'lineTo' : 'moveTo'](at[0], at[1]); });
        ctx.lineWidth = width * thin;
        ctx.strokeStyle = style;
        ctx.globalAlpha = alpha;
        ctx.stroke();
      }
      states[n].shapes.forEach(function (one) {
        stroke(one.on.map(function (at) { return toCanvas(o, m, at); }), 1, ink, 0.35);
        [one.l, one.r].forEach(function (end) {
          if (!end) return;
          var a = toCanvas(o, m, end.from), b = toCanvas(o, m, [end.from[0] + end.way[0], end.from[1] + end.way[1]]);
          var by = reach / (Math.hypot(b[0] - a[0], b[1] - a[1]) || 1), far = [a[0] + (b[0] - a[0]) * by, a[1] + (b[1] - a[1]) * by];
          stroke([a, far], 2.75, '#000', 0.35);     // so that it is seen on paper and on a white ground too
          stroke([a, far], 1.25, ink, 1);
        });
      });
    });
    if (here && pen && pen.to) {
      ctx.globalAlpha = 1;
      ctx.strokeStyle = '#fff';
      ctx.lineWidth = 2;
      ctx.beginPath();
      ctx.moveTo(pen.from[0], pen.from[1]);
      ctx.lineTo(pen.to[0], pen.to[1]);
      ctx.stroke();
    }
    ctx.restore();
    if (here) say(states);
  }

  // ---- what the switch says beside itself, and a line drawn by hand ----

  function say(states) {
    var note = document.querySelector('.puzzle-lines-note');
    if (!note) return;
    var text = note.querySelector('span'), button = note.querySelector('button'), words = note.dataset;
    var unknown = states.filter(function (s) { return !s.known && !s.waiting; });
    var bare = unknown.filter(function (s) { return !s.drawn; }).length;
    if (!on || !unknown.length) lift();
    var said = !on ? '' : pen ? words.drag : bare ? words.unknown.replace('{n}', bare) : '';
    if (text.textContent !== said) text.textContent = said;
    button.hidden = !on || !unknown.length;
    var label = pen ? words.cancel : words.draw;
    if (button.textContent !== label) button.textContent = label;
    button.onclick = function () { if (pen) lift(); else take(); redraw(); };
  }

  function lift() {                             // the pen is put down
    if (!pen) return;
    pen.sheet.remove();
    document.removeEventListener('keydown', escape);
    pen = null;
  }
  function escape(e) { if (e.key === 'Escape') { lift(); redraw(); } }

  // A sheet over the canvas takes the drag, so that no fragment is moved by it.
  function take() {
    var sheet = watched.wrapperEl.appendChild(document.createElement('div'));
    sheet.className = 'puzzle-lines-sheet';
    pen = { sheet: sheet };
    document.addEventListener('keydown', escape);
    function at(e) {
      var box = sheet.getBoundingClientRect();
      return [(e.clientX - box.left) * watched.getWidth() / box.width, (e.clientY - box.top) * watched.getHeight() / box.height];
    }
    // The topmost fragment there whose lines are not known.
    function under(point) {
      return watched.getObjects().filter(function (o) {
        if (!o._fragmentKey || pc.fragments[o._fragmentKey] !== o) return false;
        var state = shapesOf(o), p = toPicture(o, matrixOf(o, watched.viewportTransform), point), w = sizeOf(o)[0];
        var x = p[0] * w - (o.cropX || 0), y = p[1] * w - (o.cropY || 0);
        return !state.known && !state.waiting && x >= 0 && x <= o.width && y >= 0 && y <= o.height;
      }).pop();
    }
    sheet.addEventListener('pointerdown', function (e) {
      if (e.button || !pen) return;
      pen.from = at(e);
      pen.o = under(pen.from);
      if (pen.o) sheet.setPointerCapture(e.pointerId);
      e.preventDefault();
    });
    sheet.addEventListener('pointermove', function (e) { if (pen && pen.o) { pen.to = at(e); redraw(); } });
    sheet.addEventListener('pointercancel', function () { if (pen) { pen.o = pen.to = null; redraw(); } });
    sheet.addEventListener('pointerup', function (e) {
      if (!pen || !pen.o) return;
      var o = pen.o, m = matrixOf(o, watched.viewportTransform), line = byHand(toPicture(o, m, pen.from), toPicture(o, m, at(e)));
      pen.o = pen.to = null;
      if (line) { own[nameOf(o)] = line; lift(); }
      redraw();
    });
  }

  function watch() {
    if (!pc.canvas || watched === pc.canvas) return;
    lift();
    watched = pc.canvas;
    watched.on('after:render', draw);
  }

  // The reader turned the switch. Turned on, what could not be answered before is asked again.
  function turn(now) {
    on = !!now;
    watch();
    Object.keys(asked).forEach(function (address) { if (asked[address] === null) delete asked[address]; });
    if (!on) say([]);
    redraw();
  }

  var placed = pc.trueSize.placed;
  pc.trueSize.placed = function () { placed.apply(this, arguments); watch(); };

  pc.lineGuides = { turn: turn };
})();
