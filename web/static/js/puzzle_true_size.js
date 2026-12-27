/* The Fragment Puzzle at true size: fragments whose photographs were measured are laid at one scale.
 *
 * Loaded after the canvas (window.puzzleCanvas, web/pages/puzzle.py) and only while IMAGE_SCALE_ENABLED is
 * on; the canvas calls it as this.trueSize, at three points: a fragment was placed, its picture was replaced,
 * the picture is exported. With every picture it asks how many millimetres the photograph covers
 * (/api/puzzle_photo_size, web/components/puzzle_true_size.py), and takes that only for the photograph that
 * was measured: of its proportions, or the same turned a quarter.
 *
 * perMm is the canvas's scale: canvas pixels to a millimetre. The first measured fragment sets it, at the
 * size any fragment comes in at; the next ones come in at it, and the view is zoomed out if one does not
 * fit. An arrangement that was saved is never resized: its scale is the one most of its fragments share,
 * worked out from the scales it holds.
 *
 * "Same scale" is a switch, on the page's toolbar. Turned on, it brings the measured fragments to the
 * canvas's scale, each where it stands; while it is on, one that is resized takes all the others with it. One of
 * a saved puzzle whose picture comes only then is taken along as it comes, and as long as it has not come the
 * others are saved as they stood without it (getState's *opened*), so that it still fits them.
 * Turned off it changes nothing, and each is resized alone. The page keeps it with the puzzle: *open* is the
 * page saying how it is, *same* the reader turning it, and 'puzzle-same-scale' tells the page of a turn made
 * here.
 *
 * What is said over the canvas can be closed. Closed, the line of a common resize is not said again, nor a
 * fragment's mark, nor the line that the scales differ while no other fragment is off them; until the reader
 * turns the switch on, or a puzzle is opened.
 */
(function () {
  'use strict';
  var ASPECT_TOLERANCE = 0.015;                 // as web/static/js/image_scale.js
  var SAME = 0.005;                             // two scales this near are one
  var LENGTHS = [1, 2, 5, 10, 20, 50, 100];     // what a bar may stand for, in millimetres
  var PATIENCE = 4000;                          // how long a loaded picture waits for its size, in milliseconds
  var UNDO_FOR = 15000;
  var LEAST_OF_ALL = 0.01, MOST_OF_ALL = 20;    // a fragment's scale, as far as it goes with another that is resized
  var SLIDE = 1500;                             // steps of the slider this near are one resize, in milliseconds

  // ---- pure parts (tests/js/puzzle_true_size_check.js) ----

  function alike(a, b, tolerance) { return a > 0 && b > 0 && Math.abs(a / b - 1) <= tolerance; }

  // How many millimetres the width of an image of these proportions covers, or null: not this photograph.
  function widthOf(size, width, height) {
    if (!size || !(size.w > 0 && size.h > 0 && width > 0 && height > 0)) return null;
    if (alike(width / height, size.w / size.h, ASPECT_TOLERANCE)) return size.w;
    if (alike(width / height, size.h / size.w, ASPECT_TOLERANCE)) return size.h;      // a quarter turn
    return null;
  }

  // The longest bar that fits in *room*, else the shortest there is; null where even that is over *most*.
  function barFor(perMm, room, most) {
    var fits = LENGTHS.filter(function (mm) { return mm * perMm <= room; });
    var mm = fits.length ? fits[fits.length - 1] : LENGTHS[0];
    return perMm > 0 && mm * perMm <= most ? { mm: mm, px: mm * perMm } : null;
  }

  function lengthText(mm, words) { return mm < 10 ? mm + ' ' + words.mm : mm / 10 + ' ' + words.cm; }

  // The scale most of these share; of two shared by as many, the one that comes first. null for none.
  function commonOf(scales) {
    var best = null, most = 0;
    scales.forEach(function (one) {
      var many = scales.filter(function (other) { return alike(other, one, SAME); }).length;
      if (many > most) { best = one; most = many; }
    });
    return best;
  }

  // The factor fragments at these scales are all resized by, for the one the reader asks (*by*): none is
  // brought past where a saved puzzle can still hold it, and be drawn.
  function together(by, scales) {
    var least = Math.max.apply(null, scales.map(function (one) { return Math.min(1, LEAST_OF_ALL / one); }));
    var most = Math.min.apply(null, scales.map(function (one) { return Math.max(1, MOST_OF_ALL / one); }));
    return Math.max(least, Math.min(most, by));
  }

  // The address that says what the picture asked for covers. It names the image as the canvas's loader
  // does: another library's by its place, NLI's by its id.
  function askFor(flId, meta, key) {
    var sysId = (meta && meta.sys_id) || String(key || '').split(',')[0], digits = String(flId || '').replace(/[^0-9]/g, '');
    if (!sysId) return '';
    var which = meta && meta.external_provider && meta.sys_id
      ? 'provider=' + encodeURIComponent(meta.external_provider) + '&page=' + (meta.page_index || 0)
      : digits ? 'fl_id=' + digits : '';
    return which && '/api/puzzle_photo_size/' + encodeURIComponent(sysId) + '?' + which;
  }

  // Whether the picture that loaded is the one asked for, and not page 1 of another library in its place.
  function isAsked(result, meta) {
    return !!(result && result.url) && !(result.fromProxy && !(meta && meta.external_provider));
  }

  if (typeof module !== 'undefined' && module.exports) {
    module.exports = { widthOf: widthOf, barFor: barFor, lengthText: lengthText, commonOf: commonOf, together: together, askFor: askFor, isAsked: isAsked };
  }
  if (typeof window === 'undefined' || !window.puzzleCanvas) return;

  // ---- the canvas ----
  // On a fragment: _photoOf, what its picture was asked for as (askFor; '' when another stands in for it, for
  // puzzle_line_guides.js); _mmPerPx, the millimetres of one pixel of its picture (null: not known); _lastMmPerPx, the
  // same of the last picture of it that was known, which its scale still goes by; _kept, it came with a
  // saved arrangement.

  var pc = window.puzzleCanvas, words = window.puzzleTrueSizeWords || {};
  var perMm = null, watched = null, undo = null, box = null, sizes = {};
  var same = true, grip = null;             // the switch; what the resize now under way began from
  var quiet = false;                        // the reader closed the line of a common resize
  var moved = null;                         // all the common resizes since the puzzle was opened, as one

  function sizeOf(address) {
    if (!address) return Promise.resolve(null);
    if (!sizes[address]) {
      sizes[address] = fetch(address).then(function (answer) {
        if (!answer.ok) throw new Error(answer.status);
        return answer.json();
      }).then(function (said) {
        if (said.again) delete sizes[address];             // asked again with the next picture
        return said.size || null;
      })
        .catch(function () { delete sizes[address]; return null; });
    }
    return sizes[address];
  }

  var load = pc._loadImageWithFallbacks;
  pc._loadImageWithFallbacks = function (flId, meta, key) {
    var address = askFor(flId, meta, key), size = sizeOf(address);
    return load.call(this, flId, meta, key).then(function (result) {
      if (!isAsked(result, meta)) return result;
      result.of = address;
      var enough = new Promise(function (resolve) { setTimeout(resolve, PATIENCE, null); });
      return Promise.race([size, enough]).then(function (one) {
        result.photo = one;
        if (!one) result.late = size;
        return result;
      });
    });
  };

  function fragments() { return Object.keys(pc.fragments).map(function (key) { return pc.fragments[key]; }); }
  function isKnown(o) { return !!o._mmPerPx; }

  function mmPerPxOf(o, photo) {
    var el = o.getElement(), width = el.naturalWidth || el.width, mm = widthOf(photo, width, el.naturalHeight || el.height);
    return mm ? mm / width : null;
  }

  // Canvas pixels to a millimetre, of a fragment as it is shown now; its height's when stretched.
  function scalesOf(o) {
    var by = o.getObjectScaling ? o.getObjectScaling() : { x: o.scaleX, y: o.scaleY };       // in a selection too
    return [Math.abs(by.x) / o._mmPerPx, Math.abs(by.y) / o._mmPerPx];
  }
  function isAt(o, scale) { return scalesOf(o).every(function (one) { return alike(one, scale, SAME); }); }

  function resize(o, x, y, at) {                // about its middle, or with its middle brought to *at*
    at = at || o.getCenterPoint();
    o.set({ scaleX: x, scaleY: y });
    o.setPositionByOrigin(new fabric.Point(at.x, at.y), 'center', 'center');
    o.setCoords();
    if (o._lastScaleX) { o._lastScaleX = x; o._lastScaleY = y; }        // it is being cropped
  }

  function watch() {
    if (watched === pc.canvas) return;
    watched = pc.canvas;
    perMm = undo = box = grip = null;
    watched.on('after:render', draw);
    watched.on('before:transform', function (e) {
      if (/^scal/.test((e.transform || {}).action || '')) hold(e.transform.target);
    });
    watched.on('object:scaling', function (e) { if (grip && grip.held.o === e.target) follow(); });
    watched.on('object:modified', function (e) { if (grip && grip.held.o === e.target) letGo(); });
    watched.on('selection:created', handles);
    watched.on('selection:updated', handles);
    handles();
  }

  // ---- all resized together, while the switch is on ----

  function placeOf(o) {
    var at = o.getCenterPoint();
    return { o: o, x: o.scaleX, y: o.scaleY, cx: at.x, cy: at.y };
  }

  // With the switch on nothing is stretched: not by a corner with Shift, nor by the sides of a selection.
  function handles() {
    if (!watched) return;
    watched.uniScaleKey = same ? null : 'shiftKey';
    var held = watched.getActiveObject();
    if (held && !held._fragmentKey) held.setControlsVisibility({ mt: !same, mb: !same, ml: !same, mr: !same });
  }

  function hold(held) {
    grip = pc._cropMode ? null : { held: placeOf(held), perMm: perMm, others: fragments().filter(function (o) {
      return o !== held && o.group !== held;
    }).map(placeOf) };
  }

  // The others are resized as the one held was: by the same factor, about the same point of the canvas,
  // so that what was laid together stays together. Where one of them can go no further, all stop (letGo).
  function follow() {
    if (!same) return;
    var was = grip.held, at = was.o.getCenterPoint();
    var by = together(was.o.scaleX / was.x, grip.others.concat(was).map(function (one) { return Math.abs(one.x); }));
    grip.by = by;
    grip.dx = at.x - by * was.cx;
    grip.dy = at.y - by * was.cy;
    spread(grip.others, by, grip.dx, grip.dy);
    perMm = grip.perMm && grip.perMm * by;
  }

  function spread(were, by, dx, dy) {
    were.forEach(function (one) {
      resize(one.o, one.x * by, one.y * by, new fabric.Point(one.cx * by + dx, one.cy * by + dy));
    });
  }

  // Where a common resize takes a point: to by * point + (dx, dy). Those since the puzzle was opened, as one.
  function moves() {
    if (!moved || moved.of !== pc._generation) moved = { by: 1, dx: 0, dy: 0, of: pc._generation };
    return moved;
  }

  function isMoved(so) { return so.by !== 1 || !!so.dx || !!so.dy; }          // larger about one and smaller about another: a shift

  function move(by, dx, dy) {
    var so = moves();
    moved = { by: by * so.by, dx: by * so.dx + dx, dy: by * so.dy + dy, of: so.of };
  }

  // The resize is over. *steps*: it came from the slider, whose steps are one resize while they follow closely.
  function letGo(steps) {
    var did = grip, before = undo;
    grip = null;
    undo = null;
    if (!did.by) return;
    if (!alike(did.held.o.scaleX, did.held.x * did.by, 1e-9)) {         // it went further than the others can
      resize(did.held.o, did.held.x * did.by, did.held.y * did.by);
      pc._syncSelection();
    }
    move(did.by, did.dx, did.dy);
    if (!did.others.length) return;                 // the others' pictures have not come, or there are none
    if (steps && before && before.steps && before.held === did.held.o && Date.now() < before.steps + SLIDE) {
      did.dx += did.by * before.dx;
      did.dy += did.by * before.dy;
      did.by *= before.by;
    }
    undo = { said: words.together, quiet: quiet, until: Date.now() + UNDO_FOR, steps: steps && Date.now(), held: did.held.o, by: did.by, dx: did.dx, dy: did.dy,
             holds: function () { return true; },
             take: function () {
               spread(fragments().map(placeOf), 1 / did.by, -did.dx / did.by, -did.dy / did.by);
               move(1 / did.by, -did.dx / did.by, -did.dy / did.by);
               perMm = perMm && perMm / did.by;
             } };
    fade();
  }

  var slide = pc.setSelectedScale;
  pc.setSelectedScale = function (scale) {
    var held = this.canvas && this.canvas.getActiveObject();
    if (held && watched) hold(held);
    slide.call(this, scale);
    if (!held || !watched) return;
    held.setCoords();
    if (!grip) return;
    follow();
    letGo(true);
  };

  var read = pc.getState;
  pc.getState = function () {
    var state = JSON.parse(read.call(this)), so = moves();
    if (isMoved(so)) Object.keys(state).forEach(function (key) {
      var one = state[key];
      one.opened = { centerX: (one.centerX - so.dx) / so.by, centerY: (one.centerY - so.dy) / so.by,
                     scaleX: one.scaleX / so.by, scaleY: one.scaleY / so.by };
    });
    return JSON.stringify(state);
  };

  // What the fragment's picture covers is taken: *take* gives it its scale, through *set*. A size that comes
  // after its picture was drawn is taken then, about the fragment's middle, unless it was sized meanwhile.
  function measure(o, result, take) {
    function known(mm) { var before = o._lastMmPerPx; o._mmPerPx = o._lastMmPerPx = mm; return before; }
    var mm = mmPerPxOf(o, result.photo), scale = o.scaleX;
    o._mmPerPx = null;
    o._photoOf = result.of || '';
    if (mm) { take(known(mm), function (x, y) { o.set({ scaleX: x, scaleY: y }); o.setCoords(); }); return; }
    if (result.late) result.late.then(function (photo) {
      mm = mmPerPxOf(o, photo);
      if (!mm || pc.fragments[o._fragmentKey] !== o) return;
      var before = known(mm);
      if ((same || o.scaleX === scale) && !o.group) take(before, function (x, y) { resize(o, x, y); });
      else if (!perMm) perMm = scalesOf(o)[0];
      pc.canvas.requestRenderAll();
      if (o.scaleX !== scale) pc._emitEvent('puzzle-object-modified', { key: o._fragmentKey });
    });
  }

  // A fragment is on the canvas. isNew: it has no place of its own yet, and came in at the usual size.
  function placed(o, result, isNew) {
    watch();
    if (!fragments().some(function (one) { return one !== o && one._lastMmPerPx; })) perMm = null;
    o._kept = !isNew;
    if (isNew) { if (undo && undo.held) undo = null; }                 // it had no part in the resize of all
    else if (isMoved(moves())) {
      var so = o._moved = moves(), at = o.getCenterPoint();
      resize(o, o.scaleX * so.by, o.scaleY * so.by, new fabric.Point(at.x * so.by + so.dx, at.y * so.by + so.dy));
    }
    measure(o, result, function (before, set) {
      if (!isNew) { takeScaleOfKept(); return; }
      if (perMm) set(perMm * o._mmPerPx, perMm * o._mmPerPx);
      else perMm = o.scaleX / o._mmPerPx;
      bringIntoView(o);
    });
  }

  // The saved arrangement's own scale. A new fragment that came before its pictures did follows it.
  function takeScaleOfKept() {
    var asked = Object.keys(pc._loadSeq), before = perMm;
    perMm = commonOf(fragments().filter(function (o) { return o._kept && isKnown(o); })
      .sort(function (a, b) { return asked.indexOf(a._fragmentKey) - asked.indexOf(b._fragmentKey); })
      .map(function (o) { return scalesOf(o)[0]; }));
    if (!before || before === perMm) return;
    fragments().filter(function (o) { return !o._kept && isKnown(o) && isAt(o, before); })
      .forEach(function (o) { resize(o, perMm * o._mmPerPx, perMm * o._mmPerPx); });
  }

  // Its picture was replaced, by the other side, another page, or the same one processed otherwise: as many
  // canvas pixels to a millimetre as before. *o* has the scale of the one it replaces.
  function swapped(old, o, result) {
    o._kept = old._kept;
    o._closed = old._closed;
    o._lastMmPerPx = old._lastMmPerPx;
    measure(o, result, function (before, set) {
      var now = o._mmPerPx;
      if (before) set(o.scaleX * now / before, o.scaleY * now / before);
      else if (perMm && !o._kept) set(perMm * now, perMm * now);
      if (!perMm) perMm = o.scaleX / now;
    });
  }

  // Where a fragment is on the screen, in the canvas's own pixels: from its place and scale as they are
  // now, for the scale slider leaves Fabric's record of its corners behind.
  function onScreen(o) {
    var m = o.calcTransformMatrix(), view = pc.canvas.viewportTransform, x = [], y = [];
    [[-1, -1], [1, -1], [1, 1], [-1, 1]].forEach(function (corner) {
      var a = corner[0] * o.width / 2, b = corner[1] * o.height / 2;
      x.push((m[0] * a + m[2] * b + m[4]) * view[0] + view[4]);
      y.push((m[1] * a + m[3] * b + m[5]) * view[3] + view[5]);
    });
    return { left: Math.min.apply(null, x), right: Math.max.apply(null, x), top: Math.min.apply(null, y), bottom: Math.max.apply(null, y) };
  }

  function isInView(o) {
    var b = onScreen(o);
    return b.left >= 0 && b.top >= 0 && b.right <= pc.canvas.getWidth() && b.bottom <= pc.canvas.getHeight();
  }

  // Zoomed out, never in, until everything is in view.
  function bringIntoView(o) {
    var canvas = pc.canvas, zoom = canvas.getZoom();
    if (isInView(o)) return;
    pc.fitAll();
    if (canvas.getZoom() > zoom) canvas.zoomToPoint(new fabric.Point(canvas.getWidth() / 2, canvas.getHeight() / 2), zoom);
    o.setCoords();
  }

  // What there is to say of the canvas as it is now.
  function look() {
    var all = fragments(), known = all.filter(isKnown);
    if (known.length > 1) {                     // sized together, they are still at one scale: the canvas's
      var first = scalesOf(known[0])[0];
      if (!alike(first, perMm, SAME) && known.every(function (o) { return isAt(o, first); })) perMm = first;
    }
    var off = known.filter(function (o) { return !isAt(o, perMm); });
    if (undo && !(Date.now() < undo.until && undo.holds())) undo = null;
    var unknown = all.filter(function (o) { return !isKnown(o); });
    var mixed = all.length > 1 && known.length > 0 && (known.length < all.length || off.length > 0);
    return {
      perMm: known.length > off.length ? perMm : null,
      unknown: unknown,
      off: off,
      mixed: mixed,
      warn: mixed && unknown.concat(off).some(function (o) { return !isClosed(o, 'line'); }),
      said: undo && !undo.quiet ? undo.said : '',
      undo: !!(undo && !undo.quiet && undo.take),
      same: same
    };
  }

  function isClosed(o, what) { return !!(o._closed && o._closed[what]); }

  function close(o, what) { o._closed = o._closed || {}; o._closed[what] = true; }

  function closeLine() {
    var now = look();
    if (now.said) {
      quiet = quiet || now.said === words.together;
      undo = null;
    }
    now.unknown.concat(now.off).forEach(function (o) { close(o, 'line'); });
    pc.canvas.requestRenderAll();
  }

  function edited(o) {
    if (o) pc.canvas.setActiveObject(o);
    pc._syncSelection();
    pc.canvas.requestRenderAll();
    pc._emitEvent('puzzle-object-modified', { key: o ? o._fragmentKey : null });
  }

  function fade() { setTimeout(function () { if (pc.canvas) pc.canvas.requestRenderAll(); }, UNDO_FOR + 50); }

  // These brought to the canvas's scale, each about its own middle.
  function bring(off, said, turned) {
    var at = perMm, were = off.map(placeOf), inView = off.filter(isInView);
    were.forEach(function (one) { resize(one.o, at * one.o._mmPerPx, at * one.o._mmPerPx); });
    inView.forEach(bringIntoView);
    undo = { said: said, until: Date.now() + UNDO_FOR,
             holds: function () {
               return were.every(function (one) { return pc.fragments[one.o._fragmentKey] === one.o && isAt(one.o, at); });
             },
             take: were.length ? function () {
               were.forEach(function (one) { resize(one.o, one.x, one.y); });
               if (turned) tell(false);
             } : null };
    fade();
    if (were.length) edited(were.length === 1 ? were[0].o : null);
    else pc.canvas.requestRenderAll();
  }

  // The fragment of this key at true size.
  function restore(key) {
    pc.canvas.discardActiveObject();            // in a selection an object's scale is the selection's
    var off = look().off.filter(function (o) { return o._fragmentKey === key; });
    if (off.length) bring(off, words.done);
  }

  function open(on) {
    same = !!on;
    undo = null;
    if (same) {
      quiet = false;
      fragments().forEach(function (o) { o._closed = null; });
    }
    handles();
    if (watched && watched === pc.canvas) watched.requestRenderAll();
  }

  function tell(on) {                           // the page, whose switch it is
    same = on;
    handles();
    pc._emitEvent('puzzle-same-scale', { on: on });
  }

  // The reader turned the switch.
  function turn(on) {
    var turned = !!on !== same;
    open(on);
    if (!on || !watched || watched !== pc.canvas) return;
    watched.discardActiveObject();
    var all = fragments().length, now = look(), left = now.unknown.length;
    if (left && left === all) bring([], words.nothing);
    else if (now.off.length) bring(now.off, words.aligned + (left ? ' ' + words.left.replace('{n}', left) : ''), turned);
  }

  // ... on the canvas's own line.
  function turnHere() {
    var was = same;
    turn(true);
    if (!was) tell(true);
  }

  function takeBack() {
    pc.canvas.discardActiveObject();
    if (!look().undo) return;
    var take = undo.take;
    undo = null;
    take();
    edited(null);
  }

  // ---- drawing: over the canvas, in Fabric's own frame, so that nothing of it is in an exported picture ----

  function make(tag, name, parent, text) {
    var el = document.createElement(tag);
    if (name) el.className = name;
    if (text) el.textContent = text;
    return parent.appendChild(el);
  }

  function button(parent, text, act) {
    var el = make('button', '', parent, text);
    el.type = 'button';
    el.addEventListener('click', act);
    return el;
  }

  function closer(parent, act) {
    var el = button(parent, '', act);
    el.className = 'puzzle-size-close';
    el.title = words.close;
    el.setAttribute('aria-label', words.close);
    return el;
  }

  function build() {
    box = { el: make('div', 'puzzle-size', watched.wrapperEl), tags: {} };
    box.bar = make('div', 'puzzle-size-bar', box.el);
    box.bar.setAttribute('role', 'img');
    box.length = make('span', '', box.bar);
    box.length.dir = 'auto';
    box.rule = make('i', '', box.bar);
    make('small', '', box.bar, words.credit).dir = 'auto';
    box.line = make('div', 'puzzle-size-line', box.el);
    box.text = make('span', '', box.line);
    box.text.setAttribute('role', 'status');
    box.fix = button(box.line, words.same, turnHere);
    box.undo = button(box.line, words.undo, takeBack);
    closer(box.line, closeLine);
  }

  function setText(el, text) { if (el.textContent !== text) el.textContent = text; }

  function draw(event) {
    if (!pc.canvas || pc.canvas !== watched || !watched.wrapperEl) return;
    if (event && event.ctx && event.ctx !== watched.getContext()) return;       // drawn into a file, not here
    if (!box) build();
    var now = look(), zoom = watched.getZoom(), wide = watched.getWidth();
    var bar = now.perMm ? barFor(now.perMm * zoom, Math.min(wide * 0.4, 220), wide * 0.8) : null;
    box.bar.hidden = !bar;
    if (bar) {
      var length = lengthText(bar.mm, words);
      setText(box.length, length);
      box.bar.setAttribute('aria-label', words.bar.replace('{length}', length));
      box.rule.style.width = bar.px.toFixed(1) + 'px';
    }
    setText(box.text, now.said || (now.warn ? words.mixed : ''));
    box.fix.hidden = !(now.warn && now.off.length);
    box.undo.hidden = !now.undo;
    box.line.hidden = !(now.warn || now.said);
    var tags = {}, taken = [];
    [['unknown', now.unknown], ['off', now.off]].forEach(function (one) {
      one[1].forEach(function (o) { if (!isClosed(o, 'mark')) tags[o._fragmentKey] = tag(o, one[0], taken); });
    });
    Object.keys(box.tags).forEach(function (key) { if (box.tags[key] !== tags[key]) box.tags[key].remove(); });
    box.tags = tags;
  }

  // The mark of one fragment, under it: over its top is Fabric's handle to turn it by.
  function tag(o, kind, taken) {
    var key = o._fragmentKey, el = box.tags[key];
    if (!el || el.dataset.kind !== kind) {
      el = make('div', 'puzzle-size-tag', box.el);
      el.dataset.kind = kind;
      make('span', '', el, words[kind]);
      if (kind === 'off') button(el, words.one, function () { restore(key); });
      closer(el, function () { if (pc.fragments[key]) close(pc.fragments[key], 'mark'); pc.canvas.requestRenderAll(); });
    }
    var b = onScreen(o), wide = watched.getWidth(), high = watched.getHeight();
    el.hidden = b.right < 0 || b.left > wide || b.bottom < 0 || b.top > high;
    if (!el.hidden) {
      var w = el.offsetWidth, h = el.offsetHeight;
      var left = Math.max(4, Math.min(wide - w - 4, (b.left + b.right - w) / 2)), top = Math.max(4, Math.min(high - h - 4, b.bottom + 6));
      taken.forEach(function (t) {               // joined fragments are close: one mark never hides another
        if (left < t.right && left + w > t.left && top < t.bottom && top + h > t.top) top = t.bottom + 2;
      });
      taken.push({ left: left, right: left + w, top: top, bottom: top + h });
      taken.sort(function (x, y) { return x.top - y.top; });
      el.style.left = left.toFixed(1) + 'px';
      el.style.top = top.toFixed(1) + 'px';
    }
    return el;
  }

  // ---- the exported picture; its words are English, as those of the banner under it ----

  // The drawn puzzle with the bar under it. multiplier: the file's pixels to a canvas pixel.
  function withBar(drawn, multiplier) {
    var now = watched === pc.canvas ? look() : {}, bar = now.perMm && barFor(now.perMm * multiplier, drawn.width * 0.4, drawn.width * 0.9);
    if (!bar) return drawn;
    var s = Math.max(0.6, drawn.width / 800), pad = Math.round(14 * s), px = Math.round(14 * s), tick = Math.round(8 * s), pen = Math.max(1, Math.round(2 * s));
    var notes = ['Scale: FGP measurements'].concat(now.mixed ? ['Not all the fragments are at this scale'] : []);
    var out = document.createElement('canvas');
    out.width = drawn.width;
    out.height = drawn.height + pad * 2 + px + tick + notes.length * Math.round(px * 1.4);
    var ctx = out.getContext('2d'), y = drawn.height + pad;
    ctx.drawImage(drawn, 0, 0);
    ctx.fillStyle = '#303030';
    ctx.textAlign = 'left';
    ctx.textBaseline = 'top';
    ctx.direction = 'ltr';
    ctx.font = px + 'px Arial, sans-serif';
    ctx.fillText(lengthText(bar.mm, { cm: 'cm', mm: 'mm' }), pad, y);
    y += px + Math.round(px * 0.2);
    ctx.fillRect(pad, y, pen, tick);
    ctx.fillRect(pad + bar.px - pen, y, pen, tick);
    ctx.fillRect(pad, y + tick - pen, bar.px, pen);
    y += tick;
    ctx.font = Math.round(12 * s) + 'px Arial, sans-serif';
    notes.forEach(function (text) { y += Math.round(px * 0.3); ctx.fillText(text, pad, y); y += px; });
    return out;
  }

  // For the picture the website draws where the browser may not (web/pages/puzzle.py): it takes every
  // picture to be 800 pixels wide, so with one that is not there is no scale to give.
  function forServer() {
    var now = watched && watched === pc.canvas ? look() : {};
    var usual = fragments().every(function (o) { var el = o.getElement(); return alike(el.naturalWidth || el.width, 800, SAME); });
    return now.perMm && usual ? { per_mm: now.perMm, mixed: now.mixed } : null;
  }

  pc.trueSize = { placed: placed, swapped: swapped, withBar: withBar, forServer: forServer, look: look, restore: restore, undo: takeBack,
                  open: open, same: turn };
})();
