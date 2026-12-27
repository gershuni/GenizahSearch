/* A tag on a manuscript's image: the number of a gap (gap_tool.js), and what was measured (image_scale.js,
 * line_measure.js). It stands where it hides the least writing; the reader may drag it elsewhere, which is then a
 * place of the image, or close it, and then what it says is in the row under the image alone.
 *
 * Its look, and the box and the button it is made of: web/components/image_tag.py.
 */
(function () {
  'use strict';
  if (typeof window !== 'undefined' && window.imageTag) return;       // two tools of a page both bring it

  // ---- pure parts, as shared/image_tag.py has them. In pixels of the frame; a box is [left, top, right, bottom].

  var EDGE = 4;                     // a tag is never nearer to the frame's edge
  var RIGHT = 2, TOP = 4;           // the sides: 0 over the line, 1 under it, 2 past its right end, 3 past its left end,
                                    // 4 and 5 over and under it at the frame's edge

  function boxOf(points) {
    var x = points.map(function (p) { return p[0]; }), y = points.map(function (p) { return p[1]; });
    return [Math.min.apply(null, x), Math.min.apply(null, y), Math.max.apply(null, x), Math.max.apply(null, y)];
  }

  function common(a, b) {
    return Math.max(0, Math.min(a[2], b[2]) - Math.max(a[0], b[0])) * Math.max(0, Math.min(a[3], b[3]) - Math.max(a[1], b[1]));
  }

  function on(p, way, by) { return [p[0] + by * way[0], p[1] + by * way[1]]; }

  // The left end, the right end and the way between them, as the reader sees them.
  function toTheRight(ends) {
    var x = ends[1][0] - ends[0][0], y = ends[1][1] - ends[0][1], far = Math.hypot(x, y), way = far ? [x / far, y / far] : [1, 0];
    return way[0] > 0 || (way[0] === 0 && way[1] > 0) ? { a: ends[0], b: ends[1], way: way } : { a: ends[1], b: ends[0], way: [-way[0], -way[1]] };
  }

  // The line as it is drawn, *high* over it and under it: one box, or, where it slants, one for each part of it.
  function lineBoxes(ends, high) {
    var g = toTheRight(ends), up = [g.way[1], -g.way[0]], across = g.b[0] - g.a[0], down = g.b[1] - g.a[1], out = [];
    var parts = Math.max(1, Math.ceil(Math.min(Math.abs(across), Math.abs(down)) / (2 * high)));
    function at(n) { return [g.a[0] + across * n / parts, g.a[1] + down * n / parts]; }
    for (var n = 0; n < parts; n++) out.push(boxOf([on(at(n), up, high), on(at(n), up, -high), on(at(n + 1), up, high), on(at(n + 1), up, -high)]));
    return out;
  }

  function inSight(ends, high, frame) {
    return lineBoxes(ends, high).some(function (b) { return b[0] < frame[0] && b[1] < frame[1] && b[2] > 0 && b[3] > 0; });
  }

  // Where the tag of a line hides the least of the page's *words*, *far*: also at the frame's edge. *past*: how far from
  // the line's ends. *was*: the side it stands on now, which it leaves only for a clearly better one.
  function spot(ends, high, size, frame, words, was, past, far) {
    var g = toTheRight(ends), up = [g.way[1], -g.way[0]], middle = [(g.a[0] + g.b[0]) / 2, (g.a[1] + g.b[1]) / 2];
    var wide = size[0], tall = size[1], area = wide * tall, own = lineBoxes(ends, high);
    var off = high + 6 + Math.abs(up[0]) * wide / 2 + Math.abs(up[1]) * tall / 2, away = past + Math.abs(g.way[0]) * wide / 2 + Math.abs(g.way[1]) * tall / 2;
    var middles = [on(middle, up, off), on(middle, up, -off), on(g.b, g.way, away), on(g.a, g.way, -away)];
    if (far) middles.push([middle[0], 0], [middle[0], frame[1]]);
    var spots = middles.map(function (p) { return kept(p, size, frame); });
    var costs = spots.map(function (at, n) {
      var there = [at[0], at[1], at[0] + wide, at[1] + tall];
      function hides(sum, box) { return sum + common(there, box); }
      // beside the line are the words that are read with it; far from it the tag is not where the reader looks
      return words.reduce(hides, 0) + 3 * own.reduce(hides, 0) + (n < RIGHT ? 0 : n < TOP ? 0.25 : 0.35) * area;
    }), least = Math.min.apply(null, costs);
    var side = costs[was] <= least + 0.15 * area ? was : costs.findIndex(function (cost) { return cost <= least + 0.05 * area; });
    return { side: side, at: spots[side], cost: costs[side] };
  }

  // The top left corner of a tag with this middle, whole in the frame.
  function kept(middle, size, frame) {
    return [0, 1].map(function (i) { return Math.max(EDGE, Math.min(frame[i] - size[i] - EDGE, middle[i] - size[i] / 2)); });
  }

  if (typeof module !== 'undefined' && module.exports) module.exports = { lineBoxes: lineBoxes, inSight: inSight, tagSpot: spot };
  if (typeof document === 'undefined') return;

  // ---- the page ----

  // One tag. *at*: the middle the reader dragged it to, a place of the image, or null; *side*: where it stands by itself.
  function Tag() { this.anew(); }
  Tag.prototype.anew = function () { this.at = null; this.side = -1; this.apart = false; };
  // The tag *el* goes to its place beside the line between *ends*, drawn *high* to either side. *o*: {frame: its size,
  // toFrame: from a place of the image, words: the writing's boxes, past, far; parts: what it says has parts, which may
  // stand under one another (is-apart)}.
  Tag.prototype.put = function (el, ends, high, o) {
    var self = this;
    function size() { return [el.offsetWidth, el.offsetHeight]; }
    function found(apart) {
      if (o.parts) el.classList.toggle('is-apart', apart);
      return spot(ends, high, size(), o.frame, o.words, self.side, o.past || 6, !!o.far);
    }
    if (this.at) {
      if (o.parts) el.classList.toggle('is-apart', this.apart);
      var at = kept(o.toFrame(this.at), size(), o.frame);
    } else {
      var first = this.side < 0 && o.parts, now = found(first ? false : this.apart);
      if (first) {
        var other = found(true);
        this.apart = other.cost < 0.8 * now.cost;
        if (this.apart) now = other; else el.classList.remove('is-apart');
      }
      this.side = now.side;
      at = now.at;
    }
    el.style.left = at[0] + 'px'; el.style.top = at[1] + 'px';
  };

  // What it says, its parts (between dots) each in an element, for they may stand under one another.
  function say(span, text) {
    if (span.textContent === text) return;
    span.replaceChildren();
    text.split(' \u00b7 ').forEach(function (part, n) {
      if (n) { var dot = document.createElement('i'); dot.className = 'is-dot'; dot.textContent = ' \u00b7 '; span.appendChild(dot); }
      var one = document.createElement('b');
      one.textContent = part;
      span.appendChild(one);
    });
  }

  // From where it was taken hold of, to its middle.
  function grip(el, p) { return [el.offsetLeft + el.offsetWidth / 2 - p[0], el.offsetTop + el.offsetHeight / 2 - p[1]]; }

  // Whether the reader closed the tags of a tool, kept in this browser under *name*.
  function Closed(name) {
    this.on = false;
    try { this.on = window.localStorage.getItem(name) === 'off'; } catch (e) { /* refused */ }
    this.set = function (on) {
      this.on = on;
      try { if (on) window.localStorage.setItem(name, 'off'); else window.localStorage.removeItem(name); } catch (e) { /* refused: until the page is left */ }
    };
  }

  // The wheel over a tag is the image's, which is under it.
  document.addEventListener('wheel', function (event) {
    var tag = event.target.closest && event.target.closest('.image-tag'), frame = tag && tag.closest('.image-container'), img = frame && frame.querySelector('img');
    if (img && !img.dispatchEvent(new WheelEvent('wheel', event))) event.preventDefault();
  }, { passive: false });

  window.imageTag = { Tag: Tag, Closed: Closed, say: say, grip: grip, inSight: inSight, boxOf: boxOf };
})();
