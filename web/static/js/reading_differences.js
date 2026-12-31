/* Browse: the words of the automatic reading on show that no other reading of the page has, marked, and
 * the others on a press.
 *
 * window.readingDifferences.show(payload): web/components/reading_differences.py, which says what the
 * payload holds (the words are chosen in shared/reading_differences.py; the desktop's side is
 * desktop/reading_differences.py). Nothing is added to the text: a word is underlined with a CSS highlight
 * over a Range, and the space where the others have one more word is tinted. Finding a word in the text, and
 * under the pointer, is word_positions.js's, without which nothing is shown here.
 *
 * A press also does what it did before: it marks the word's place on the image and, with the dictionaries on,
 * looks the word up. The readings, with the word cut from the image, stand on one line at the foot of the text
 * pane (``_line`` makes its element), which gives it the room: nothing of the text is covered.
 *
 * Fail closed: the text on the page must have the payload's lines.
 */
(function () {
  'use strict';
  var PANE = '.browse-print-text-body', LINE = '.reading-differences-line', DICTIONARY = '.gs-blau-popover';
  var WORD = 'reading-differs', GAP = 'reading-lacks', CHOSEN = 'reading-chosen';

  // How far the window scrolls to bring a word in sight, clear of the bars at its top and foot: 0 when it is.
  function into(word, view) {
    return word.top < 80 || word.bottom > view.height - 110 ? word.top - view.height / 3 : 0;
  }

  // The marked word to open from the keyboard: the one at the word pressed or walked to, else the next one.
  function from(marks, at) {
    if (!at) return 0;
    for (var i = 0; i < marks.length; i++) {
      if (marks[i].line > at.line || (marks[i].line === at.line && marks[i].e > at.s)) return i;
    }
    return 0;
  }

  if (typeof module !== 'undefined' && module.exports) module.exports = { into: into, from: from };
  if (typeof document === 'undefined') return;

  var S = { data: null, on: false, pane: null, text: null, marks: [], at: -1, watch: null, wait: null, back: null, size: null, sized: null, gone: null };
  var places = function () { return window.wordPositions || {}; };

  function paint() {
    var drawn = { };
    drawn[WORD] = []; drawn[GAP] = [];
    if (S.on && S.text) S.marks.forEach(function (m) {
      var range = places().rangeIn(S.text.lines, m);
      if (range) drawn[m.missing ? GAP : WORD].push(range);
    });
    [WORD, GAP].forEach(function (name) {
      if (drawn[name].length) CSS.highlights.set(name, new Highlight(...drawn[name]));
      else CSS.highlights.delete(name);
    });
    var chosen = S.on && S.text && S.at >= 0 && places().rangeIn(S.text.lines, S.marks[S.at]);
    if (chosen) CSS.highlights.set(CHOSEN, new Highlight(chosen)); else CSS.highlights.delete(CHOSEN);
  }

  function lineOf() { return document.querySelector(LINE); }

  // The text as it stands in the pane, when it is the one the payload is for.
  function read() {
    var got = places().textLines(S.pane), want = S.data.lines;
    S.text = got.lines.length === want.length && want.every(function (n, i) { return got.lines[i].length === n; }) ? got : null;
    document.documentElement.toggleAttribute('data-reading-differences', !!S.text);
    if (!S.text) close();
    paint();
  }

  function rectOf(i) {
    var range = S.text && S.marks[i] && places().rangeIn(S.text.lines, S.marks[i]);
    return range ? range.getBoundingClientRect() : null;
  }

  function scroller() {
    var kind = '.q-scrollarea__container';
    return S.pane.querySelector(kind) || S.pane.closest(kind) || S.pane;
  }

  function make(tag, className, text) {
    var el = document.createElement(tag);
    if (className) el.className = className;
    if (text) el.textContent = text;
    return el;
  }

  function button(label, sign, press, icon) {
    var el = make('button', '', icon ? '' : sign);
    el.type = 'button';
    el.setAttribute('aria-label', label);
    el.title = label;
    if (icon) el.append(make('i', 'material-icons notranslate', sign));
    el.addEventListener('click', press);
    return el;
  }

  function draw(line) {
    var say = S.data.say, rows = make('dl'), walks = make('span', 'is-walk'), tools = make('span', 'is-tools'), foot = make('span', 'is-foot'),
        count = make('span', '', (S.at + 1) + ' / ' + S.marks.length), credit = make('small', '', say.credit),
        image = places().cut && places().cut(S.marks[S.at], 62, window.innerWidth < 641 ? 120 : 168);
    S.marks[S.at].rows.forEach(function (row) {
      var each = make('div'), name = make('dt', '', row[0]), word = make('dd', row[1] ? 'is-none' : '', row[1]);
      if (!row[1]) {
        word.dir = 'rtl';
        word.setAttribute('translate', 'no');
        row[2].forEach(function (part) { word.append(part[1] ? make('b', '', part[0]) : part[0]); });
      }
      name.setAttribute('translate', 'no');
      each.append(name, word);
      rows.append(each);
    });
    count.dir = 'ltr';
    count.style.minWidth = 2 * String(S.marks.length).length + 3 + 'ch';        // the arrows stay where they are
    credit.hidden = true;
    // the two signs turn round by themselves in right-to-left text
    walks.append(button(say.previous, '\u2039', function () { walk(-1); }),
                 count,
                 button(say.next, '\u203a', function () { walk(1); }));
    tools.append(button(say.about, 'info', function () { credit.hidden = !credit.hidden; room(); }, true),
                 button(say.off, 'visibility_off', turnOff, true),
                 button(say.close, 'close', close, true));
    foot.append(walks, tools);
    line.replaceChildren(...(image ? [image] : []), rows, foot);
    line.prepend(credit);
  }

  // The switch over the text turns the marks off, and the choice is kept.
  function turnOff() {
    var control = document.querySelector('.reading-differences-switch');
    if (control) control.click();
    S.on = false;
    close();
    paint();
  }

  // The text gives the line its room, and the line keeps clear of the button that stands in the window's corner
  // (How to cite). Where the dictionary stands at the window's foot (a narrow window), the line stands over it.
  function room() {
    var line = lineOf(), dictionary = document.querySelector(DICTIONARY), its = dictionary && dictionary.getBoundingClientRect();
    if (!line || !S.pane) return;
    S.pane.style.setProperty('--reading-line', line.hidden ? '0px' : line.offsetHeight + 'px');
    line.style.bottom = its && its.width && its.bottom > window.innerHeight - 8 && its.top > 0 ? window.innerHeight - its.top + 'px' : '';
    var chip = document.querySelector('.citation-chip'), corner = chip && chip.getBoundingClientRect(), box = line.getBoundingClientRect();
    line.style.setProperty('--reading-corner', corner && corner.width && box.width && corner.left < box.right && corner.right > box.left
      ? box.right - corner.left + 'px' : '0px');
    if (S.sized === dictionary) return;
    if (S.size) S.size.disconnect();
    S.sized = dictionary; S.size = null;
    if (dictionary && window.ResizeObserver) { S.size = new ResizeObserver(function () { if (S.at >= 0) room(); }); S.size.observe(dictionary); }
  }

  // The word in sight in its pane, which the line has made shorter; on a phone the page scrolls, and the line
  // lies over its foot.
  function bring(i) {
    var pane = scroller(), seen = pane.getBoundingClientRect(), word = rectOf(i);
    if (word && (word.top < seen.top + 8 || word.bottom > seen.bottom - 8)) pane.scrollTop += word.top - seen.top - seen.height / 3;
    var over = rectOf(i).bottom + 8 - lineOf().getBoundingClientRect().top;
    if (over > 0) window.scrollBy({ top: over, behavior: 'instant' });
  }

  function open(i, focus) {
    var line = lineOf();
    if (!line) return;
    var held = line.contains(document.activeElement) ? [].indexOf.call(line.querySelectorAll('button'), document.activeElement) : -1;
    S.at = i;
    line.setAttribute('role', 'region');
    line.setAttribute('aria-label', S.data.say.card);
    draw(line);
    line.hidden = false;
    if (places().hold) { places().hold(S.marks[i]); places().unpeek(); }         // the line has the word's image
    if (!S.gone) {
      S.gone = new MutationObserver(function () { if (!S.pane || !S.pane.isConnected) close(); else room(); });     // another page
      S.gone.observe(document.body, { childList: true, subtree: true });
    }
    room();
    bring(i);
    paint();
    if (focus || held >= 0) line.querySelectorAll('button')[held >= 0 ? held : 1].focus({ preventScroll: true });
  }

  function close() {
    var line = lineOf(), back = S.back, was = S.at;
    S.at = -1; S.back = null;
    if (S.size) S.size.disconnect();
    if (S.gone) S.gone.disconnect();
    S.size = S.sized = S.gone = null;
    if (window.CSS && CSS.highlights) CSS.highlights.delete(CHOSEN);
    if (was >= 0 && places().hold) places().hold(null);
    if (S.pane) S.pane.style.removeProperty('--reading-line');
    if (!line || was < 0) return;
    var held = line.contains(document.activeElement);
    line.hidden = true;
    line.replaceChildren();
    if (held && back && back.isConnected) back.focus({ preventScroll: true });
  }

  function walk(by) {
    var i = (S.at + by + S.marks.length) % S.marks.length;
    if (!rectOf(i)) return;
    bring(i);
    var rest = into(rectOf(i), { height: window.innerHeight });
    if (rest) window.scrollBy({ top: rest, behavior: 'instant' });
    if (places().point) places().point(S.marks[i]);
    open(i, false);
  }

  function ready() { return !!(S.on && S.text && S.marks.length && S.pane.isConnected); }

  function under(event) { return places().markIn(S.text, S.marks, event.clientX, event.clientY); }

  var pressed = null;
  document.addEventListener('pointerdown', function (event) {
    // where: by the click the dictionary may have drawn the word anew
    pressed = [event.clientX, event.clientY, !!S.pane && S.pane.contains(event.target)];
  }, { passive: true, capture: true });
  document.addEventListener('click', function (event) {
    if (!ready() || !pressed || !pressed[2]) return;        // outside the text: the line stays
    if (Math.hypot(event.clientX - pressed[0], event.clientY - pressed[1]) > 6) return;
    if (String(window.getSelection && window.getSelection())) return;
    var i = under(event);
    // after the dictionary has wrapped the word
    if (i >= 0) setTimeout(function () { if (ready() && S.marks[i]) open(i, false); }, 0);
    else close();
  });
  document.addEventListener('pointermove', function (event) {
    if (S.pane && event.pointerType !== 'touch') S.pane.classList.toggle('is-on-difference', ready() && S.pane.contains(event.target) && under(event) >= 0);
  }, { passive: true });
  document.addEventListener('keydown', function (event) {
    if (event.key === 'Escape' && S.at >= 0) { close(); return; }
    if (event.key !== 'Enter' || !ready() || event.target !== S.pane || !S.pane.matches(':focus-visible')) return;
    S.back = S.pane;
    var i = from(S.marks, places().current && places().current()), back = S.back;
    S.at = i;
    walk(0);
    S.back = back;
    open(S.at, true);
    event.preventDefault();
  });
  window.addEventListener('resize', function () { if (S.at >= 0) room(); });

  function clear() {
    clearTimeout(S.wait);
    close();
    if (S.watch) S.watch.disconnect();
    if (S.pane) S.pane.classList.remove('is-on-difference');
    S.data = S.text = S.pane = S.watch = null; S.marks = [];
    document.documentElement.removeAttribute('data-reading-differences');
    if (window.CSS && CSS.highlights) { CSS.highlights.delete(WORD); CSS.highlights.delete(GAP); }
  }

  function show(payload, tries) {
    if (!(window.CSS && CSS.highlights && window.Highlight)) return;       // a browser that cannot mark them
    if (!tries) {
      clear();
      S.data = payload;
      S.marks = payload.words.map(function (w) { return { line: w[0], s: w[1], e: w[2], missing: !!w[3], rows: w[4] }; });
    }
    S.pane = document.querySelector(PANE);
    if (!S.pane || !places().textLines) {           // the page is still being drawn
      if ((tries || 0) < 20) S.wait = setTimeout(function () { show(payload, (tries || 0) + 1); }, 150);
      return;
    }
    S.watch = new MutationObserver(read);
    S.watch.observe(S.pane, { childList: true, subtree: true, characterData: true });
    read();
  }

  window.readingDifferences = {
    show: function (payload) { show(payload, 0); },
    clear: clear,
    setOn: function (on) { S.on = !!on; if (!on) close(); if (S.pane) paint(); }
  };
})();
