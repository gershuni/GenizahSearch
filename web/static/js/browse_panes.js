// Browse's three panes -- the image, what is known of the manuscript (Info) and the text -- and the
// switch that shows and hides each. Styles and markup: web/components/info_pane.py; the page's side:
// web/pages/browse_info.py. The sums (decide, press, hide) are run by tests/test_browse_panes.py.
//
// What is in sight is on <html data-browse-panes="image text">, which outlives the page's rebuilds (every
// page turned draws the panes again); so do the pane's tab, what was opened in it, its filter and its place.
(function () {
  'use strict';
  var ORDER = ['image', 'info', 'text'];
  // Three panes beside each other need this much room (px); with less, Info has the image's place.
  var THREE = 930;
  // Two need this much; with less they are one above the other.
  var TWO = 640;

  function has(list, part) { return list.indexOf(part) >= 0; }

  // What is in sight, in order. asked: {image, info, text}; view: a phone's one pane; at: {room, phone,
  // image: the page has one, editing}. One pane at least: the text, if no other.
  function decide(asked, view, at) {
    if (at.phone) {
      if (at.editing) return at.image ? ['image', 'text'] : ['text'];
      return [view === 'image' && !at.image ? 'text' : view];
    }
    var shown = ORDER.filter(function (part) { return asked[part] && (part !== 'image' || at.image); });
    if (at.editing && !has(shown, 'text')) shown.push('text');
    if (!shown.length) return ['text'];
    return shown.length === 3 && at.room < THREE ? ['info', 'text'] : shown;
  }

  // The switch pressed: {asked, view} after it. The pane pressed is shown if it was not in sight, else hidden.
  // The image asked for where there is no room for three takes its place back from Info.
  function press(part, asked, view, at) {
    if (at.phone) return { asked: part === 'info' ? with_(asked, 'info', true) : asked, view: part };
    if (has(decide(asked, view, at), part)) return hide(part, asked, view, at);
    var next = with_(asked, part, true);
    if (part === 'image' && !has(decide(next, view, at), 'image')) next.info = false;
    return { asked: next, view: view };
  }

  function hide(part, asked, view, at) {
    if (at.phone) return { asked: asked, view: 'text' };
    var next = with_(asked, part, false);
    if (!has(decide(next, view, at), 'text') || next.text) return { asked: next, view: view };
    return { asked: with_(next, 'text', true), view: view };
  }

  function with_(asked, part, on) {
    var next = { image: !!asked.image, info: !!asked.info, text: !!asked.text };
    next[part] = on;
    return next;
  }

  if (typeof module !== 'undefined' && module.exports) {
    module.exports = { decide: decide, press: press, hide: hide, THREE: THREE, TWO: TWO };
    return;
  }

  var root = document.documentElement, start = window.browsePanesStart || {};
  var asked = { image: true, info: !!start.info, text: true }, view = start.text ? 'text' : 'image';
  var pane = { of: '', tab: 'brief', open: {}, needle: {}, at: {} };
  var phone = window.matchMedia('(max-width: 640px)');

  function around() {
    var panels = document.querySelector('.viewer-panels'), main = document.querySelector('.main-content');
    return {
      room: (main ? main.clientWidth : window.innerWidth) - 16, phone: phone.matches,
      image: !panels || !!panels.querySelector(':scope > .browse-image-card'),
      editing: !!(panels && panels.classList.contains('is-editing')),
    };
  }

  function set(name, value) { if (root.getAttribute(name) !== value) root.setAttribute(name, value); }

  function draw() {
    var at = around(), shown = decide(asked, view, at);
    set('data-browse-panes', shown.join(' '));
    set('data-browse-asked', ORDER.filter(function (part) { return asked[part]; }).join(' '));
    set('data-browse-side', at.room >= TWO ? 'yes' : 'no');
    document.querySelectorAll('.browse-pane-opt').forEach(function (button) {
      var part = button.dataset.pane;
      button.setAttribute('aria-pressed', has(shown, part) ? 'true' : 'false');
      button.hidden = part === 'image' && !at.image;
    });
  }

  function take(next) {
    var opened = next.asked.info !== asked.info;
    asked = next.asked;
    view = next.view;
    draw();
    if (opened && typeof emitEvent === 'function') {
      emitEvent('browse_info', { does: 'open', on: asked.info, keep: !phone.matches });
    }
  }

  window.browsePanes = {
    press: function (part) { take(press(part, asked, view, around())); },
    hide: function (part) { take(hide(part, asked, view, around())); },
    show: function (part) {
      if (!has(decide(asked, view, around()), part)) take(press(part, asked, view, around()));
    },
  };

  // -- the Info pane ------------------------------------------------------------------------------------

  function find(box, of) { return [].slice.call(box.querySelectorAll(of)); }

  function showTab(box, tab) {
    if (!box.querySelector('[data-page="' + tab + '"]')) tab = 'brief';
    pane.tab = tab;
    find(box, '[role="tab"]').forEach(function (one) {
      var on = one.dataset.tab === tab;
      one.setAttribute('aria-selected', on ? 'true' : 'false');
      one.tabIndex = on ? 0 : -1;
    });
    find(box, '[data-page]').forEach(function (one) { one.hidden = one.dataset.page !== tab; });
    var body = box.querySelector('.gi-body');
    if (body) body.scrollTop = pane.at[tab] || 0;
  }

  // Every word typed is in the row. A catalogue's own name counts for each of its records.
  function filter(page) {
    var box = page.querySelector('input'), words = box ? box.value.toLowerCase().split(/\s+/).filter(Boolean) : [];
    pane.needle[page.dataset.page] = box ? box.value : '';
    var any = false;
    find(page, '.gi-group').forEach(function (group) {
      var name = (group.dataset.find || '').toLowerCase(), left = 0;
      find(group, '.gi-item').forEach(function (item) {
        if (item._said === undefined) item._said = (item.dataset.find || item.textContent).toLowerCase();
        var there = words.every(function (word) { return has(name, word) || has(item._said, word); });
        item.hidden = !there;
        if (there) left += 1;
      });
      group.hidden = !left;
      any = any || left > 0;
      var count = group.querySelector('.gi-count');
      if (count) count.textContent = '(' + left + ')';
      settle(group, words.length > 0);
    });
    var none = page.querySelector('.gi-none');
    if (none) none.hidden = any;
  }

  // Open as the reader left it, or as it was drawn; while something is looked for, open.
  function settle(row, looking) {
    if (row.dataset.drawn === undefined) row.dataset.drawn = row.open ? 'yes' : 'no';
    var left = pane.open[row.dataset.key];
    row.open = looking || (left === undefined ? row.dataset.drawn === 'yes' : left);
  }

  function copied(page) {
    var rows = find(page, '.gi-item').filter(function (one) { return !one.hidden; });
    if (rows.length && rows[0].dataset.copy !== undefined) {
      return rows.map(function (one) { return one.dataset.copy; }).join('\n');
    }
    return find(page, '.gi-group').filter(function (one) { return !one.hidden; }).map(function (group) {
      var lines = [group.dataset.find];
      find(group, '.gi-item').forEach(function (item) {
        if (!item.hidden) find(item, '.gi-line, .gi-field').forEach(function (one) { lines.push(said(one)); });
      });
      return lines.join('\n');
    }).join('\n\n');
  }

  function said(element) {
    var copy = element.cloneNode(true);
    find(copy, '[hidden], .gi-act').forEach(function (one) { one.remove(); });
    find(copy, 'br').forEach(function (one) { one.replaceWith('\n'); });
    var label = copy.querySelector('.gi-label'), value = copy.querySelector('.gi-value');
    return (label ? label.textContent.trim() + ': ' + value.textContent : copy.textContent).trim();
  }

  function pressed(button) {
    var box = button.closest('.gi'), does = button.dataset.do, page = button.closest('[data-page]');
    if (does === 'tab') showTab(box, button.dataset.tab);
    else if (does === 'swap') find(button.closest('.gi-swap'), '[data-way]').forEach(function (one) { one.hidden = !one.hidden; });
    else if (does === 'more') {
      var cut = button.closest('.gi-long'), open = cut.classList.toggle('is-open');
      pane.open[cut.dataset.key] = open;
      button.textContent = open ? button.dataset.less : button.dataset.more;
    } else if (does === 'clear') {
      page.querySelector('input').value = '';
      filter(page);
      page.querySelector('input').focus();
    } else if (does === 'copy') {
      var tell = function (ok) { emitEvent('browse_info', { does: 'copied', ok: ok }); };
      window.gsCopyText(copied(page)).then(tell);   // web/clipboard.py
    } else emitEvent('browse_info', { does: does, which: button.dataset.which || '' });
  }

  function restore(box) {
    box._ready = true;
    if (pane.of !== box.dataset.of) pane = { of: box.dataset.of, tab: pane.tab, open: {}, needle: {}, at: {} };
    find(box, 'details').forEach(function (one) { settle(one, false); });
    find(box, '.gi-long').forEach(function (cut) {
      var button = cut.querySelector('[data-do="more"]'), text = cut.querySelector('.gi-cut');
      if (pane.open[cut.dataset.key]) {
        cut.classList.add('is-open');
        button.textContent = button.dataset.less;
      }
      button.hidden = !text;
    });
    find(box, '[data-page]').forEach(function (page) {
      var input = page.querySelector('input');
      if (input && pane.needle[page.dataset.page]) {
        input.value = pane.needle[page.dataset.page];
        filter(page);
      }
    });
    showTab(box, pane.tab);
  }

  document.addEventListener('click', function (event) {
    var button = event.target.closest && event.target.closest('.browse-pane-opt, .gi [data-do]');
    if (!button) return;
    event.preventDefault();          // a button inside a row's own line does not open the row
    if (button.dataset.pane) window.browsePanes.press(button.dataset.pane);
    else pressed(button);
  });
  document.addEventListener('input', function (event) {
    if (event.target.matches && event.target.matches('.gi-tools input')) filter(event.target.closest('[data-page]'));
  });
  document.addEventListener('keydown', function (event) {
    var tab = event.target.closest && event.target.closest('.gi [role="tab"]');
    if (!tab || (event.key !== 'ArrowLeft' && event.key !== 'ArrowRight')) return;
    event.preventDefault();
    event.stopPropagation();         // the page's own arrows turn the page
    var tabs = find(tab.closest('.gi'), '[role="tab"]');
    var by = (event.key === 'ArrowRight') === (getComputedStyle(tab).direction !== 'rtl') ? 1 : -1;
    var next = tabs[(tabs.indexOf(tab) + by + tabs.length) % tabs.length];
    showTab(tab.closest('.gi'), next.dataset.tab);
    next.focus();
  }, true);
  document.addEventListener('toggle', function (event) {
    var row = event.target;
    if (!row.matches || !row.matches('.gi details')) return;
    if (row._pressed) pane.open[row.dataset.key] = row.open;     // the reader's doing, not the filter's
    row._pressed = false;
  }, true);
  document.addEventListener('click', function (event) {
    var line = event.target.closest && event.target.closest('.gi summary');
    if (line && !event.target.closest('[data-do], a')) line.parentElement._pressed = true;
  }, true);
  document.addEventListener('scroll', function (event) {
    if (event.target.classList && event.target.classList.contains('gi-body')) pane.at[pane.tab] = event.target.scrollTop;
  }, true);

  var panels = null, waiting = false;
  function look() {
    waiting = false;
    var now = document.querySelector('.viewer-panels'), box = document.querySelector('.gi');
    var marked = document.querySelector('.browse-pane-opt:not([aria-pressed])');
    if (now !== panels || marked) { panels = now; draw(); }
    if (box && !box._ready) restore(box);
  }
  function soon() { if (!waiting) { waiting = true; setTimeout(look, 0); } }
  new MutationObserver(soon).observe(root, { childList: true, subtree: true });
  window.addEventListener('resize', draw);
  if (phone.addEventListener) phone.addEventListener('change', draw);
  if (window.ResizeObserver) {
    new ResizeObserver(draw).observe(document.body || root);
  }
  draw();
})();
