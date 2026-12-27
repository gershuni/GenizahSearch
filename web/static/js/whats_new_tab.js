/* What's New put aside: the small tab a tour's card shrinks to (web/static/js/whats_new_tour.js).
 *
 * It stays while the reader goes on, on every page of this browser tab, and leads back to the stop it
 * was put aside at. Only a page whose browser tab has one loads this (web/components/whats_new_tour.py),
 * and a tour's own page, which draws it itself.
 */
(function () {
  'use strict';
  if (window.gsTourTab) return;
  var KEY = 'gs-tour-later';

  function make(tag, className, text) {
    var el = document.createElement(tag);
    el.className = className;
    el.textContent = text;
    return el;
  }

  /* *later*: {key, href, words: {he: {text, name, close}, en: ...}}, as the page it is on may be in the other
   * language. The tab; *open* and *close* are what its two parts do. */
  window.gsTourTab = function (later, open, close) {
    var lang = /^he/i.test(document.documentElement.lang) ? 'he' : 'en', words = later.words[lang];
    var tab = make('div', 'gs-tour-tab print-hide', '');
    var back = make('a', 'gs-tour-tab-open', words.text);
    var address = new URL(later.href, window.location.origin);
    if (address.searchParams.has('lang')) address.searchParams.set('lang', lang);
    back.href = address.href;
    back.setAttribute('aria-label', words.name);
    back.title = words.name;
    if (open) back.addEventListener('click', function (e) { e.preventDefault(); open(); });
    var shut = make('button', 'gs-tour-tab-close', '\u2715');
    shut.type = 'button';
    shut.setAttribute('aria-label', words.close);
    shut.title = words.close;
    shut.addEventListener('click', close);
    tab.appendChild(back);
    tab.appendChild(shut);
    document.body.appendChild(tab);
    document.body.classList.add('gs-tour-on');
    document.documentElement.style.setProperty('--gs-tour-room', (tab.offsetHeight + 12) + 'px');
    return tab;
  };

  // --- on a page that is not a tour's ----------------------------------------------------------
  var drawn = null;
  function draw() {
    var later = null;
    try { later = JSON.parse(sessionStorage.getItem(KEY)); } catch (e) { /* no storage */ }
    if (drawn) drawn.remove();
    drawn = null;
    if (!later || document.getElementById('gs-tour-data')) return;
    drawn = window.gsTourTab(later, null, function () {
      try { sessionStorage.removeItem(KEY); } catch (e) { /* no storage */ }
      drawn.remove();
      drawn = null;
      document.body.classList.remove('gs-tour-on');
      document.documentElement.style.removeProperty('--gs-tour-room');
      if (window.posthog && window.posthog.capture) window.posthog.capture('whats_new_step', { key: later.key, action: 'end' });
    });
  }
  // A tour's script has run by then, and there is nothing put aside while its card is up.
  if (document.readyState === 'loading') window.addEventListener('DOMContentLoaded', draw);
  else draw();
  window.addEventListener('pageshow', function (e) { if (e.persisted) draw(); });   // back to a page kept as it was
})();
