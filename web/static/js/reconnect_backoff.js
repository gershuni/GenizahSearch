/* Reconnect backoff (inlined into <head> on every page, so kept short; the why is in
 * web/reconnect_backoff.py). Runs before socket.io: an accessor on window.io wraps
 * io(url, opts), and the socket's `on` delays NiceGUI's RELOAD for "Implicit handshake
 * failed" / a later "timeout" by base * 2^n, jittered, n per tab in sessionStorage; a
 * hidden tab waits to be viewed. NiceGUI's first "timeout" is its switch to polling, not
 * a reload: it passes at once. A handshake refusal is never dropped; a reconnect cancels
 * a pending "timeout" reload. Every other error passes through.
 * Wake: a tab viewed again, or a network that is back, with the connection lost retries at
 * once, where socket.io would first wait out its 1-5 s schedule; and the "Connection lost"
 * notice that came up while nobody was looking starts its delay (common.css) over.
 * Tests: tests/test_reconnect_backoff.py (a Node vm harness over this file). */
(function () {
  'use strict';
  if (window.__gsReconnectBackoff) return;  // installed once per page
  window.__gsReconnectBackoff = true;

  var cfg = window.GS_RECONNECT || {};
  var BASE_MS = cfg.base_ms > 0 ? cfg.base_ms : 1500;
  var CAP_MS = cfg.cap_ms > 0 ? cfg.cap_ms : 60000;
  var DELAY_MAX_MS = cfg.delay_max_ms > 0 ? cfg.delay_max_ms : 0;  // 0: socket.io's own schedule
  var STABLE_MS = 60000;   // a connection up this long ends the run of reloads
  var WAKE = cfg.wake !== false;
  var WAKE_REST_MS = 2000; // at most one wake in this long: a slow attempt is not cut short twice
  var KEY = 'gs_reload_n', N_MAX = 30;
  var IHF = 'Implicit handshake failed';
  var memoryN = 0;         // used when sessionStorage is unavailable (private mode, blocked storage)

  function readN() {
    try {
      var n = parseInt(window.sessionStorage.getItem(KEY), 10);
      return n > 0 ? Math.min(n, N_MAX) : 0;
    } catch (e) {
      return memoryN;
    }
  }

  function writeN(n) {
    memoryN = n;
    try { window.sessionStorage.setItem(KEY, String(n)); } catch (e) { /* memory only */ }
  }

  function whenVisible(fn) {
    if (!document.hidden) { fn(); return; }
    var once = function () {
      if (document.hidden) return;
      document.removeEventListener('visibilitychange', once);
      fn();
    };
    document.addEventListener('visibilitychange', once);
  }

  // NiceGUI's own rule (nicegui.js usePollingFallback): its first "timeout" switches a
  // websocket-first page to polling instead of reloading.
  function hasPollingFallback(opts) {
    var t = opts && opts.transports;
    return !!(t && t.length && t[0] === 'websocket' && t.indexOf('polling') >= 0);
  }

  // One connect_error listener: its own fallback and its own pending reload, so a second
  // listener can never take a deferred error from another.
  function deferring(socket, handler, fallback) {
    var pending = null;  // {err, timer, cancelled}: the one reload this listener has scheduled

    function schedule(err) {
      if (pending) {  // never drop an error: a refusal (the socket is gone) wins over a timeout
        if (err.message === IHF) pending.err = err;
        return;
      }
      var n = readN();
      writeN(n + 1);
      // The cap bounds the exponential; the jitter spreads around it, so the longest
      // wait is 1.5 x cap and no two tabs share a cadence even there.
      var delay = Math.round(Math.min(CAP_MS, BASE_MS * Math.pow(2, n)) * (0.5 + Math.random()));
      try {
        if (window.posthog && typeof window.posthog.capture === 'function') {
          window.posthog.capture('reload_scheduled', {
            reason: err.message, attempt: n + 1, delay_ms: delay, hidden: !!document.hidden,
          });
        }
      } catch (e) { /* analytics must not stop the reload */ }
      var p = pending = {err: err, timer: null, cancelled: false};
      whenVisible(function () {
        if (p.cancelled) return;
        p.timer = setTimeout(function () {
          whenVisible(function () {
            if (p.cancelled) return;
            pending = null;
            handler.call(socket, p.err);
          });
        }, delay);
      });
    }

    return {
      listener: function (err) {
        var msg = err && err.message;
        if (msg === 'timeout' && fallback) {
          fallback = false;  // the switch to polling: NiceGUI does not reload on this one
          return handler.apply(this, arguments);
        }
        if (msg === 'timeout' || msg === IHF) return schedule(err);
        return handler.apply(this, arguments);
      },
      reconnected: function () {  // a pending timeout reload is moot; a refusal still reloads
        if (pending && pending.err.message === 'timeout') {
          pending.cancelled = true;
          clearTimeout(pending.timer);
          pending = null;
        }
      },
    };
  }

  // The connection is lost and the visitor is back, or the network is: retry NOW. disconnect()
  // ends socket.io's schedule (and an attempt left hanging), connect() opens at once, and an open
  // that fails goes back to that schedule. NiceGUI syncs next_message_id on socket.io's
  // reconnect_attempt, which an open made here does not emit, so it is synced here. Never for a
  // socket that has not been connected yet, nor after a refused handshake: that socket is gone
  // and the page is waiting to reload.
  function waker(socket, state) {
    var resting = false;
    return function () {
      var nav = window.navigator;
      if (document.hidden || (nav && nav.onLine === false)) return;
      if (!state.lost || state.refused || socket.connected || resting) return;
      resting = true;
      setTimeout(function () { resting = false; }, WAKE_REST_MS);
      try {
        if (window.nextMessageId !== undefined) socket.io.opts.query.next_message_id = window.nextMessageId;
      } catch (e) { /* no query to sync */ }
      socket.disconnect();
      socket.connect();
    };
  }

  // NiceGUI's notice (#popup) is up from the moment the socket drops, so a visitor returning to
  // the tab met it before the retry above could take it down. Hidden and shown again, its delay
  // starts over: it appears only if the page is still disconnected after it.
  function rearmNotice() {
    var p = document.getElementById('popup');
    if (!p || p.getAttribute('aria-hidden') !== 'false') return;
    p.setAttribute('aria-hidden', 'true');
    void window.getComputedStyle(p).opacity;  // the hide is computed before the notice is shown again
    p.setAttribute('aria-hidden', 'false');
  }

  function wrapSocket(socket, fallback) {
    if (!socket || typeof socket.on !== 'function') return socket;
    var on = socket.on;
    var listeners = [];
    var state = {lost: false, refused: false};  // lost: was connected, is not now
    socket.on = function (event, handler) {
      if (event !== 'connect_error' || typeof handler !== 'function') return on.apply(this, arguments);
      var d = deferring(this, handler, fallback);
      listeners.push(d);
      return on.call(this, event, d.listener);
    };
    // A connection that stays up STABLE_MS ends the run: the next reload starts from base again.
    var stable = null;
    on.call(socket, 'connect', function () {
      state.lost = false;
      for (var i = 0; i < listeners.length; i++) listeners[i].reconnected();
      clearTimeout(stable);
      stable = setTimeout(function () { writeN(0); }, STABLE_MS);
    });
    var dropped = function () { clearTimeout(stable); stable = null; };
    on.call(socket, 'disconnect', function () { state.lost = true; dropped(); });
    on.call(socket, 'connect_error', function (err) {
      if (err && err.message === IHF) state.refused = true;
      dropped();
    });
    if (WAKE) {
      var wake = waker(socket, state);
      document.addEventListener('visibilitychange', function () {
        if (document.hidden) return;
        try { rearmNotice(); } catch (e) { /* the notice is NiceGUI's: the retry does not depend on it */ }
        wake();
      });
      if (typeof window.addEventListener === 'function') window.addEventListener('online', wake);
    }
    return socket;
  }

  function install(io) {
    if (typeof io !== 'function' || io.__gsWrapped) return io;
    var wrapped = function (url, opts) {
      if (url && typeof url === 'object') { opts = url; url = undefined; }  // io(opts) form
      var merged = {};
      if (DELAY_MAX_MS) merged.reconnectionDelayMax = DELAY_MAX_MS;  // only when configured
      for (var k in (opts || {})) merged[k] = opts[k];  // the caller's keys win
      // Read BEFORE io(): socket.io turns the transport names in its options into
      // transport classes, in place, so afterwards there is no 'websocket' to find.
      var fallback = hasPollingFallback(merged);
      return wrapSocket(io.call(this, url, merged), fallback);
    };
    for (var name in io) wrapped[name] = io[name];  // Manager, Socket, connect, protocol, ...
    wrapped.__gsWrapped = true;
    return wrapped;
  }

  var current = install(window.io);
  try {
    Object.defineProperty(window, 'io', {
      configurable: true, enumerable: true,
      get: function () { return current; },
      set: function (value) { current = install(value); },  // socket.io.min.js: globalThis.io = ...
    });
  } catch (e) { /* io already a fixed property: nothing to intercept */ }
})();
