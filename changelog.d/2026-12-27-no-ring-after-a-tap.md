## [Unreleased] -- No green frame after a tap on a phone (web, branch `claude/phone-tap-no-focus-ring`)

### Fixed

- **A tap on a phone no longer leaves a green frame** around a button, a menu, a list row or a tick box, in any theme. It was the
  keyboard's focus ring: when a finger is lifted the framework moves the focus by script, and the browser counts that as
  the keyboard's. `web/static/js/shortcuts.js` marks the page while the last thing used was a finger or a pen, and
  `common.css` draws no ring then; Tab, the arrows, Home, End and the page keys bring it back
  (`tests/test_touch_focus_ring_browser.py`, with the framework's own controls).
