## [Unreleased] -- The web server's own errors in PostHog error tracking (web, branch `claude/gifted-hamilton-a6d64c`)

Until now PostHog error tracking received only the browser's errors (posthog-js autocapture). The
web server's unhandled Python exceptions now arrive there too, as `$exception` events shaped like
posthog-python's (`$exception_list` with raw Python frames, `$exception_level`,
`$exception_handled`), marked `$exception_source=server` and `$lib=posthog-python` so a filter
tells them from browser errors.

- `web/error_tracking.py`, wired in `web/main.py` (`install`): an ASGI middleware just inside the
  request-timing one catches what escapes a page or an `/api/*` route (the mounted `/api` app
  included) and re-raises it unchanged; NiceGUI's `app.on_exception` covers UI handlers, timers
  and `background_tasks`; the asyncio loop's exception handler covers tasks whose exception
  nobody read; `threading.excepthook` covers dead threads. The previous handler and hook still run.
- Only through `shared/posthog_server.py`'s queue (`enqueue_event`), never a direct POST.
- Production only: `POSTHOG_API_KEY` set, and the process has answered a request under a public
  host name (a local run sees localhost, a machine name or a private address). Tests blank the
  key. `POSTHOG_SERVER_EXCEPTIONS=0` turns it off (`docs/guides/ENV_VARS.md`).
- Bounded: one event per fingerprint (type and innermost in-app line) per 10 minutes, the next
  carrying `suppressed_since_last`; at most 500 a UTC day, so under 16K a month against the
  100K free tier it shares with browser errors.
- Scrubbed: no request body, query string, header, cookie or user id is read; the message is cut
  to 500 characters with emails, tokens, secrets, URL queries, UUIDs and Hebrew/Arabic text
  replaced; file names are repository-relative; no local variables. Events go under the fixed
  id `web-server` with no person profile. The privacy policy says so.
- `/_internal/error-check` fails on purpose (an `ErrorTrackingCheck` issue), behind the same
  `X-Memstat-Secret` gate as `/_internal/memstat` (503 without `MEMSTAT_SECRET`, 401 with a wrong
  one), so a deploy can be checked end to end.
- Deploy: code only. After deploy, see the PR for how to check a forced error arrives.
