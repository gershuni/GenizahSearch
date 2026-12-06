"""``GET``/``HEAD /healthz``: whether this process is ready to serve, for deploy.sh's wait.

``systemctl is-active`` is true as soon as the process exists, before the engine has opened the
search index, so a deploy that trusted it recorded revisions that could not yet serve a search.
deploy.sh polls this route on localhost after the restart and records the running revision only on
a 200.

Ready means all of the required checks below, each a read of an attribute already in memory (no
file, database or network access, no lock), so the route is cheap enough to poll:

- ``engine``: ``web.main.initialize_engine`` finished and its synchronous part succeeded
  (catalogue, lab and variant settings, search engine, indexer, the editions beside the engine
  when switched on, the research worker queue started).
- ``search_index``: the search engine has an open index. ``SearchEngine.reload_index`` only logs
  when ``Genizah_Index/tantivy_db`` is missing or will not open, and the process would otherwise
  serve with no index. Read live, so an index closed later shows here.
- ``catalogue``: libraries.csv is fully loaded (``MetadataManager.catalogue_loaded()``).
  ``initialize_engine`` starts that load in the background and does not wait for it; until it has
  read the whole file, Catalog Browse and the catalogue criteria refuse (``corpus_sys_ids`` raises
  ``FilterUnavailable``). While it is still loading the answer is ``starting``; once the load has
  ended without reading the file (``_csv_bank_done`` set, nothing loaded) it is ``unavailable``.

The sidecar databases are deliberately neither required nor reported: each has its own fail-closed
readiness check that hides only its feature, and its own deploy script with a server-side gate. A
missing sidecar must not fail a code deploy, and a public list of them would say which datasets
the server holds. The body carries only the fixed check names above: no paths, versions, counts
or timings. The path is session-free (``web.framework_patches._SESSION_FREE_PATHS``), so a poll
never reads, creates or re-signs a session cookie.
"""
from __future__ import annotations

from starlette.responses import JSONResponse

HEALTH_PATH = '/healthz'

# None until initialize_engine has finished; then whether its synchronous part succeeded.
_engine_started: bool | None = None

_HEADERS = {'Cache-Control': 'no-store', 'X-Robots-Tag': 'noindex, noarchive'}


def mark_engine_started(ok: bool) -> None:
    """Called once by ``web.main.initialize_engine`` with the result of its synchronous part."""
    global _engine_started
    _engine_started = bool(ok)


# Each check's state: 'ok', 'pending' (may still come) or 'failed' (will not, in this process).

def _search_index_open(searcher) -> bool:
    # web.research_jobs.IsolatedEngine keeps the in-process engine in ``_engine``.
    engine = getattr(searcher, '_engine', searcher)
    return engine is not None and getattr(engine, 'searcher', None) is not None


def _catalogue_state(meta_mgr) -> str:
    """libraries.csv: loaded, still loading, or its load ended without loading it. Reads two
    flags; never waits (``corpus_sys_ids`` waits, this must not)."""
    if meta_mgr is None:
        return 'pending' if _engine_started is None else 'failed'
    if meta_mgr.catalogue_loaded():
        return 'ok'
    done = getattr(meta_mgr, '_csv_bank_done', None)
    return 'failed' if done is not None and done.is_set() else 'pending'


def health_checks() -> dict:
    """{check name: state} for the required checks, in a fixed order."""
    from web.state import state
    not_yet = 'pending' if _engine_started is None else 'failed'
    return {
        'engine': {True: 'ok', False: 'failed'}.get(_engine_started, 'pending'),
        'search_index': 'ok' if _search_index_open(state.searcher) else not_yet,
        'catalogue': _catalogue_state(state.meta_mgr),
    }


def health_answer() -> tuple[int, dict]:
    """(HTTP status, body) for the current state."""
    checks = health_checks()
    failed = [name for name, value in checks.items() if value == 'failed']
    waiting = [name for name, value in checks.items() if value == 'pending']
    if failed:
        body = {'status': 'unavailable', 'failed': failed}
        if waiting:
            body['waiting'] = waiting
        return 503, body
    if waiting:
        return 503, {'status': 'starting', 'waiting': waiting}
    return 200, {'status': 'ok'}


async def healthz():
    status, body = health_answer()
    return JSONResponse(body, status_code=status, headers=_HEADERS)


def register_health_route(app) -> None:
    # HEAD too: uptime monitors use it.
    app.add_api_route(HEALTH_PATH, healthz, methods=['GET', 'HEAD'], include_in_schema=False)
