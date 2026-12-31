"""NiceGUI monkey-patches applied at web-app startup.

Each patch function is guarded by a NiceGUI version check and must be
called before ``ui.run()`` / NiceGUI initialises its routes.
"""

from __future__ import annotations

import asyncio
import collections
import contextvars
import functools
import inspect
import json
import logging
import math
import mimetypes
import os
import re
import ssl
import time
import types
import uuid
from base64 import b64decode

from packaging.version import Version as _V

import nicegui as _nicegui
from nicegui.storage import RequestTrackingMiddleware as _NiceGUIRequestTrackingMiddleware
from starlette.middleware.sessions import SessionMiddleware as _StarletteSessionMiddleware
from starlette.requests import HTTPConnection

try:  # Starlette 1.x: a dict that records whether it was read or changed
    from starlette.middleware.sessions import Session as _StarletteSession
except ImportError:  # Starlette 0.x: a plain dict
    _StarletteSession = dict

from web.session_hardening import is_canonical_session_id

logger = logging.getLogger(__name__)
_NV = _V(_nicegui.__version__)

# Patches below are guarded against NiceGUI versions they were tested against.
# When the running version exceeds this threshold, all patches are skipped and
# this module logs a WARNING asking the dev to re-audit whether the upstream
# bugs (ESM is_file handler, missing <html lang>) were actually fixed upstream
# before removing the patch files. Bump this constant deliberately after audit.
# Skipping the static-asset session patch also skips session id validation, so
# the web app's startup block refuses to start on such a version
# (web.session_hardening.require_session_id_validation).
_PATCH_AUDIT_THRESHOLD = _V('3.18.0')

# NiceGUI 3.18.0's ESM route checks ``filepath.is_file()`` (checked against the
# 3.18.0 wheel; the release notes do not say which release changed it), so a
# bare directory URL is already a 404 there.
_ESM_IS_FILE_FIXED_UPSTREAM = _V('3.18.0')
if _NV > _PATCH_AUDIT_THRESHOLD:
    logger.warning(
        'NiceGUI %s exceeds framework_patches audit threshold %s. '
        'Re-audit upstream fixes for static-asset sessions, ESM is_file handler, and <html lang> '
        'template, then bump _PATCH_AUDIT_THRESHOLD or remove obsolete patches.',
        _NV, _PATCH_AUDIT_THRESHOLD,
    )


_VERSIONED_NICEGUI_ASSET_RE = re.compile(
    # ``/_nicegui/auto/...`` serves files registered at run time (for example
    # single-use downloads), not versioned framework assets.
    r'^/_nicegui/(?!auto/)[^/]+/(?:static|libraries|components|esm)(?:/|$)'
)
_CONTENT_HASHED_ATLAS_RE = re.compile(
    r'^/atlas-data/atlas-v1-[0-9a-f]{12}\.bin$'
)


def _is_public_cacheable_asset_path(path: str) -> bool:
    """Return whether ``path`` is public, session-free, and safe to CDN-cache.

    Deliberately excluded: page HTML, APIs, auth, ``/_nicegui_ws``, NiceGUI
    dynamic resources, and the mutable Atlas manifest. Those must retain normal
    session behavior and/or revalidation semantics.
    """
    return (
        path == '/favicon.ico'
        or path == '/static'
        or path.startswith('/static/')
        or bool(_VERSIONED_NICEGUI_ASSET_RE.match(path))
        or bool(_CONTENT_HASHED_ATLAS_RE.match(path))
    )


# A /static file asked for with a content hash (``?v=<hex>``: common.css, the viewer and the
# keyboard scripts, each stamped with its file's hash). The address changes with the file, so a
# browser and Cloudflare may keep the answer for a year. NiceGUI's static route says an hour
# (Cloudflare's browser TTL made it four). Only a 200, and only a hex stamp: a missing file's
# fallback stamp ('0', the app version) is never made immutable.
IMMUTABLE_CACHE_CONTROL = 'public, max-age=31536000, immutable'
_CONTENT_HASH_RE = re.compile(r'[0-9a-f]{8,64}')


def versioned_static_cache_control(path: str, version: str | None, status: int) -> str | None:
    """The Cache-Control of a /static answer asked for with ``?v=<content hash>``, else None."""
    if (status == 200 and path.startswith('/static/') and version
            and _CONTENT_HASH_RE.fullmatch(version)):
        return IMMUTABLE_CACHE_CONTROL
    return None


# The crawler files of web/api.py: robots.txt, llms.txt and the sitemaps. They are the same for
# everyone and read no session, so they get none: with a fresh Set-Cookie on every answer
# Cloudflare would never keep them, whatever their Cache-Control (web/sitemap_cache.py) says.
_CRAWLER_FILE_RE = re.compile(r'/(?:robots\.txt|llms\.txt|sitemap\.xml|sitemap-static\.xml'
                              r'|sitemap-manuscripts-[0-9]+\.xml'
                              # the plain pages' files (web/manuscript_indexing.py)
                              r'|sitemap-manuscript-(?:texts|records)-[0-9]+\.xml)')


def _is_crawler_file_path(path: str) -> bool:
    return bool(_CRAWLER_FILE_RE.fullmatch(path))


# The public MCP endpoint (web/mcp_server.py: MCP_PATH and its slash redirect), the
# static pages of web/public_pages.py: the website's privacy policy and the pages the
# AI-directory listings link to, and the health check deploy.sh polls (web/health.py).
# MCP clients are servers, and crawlers and the deploy read these without cookies: a
# session would be discarded, and NiceGUI would create user storage for every request.
# NOT cacheable assets -- tool results must never be cached -- so this is a separate
# predicate. Kept as literals so this module imports neither the MCP SDK nor the pages;
# tests pin them (tests/test_mcp_sessions.py, tests/test_public_pages.py,
# tests/test_health_endpoint.py).
_SESSION_FREE_PATHS = frozenset({'/mcp', '/mcp/', '/privacy', '/terms', '/support', '/ai/privacy',
                                 '/.well-known/openai-apps-challenge', '/healthz'})


def _is_session_free_path(path: str) -> bool:
    """Return whether ``path`` must never read, create or reissue a session."""
    return path in _SESSION_FREE_PATHS


# The public library image proxies in web/api.py (``init_api_routes``). Each answers from
# its path and query alone -- no session, user storage or auth -- so without a cookie
# Cloudflare and browsers can keep the image bytes (their Cache-Control is set by
# ``_image_cache_headers`` there). The one answer that depends on the visitor, the 429 of
# web/image_proxy_limits.py, is sent no-store. One path segment after the route name, so a
# longer route name never matches. NOT the puzzle routes: /api/puzzle_* serve a
# signed-out upload only to its own browser. tests/test_image_route_sessions.py pins it.
_PUBLIC_IMAGE_ROUTE_RE = re.compile(
    r'^/api/(?:nli_image|nli_image_by_sysid|cambridge_image|manchester_image'
    r'|jts_image|katz_image|oxford_image|bodleian_image/(?:full|thumbs))/[^/]+'
)


def _is_public_image_route(path: str) -> bool:
    """Return whether ``path`` is one of the session-free library image proxies."""
    return bool(_PUBLIC_IMAGE_ROUTE_RE.fullmatch(path))


# The plain record page (web/record_page.py) and everything under it. Its readers are mostly
# agents without cookies: a session would give each request a fresh cookie (GS-22). Session-free,
# but NOT a cacheable asset: every request must reach the server, to be counted against the
# manuscript-details budget (the page sends Cache-Control: no-store). A literal, like the paths
# above, so this module does not import the page; tests/test_record_page_policy.py pins it.
_RECORD_PAGE_PATH = '/manuscript'


def _is_record_page_path(path: str) -> bool:
    """``/manuscript`` and every path under it; never ``/manuscripts``."""
    return path == _RECORD_PAGE_PATH or path.startswith(_RECORD_PAGE_PATH + '/')


def _skips_session(path: str) -> bool:
    return (_is_public_cacheable_asset_path(path) or _is_session_free_path(path)
            or _is_public_image_route(path) or _is_record_page_path(path) or _is_crawler_file_path(path))


class _CacheSafeSessionMiddleware(_StarletteSessionMiddleware):
    """Bypass cookie parsing/signing for known-public assets and session-free endpoints.

    Also drops a validly signed session cookie whose body is not a JSON
    object, so the request starts a fresh session: Starlette 1.x builds its
    ``Session`` from the body and raises (HTTP 500) on a list, string or number.
    """

    async def __call__(self, scope, receive, send) -> None:
        if (
            scope.get('type') == 'http'
            and _skips_session(scope.get('path', ''))
        ):
            await self.app(scope, receive, send)
            return
        if scope.get('type') in ('http', 'websocket'):
            scope = self._without_non_object_session_cookie(scope)
        await super().__call__(scope, receive, send)

    def _without_non_object_session_cookie(self, scope):
        cookies = HTTPConnection(scope).cookies
        if self.session_cookie not in cookies:
            return scope
        try:
            data = self.signer.unsign(cookies[self.session_cookie].encode('utf-8'), max_age=self.max_age)
        except Exception:  # a bad or expired signature: Starlette starts a fresh session itself
            return scope
        try:
            if isinstance(json.loads(b64decode(data)), dict):
                return scope
        except Exception:  # signed, but not JSON: treated like a non-object body
            pass
        kept = '; '.join(f'{name}={value}' for name, value in cookies.items() if name != self.session_cookie)
        headers = [(key, value) for key, value in scope.get('headers', []) if key != b'cookie']
        if kept:
            headers.append((b'cookie', kept.encode('latin-1')))
        return {**scope, 'headers': headers}


def _validate_session_id(scope) -> None:
    """Session id validation, run before NiceGUI looks up or creates user storage.

    Keeps every session id in the form NiceGUI itself mints, a canonical
    lowercase uuid4 string: any other value is replaced with a fresh one.
    Every other session key is kept, so the validation signs nobody out.
    A session body that is not a JSON object becomes an empty session first.

    The session is then marked changed, so Starlette 1.x re-issues the cookie
    on every request as Starlette 0.x did. Otherwise a session that is never
    written after its id is minted keeps the expiry of its first response,
    and every visitor would lose their user storage (and sign-in) 14 days
    (Starlette's default max_age) after the first visit, however often
    they came back.
    """
    session = scope.get('session')
    if not isinstance(session, dict):
        session = _StarletteSession()
        scope['session'] = session
    if not is_canonical_session_id(session.get('id')):
        session['id'] = str(uuid.uuid4())
    mark_modified = getattr(session, 'mark_modified', None)
    if mark_modified is not None:
        mark_modified()


class _CacheSafeRequestTrackingMiddleware(_NiceGUIRequestTrackingMiddleware):
    """Skip NiceGUI user storage for public assets and session-free endpoints; validate the session id otherwise.

    ``web.session_hardening.require_session_id_validation()`` refuses to start
    the web app unless this class is the one NiceGUI installs.
    """

    async def dispatch(self, request, call_next):
        if _skips_session(request.url.path):
            # _CacheSafeSessionMiddleware bypassed these paths: no session in scope.
            return await call_next(request)
        _validate_session_id(request.scope)
        response = await super().dispatch(request, call_next)
        # A page without ?lang= follows the visitor's cookie and browser (web/language_address.py)
        from web.language_address import vary_page_language
        vary_page_language(request, response)
        return response


def _patch_static_asset_session_middleware() -> None:
    """Install cache-safe NiceGUI middleware classes before ``ui.run``.

    NiceGUI imports both middleware classes into ``nicegui.storage`` and later
    constructs them inside ``set_storage_secret``. Replacing those two module
    references here changes only the instances NiceGUI is about to install; it
    does not monkey-patch Starlette globally.

    The request-tracking class also carries the session id validation. When
    this patch is skipped (NiceGUI newer than the audited version),
    ``web.session_hardening.require_session_id_validation()`` makes the web
    app refuse to start rather than run without it.
    """
    if _NV > _PATCH_AUDIT_THRESHOLD:
        logger.warning(
            'Static asset session patch skipped: NiceGUI %s exceeds audited %s',
            _NV, _PATCH_AUDIT_THRESHOLD,
        )
        return

    import nicegui.storage as _storage

    _storage.SessionMiddleware = _CacheSafeSessionMiddleware
    _storage.RequestTrackingMiddleware = _CacheSafeRequestTrackingMiddleware
    logger.debug('Static asset session patch applied (NiceGUI %s)', _NV)


def _patch_nicegui_esm_handler() -> None:
    """Add is_file() guard to NiceGUI's ESM route handler.

    NiceGUI's ESM route handler checks filepath.exists() but not filepath.is_file().
    When a browser or bot requests the bare directory URL (e.g. /_nicegui/.../esm/{key}/)
    the path resolves to the dist/ directory itself, passes exists(), and then
    Starlette's FileResponse crashes with:
        RuntimeError: File at path .../aggrid/dist is not a file.

    Fix: override the route to add an is_file() check, returning 404 for directories.
    Needed on NiceGUI 3.8.0; fixed upstream by 3.18.0 (``_ESM_IS_FILE_FIXED_UPSTREAM``).
    """
    if _NV >= _ESM_IS_FILE_FIXED_UPSTREAM:
        logger.debug('ESM is_file patch skipped (NiceGUI %s has the upstream fix)', _NV)
        return
    if _NV > _PATCH_AUDIT_THRESHOLD:
        logger.debug('ESM is_file patch skipped (NiceGUI %s exceeds audited %s)', _NV, _PATCH_AUDIT_THRESHOLD)
        return

    from starlette.responses import FileResponse
    from fastapi import HTTPException
    from nicegui import __version__ as _nv
    from nicegui.dependencies import esm_modules
    from nicegui import app

    route_path = f'/_nicegui/{_nv}/esm/{{key}}/{{path:path}}'

    # Remove the existing route so we can replace it
    app.routes[:] = [r for r in app.routes if getattr(r, 'path', None) != route_path]

    @app.get(route_path)
    def _get_esm_patched(key: str, path: str) -> FileResponse:
        if key in esm_modules:
            filepath = esm_modules[key].path / path
            if not filepath.resolve().is_relative_to(esm_modules[key].path.resolve()):
                raise HTTPException(status_code=403, detail='forbidden')
            if filepath.exists() and filepath.is_file():
                media_type, _ = mimetypes.guess_type(filepath)
                return FileResponse(filepath, media_type=media_type)
        raise HTTPException(status_code=404, detail=f'ESM module "{key}" not found')

    logger.debug('ESM is_file patch applied (NiceGUI %s)', _NV)


# NiceGUI 3.14 renders the tag from ``ui.run(language=...)`` and, with no
# language configured, emits ``dir="ltr"`` instead of a ``lang`` attribute.
_UPSTREAM_HTML_TAG = '<html{% if html_lang %} lang="{{ html_lang }}"{% else %} dir="ltr"{% endif %}>'
# The tag this patch wrote until 2026-12: lang="he" for every page, whatever its language. A
# template patched by an earlier boot is moved on to the tag below.
_OLD_PATCHED_HTML_TAG = '<html{% if html_lang %} lang="{{ html_lang }}"{% else %} lang="he"{% endif %}>'
# The page's own language and direction, which page_meta records on the request
# (web/site_head.py::set_document_language, HTML_LANG_ATTR / HTML_DIR_ATTR); "he" and no dir for
# a page that records none, as before.
_PATCHED_HTML_TAG = (
    '<html{% if html_lang %} lang="{{ html_lang }}"{% else %}'
    ' lang="{{ request.state.genizah_html_lang | default(\'he\') }}"'
    '{% if request.state.genizah_html_dir is defined %} dir="{{ request.state.genizah_html_dir }}"{% endif %}'
    '{% endif %}>'
)


def _patch_html_lang_attribute() -> None:
    """Ensure <html> tag has lang attribute for Lighthouse a11y compliance.

    NiceGUI's index.html template emits <html> with no lang (3.8), or, from
    3.14, ``<html dir="ltr">`` unless ``ui.run(language=...)`` is set. We do
    not set ``language``: it would also switch Quasar's language pack for
    every visitor, while the page script in web/main.py sets each visitor's
    own lang/dir/Quasar language. Patches the template file in-place at
    startup to add lang="he" (and, on 3.14+, drop the dir="ltr" the page
    script overrides anyway), as on 3.8. From 2026-12 the attribute is the
    page's own language and its direction, as page_meta records them on the
    request (web/site_head.py), so a fetcher that runs no scripts reads the
    language the page is written in. Idempotent (no-op if already patched),
    moves a template an earlier boot patched on to the current tag, and
    re-applies on every boot so it survives pip install -U nicegui.
    """
    if _NV > _PATCH_AUDIT_THRESHOLD:
        logger.debug('HTML lang patch skipped (NiceGUI %s exceeds audited %s)', _NV, _PATCH_AUDIT_THRESHOLD)
        return

    from pathlib import Path
    tmpl_file = Path(_nicegui.__file__).parent / 'templates' / 'index.html'
    try:
        original = tmpl_file.read_text(encoding='utf-8')
        if _PATCHED_HTML_TAG in original:
            logger.debug('HTML lang patch skipped (already patched)')
            return
        if '<html>' in original:
            patched = original.replace('<html>', '<html lang="he">', 1)
        elif _UPSTREAM_HTML_TAG in original:
            patched = original.replace(_UPSTREAM_HTML_TAG, _PATCHED_HTML_TAG, 1)
        elif _OLD_PATCHED_HTML_TAG in original:
            patched = original.replace(_OLD_PATCHED_HTML_TAG, _PATCHED_HTML_TAG, 1)
        else:
            logger.debug('HTML lang patch skipped (already patched or template changed)')
            return
        tmpl_file.write_text(patched, encoding='utf-8')
        logger.debug('HTML lang patch applied (NiceGUI %s)', _NV)
    except Exception as e:
        logger.warning('HTML lang patch failed: %s', e)


# NiceGUI 3.15.0 indexes bindings by object, so removing an element's bindings
# no longer walks the whole process (checked against the 3.14.0/3.15.0 wheels).
_BINDING_REMOVE_FIXED_UPSTREAM = _V('3.15.0')
_nicegui_binding_remove = None  # NiceGUI's own, kept by the patch (tests compare against it)


def _remove_bindings_without_marker_scan(objects) -> None:
    """``nicegui.binding.remove`` without its walk over every property marker.

    NiceGUI 3.8 ends ``binding.remove`` with a loop over ``bindable_properties``,
    which holds a marker for every bindable property of every live element on
    every open page in the process. Each ``element.clear()`` paid for that walk,
    so one page's cleanup got slower with every other tab open -- the
    ``binding.remove`` under ``web/pages/browse.py`` ``clear()`` seen when open
    tabs reloaded in a loop after a restart (tracker: "A website restart can set
    off reload loops from open pages"). The markers are weak references and go
    with their objects; NiceGUI 3.15 stopped deleting them here for that reason.
    The binding links themselves are removed exactly as before.
    """
    from nicegui import binding

    object_ids = set(map(id, objects))
    if not object_ids:
        return
    binding.active_links[:] = [
        (source_obj, source_name, target_obj, target_name, transform)
        for source_obj, source_name, target_obj, target_name, transform in binding.active_links
        if id(source_obj) not in object_ids and id(target_obj) not in object_ids
    ]
    for key, binding_list in list(binding.bindings.items()):
        binding_list[:] = [
            (source_obj, target_obj, target_name, transform)
            for source_obj, target_obj, target_name, transform in binding_list
            if id(source_obj) not in object_ids and id(target_obj) not in object_ids
        ]
        if not binding_list:
            del binding.bindings[key]


def _patch_binding_remove() -> None:
    """Make element cleanup cost independent of how many pages are open."""
    if _NV >= _BINDING_REMOVE_FIXED_UPSTREAM:
        logger.debug('binding.remove patch skipped (NiceGUI %s has the upstream fix)', _NV)
        return
    from nicegui import binding

    global _nicegui_binding_remove
    if binding.remove is not _remove_bindings_without_marker_scan:
        _nicegui_binding_remove = binding.remove
    binding.remove = _remove_bindings_without_marker_scan
    logger.debug('binding.remove patch applied (NiceGUI %s)', _NV)


# NiceGUI's own 404 handler, which ``_patch_sessionless_404`` still delegates to.
_nicegui_404_handler = None


def _patch_sessionless_404() -> None:
    """Answer a 404 that carries no session without building a NiceGUI client.

    ``_CacheSafeSessionMiddleware`` gives the requests of ``_skips_session`` paths
    no session. NiceGUI's 404 handler built its HTML error page in a new
    ``Client``, which lives for at least 60 s, and while it did, every
    ``prune_user_storage`` run raised on its first line (``client.request.session``
    asserts the middleware): no visitor's user storage was pruned. Triggers: any
    stale ``/_nicegui/<old version>/...`` URL after an upgrade, a bare ``esm``
    path, and on 3.8 every missing ``/static`` file. Those now get FastAPI's JSON
    404; pages keep NiceGUI's HTML one. tests/test_sessionless_404.py
    """
    global _nicegui_404_handler
    if _NV > _PATCH_AUDIT_THRESHOLD:
        logger.warning(
            'Session-less 404 patch skipped: NiceGUI %s exceeds audited %s',
            _NV, _PATCH_AUDIT_THRESHOLD,
        )
        return

    from fastapi.exception_handlers import http_exception_handler
    from nicegui import app

    current = app.exception_handlers.get(404)
    if getattr(current, '_genizah_sessionless_404', False):
        return
    _nicegui_404_handler = current

    async def _sessionless_404(request, exc):
        if 'session' not in request.scope:
            return await http_exception_handler(request, exc)
        return await _nicegui_404_handler(request, exc)

    _sessionless_404._genizah_sessionless_404 = True
    app.add_exception_handler(404, _sessionless_404)
    logger.debug('Session-less 404 patch applied (NiceGUI %s)', _NV)


@functools.lru_cache(maxsize=1)
def _certifi_ca_text() -> str:
    import certifi

    with open(certifi.where(), encoding='ascii') as f:
        return f.read()


def _patch_httpx_ssl_context() -> None:
    """Build httpx's default SSL context from the CA bundle read once.

    ``get_user_client()`` builds a supabase client for each signed-in task, and
    that builds about four httpx clients, each calling
    ``ssl.create_default_context(cafile=certifi.where())``. OpenSSL 3.0 loads a
    CA *file* slowly (about 190 ms per context on the dev box; cpython#95031
    reports 40-60 ms on Ubuntu with OpenSSL 3.0.x), all on the event loop: about
    1.2 s per signed-in call locally. The same certificates from text (cadata)
    give the same context much faster. Each client still gets its OWN context:
    httpcore sets ALPN on a context for each connection, so a shared one would
    race. SSL_CERT_FILE / SSL_CERT_DIR and any non-default ``verify`` keep
    httpx's own code. tests/test_httpx_ssl_context_patch.py
    """
    import httpx

    if not httpx.__version__.startswith('0.28.'):
        logger.warning('httpx SSL context patch skipped: httpx %s is not the audited 0.28.x',
                       httpx.__version__)
        return

    import httpx._transports.default as _transports

    original = _transports.create_ssl_context
    if getattr(original, '_genizah_cadata', False):
        return

    def create_ssl_context(verify=True, cert=None, trust_env=True):
        if (verify is True and not cert
                and not (trust_env and (os.environ.get('SSL_CERT_FILE') or os.environ.get('SSL_CERT_DIR')))):
            return ssl.create_default_context(cadata=_certifi_ca_text())
        return original(verify=verify, cert=cert, trust_env=trust_env)

    create_ssl_context._genizah_cadata = True
    _transports.create_ssl_context = create_ssl_context
    logger.debug('httpx SSL context patch applied (httpx %s)', httpx.__version__)


# NiceGUI asks ``helpers.expects_arguments`` -- an ``inspect.signature`` per call --
# for the change handler of the Classes, Style and Props of every element it builds
# (observables.py) and for every event handler it registers. Those three handlers
# are bound methods of the same three functions (``Classes._update`` and friends),
# so the answer never changes; on 3.18 the question was 31% of a 1,204-element
# build on the dev box. Kept until NiceGUI answers it once itself.
_nicegui_expects_arguments = None  # NiceGUI's own, kept by the patch (tests compare against it)
_expects_arguments_by_function: dict = {}


def _memoizable(key) -> bool:
    """Only a module-level function: kept alive by its module anyway.

    A function defined inside a page (a class built per page build, a method
    closing over that page's elements) is new on every build; remembering it
    would keep one entry, and the elements it reaches, per page forever.
    """
    return (isinstance(key, types.FunctionType) and key.__closure__ is None
            and '<locals>' not in key.__qualname__)


def _expects_arguments_memo(func) -> bool:
    """``helpers.expects_arguments``, remembered per function for BOUND METHODS only.

    A bound method's signature is its function's without ``self``, the same for
    every instance, so the answer is kept by ``func.__func__`` when that is a
    module-level function (``_memoizable``). Plain functions and lambdas pass
    straight through: keeping them would keep their closures, and the elements
    those capture, alive.
    """
    if inspect.ismethod(func):
        key = func.__func__
        try:
            return _expects_arguments_by_function[key]
        except KeyError:
            pass
        except TypeError:  # an unhashable callable bound as a method: no memo
            return _nicegui_expects_arguments(func)
        result = _nicegui_expects_arguments(func)
        if _memoizable(key):
            _expects_arguments_by_function[key] = result
        return result
    return _nicegui_expects_arguments(func)


def _patch_expects_arguments_memo() -> None:
    """Answer NiceGUI's per-element signature question once per function.

    Callers resolve the name through the package namespace (``helpers.expects_arguments``
    in observables.py, events.py, event.py, client.py and page.py), so the package
    attribute is what is rebound; ``nicegui.helpers.functions`` keeps its own.
    """
    global _nicegui_expects_arguments
    if _NV > _PATCH_AUDIT_THRESHOLD:
        logger.warning(
            'expects_arguments memo patch skipped: NiceGUI %s exceeds audited %s',
            _NV, _PATCH_AUDIT_THRESHOLD,
        )
        return
    from nicegui import helpers

    if helpers.expects_arguments is _expects_arguments_memo:
        return
    _nicegui_expects_arguments = helpers.expects_arguments
    helpers.expects_arguments = _expects_arguments_memo
    logger.debug('expects_arguments memo patch applied (NiceGUI %s)', _NV)


# NiceGUI's own ``_on_handshake``, kept by ``_patch_handshake_counter`` (tests compare against it).
_nicegui_on_handshake = None
_HANDSHAKE_CATEGORIES = ('accepted', 'unknown_client', 'refused_other')
_HANDSHAKE_STATS = {name: {'count': 0, 'first': None, 'last': None} for name in _HANDSHAKE_CATEGORIES}
_HANDSHAKE_STATS['burst_warnings'] = 0
# Timestamps of unknown_client refusals in the last minute. Bounded: only "more than the
# threshold" matters, and spammed explicit handshakes must not grow it without limit.
_UNKNOWN_CLIENT_RECENT = collections.deque(maxlen=4096)
_HANDSHAKE_BURST_WINDOW_S = 60.0
_HANDSHAKE_BURST_THRESHOLD = 30  # more than this many unknown clients in a minute is a reload burst
_handshake_burst_warned_at = 0.0


def _record_handshake(category: str) -> None:
    global _handshake_burst_warned_at
    now = time.time()
    entry = _HANDSHAKE_STATS[category]
    entry['count'] += 1
    entry['last'] = now
    if entry['first'] is None:
        entry['first'] = now
    if category != 'unknown_client':
        return
    _UNKNOWN_CLIENT_RECENT.append(now)
    while _UNKNOWN_CLIENT_RECENT and _UNKNOWN_CLIENT_RECENT[0] < now - _HANDSHAKE_BURST_WINDOW_S:
        _UNKNOWN_CLIENT_RECENT.popleft()
    if (len(_UNKNOWN_CLIENT_RECENT) > _HANDSHAKE_BURST_THRESHOLD
            and now - _handshake_burst_warned_at >= _HANDSHAKE_BURST_WINDOW_S):
        _handshake_burst_warned_at = now
        _HANDSHAKE_STATS['burst_warnings'] += 1
        logger.warning('reload burst: %d handshakes from unknown clients in the last minute '
                       '(open tabs reloading after a restart; web/static/js/reconnect_backoff.js spreads them)',
                       len(_UNKNOWN_CLIENT_RECENT))


def _handshake_stats() -> dict:
    """A snapshot for ``/_internal/memstat`` (registered as ``handshakes``)."""
    snapshot = {name: dict(_HANDSHAKE_STATS[name]) for name in _HANDSHAKE_CATEGORIES}
    snapshot['burst_warnings'] = _HANDSHAKE_STATS['burst_warnings']
    cutoff = time.time() - _HANDSHAKE_BURST_WINDOW_S
    # memstat calls this from a worker thread while the loop appends: copy the deque in
    # one C-level step first (iterating it directly raises "deque mutated during iteration").
    recent = tuple(_UNKNOWN_CLIENT_RECENT)
    snapshot['unknown_client_last_minute'] = sum(1 for t in recent if t >= cutoff)
    return snapshot


def _patch_handshake_counter() -> None:
    """Count the handshakes NiceGUI accepts and refuses, without changing one.

    After a restart every open tab reconnects with a client id the new process
    never had, and ``_on_handshake`` refuses it (the tab then reloads: see
    web/reconnect_backoff.py). Nothing recorded how many, so a reload storm was
    visible only as load. The wrapper is transparent -- same bool, same
    exceptions, same ``Client`` state -- and counts ``accepted``,
    ``unknown_client`` (``Client.instances`` has no such id) and
    ``refused_other`` (``accept_handshake`` said no), with first/last times;
    more than 30 unknown clients in a minute logs ONE "reload burst" warning.
    Rebinding the module global covers the implicit path (``_on_connect`` looks
    ``_on_handshake`` up at call time); ``sio.on('handshake', ...)`` replaces the
    explicit one. Snapshot: ``web.api.get_runtime_cache_stats()['handshakes']``.
    tests/test_handshake_counter.py
    """
    if _NV > _PATCH_AUDIT_THRESHOLD:
        logger.warning('Handshake counter patch skipped: NiceGUI %s exceeds audited %s',
                       _NV, _PATCH_AUDIT_THRESHOLD)
        return

    import nicegui.nicegui as _server
    from nicegui import core
    from nicegui.client import Client

    global _nicegui_on_handshake
    current = _server._on_handshake
    if getattr(current, '_genizah_handshake_counter', False):
        return
    _nicegui_on_handshake = current

    @functools.wraps(current)
    async def _counted_handshake(sid, data):
        client_id = data.get('client_id') if isinstance(data, dict) else None
        known = Client.instances.get(client_id) is not None
        try:
            accepted = await current(sid, data)
        except BaseException:
            _record_handshake('refused_other')
            raise
        _record_handshake('accepted' if accepted else ('refused_other' if known else 'unknown_client'))
        return accepted

    _counted_handshake._genizah_handshake_counter = True
    _server._on_handshake = _counted_handshake
    core.sio.on('handshake', _counted_handshake)
    try:
        from web.api import register_runtime_cache_stats
        register_runtime_cache_stats('handshakes', _handshake_stats)
    except Exception as e:  # the counter still counts; only /_internal/memstat misses it
        logger.warning('Handshake counter stats not registered: %s', e)
    logger.debug('Handshake counter patch applied (NiceGUI %s)', _NV)


# How long the server keeps a page whose socket dropped, in seconds. NiceGUI's own rule is
# its reconnect_timeout (NICEGUI_RECONNECT_TIMEOUT, 30): a laptop that slept, a phone, a
# background tab the browser froze were all away longer, were refused on return and reloaded.
DEFAULT_PAGE_KEEP_SECONDS = 300.0
# At most this many pages wait for their browser at once before the next ones get NiceGUI's own
# rule again. A kept page is its whole element tree: about 2.1 MB each, measured 2026-12-11 on
# this app (160 pages left by one visitor, RssAnon +336 MB). Every page a visitor navigates away
# from waits too, so without a limit a burst of page views -- a crawler, the reload loop of
# GS-20 -- would hold ten times the memory it held at 30 s.
DEFAULT_PAGE_KEEP_MAX = 200
_page_keep_seconds = DEFAULT_PAGE_KEEP_SECONDS  # both read once, by _patch_page_keep
_page_keep_max = DEFAULT_PAGE_KEEP_MAX
_nicegui_resolve_reconnect_timeout = None  # NiceGUI's own, kept by the patch
# True while Client.handle_disconnect runs for a page a crawler asked for. The deletion task it
# starts copies this context, so the time asked for there is CRAWLER_PAGE_SECONDS: a crawler
# never comes back to its page. Measured 2026-12-13: crawlers built about 4,600 pages an hour and
# opened about 4,000 sockets, enough to keep all 200 places full, and garbage collection over
# their pages stopped the web process for 3-4 s about every 24 s (py-spy: one line of Python
# held for 4 s while every other thread was idle).
_crawler_page_dropping: contextvars.ContextVar[bool] = contextvars.ContextVar(
    'genizah_crawler_page_dropping', default=False)
_crawler_pages_not_kept = 0
# How long a crawler's page lives once its socket drops, and once it is sent if the crawler is
# taken never to open a socket (web/crawler_visibility.py::never_connects_user_agent). NiceGUI's own times were
# 30 s and 60 s. Measured after v12.3.2 (2026-12-13, 07:00-07:30 UTC): Google's renderer stayed
# connected about 33 s (median of 1,284 sessions; 90th percentile 36 s), and Meta's, Yandex's and
# ElevenLabs' 645 pages in 20 minutes never connected. Every full garbage collection walks every
# page still alive: it stopped the process for 1.8-2.3 s about every 14 s (py-spy, three in 45 s).
CRAWLER_PAGE_SECONDS = 5.0
_crawler_pages_dropped_unconnected = 0
_PAGES_WAITING_RECOUNT_S = 1.0
_pages_waiting_count = 0
_pages_waiting_counted_at = float('-inf')


def page_keep_seconds() -> float:
    """RECONNECT_PAGE_KEEP_SECONDS; 0 keeps NiceGUI's own rule. Unreadable: the default."""
    raw = os.environ.get('RECONNECT_PAGE_KEEP_SECONDS', '').strip()
    if not raw:
        return DEFAULT_PAGE_KEEP_SECONDS
    try:
        value = float(raw)
    except ValueError:
        return DEFAULT_PAGE_KEEP_SECONDS
    return value if math.isfinite(value) and value >= 0 else DEFAULT_PAGE_KEEP_SECONDS


def page_keep_max() -> int:
    """RECONNECT_PAGE_KEEP_MAX: how many pages may wait at once. Unreadable or below 1: the default."""
    try:
        value = int(os.environ.get('RECONNECT_PAGE_KEEP_MAX', '').strip() or DEFAULT_PAGE_KEEP_MAX)
    except ValueError:
        return DEFAULT_PAGE_KEEP_MAX
    return value if value >= 1 else DEFAULT_PAGE_KEEP_MAX


def _pages_waiting() -> int:
    """Pages whose socket dropped and that are waiting for their browser.

    Counted at most once a second: this is asked for every message sent to every page
    (``Outbox._emit``), and a count that is a second old is enough for a limit.
    """
    global _pages_waiting_count, _pages_waiting_counted_at
    now = time.monotonic()
    if now - _pages_waiting_counted_at >= _PAGES_WAITING_RECOUNT_S:
        from nicegui.client import Client
        _pages_waiting_counted_at = now
        _pages_waiting_count = sum(1 for client in tuple(Client.instances.values()) if client._delete_tasks)
    return _pages_waiting_count


def _page_keep_snapshot() -> dict:
    """For ``/_internal/memstat`` (registered as ``page_keep``)."""
    from nicegui.client import Client
    # memstat calls this from a worker thread: copy the values in one step before counting.
    waiting = sum(1 for client in tuple(Client.instances.values()) if client._delete_tasks)
    return {'seconds': _page_keep_seconds, 'max': _page_keep_max, 'waiting': waiting,
            'crawler_seconds': CRAWLER_PAGE_SECONDS,
            'crawler_pages_not_kept': _crawler_pages_not_kept,
            'crawler_pages_dropped_unconnected': _crawler_pages_dropped_unconnected}


def _is_crawler_client(client) -> bool:
    """Whether the page was asked for by a crawler or an automated browser (its user agent)."""
    from web.crawler_visibility import is_automated_user_agent
    request = getattr(client, 'request', None)
    if request is None:
        return False
    try:
        return is_automated_user_agent(request.headers.get('user-agent'))
    except Exception:  # a request without readable headers is treated as a person's
        return False


def _never_connects(request) -> bool:
    """Whether the request comes from a crawler taken never to open the page's socket."""
    from web.crawler_visibility import never_connects_user_agent
    try:
        return never_connects_user_agent(request.headers.get('user-agent'))
    except Exception:  # unreadable headers: leave the page to NiceGUI's own pruning
        return False


async def _drop_if_never_connected(client) -> None:
    """Delete a crawler's page CRAWLER_PAGE_SECONDS after it was sent, unless it connected.

    A page whose socket opened is left alone: if the socket drops, ``handle_disconnect`` gives it
    CRAWLER_PAGE_SECONDS. NiceGUI's own pruning (``Client.prune_instances``) would delete it 60 s
    after it was built, and it is checked the same way: no socket and no deletion already waiting.
    """
    global _crawler_pages_dropped_unconnected
    from nicegui.client import Client
    await asyncio.sleep(CRAWLER_PAGE_SECONDS)
    if client.is_deleted or client.has_socket_connection or client._delete_tasks:
        return
    if Client.instances.get(client.id) is not client:
        return
    _crawler_pages_dropped_unconnected += 1
    client.delete()


def _patch_page_keep() -> None:
    """Keep a page whose socket dropped for RECONNECT_PAGE_KEEP_SECONDS (300), not 30.

    NiceGUI deletes a page ``reconnect_timeout`` seconds after its socket drops; a
    browser that comes back later is refused and reloads (web/reconnect_backoff.py).
    Raising ``ui.run(reconnect_timeout=...)`` would lengthen that, but NiceGUI also
    derives the socket's ping from it (interval 0.8 x, timeout 0.4 x): at 300 an idle
    socket is pinged every 240 s, longer than a proxy keeps an idle connection, and a
    dead one is noticed minutes late. The time a page is kept is read from the PAGE,
    in two places -- the deletion (``Client.handle_disconnect``) and the age of the
    messages kept to resend (``Outbox._emit``) -- so this patch answers both there
    and leaves the app-wide value, and with it the ping, alone. A page that sets its
    own ``reconnect_timeout`` keeps it; the answer is never below the app-wide value;
    0 turns the patch off.

    The cost is memory, about 2 MB a page, and a page the visitor navigated away
    from is kept as long. So the longer time is given only while no more than
    RECONNECT_PAGE_KEEP_MAX (200) pages are waiting; past that a page whose socket
    drops gets NiceGUI's own time, as before this patch. The deletion asks once,
    when the socket drops, so a page already waiting keeps the time it was given.

    A page a crawler or an automated browser asked for (its user agent,
    web/crawler_visibility.py::is_automated_user_agent) goes CRAWLER_PAGE_SECONDS
    (5) after its socket drops, never later than NiceGUI's own time: nobody comes
    back to it, and crawlers dropped about a page a second. The page is not passed
    to the question, so ``Client.handle_disconnect`` is wrapped to mark the
    deletion task it starts (a context variable, copied into the task). A page a
    crawler taken never to open a socket asked for (``never_connects_user_agent``) is
    deleted CRAWLER_PAGE_SECONDS after it is sent, through a wrapped
    ``Client.build_response``; any other unconnected page keeps NiceGUI's 60 s.
    ``/_internal/memstat`` shows ``page_keep``. tests/test_page_keep.py
    """
    global _page_keep_seconds, _page_keep_max, _nicegui_resolve_reconnect_timeout
    if _NV > _PATCH_AUDIT_THRESHOLD:
        logger.warning('Page keep patch skipped: NiceGUI %s exceeds audited %s',
                       _NV, _PATCH_AUDIT_THRESHOLD)
        return

    from nicegui.client import Client
    from nicegui.page import page as _page

    _page_keep_seconds = page_keep_seconds()
    _page_keep_max = page_keep_max()
    handle_disconnect = Client.handle_disconnect
    if not getattr(handle_disconnect, '_genizah_page_keep', False):
        @functools.wraps(handle_disconnect)
        def _handle_disconnect(self, socket_id: str) -> None:
            # Set either way: a person's page dropped from inside a crawler's disconnect (one of
            # its handlers, or a task one started) would otherwise inherit the crawler's mark.
            token = _crawler_page_dropping.set(_is_crawler_client(self))
            try:
                return handle_disconnect(self, socket_id)
            finally:
                _crawler_page_dropping.reset(token)

        _handle_disconnect._genizah_page_keep = True
        Client.handle_disconnect = _handle_disconnect
    build_response = Client.build_response
    if not getattr(build_response, '_genizah_page_keep', False):
        @functools.wraps(build_response)
        def _build_response(self, request, *args, **kwargs):
            response = build_response(self, request, *args, **kwargs)
            if _never_connects(request):
                from nicegui import background_tasks
                background_tasks.create(_drop_if_never_connected(self),
                                        name=f'drop unconnected crawler page {self.id}')
            return response

        _build_response._genizah_page_keep = True
        Client.build_response = _build_response
    current = _page.resolve_reconnect_timeout
    if getattr(current, '_genizah_page_keep', False):
        return
    _nicegui_resolve_reconnect_timeout = current

    @functools.wraps(current)
    def _resolve_reconnect_timeout(self) -> float:
        global _crawler_pages_not_kept
        own = current(self)
        if _crawler_page_dropping.get():
            _crawler_pages_not_kept += 1
            return min(own, CRAWLER_PAGE_SECONDS)
        if self.reconnect_timeout is not None or _page_keep_seconds <= own:
            return own
        # A page that asks as its socket drops is already among those counted.
        return own if _pages_waiting() > _page_keep_max else _page_keep_seconds

    _resolve_reconnect_timeout._genizah_page_keep = True
    _page.resolve_reconnect_timeout = _resolve_reconnect_timeout
    try:
        from web.api import register_runtime_cache_stats
        register_runtime_cache_stats('page_keep', _page_keep_snapshot)
    except Exception as e:  # the pages are still kept; only /_internal/memstat misses the count
        logger.warning('Page keep stats not registered: %s', e)
    logger.debug('Page keep patch applied: %s s, at most %s pages (NiceGUI %s)',
                 _page_keep_seconds, _page_keep_max, _NV)


def _patch_json() -> None:
    """Python's own JSON in place of orjson, which has two open security faults (web/nicegui_json.py)."""
    from web.nicegui_json import install
    install()


def apply_all_patches() -> None:
    """Apply all NiceGUI monkey-patches. Call once before ui.run().

    Each patch is independently guarded by NiceGUI version. Failures on
    supported versions are logged at WARNING level so they surface in logs.
    """
    for name, fn in [
        ('JSON', _patch_json),
        ('Static asset sessions', _patch_static_asset_session_middleware),
        ('ESM is_file', _patch_nicegui_esm_handler),
        ('HTML lang', _patch_html_lang_attribute),
        ('binding.remove', _patch_binding_remove),
        ('Session-less 404', _patch_sessionless_404),
        ('httpx SSL context', _patch_httpx_ssl_context),
        ('expects_arguments memo', _patch_expects_arguments_memo),
        ('Handshake counter', _patch_handshake_counter),
        ('Page keep', _patch_page_keep),
    ]:
        try:
            fn()
        except Exception as e:
            logger.warning('Patch "%s" failed unexpectedly on NiceGUI %s: %s', name, _NV, e)
