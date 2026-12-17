"""Shared NLI image-fetch host policy (TLS + host detection).

The NLI image-delivery hosts (``iiif.nli.org.il``, ``rosetta.nli.org.il``)
present a legacy TLS certificate chain that fails Python's default
verification. Historically the desktop image loaders worked around this with a
blanket ``requests.get(..., verify=False)`` — which (a) disabled TLS for *any*
host that flowed through the same code path (Cambridge / Oxford / JTS images),
and (b) emitted/suppressed ``InsecureRequestWarning`` globally.

This module centralises a *minimal* host policy shared by the web and desktop
NLI fetch sites:

- :func:`is_nli_host` — used to gate the shared NLI circuit breaker so a
  non-NLI library failure never trips it.
- :func:`nli_verify_for` — ``verify=False`` ONLY for the known NLI image hosts,
  ``verify=True`` everywhere else.
- :func:`nli_image_get` — a thin ``requests.get`` wrapper that applies the
  verify policy and suppresses the ``InsecureRequestWarning`` *host-scoped*
  (only around the actual NLI call, never installed as a global filter). It
  also sends NLI's own ``Referer`` to those hosts (below).
- :func:`nli_refused` — NLI's image server answered, and will not give this
  image: the host is up, so the answer is not a circuit-breaker failure.

Deliberately tiny and dependency-free (only ``requests`` / ``urllib`` /
``warnings``) so both ``web/`` and ``desktop/`` can import it without a cycle.
The fuller image-loading unification (audit findings #2 / M1 / M4) is DEFERRED
to a later milestone — do NOT grow this module into that.
"""

from __future__ import annotations

import warnings
from urllib.parse import urlparse

import requests

# urllib3 ships InsecureRequestWarning; modern `requests` re-exports it via the
# top-level urllib3. Fall back to the vendored path, then to None, so an
# unexpected packaging change degrades to a still-host-scoped broad ignore
# rather than crashing the import.
try:  # pragma: no cover - import shape varies by environment
    from urllib3.exceptions import InsecureRequestWarning
except Exception:  # pragma: no cover
    try:
        from requests.packages.urllib3.exceptions import InsecureRequestWarning  # type: ignore
    except Exception:
        InsecureRequestWarning = None  # type: ignore[assignment]


# The known NLI image-delivery hosts. Kept explicit (not a suffix match) because
# this set drives a SECURITY decision (which hosts skip TLS verification, M2).
NLI_IMAGE_HOSTS = frozenset({
    'iiif.nli.org.il',
    'rosetta.nli.org.il',
})

# NLI's IIIF server gives some collections' images (the National Library of
# Russia's) only to a request that comes from NLI's own site; without
# this it answers HTTP 500, "unauthorized ... no permissions".
NLI_REFERER = 'https://www.nli.org.il/'


def host_of(url: str) -> str:
    """Return the lowercased hostname of ``url`` ('' if unparseable)."""
    try:
        return (urlparse(url).hostname or '').lower()
    except Exception:
        return ''


def is_nli_host(url: str) -> bool:
    """True iff ``url`` points at a known NLI image-delivery host.

    Used to (a) gate the shared NLI circuit breaker — only NLI failures should
    count toward it — and (b) decide the TLS verify policy.
    """
    return host_of(url) in NLI_IMAGE_HOSTS


def nli_verify_for(url: str) -> bool:
    """TLS ``verify`` value to use for ``url``.

    ``False`` only for the known NLI image hosts (legacy cert chain, M2);
    ``True`` for every other host.
    """
    return not is_nli_host(url)


def nli_headers_for(url: str, headers=None) -> dict:
    """``headers`` as ``url``'s host needs them: an NLI image host gets NLI's
    ``Referer`` unless the caller set one; every other host gets them as they are.
    """
    out = dict(headers or {})
    if is_nli_host(url) and not any(str(k).lower() == 'referer' for k in out):
        out['Referer'] = NLI_REFERER
    return out


#: The parameters NLI's XML error names when it refuses one image while up:
#: ``unauthorized`` (no permission, or a size it does not allow) and ``identifier``
#: (an image id it does not know -- "Error, while get info for identifier FL...";
#: NLI renumbered its ids, and the search index's locators carry the old ones).
_REFUSAL_PARAMETERS = (b'<parameter>unauthorized</parameter>', b'<parameter>identifier</parameter>')


def nli_refused(resp) -> bool:
    """NLI's image server answered a 5xx that is a refusal of this image, not an
    outage: an XML error naming the parameter ``unauthorized`` or ``identifier``
    (``_REFUSAL_PARAMETERS``). Such an answer says the host is up, and comes at once,
    so callers do not count it toward the circuit breaker: three requests for stale
    ids used to close NLI off for a minute for every reader.
    """
    try:
        if not 500 <= int(resp.status_code) < 600:
            return False
        body = resp.content
    except Exception:
        return False
    if not isinstance(body, bytes):
        return False
    head = body[:1000]
    return any(parameter in head for parameter in _REFUSAL_PARAMETERS)


# Cap manual redirect following at the same default `requests` uses.
_MAX_REDIRECTS = 5


class RedirectNotAllowed(requests.exceptions.RequestException):
    """``nli_image_get`` did not follow a redirect its ``allowed_url`` refused.

    A refused hop says nothing about the NLI host's health, so callers that
    feed the circuit breaker catch this before ``RequestException``.
    """


def _get_once(url, *, verify, headers, timeout, stream, session=None, **kwargs):
    """Single ``requests.get`` (no auto-redirect) honouring ``verify``.

    When ``verify`` is False the ``InsecureRequestWarning`` is suppressed
    *host-scoped* — the ignore filter is installed inside a
    :func:`warnings.catch_warnings` block around this one call and torn down
    afterwards, so it never leaks to the rest of the process.
    ``session``: a ``requests.Session`` the caller holds alone (its open connections
    are reused); the per-request ``verify`` still decides the TLS policy.
    """
    get = session.get if session is not None else requests.get
    if verify:
        return get(
            url, headers=headers, timeout=timeout, stream=stream,
            verify=True, allow_redirects=False, **kwargs,
        )
    with warnings.catch_warnings():
        if InsecureRequestWarning is not None:
            warnings.simplefilter('ignore', InsecureRequestWarning)
        else:  # pragma: no cover - defensive packaging fallback
            warnings.simplefilter('ignore')
        return get(
            url, headers=headers, timeout=timeout, stream=stream,
            verify=False, allow_redirects=False, **kwargs,
        )


def nli_image_get(url, *, headers=None, timeout=None, stream=False,
                  allowed_url=None, session=None, **kwargs):
    """``requests.get`` with the NLI host TLS policy applied per-hop.

    For NLI image hosts, TLS verification is disabled (with host-scoped warning
    suppression); for every other host, ``verify=True``.

    Redirects are followed **manually** so the per-host policy is re-evaluated
    at EACH hop: a 30x from an allowlisted NLI host to a non-allowlisted host is
    fetched with ``verify=True``, so the TLS allowlist cannot be escaped via a
    redirect (legitimate same-/cross-host NLI redirects, e.g. Rosetta delivery,
    still work). Pass ``allow_redirects=False`` to disable following entirely.

    ``allowed_url``, if given, is called with each redirect target before it
    is requested; a target it rejects raises ``RedirectNotAllowed`` (a
    ``requests.RequestException``).
    Without it (the default, and every desktop caller) redirects are followed
    as before.

    ``session``: a ``requests.Session`` held by this call alone (the desktop image
    loader leases one per download), so a library's open connection is reused instead
    of a new TLS handshake per image (~0.6 s to Cambridge, measured 2026-11-22).

    Does NOT consult or feed the circuit breaker — the caller records
    success/failure so it can attach a call-site ``path``.
    """
    allow_redirects = kwargs.pop('allow_redirects', True)
    current_url = url
    redirects_left = _MAX_REDIRECTS
    from shared.bodleian_images import is_bodleian_host
    while True:
        # The Bodleian's image host: asked only by its one client (shared/bodleian_images.py,
        # GS-255). The desktop asks the website for those images (``via_website``).
        if is_bodleian_host(current_url):
            raise RedirectNotAllowed(f"The Bodleian's image host is asked only by its client: {host_of(current_url)}")
        verify = nli_verify_for(current_url)
        resp = _get_once(
            current_url, verify=verify, headers=nli_headers_for(current_url, headers), timeout=timeout,
            stream=stream, session=session, **kwargs,
        )
        if not allow_redirects:
            return resp
        nxt = getattr(resp, 'next', None)
        if nxt is None or not getattr(resp, 'is_redirect', False):
            return resp
        if redirects_left <= 0:
            raise requests.exceptions.TooManyRedirects(
                f'Exceeded {_MAX_REDIRECTS} redirects.', response=resp
            )
        # Release the redirect response (important with stream=True) before the
        # next hop, then re-evaluate the TLS policy against the new host.
        try:
            resp.close()
        except Exception:  # pragma: no cover - close is best-effort
            pass
        current_url = nxt.url
        if allowed_url is not None and not allowed_url(current_url):
            raise RedirectNotAllowed(
                f'Redirect to a host that is not allowed: {host_of(current_url)}',
                response=resp,
            )
        redirects_left -= 1


__all__ = [
    'NLI_IMAGE_HOSTS',
    'NLI_REFERER',
    'RedirectNotAllowed',
    'host_of',
    'is_nli_host',
    'nli_headers_for',
    'nli_refused',
    'nli_verify_for',
    'nli_image_get',
]
