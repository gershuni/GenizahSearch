"""List the manuscript features that filters.criteria accepts (GET /api/criteria).

Usage:
    python criteria.py --keys-only            # sections, criterion keys and kinds
    python criteria.py --criterion style      # one criterion with its values
    python criteria.py                        # everything (long)

Copy keys and values exactly into --criteria-json (search.py, stage.py) or
filters.criteria: a value this list does not give is 400
unresolvable_filter_value, never a silent no-match. Send `value`, not a label.
"""
from __future__ import annotations

import argparse
import json
import sys

import requests

try:
    from . import _config, throttle
except ImportError:
    import os
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import _config, throttle  # type: ignore


def call_criteria(*, base_url: str | None = None, timeout: float = 60.0) -> dict:
    """Single request; preserve errors, HTTP status and Retry-After without retrying.

    The server builds the list once per process: the first call after a restart can
    take about 20 seconds (hence the 60 s timeout); later ones are immediate.
    """
    # Its own bucket, apart from search/browse/parallels and details. The list is
    # the same on every call, so one call per session is the norm.
    throttle.acquire('criteria', rpm=min(24, _config.get_rpm()), burst=1)
    try:
        response = requests.get(_config.resolve_base_url(base_url) + '/api/criteria',
                                headers=_config.request_headers(), timeout=timeout)
    except requests.exceptions.Timeout:
        return {'error': {'code': 'transport_timeout', 'message':
                          f'Criteria request timed out after {timeout}s; no complete response received.'}}
    except requests.exceptions.RequestException as exc:
        return {'error': {'code': 'connection_error', 'message': str(exc)}}
    try:
        data = response.json()
    except ValueError:
        data = None
    if not isinstance(data, dict):
        data = {'error': {'code': 'invalid_response', 'message': 'Expected a JSON object from the criteria endpoint.'}}
    if response.status_code >= 400 and not isinstance(data.get('error'), dict):
        data = {'error': {'code': 'http_error', 'message': 'Criteria endpoint rejected the request.'}}
    if isinstance(data.get('error'), dict):
        data['error']['http_status'] = response.status_code
        if 'Retry-After' in response.headers:
            data['error']['retry_after'] = response.headers['Retry-After']
    return data


def keys_only(data: dict) -> dict:
    """The sections and their criteria without the value lists."""
    out = []
    for section in data.get('sections') or []:
        out.append({
            'key': section.get('key'),
            'label_en': section.get('label_en'),
            'criteria': [{k: c.get(k) for k in ('key', 'kind', 'label_en', 'sources',
                                                 'unit', 'available') if k in c}
                         for c in section.get('criteria') or []],
        })
    return {'corpus': data.get('corpus'), 'uncatalogued': data.get('uncatalogued'),
            'sections': out}


def select(data: dict, keys: list[str]) -> dict:
    """Only the named criteria (with their values), in the response's order."""
    wanted = set(keys)
    found = [c for section in data.get('sections') or []
             for c in section.get('criteria') or [] if c.get('key') in wanted]
    missing = sorted(wanted - {c.get('key') for c in found})
    result = {'corpus': data.get('corpus'), 'uncatalogued': data.get('uncatalogued'),
              'criteria': found}
    if missing:
        result['not_listed'] = missing
    return result


def _main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    view = parser.add_mutually_exclusive_group()
    view.add_argument('--keys-only', action='store_true',
                      help='Sections and criterion keys, kinds and sources; no values.')
    view.add_argument('--criterion', action='append', default=None,
                      help='A criterion key to print with its values (repeatable).')
    parser.add_argument('--base-url')
    args = parser.parse_args(argv)
    result = call_criteria(base_url=args.base_url)
    if 'error' not in result:
        if args.keys_only:
            result = keys_only(result)
        elif args.criterion:
            result = select(result, args.criterion)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 1 if 'error' in result else 0


if __name__ == '__main__':
    _config.utf8_output()
    sys.exit(_main())
