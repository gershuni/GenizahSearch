# -*- coding: utf-8 -*-
"""Print, by month, how often the website asked the Bodleian for an image (GS-255).

The website's server is GenizahSearch's one client of the Bodleian's Genizah Fragments
site (shared/bodleian_images.py). It counts each day's requests in
``requests_by_day.json``, in its image folder. This prints those counts summed by month,
for the report promised to the Bodleian.

    python scripts/bodleian_requests.py                  # the server's own folder
    python scripts/bodleian_requests.py --dir D:\\cache\\bodleian
    python scripts/bodleian_requests.py --days           # each day, not each month

Columns: ``asked`` (requests sent), ``fetched`` (answered with the image), ``refused`` (the
bot check's page, 401, 403, 429, 5xx), ``missing`` (404, 410), ``failed`` (timeout, lost
connection), ``other`` (any other answer), ``from_disk`` (served from the server's copy, no
request) and ``not_asked`` (held back by the cap or a pause).
"""
from __future__ import annotations

import argparse
import json
import os
import sys

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from shared.bodleian_images import COUNT_NAMES, default_cache_dir, monthly_counts  # noqa: E402


def render(rows: dict) -> str:
    header = ['period', *COUNT_NAMES]
    lines = ['\t'.join(header)]
    for period in sorted(rows):
        counts = rows[period]
        lines.append('\t'.join([period, *(str(counts.get(name, 0)) for name in COUNT_NAMES)]))
    return '\n'.join(lines)


def server_folder() -> str:
    """The website server's image folder: its ``.env`` read first, as ``web/main.py`` reads it
    (never overriding a variable already set), so a ``BODLEIAN_IMAGE_CACHE_DIR`` set only
    there is found too."""
    try:
        from dotenv import load_dotenv
    except ImportError:   # pragma: no cover -- python-dotenv is a dependency of the website
        pass
    else:
        load_dotenv()
    return default_cache_dir()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--dir', default=None, help='the image folder (default: the server\'s own)')
    parser.add_argument('--days', action='store_true', help='each day rather than each month')
    args = parser.parse_args(argv)

    folder = args.dir or server_folder()
    path = os.path.join(folder, 'requests_by_day.json')
    try:
        with open(path, encoding='utf-8') as fh:
            by_day = json.load(fh)
    except FileNotFoundError:
        print(f'No counts yet: {path} does not exist.', file=sys.stderr)
        return 1
    except ValueError as exc:
        print(f'{path} is not JSON: {exc}', file=sys.stderr)
        return 1
    print(render(by_day if args.days else monthly_counts(by_day)))
    return 0


if __name__ == '__main__':
    sys.exit(main())
