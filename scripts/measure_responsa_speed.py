# -*- coding: utf-8 -*-
"""Responsa AND and line-break searches on the real index: phase timings, the rows they
return, and the fast search (shared/responsa_match.py) checked against the check
pattern alone. Read-only: nothing is written but --out.

Subcommands:
  run      time the measured queries with each regex engine, as execute_search runs
           them (`regex`: the desktop; `re`: the website's Linux workers), and
           fingerprint every row (uid, snippet, highlights, page spans, in order)
  compare  two `run` outputs: whether every query/engine pair returned the same rows,
           and the timings side by side. Exit 1 when any rows differ
  verify   the fast search against the check pattern alone, match by match (span and
           every word's span), on every whole-manuscript document a query reads.
           Needs a checkout whose compile_check takes `fast`

Phases of `run` (exclusive seconds): compile (word compiler, check and exact regex),
tantivy (lookups), doc_page / doc_agg / doc_seam (loading page, whole-manuscript and
seam documents), verify_page (the check on pages), cross_agg (the check on
whole-manuscript documents: AND, line breaks, page crossings), cross_seam, rows
(highlights, display data, page mapping, dedupe).

Measure another checkout with --repo (the code imported is that checkout's), so a
base and a branch are timed by the same script. Run them alternately, one query at a
time (--only), for a fair comparison: this machine's load moves single runs by 2x.

    python -X utf8 scripts/measure_responsa_speed.py run --out after.json
    python -X utf8 scripts/measure_responsa_speed.py run --repo ../base --out before.json
    python -X utf8 scripts/measure_responsa_speed.py compare before.json after.json
    python -X utf8 scripts/measure_responsa_speed.py verify --engine re

The index is --index or GENIZAH_INDEX_DIR (docs/guides/ENV_VARS.md). Results of
2026-12-09: docs/specs/responsa-and-line-speed-measurements.md.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
from collections import defaultdict
from contextlib import nullcontext
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

# key, query, kind. B*: controls the fast search does not take.
QUERIES = [
    ('B1', 'שלום עליכם', 'baseline'),
    ('B2', '#תורה', 'baseline'),
    ('A1', 'משה AND אהרן', 'and'),
    ('A2', 'שלום AND ברכה', 'and'),
    ('A3', 'תורה AND מצוה AND ישראל', 'and'),
    ('A4', '#כהן AND לוי', 'and'),
    ('L1', '|ברוך', 'line'),
    ('L2', 'שלום|', 'line'),
    ('L3', '|ברוך אתה', 'line'),
    ('L4', 'ישראל | שלום', 'line'),
    ('L5', 'ברוך [|1] אמן', 'line'),
]

# The queries `verify` checks by default: AND and line breaks over whole manuscripts.
VERIFY_QUERIES = ['משה AND אהרן', '#משה AND אהרן AND ישראל', '#כהן AND לוי', 'ישראל | שלום',
                  '|ישראל', 'שלום|', '|ישראל | שלום|', '#ישראל [|1] שלום']

OPTIONS = {'responsa_mode': True, 'variants': False, 'ja': False, 'flex_spacing': False,
           'bidirectional': False, 'variant_mode': 'exact'}


def fingerprint(rows):
    """What a row shows, in order: enough to tell two runs' results apart."""
    out = []
    for r in rows:
        d = r.get('display') or {}
        out.append({
            'uid': r.get('uid'), 'id': d.get('id'), 'source': d.get('source'),
            'scope': r.get('scope'), 'snippet': r.get('snippet'),
            'raw_file_hl': r.get('raw_file_hl'),
            'page_highlights': [(p.get('uid'), p.get('span') and list(p.get('span')))
                                for p in (r.get('page_highlights') or [])],
            'cross_page': r.get('cross_page'),
            'hp': hashlib.sha1((r.get('highlight_pattern') or '').encode('utf-8')).hexdigest()[:12],
            'warn': r.get('responsa_warning'), 'exp': r.get('responsa_expanded_count'),
            'full_text_sha': hashlib.sha1((r.get('full_text') or '').encode('utf-8')).hexdigest()[:12],
        })
    return out


def compare(before, after):
    """(markdown table lines, every pair identical) for two `run` outputs."""
    def by_key(results):
        return {(r['engine'], r['key']): r for r in results if r.get('rep', 0) == 0}

    b, a = by_key(before), by_key(after)
    lines = ['| engine | key | query | rows | before s | after s | x | same rows | cross_agg before -> after |',
             '|---|---|---|---|---|---|---|---|---|']
    ok = True
    for k in sorted(b):
        rb = b[k]
        ra = a.get(k)
        if ra is None:
            lines.append(f"| {k[0]} | {k[1]} | `{rb['query']}` | (missing after) |")
            ok = False
            continue
        same = (rb['fp'] == ra['fp'] and rb['rows'] == ra['rows'] and rb['error'] == ra['error']
                and not rb['timeout'] and not ra['timeout'])
        ok &= same
        cross = f"{rb['phases'].get('cross_agg', 0):.1f} -> {ra['phases'].get('cross_agg', 0):.1f}"
        lines.append(f"| {k[0]} | {k[1]} | `{rb['query']}` | {rb['rows']} | {rb['wall']:.2f} | "
                     f"{ra['wall']:.2f} | {rb['wall'] / max(ra['wall'], 1e-9):.1f} | "
                     f"{'yes' if same else 'NO'} | {cross} |")
    for k in sorted(set(a) - set(b)):
        lines.append(f"| {k[0]} | {k[1]} | `{a[k]['query']}` | (missing before) |")
        ok = False
    return lines, ok


def _setup(repo, index):
    """Import the code of *repo* (a checkout), reading *index*."""
    if index:
        os.environ['GENIZAH_INDEX_DIR'] = index
    repo = str(Path(repo).resolve())
    sys.path.insert(0, repo)
    os.chdir(repo)          # the engine reads some data files relative to the checkout


def _engine():
    from shared.metadata_manager import MetadataManager
    from shared.variants import VariantManager
    import shared.search_engine as se
    meta = MetadataManager()
    meta._load_heavy_caches_bg()
    return se.SearchEngine(meta, VariantManager(), worker_mode=True, open_local=False), meta


def _engines():
    from shared.search_regex import isolated_matching
    return {'regex': nullcontext, 're': lambda: isolated_matching(native=True)}


class _Phases:
    """Exclusive time per phase, from wrappers around the engine's steps."""

    def __init__(self):
        self.time = defaultdict(float)
        self.count = defaultdict(int)
        self.stack = []
        self.scope = 'page'
        self.missing = []

    def timed(self, label):
        def deco(f):
            def wrapped(*a, **k):
                lab = label() if callable(label) else label
                t0 = time.perf_counter()
                self.stack.append([lab, 0.0])
                try:
                    return f(*a, **k)
                finally:
                    lab, child = self.stack.pop()
                    elapsed = time.perf_counter() - t0
                    self.time[lab] += elapsed - child
                    self.count[lab] += 1
                    if self.stack:
                        self.stack[-1][1] += elapsed
            wrapped.__wrapped__ = f
            return wrapped
        return deco

    def wrap(self, owner, name, label):
        """Time *owner.name* as *label*; a name this checkout lacks is reported, not fatal."""
        f = getattr(owner, name, None)
        if f is None:
            self.missing.append(f'{getattr(owner, "__name__", owner)}.{name}')
            return
        setattr(owner, name, self.timed(label)(f))

    def check_label(self):
        return {'page': 'verify_page', 'seam': 'cross_seam'}.get(self.scope, 'cross_agg')

    def searcher(self, inner, seam=False):
        phases = self

        class Proxy:
            def __getattr__(self, name):
                return getattr(inner, name)

            def doc(self, addr):
                t0 = time.perf_counter()
                d = inner.doc(addr)
                if seam:
                    phases.scope = 'seam'
                else:
                    try:
                        s = d['scope'][0]
                    except Exception:  # noqa: BLE001 -- a doc without a scope is a page
                        s = 'page'
                    phases.scope = 'page' if s == 'page' else 'agg'
                elapsed = time.perf_counter() - t0
                phases.time['doc_' + phases.scope] += elapsed
                phases.count['doc_' + phases.scope] += 1
                if phases.stack:
                    phases.stack[-1][1] += elapsed
                return d
        return Proxy()


def cmd_run(args):
    import shared.search_engine as se
    import shared.responsa_match as rm
    from shared.config import Config

    t0 = time.perf_counter()
    eng, meta = _engine()
    print(f'engine ready {time.perf_counter() - t0:.1f}s index={Config.INDEX_DIR}', flush=True)
    ph = _Phases()
    ph.wrap(se, '_top_hits', 'tantivy')
    ph.wrap(rm.CompiledResponsa, 'retrieval', 'tantivy')
    for name in ('compile_responsa_components', 'compile_responsa_line_groups'):
        ph.wrap(se, name, 'compile')
    ph.wrap(rm._CheckPattern, '__init__', 'compile')
    ph.wrap(rm._CheckPattern, '_exact_regex', 'compile')
    ph.wrap(rm._CheckPattern, 'search', ph.check_label)
    ph.wrap(se, '_strip_brackets', ph.check_label)
    for name in ('_highlight_pair', '_aggregate_result_row', '_map_span_to_pages', '_parse_boundaries',
                 '_deduplicate', '_seam_result_row', '_order_all_star'):
        ph.wrap(se.SearchEngine, name, 'rows')
    ph.wrap(se, '_without_excluded', 'rows')
    ph.wrap(se, '_matched_page_text', 'rows')
    ph.wrap(meta, 'get_display_data', 'rows')
    if ph.missing:
        print('not timed (absent in this checkout):', ', '.join(ph.missing), flush=True)
    eng.searcher = ph.searcher(eng.searcher)
    if getattr(eng, 'seam_searcher', None) is not None:
        eng.seam_searcher = ph.searcher(eng.seam_searcher, seam=True)
    eng.execute_search('ספר', 'literal', 0, corpus_scope='genizah')     # warm the caches

    engines = _engines()
    only = set(args.only.split(',')) if args.only else None
    results = []
    for engine_name in args.engines.split(','):
        for key, query, kind in QUERIES:
            if only and key not in only:
                continue
            for rep in range(args.repeat):
                ph.time.clear()
                ph.count.clear()
                se.consume_last_search_cutoff()
                started = time.perf_counter()
                fired = {'v': False}

                def progress(_i, _total):
                    if time.perf_counter() - started > args.timeout:
                        fired['v'] = True
                        raise InterruptedError('timed out')
                err, rows = None, []
                try:
                    with engines[engine_name]():
                        rows = eng.execute_search(query, 'exact', 0, progress_callback=progress,
                                                  responsa_options=dict(OPTIONS), corpus_scope='genizah')
                except Exception as exc:  # noqa: BLE001 -- recorded with the run
                    err = f'{type(exc).__name__}: {exc}'
                wall = time.perf_counter() - started
                phases = {k: round(v, 3) for k, v in sorted(ph.time.items())}
                phases['other'] = round(wall - sum(ph.time.values()), 3)
                rec = {'engine': engine_name, 'key': key, 'query': query, 'kind': kind, 'rep': rep,
                       'wall': round(wall, 3), 'rows': len(rows), 'error': err, 'timeout': fired['v'],
                       'phases': phases, 'counts': dict(ph.count)}
                if rep == 0:
                    rec['fp'] = fingerprint(rows)
                results.append(rec)
                print(f"{engine_name:5} {key} {kind:8} wall={wall:7.2f}s rows={len(rows):6} err={err} "
                      + ' '.join(f'{k}={v}' for k, v in phases.items()), flush=True)
                Path(args.out).write_text(json.dumps(results, ensure_ascii=False), encoding='utf-8')
    return 0


def cmd_compare(args):
    before = json.loads(Path(args.before).read_text(encoding='utf-8'))
    after = json.loads(Path(args.after).read_text(encoding='utf-8'))
    lines, ok = compare(before, after)
    print('\n'.join(lines))
    print('ALL IDENTICAL' if ok else 'DIFFERENCES FOUND')
    return 0 if ok else 1


def cmd_verify(args):
    import shared.search_engine as se
    from shared.responsa import _parse_line_break_query, has_document_and

    eng, _meta = _engine()
    route = _engines()[args.engine]
    bad = 0
    for query in args.query or VERIFY_QUERIES:
        opts = dict(OPTIONS, within_document=has_document_and(query))
        groups, gaps = _parse_line_break_query(query)
        if groups is not None:
            compiled = se.compile_responsa_line_groups(groups, gaps, opts, eng.var_mgr, query_has_brackets=False)
        else:
            compiled = eng._compile_responsa(query, opts, 0)
        try:
            fast, plain = compiled.compile_check(), compiled.compile_check(fast=False)
        except TypeError:
            print('this checkout has no fast search to verify')
            return 2
        lookup = compiled.retrieval(eng.index, has_content_search=eng._has_content_search, flex_spacing=False,
                                    within_document=opts['within_document'],
                                    reversed_field=eng._reversed_words_field(eng.index))
        hits = eng.searcher.search(eng._and_query(lookup, 'scope:system OR scope:part'), args.limit).hits
        texts = [se._strip_brackets(eng.searcher.doc(a)['content'][0]) for _s, a in hits]

        def matches(rx, text):
            out = []
            m = rx.search(text)
            while m is not None and len(out) < args.matches:
                out.append((m.span(), tuple(m.span(n) for n, _s, _e in compiled.groups)))
                m = rx.search(text, m.start() + 1)
            return out

        with route():
            t = time.perf_counter()
            want = [matches(plain, text) for text in texts]
            t_plain = time.perf_counter() - t
            t = time.perf_counter()
            got = [matches(fast, text) for text in texts]
            t_fast = time.perf_counter() - t
        diffs = [i for i, (x, y) in enumerate(zip(want, got)) if x != y]
        bad += len(diffs)
        kind = compiled.fast[0] if compiled.fast else 'none'
        print(f'{query} | fast={kind} documents={len(texts)} characters={sum(map(len, texts))} '
              f'matched={sum(1 for w in want if w)} pattern-alone={t_plain:.1f}s fast={t_fast:.1f}s '
              f'differences={len(diffs)}', flush=True)
        for i in diffs[:3]:
            print('  document', hits[i][1], want[i], got[i])
    print('NO DIFFERENCES' if not bad else f'{bad} DIFFERENCES')
    return 0 if not bad else 1


def main(argv=None):
    if hasattr(sys.stdout, 'reconfigure'):
        sys.stdout.reconfigure(encoding='utf-8', errors='backslashreplace')
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    sub = parser.add_subparsers(dest='command', required=True)
    for name in ('run', 'verify'):
        p = sub.add_parser(name)
        p.add_argument('--repo', default=str(ROOT), help='the checkout whose code is measured')
        p.add_argument('--index', default=None, help='the index folder (default: GENIZAH_INDEX_DIR)')
        if name == 'run':
            p.add_argument('--out', required=True)
            p.add_argument('--engines', default='regex,re')
            p.add_argument('--only', default=None, help='keys, e.g. A1,L4')
            p.add_argument('--timeout', type=float, default=1200.0)
            p.add_argument('--repeat', type=int, default=1)
        else:
            p.add_argument('--query', action='append', help='repeat for several (default: AND and line queries)')
            p.add_argument('--engine', choices=('re', 'regex'), default='re',
                           help='re: the pattern alone has no per-call time limit there')
            p.add_argument('--limit', type=int, default=100_000, help='documents per query')
            p.add_argument('--matches', type=int, default=3, help='successive matches per document')
    p = sub.add_parser('compare')
    p.add_argument('before')
    p.add_argument('after')
    args = parser.parse_args(argv)
    if args.command == 'compare':
        return cmd_compare(args)
    if args.command == 'run':
        args.out = str(Path(args.out).resolve())     # before _setup changes the folder
    _setup(args.repo, args.index)
    return cmd_run(args) if args.command == 'run' else cmd_verify(args)


if __name__ == '__main__':
    sys.exit(main())
