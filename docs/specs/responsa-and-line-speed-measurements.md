# Responsa AND and line-break search speed: measurements (2026-12-09)

Responsa searches with `AND`, or with a line break (`|word`, `word|`, `word | word`,
`[|N]`), were slow on the desktop. This page records what was measured, the cause, and the
timings before and after the change that made them search only where a match can start
(`shared/responsa_match.py`: `_LineSearch`, `_AndSearch`, `_Scanner`). Every figure here
comes from `scripts/measure_responsa_speed.py`, or from the same method in the session that
made the change; the commands to repeat them are at the end.

## Setup

- Real Tantivy index, Genizah corpus, Windows, Python 3.11.9, `regex` 2026.9.10.
- `execute_search` in Responsa mode, as the apps call it, with each regex engine:
  `regex` (the desktop, in process) and stdlib `re` (the website's Linux workers,
  `isolated_matching(native=True)`).
- Base: `master-main` at 49b8859. After: the change.
- Phases are exclusive seconds. `cross_agg` is the check pattern run over whole-manuscript
  and part documents: the time AND and line queries spend finding matches across page
  breaks.

## Cause

`_responsa_crossings` sends AND and line queries through the whole-manuscript route: every
`scope:system` / `scope:part` document the lookup offers is read in full, 850-925 million
characters for a common word. The check pattern was tried at every position:

- AND: `(?=lead)(?=[\s\S]*A0)...(?=[\s\S]*An)term`, each word's piece opening with a
  lookbehind, each lookahead reading to the text's end;
- line: `^.*word ... .*$` in MULTILINE.

The `regex` module pays for the lookbehinds at every position, so the desktop suffered most.
In a baseline taken under load, `cross_agg` was 60-85% of the time: A4 89 of 116 s, L4 116
of 137 s.

## Timings: desktop (`regex`)

Base and after were run alternately, one query at a time, two rounds each; min / max of the
two rounds. The rows were identical in all four runs of each query.

| key | query | before (s) | after (s) | x | cross_agg (s) |
|---|---|---|---|---|---|
| B2 | `#תורה` (control, not affected) | 14.8 / 14.9 | 14.8 / 14.8 | 1.0 | - |
| A1 | `משה AND אהרן` | 27.7 / 28.2 | 12.6 / 13.2 | 2.2 | 15.1 -> 3.4 |
| A4 | `#כהן AND לוי` | 46.2 / 46.8 | 11.2 / 11.4 | 4.1 | 35.6 -> 3.4 |
| L3 | `\|ברוך אתה` | 23.1 / 38.4 | 9.7 / 15.4 | 2.4 | 15.1 -> 2.1 |
| L4 | `ישראל \| שלום` | 62.5 / 63.0 | 13.8 / 13.9 | 4.5 | 52.7 -> 6.6 |
| L5 | `ברוך [\|1] אמן` | 48.8 / 48.9 | 8.1 / 8.1 | 6.0 | 40.9 -> 2.0 |

## Timings: every query, both engines

One whole run of base, then one of the change. Rows identical for all 22 query/engine pairs.
The `regex` controls (B1, B2) also ran about 2x faster in the second run: that is load and
cache, not the change (the alternating runs above show the control at 1.0x), so for `regex`
the table above is the one to trust.

| key | query | regex before | regex after | re before | re after | cross_agg, re |
|---|---|---|---|---|---|---|
| A1 | `משה AND אהרן` | 37.8 | 13.3 | 21.9 | 11.4 | 13.2 -> 3.1 |
| A2 | `שלום AND ברכה` | 20.2 | 9.3 | 18.1 | 7.9 | 11.7 -> 2.0 |
| A3 | `תורה AND מצוה AND ישראל` | 17.0 | 9.6 | 20.3 | 8.5 | 14.7 -> 3.3 |
| A4 | `#כהן AND לוי` | 45.4 | 11.1 | 23.6 | 9.7 | 15.7 -> 3.0 |
| L1 | `\|ברוך` | 5.1 | 3.4 | 2.9 | 2.7 | (pages only) |
| L2 | `שלום\|` | 11.1 | 2.5 | 2.4 | 1.9 | (pages only) |
| L3 | `\|ברוך אתה` | 31.8 | 9.0 | 10.9 | 8.5 | 4.3 -> 1.9 |
| L4 | `ישראל \| שלום` | 72.6 | 13.5 | 17.8 | 12.0 | 10.9 -> 4.2 |
| L5 | `ברוך [\|1] אמן` | 51.4 | 8.0 | 14.1 | 13.3 | 8.1 -> 3.1 |
| B1 | `שלום עליכם` (control) | 0.6 | 0.3 | 0.10 | 0.13 | - |
| B2 | `#תורה` (control) | 29.5 | 15.3 | 7.0 | 7.3 | - |

What is left in an AND or line query is mostly reading the whole-manuscript documents
(`doc_agg`, 3-6 s) and building the rows. The website gains less: `re` was already faster.

Timings on the measuring machine moved by up to 2x with its load; an earlier baseline taken
while other jobs ran had A4 at 116 s and L4 at 137 s on `regex`. Compare only runs made
alternately.

## Same results

The rows fingerprint (`fingerprint` in the script) covers every row in order: uid, scope,
snippet, highlights, page spans, the cross-page flag and a hash of the full text.

Match by match, the fast search against the check pattern alone (`verify --engine re`, on the
final code), on every whole-manuscript and part document the query's own lookup
offers: the span and every word's span, the first three successive matches per document.
0 differences:

| query | documents | characters | matched | pattern alone (s) | fast (s) |
|---|---|---|---|---|---|
| `משה AND אהרן` | 7,374 | 854,603,390 | 7,373 | 48.4 | 2.6 |
| `#משה AND אהרן AND ישראל` | 6,213 | 847,472,126 | 6,212 | 77.5 | 5.6 |
| `#כהן AND לוי` | 4,385 | 866,974,699 | 4,385 | 59.2 | 2.6 |
| `ישראל \| שלום` | 8,969 | 924,210,768 | 871 | 12.1 | 2.9 |
| `\|ישראל` | 45,476 | 1,234,630,527 | 14,936 | 4.0 | 3.4 |
| `שלום\|` | 16,351 | 976,930,556 | 5,078 | 10.1 | 1.1 |
| `\|ישראל \| שלום\|` | 8,969 | 924,210,768 | 29 | 5.2 | 2.6 |
| `#ישראל [\|1] שלום` | 9,398 | 933,165,858 | 1,149 | 30.8 | 4.5 |

Earlier, on `regex` and with the first version of the scanner, the same comparison over the
documents of `משה AND אהרן` and `ישראל | שלום` also found 0 differences (for example
`#ישראל [|1] שלום`: 469.7 s for the pattern alone, 85.1 s fast). The windowed, shared-part
scanner was then compared with the plain one: the same starts for `#כהן`, `לוי`, `#לוי#`,
`משה`, `#משה`, `אהרן`, `#ישראל#`, `ישראל`, `#שלום` and `שלום#`, about 2.6 billion characters
in all (`#ישראל#`: 4.4 s against 153 s).

The tests that pin this are `tests/test_responsa_fast_search.py`.

## Repeating the measurements

```
python -X utf8 scripts/measure_responsa_speed.py run --out after.json
python -X utf8 scripts/measure_responsa_speed.py run --repo <base checkout> --out before.json
python -X utf8 scripts/measure_responsa_speed.py compare before.json after.json
python -X utf8 scripts/measure_responsa_speed.py verify --engine re
```

`--repo` measures another checkout's code with the same script. For a fair comparison run
base and after alternately, one query at a time (`--only A4`). `compare` exits 1 when any
query/engine pair returned different rows; `verify` exits 1 on any difference.
