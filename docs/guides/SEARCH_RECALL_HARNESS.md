# Search recall harness

> Last updated: 2026-12-06

How much each word search mode finds, and what it finds that it should not, measured
against scholarly transcriptions. The script is `scripts/measure_search_recall.py`; its
logic is `scripts/search_recall.py` (words, gold, searches) and `scripts/search_recall_stats.py`
(estimators, placement audit, holdout registration); its tests are `tests/test_search_recall.py`.
It changes nothing in the product. It needs the real index and sidecars, so it is run on a
machine that has them, and it writes only to the directory it is given.

This guide describes the method. It holds no results.

## What it measures

The text search has three word-level modes over the machine transcriptions (HTR): Exact,
Variants (letter-confusion pairs at three levels: Basic, Extended, Maximum) and Fuzzy. The
harness asks of each mode, as a visitor who has chosen nothing runs it (the website's
defaults, `web/variant_preferences.py::default_search`; Exact is the engine's `literal`):

1. **Can it match the page?** A word is searched in its own manuscript only
   (`restrict_sys_ids`), completely (`ids_only`), with the mode configured as in production,
   variant budget included. Found means the page the word is on comes back. This is the
   headline. A restricted search cannot reach the 50,000-candidate cap, so its misses are
   told apart: no match with the full expansion, no match with the expansion cut by the
   8,000-form variant budget, and stopped by the time limit.
2. **Does a user see the page?** A seeded subsample is also searched as the website shows it:
   the whole corpus, the first 50 rows. Recall at 1, 10 and 50 **as a user gets it** counts
   every query: a page not in the rows is a failure whatever the cause, and the cause is a
   label (ranked below 50, candidate cap, variant budget, stopped, not matched, error). A
   conditional figure without the capped queries is shown beside it, labelled, never instead.
3. **What does the mode add?** Of the rows shown, the share whose page does not hold the
   query exactly (what the mode added over Exact), and, where a returned page is itself a
   gold page, whether its edition holds the query (see Precision below).
4. **What does the HTR hold?** Every sampled word is classed by what the page's machine
   transcription holds of it. This is the denominator that gives the recall a meaning.
5. **How long does a search take?** Seconds per search, per mode.

### The gold

A page counts as gold when the editions builder (`shared/editions_indexer.py`) places a
scholarly edition on it: an FGP row by its C-number and the NLI image list, in a manuscript
with one image set and as many pages as images; a PGP text by its fragment's own IIIF
canvas, by the side its fragment link names in a two-page fragment, or on a manuscript's
only page. The placement uses identifiers only, never the text, so the page a word must be
found on is not chosen by a matcher of the kind being measured. Editions only: translations,
texts the builder cannot place, and the parts of a joined text that lie on another fragment
are counted and left out. Two parts of one edition on one page are one text.

Placement is not proof of identity: one C-number can file different photographs. So:

- a page on which two different texts of one source land is left out and counted (the
  builder has already made identical texts one document); between an FGP and a PGP text of
  one page, a seeded hash picks;
- `placement_audit.csv` lists a seeded draw of 60 sampled pages, each with its shelfmark, page
  number, NLI image, its address on the website and the edition's first two lines, for a
  person to mark `right` or `wrong`. Until the marked file is passed back with
  `--placement-audit`, every output says "placement unaudited" and no bound is claimed;
- with the marked audit, the placement error rate *p* and its interval stand beside every
  headline, and so does a bound on the recall of correctly placed pages: with recall *R* over
  all gold pages and the recall on misplaced pages anywhere between 0 and 1, the recall of
  correctly placed pages lies in [(*R* − *p*)/(1 − *p*), *R*/(1 − *p*)], evaluated at the
  interval's upper limit and clipped to [0, 1]. The bound is claimed for the page-weighted
  figure only: the audit estimates the share of pages misplaced, and a misplaced page can hold
  far more words than the others, so that share bounds nothing about the occurrence-weighted
  figure, which says so;
- a page every sampled word of which is absent from its HTR is flagged "possible
  misplacement". It stays in the gold (dropping pages by their text would bring back the
  circularity the gold avoids). The headline is also given without flagged pages, labelled a
  sensitivity estimate: it is not a bound, and it filters nothing.

The editions are kept out of the searched corpus (every search passes
`sources='automatic'`): they are the gold, and would otherwise find themselves. A returned
edition stops the run.

### What the editor wrote

The editions cleaner (`shared/edition_search_text.py`) drops editorial signs and keeps their
letters: a restoration, an expansion, an interlinear addition, a deleted word all reach the
cleaned text as ordinary Hebrew. Each cleaned word is therefore tagged from the **original**
edition under the row's own convention, and attached through the cleaner's own character
map:

| Convention | Signs read |
|---|---|
| the Genuzot team's FGP rows (`shared/fgp_marks_legend.py`) | `(…)` deleted, `((…))` erased, `(old){new}` corrected, `^…^` `\|…\|` `¦…¦` `=…=` `\…/` between the lines or in the margin, `?…?` doubtful, `<…>` and `«…»` other, a lone `/` two readings |
| every other FGP row, and PGP | `[…]` `(…)` `<…>` restored or expanded, `⟦…⟧` deleted, `\…/` `^…^` between the lines, `(?)` or `?` doubtful, `\|` inside a word a line break, a lone `/` two readings |

Square brackets restore under both (in the Genuzot Talmud list they mark an addition; excluded
either way), and a run of dots is a lacuna. Spans run across line breaks; a span still open at
the end of a text covers the rest of it and is counted. A word takes one tag for all its
letters: `supplied` when any of it is restored or expanded (`של[ו]ם` too), `corrected` when
some letters are struck and others kept, otherwise the strongest it carries (`deleted`,
`interlinear`, `doubtful`, `lacuna`, `line_broken`, `other`). **Only `as_written` words are
ever sampled**; the tags stay in `gold.jsonl` and are counted in `gold_meta.json`.

Three checks per text; when one fails, the text is never repaired, and every page it is
placed on is refused (whatever else lands there) and counted: the convention must reproduce the
builder's own cleaned text; the cleaner's character map must hold (every kept character is the
original's); and the mask's words and the cleaner's tokens must line up, each cleaned token
coming from exactly one word of the original, in order. The cleaned tokens are the cleaner's
own, so the last check catches the one way the two can part: the cleaner joining two words of
the original whose tags could differ.

### The queries

A query word is an `as_written` token of two Hebrew letters or more, points removed; a token
holding brackets, quote marks (abbreviations), a doubtful sign, editorial signs, digits, Latin
or Arabic script, or a lacuna is left out and counted by its reason. For each frequency band a
page has (rare: under 10 occurrences per million edition words; mid: under 500; common), **one
occurrence** is drawn by seeded hash from the page's eligible occurrences in that band, and it
carries their number (`weight`). One two-word phrase of adjacent eligible words is drawn the
same way. Pages are drawn by a seeded hash of each page, so a page's place in the draw
depends only on its own hash.

### The classes (what the HTR holds of a word)

Against every index document of the page (V0.8 and V0.7), with words read as Exact's
whole-word test reads them (letters, digits and `_` continue a word; marks, quotes and lacuna
brackets are looked past; anything else ends it):

| Class | The HTR page holds |
|---|---|
| `exact` | the word itself |
| `split` | the word as two adjacent words (a space inserted) |
| `merged` | the word joined to its neighbour in the edition (a space lost) |
| `edit1` / `edit2` | a word one or two edits away (OSA distance) |
| `absent` | none of these: a misreading beyond two edits, or text the HTR does not cover |

Phrases have their own classes (`phrase_exact`, `phrase_merged`, `phrase_words_apart`,
`phrase_other`) and are reported apart from words.

Recall by class is the figure that matters: Exact on `exact` words should be near 100% (the
run stops if it falls under half after 30 such words, since the harness and the engine would
then disagree about what a word is); Variants and Fuzzy on `edit1` and `edit2` are what
those modes are for; `absent` is what no word mode can find.

A second pass aligns the page's edition words to its HTR words and records what each
occurrence was read as. The letter substitutions, insertions and deletions, and the spacing
errors, between two anchored stretches go to `confusions.csv`.

### Estimators and intervals

Two figures, always side by side:

- **page-weighted** (the headline): a page's score is the mean of its sampled words' outcomes,
  the figure the mean of the page scores; per band, the mean over the pages that have that band;
- **occurrence-weighted**: each word weighted by the occurrences of its band on its page, the
  figure their weighted ratio.

Intervals resample whole manuscripts and recompute the same estimator on each resample (the
words of a page, and the pages of a manuscript, are not independent). Every pair of modes is
compared on the same words with the same weights (`paired` in `summary.json`): the difference,
its interval and its one-sided lower bound, overall, by band and by class.
`scripts/analyze_paired_outcomes.py` takes no weights; the `paired_*.jsonl` files feed it for
the unweighted figure (every query alike).

As a guide to size: with three words a page, a design effect of about 1.6 and a recall near
one half, plus or minus 3 points needs about 1,700 words (about 570 pages).

## What the numbers will not tell

- **Anything about unedited material.** The gold is pages with a placed scholarly edition:
  imaged manuscripts with one image set (single leaves and bifolia, rarely codices), texts
  scholars chose to edit, probably more legible than the average fragment. The run prints how
  many pages that is; it is a small share of the index.
- **HTR error apart from editorial choice.** An edition is a scholar's reading: plene or
  defective spellings and silent normalisations count against the HTR in `edit1` and `edit2`
  as if they were misreadings. Marked restorations and corrections are left out.
- **Precision over the corpus.** There is no gold for a false positive in general. The
  gold-judged precision covers only returned pages that are usable gold pages of the same
  split (not a page where two texts of one source land, nor one refused by the text checks;
  never the query's own page) whose edition covers at least 60% of the HTR page's letters;
  those pages are not a random part of the results, and an edition that misses part of its
  page makes the figure a lower bound.
- **Pages the model learned from.** The transcription model may have been trained in part on
  FGP and PGP pages, and nothing in the data says which gold pages those are. On such pages it
  reads better than elsewhere, so absolute recall is optimistic and the gains of Variants and
  Fuzzy over Exact are probably understated; per-class recall and the confusion counts describe
  the errors left on pages it learned from. `--training-overlap unknown|yes|none` (default
  `unknown`) records what is known, and every output carries the matching label.
- **Production timing.** Searches run in this process, with no worker start and no catalogue
  load. Every search gets a new VariantManager, so its variant lists are built afresh as in a
  worker (Fuzzy's small in-process cache of near spellings is kept). Matching of the engine's own
  patterns uses the interruptible route unless `--native-matching` is given (the Linux
  server's route, faster): a stdlib match cannot be stopped mid-match, so with it the time
  limit bounds a search only between matches.
- **Other searches.** Responsa, Title, Shelfmark, Catalog, My Library, the editions search and
  the passage search are not measured.

## How to run it

```
python scripts/measure_search_recall.py --out <out> \
    --fgp-db <fgp_transcriptions.db> --pgp-db <pgp.db> --nli-db <nli_crossref.db> \
    [--index-dir <INDEX_DIR>] [--pages 600] [--limit 50]
```

- `--index-dir` defaults to the installed index (`Config.INDEX_DIR`); its `browse_map.pkl`
  places the gold. `--out` must be outside the repository.
- Start with `--limit 50`: it stops after 50 queries and prints per-mode times, from which
  the full run's length can be judged. Rerun the same command to continue; a run resumes by
  (mode, query) and never repeats one. Exit code 3 means stopped early (by `--limit`,
  `--max-minutes` or `--max-rss-mb`), 0 complete, 2 refused with the reason.
- The run is bounded: `--query-timeout` (60 s; the website's limit is 180 s; it stops a search
  between operations and inside a single regex match), `--max-minutes`,
  `--max-rss-mb` (4,096: a clean stop, then a fresh process continues), `--rank-sample`
  (queries also searched unrestricted; Extended and Maximum are slow there on common words).
- `--modes` picks modes (default all five), `--skip-modes` leaves some out (for example
  `variants_maximum`); `--sources fgp` or `pgp` uses one sidecar; `--no-phrases` words only.
- `--training-overlap` records whether the gold pages are in the transcription model's training
  data (`unknown`, `yes`, `none`); the labels in `summary.json`, the console and the ledger
  follow it.
- A directory holding a run is never mixed with another: a resume with a different argument
  that can change an outcome (the sample's, the modes', `--rank-sample`, `--rank-k`,
  `--query-timeout`, `--native-matching`) or a different index or sidecars is refused. The stop
  rules, `--resamples`, `--placement-audit` and `--training-overlap` may change between
  invocations. Each invocation's code commit is listed in `run.json`, with a warning when a run
  was resumed on other code.

### Candidate modes

Two variations of Fuzzy can be measured beside the five modes, by the harness alone
(`shared/fuzzy_profiles.py`). They are reached only with the switch
`GENIZAH_RECALL_HARNESS_CANDIDATES=1` and by naming them in `--modes`; they are never in the
default modes, and the website, the desktop, the API and MCP cannot name them. With the switch
off, naming one is refused (exit 2), and a run that started with it on stops with an error
if it is turned off.

| `--modes` name | Configuration id | What it does |
|---|---|---|
| `fuzzy_maxshort` | `fuzzy-maxshort-v1` | A word under 3 letters takes Variants Maximum's spellings (Maximum's pairs and budget); a longer word takes Fuzzy's near spellings. Per word: a phrase mixing short and long words gives each word its own set. Ranks as Fuzzy: the word, then one edit, then two (a Maximum spelling by its distance from the word, two or more counting as two). |
| `fuzzy_weighted` | `fuzzy-weighted-v1` | Fuzzy's edits cost one each, except the measured confusions below, which cost half. A spelling is near when its cheapest sequence of edits costs at most the word's budget: 1 letter 0, 2 letters 0.5, 3-4 letters 1, 5 or more 2. Ranks by that cost: the word, 0.5, 1, 1.5, 2. |

The half-cost confusions, from `confusions.csv` on the `tune` sample (every one counted 60 or
more times there; the letter of the word as typed, then what the transcription reads):
י→ו, ו→י, ר→ד, ד→ר, כ→ב, ב→כ, ח→ה, ת→ה; a י or ו added; a י, ו or א lost. A word of
two letters thus matches one measured confusion away (יי also matches ייי, י, ויי, יוי ...),
and a word of five letters or more has 1.8 to 2 times as many near spellings as under Fuzzy.

A candidate is a measurement, not a mode: a holdout registration names the five modes only.

### The development sample and the holdout

Manuscripts are split half and half into `tune` and `holdout` by a hash of the sys_id
(`shared/retrieval_eval.py`'s rule with this harness's own salt). The `tune` sample may be
looked at freely and as often as wanted. It prints the gold's hash and how many holdout
slices the gold affords.

The holdout answers one registered question once:

1. The holdout's usable pages are ranked once by seeded hash; slice *k* is ranks
   [1000*k*, 1000(*k*+1)). A question consumes one slice.
2. Write the registration first, as a JSON file: `question`, `configs` (mode configuration ids
   such as `exact`, `variants-p30x1`), `metric`, `margin`, `cells`, `seed`, `slice`,
   `gold_hash`; optionally `slice_pages` (1,000), `phrases`, `rank_sample`, `rank_k`,
   `sources`. Its hash is the registration id: any change makes it another registration.
3. Run `--split holdout --ledger <ledger.jsonl> --registration <file>`. Any argument that
   differs from the file is refused, as is a gold whose hash is not the registered one. The
   slice is chosen from the gold alone; before anything is read from its transcriptions, the
   ledger (`shared/retrieval_eval.py::EvalLedger`, extended in the harness) records every page
   of the slice as consumed by the run, and reserves every mode. A refused run measures nothing
   and writes no sample (only `run.json` and the gold files, which come from the sidecars). A run that
   would touch a page any earlier run consumed, under this registration or another, is refused
   unless `--another-look` is given; such a run is recorded and reported as look 2, 3, … (one
   more than the most any of its pages has been looked at), and every output says which look it
   is. The same registration in the same directory resumes.

## How to read the output

Everything is under `--out`:

| File | What it holds |
|---|---|
| `run.json` | the run's definition: arguments, seed, mode settings, time limit, matching route, the index's and the sidecars' fingerprints, the registration id; each invocation's code commit; the rules the run applies |
| `gold.jsonl`, `gold_meta.json` | the placed edition texts with every token's form and tag; what was left out and why; the pages refused by the text checks; the word frequencies; the gold's hash |
| `sample.jsonl`, `sample_meta.json` | the queries with their weight, strata, HTR class and page flag; the sample's counts, the tags of the sampled pages' words, the holdout slice |
| `placement_audit.csv` | 60 sampled pages for a person to mark `right` / `wrong` in the `verdict` column |
| `outcomes.jsonl` | one line per mode and query, restricted search: found, pages matched, seconds, variant budget, stopped, error |
| `outcomes_ranked.jsonl` | the subsample searched unrestricted: rank, total, the rows shown |
| `summary.json` | per mode: words (both estimators, the sensitivity estimate without flagged pages, by stratum, misses by group) and phrases; the page-weighted placement bound once audited; recall as a user gets it with its causes; expansion share; gold-judged precision; times; the paired differences; the placement audit; the training-overlap label; the holdout look |
| `queries.csv` | one row per query, a column per mode: for reading in a spreadsheet |
| `confusions.csv` | letter substitutions, insertions, deletions and spacing errors, by count |
| `paired_restricted.jsonl`, `paired_ranked.jsonl` | the queries every mode answered without error, in `scripts/analyze_paired_outcomes.py`'s format (unweighted) |

The console shows a progress line every 25 queries (rate, time left, memory, found so far,
unweighted) and, at the end, the training-overlap label and the tables: words per mode with
both estimators, the sensitivity estimate without flagged pages, recall in each HTR class and
the times, and, once the audit is marked, the page-weighted placement bound; phrases; recall as a user gets
it with its causes; the placement audit's status and, for a holdout, the look.

Reading it: start from recall by HTR class, not the overall figure. A search error is never
counted as a miss (it is counted apart, and many stop the run); a search stopped by the time
limit is a miss and is counted as stopped.
