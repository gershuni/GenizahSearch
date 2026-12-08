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
  `--max-minutes` or `--max-rss-mb`, or with a search to run again, below), 0 complete, 2
  refused with the reason.
- The run is bounded: `--query-timeout` (60 s; the website's limit is 180 s; it stops a search
  between operations and inside a single regex match), `--max-minutes`,
  `--max-rss-mb` (4,096: a clean stop, then a fresh process continues), `--rank-sample`
  (queries also searched unrestricted; Extended and Maximum are slow there on common words).
- **A search over the limit is run again.** A search that takes longer than `--query-timeout`
  and 5 s overran it: the limit did not stop it in time, or the machine stalled (sleep, a
  swap storm). Its first overrun is not stored. It is written to `overruns.jsonl`, the run ends
  incomplete (exit 3), and the next invocation runs it again. If it overruns a second time, it
  is stored, flagged `"overrun": true`, and counted. Every run, tune or holdout, does this.
  `run.json`, `summary.json` and the console give the counts: `dropped_and_rerun` (searches
  dropped once and since run again, whatever their second time), `kept_after_second_overrun`
  (those of them stored flagged) and `awaiting_rerun` (dropped, not yet run again).
- `--modes` picks modes (default all five), `--skip-modes` leaves some out (for example
  `variants_maximum`); `--sources fgp` or `pgp` uses one sidecar; `--no-phrases` words only.
- A mode's configuration id is its name with its pairs and x1-x3 (`variants-p30x1`). Fuzzy's also
  names its rule (`shared/search_engine.py::FUZZY_RULE_VERSION`): `fuzzy-v2-p30x2` is rule 2, a
  word under 3 letters taking Variants Maximum's spellings; `fuzzy-p30x2` was rule 1, near
  spellings for every word. A registration that names a configuration the modes no longer have
  is refused.
- `--training-overlap` records whether the gold pages are in the transcription model's training
  data (`unknown`, `yes`, `none`); the labels in `summary.json`, the console and the ledger
  follow it.
- A directory holding a run is never mixed with another: a resume with a different argument
  that can change an outcome (the sample's, the modes', `--rank-sample`, `--rank-k`,
  `--query-timeout`, `--native-matching`) or a different index or sidecars is refused. The stop
  rules, `--resamples`, `--placement-audit` and `--training-overlap` may change between
  invocations of a `tune` run; a holdout run takes `--resamples` and `--training-overlap` from
  its registration. Each invocation's code commit is listed in `run.json`, with a warning when
  a tune run was resumed on other code. A holdout run resumes only on the commit that started
  it (`run.json`'s `git_commit`); on any other it is refused before anything is written.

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

A candidate is a measurement, not a mode. A holdout registration may name a candidate by its
configuration id (`fuzzy-maxshort-v1`); the run is then refused unless the switch is on.

`fuzzy_maxshort`'s rule is now Fuzzy's own (rule 2): the candidate runs that rule, as `fuzzy`
does, and stays a configuration a registration may name.

### The development sample and the holdout

Manuscripts are split half and half into `tune` and `holdout` by a hash of the sys_id
(`shared/retrieval_eval.py`'s rule with this harness's own salt). The `tune` sample may be
looked at freely and as often as wanted. It prints the gold's hash and how many holdout
slices the gold affords.

The holdout answers one registered question once:

1. The holdout's usable pages are ranked once by seeded hash; slice *k* is ranks
   [1000*k*, 1000(*k*+1)). A question consumes one slice.
2. Write the registration first, as a JSON file. Its hash is the registration id: any change
   makes it another registration.
   - **The question:** `question`, `metric`, `configs` (configuration ids such as `exact`,
     `variants-p30x1`, or a candidate's such as `fuzzy-maxshort-v1`; this order is the run's
     order), `margin`, `cells` and `guards` (the decision's rules, below); optionally
     `secondary` (claims computed and reported beside the decision, never deciding it; below).
   - **The sample:** `seed`, `slice`, `gold_hash`; optionally `slice_pages` (1,000), `phrases`,
     `rank_sample` (200), `rank_k` (50), `sources`.
   - **The conditions,** required: `query_timeout_s`, `native_matching` (true or false),
     `training_overlap` (`unknown`, `yes`, `none`), `resamples` (the bootstrap's).
   - **The index,** required: `index` with `meta_json_sha256` (the sha256 of
     `tantivy_db/meta.json`), `num_docs` and `format`, as `run.json` records them.
   - **The freeze,** required: `freeze` with `dev_commit` (this repository's commit holding the
     harness the question is run with) and `private_commit` (the commit holding the review's
     instructions and scripts). Both are filled once the harness change has merged; the file is
     then committed and never changed. The run, its review and its decision run on exactly that
     commit.
3. Run `--split holdout --ledger <ledger.jsonl> --registration <file>`. These are refused, before
   anything is written:
   - a registration that lacks a condition, the index or the freeze, or whose `freeze.dev_commit`
     or `freeze.private_commit` is empty;
   - a checkout that is not exactly `freeze.dev_commit`: HEAD must be that commit (a short id is
     resolved, full ids compared) and `git status --porcelain --untracked-files=no` empty. The
     refusal names the commit, or the changed files. A `freeze.dev_commit` git cannot find here
     is refused too. Untracked files are not looked at;
   - a candidate configuration while `GENIZAH_RECALL_HARNESS_CANDIDATES=1` is not set;
   - `cells`, `guards` or `secondary` the decision step could not compute: an unknown kind or
     key, a rule it cannot read, a configuration outside `configs`, unrestricted searches with
     `rank_sample` 0, phrases with `phrases` false, more than one review guard (the step reads one
     scored review), a review guard without `sheet_seed`, or a secondary claim that is not a
     paired rule;
   - any argument that differs from the file: the sample's, `--modes`, `--query-timeout`,
     `--native-matching`, `--training-overlap`, `--resamples`. Left out, each is taken from
     the file;
   - an index that is not the registered one (checked once it is open, before `run.json`), and
     a gold whose hash is not the registered one.

   The slice is chosen from the gold alone; before anything is read from its transcriptions, the
   ledger (`shared/retrieval_eval.py::EvalLedger`, extended in the harness) records every page
   of the slice as consumed by the run, and reserves every mode. A refused run measures nothing
   and writes no sample (only `run.json` and the gold files, which come from the sidecars). A run that
   would touch a page any earlier run consumed, under this registration or another, is refused
   unless `--another-look` is given; such a run is recorded and reported as look 2, 3, … (one
   more than the most any of its pages has been looked at), and every output says which look it
   is. The same registration in the same directory resumes, on the commit that started it.
4. For a review guard, build the blind sheet from the complete run, have it judged, and score
   it (`scripts/search_recall_review.py`, "The blind review" below).
5. Decide it with `scripts/decide_search_recall.py` (below).

### Deciding a holdout question

```
python scripts/decide_search_recall.py --registration <file> --run <the run's --out> \
    [--review <scored_review.json>] [--write <decision.json>]
```

- It is refused (exit 2) unless the run directory holds this registration's holdout run
  (`holdout.json` has its id), complete and recorded in the ledger, and unless this checkout is
  exactly `freeze.dev_commit` with no change to a tracked file (as for the run).
- Every bound is recomputed from the run's own files (`sample.jsonl`, `outcomes.jsonl`,
  `outcomes_ranked.jsonl`), with each rule's seed and resamples (the registration's `seed` and
  `resamples` unless the rule gives its own). No figure is read from `summary.json`.
- It prints and writes the run's searches over the time limit (`overruns`: dropped and rerun,
  kept after a second overrun), read from `overruns.jsonl` and the stored outcomes.
- **PASS** (exit 0) only if every cell and every guard meets its rule. Otherwise **NOT PASSED**
  (exit 1), naming each rule that failed. A rule that cannot be computed fails, with the reason.
- Each rule is decided on its unrounded value. Figures are printed and written to 4 places;
  `decision.json` also has `value_unrounded`, and the printed line gives the unrounded value
  where the 4 places alone would read as the other verdict.
- For each paired rule it prints how many queries an error left out (restricted searches: an
  error in either configuration) or counted as a miss (unrestricted), and writes them as
  `left_out_for_errors` and `errors_counted_as_misses`.
- It prints every rule's figure and writes `decision.json` (in the run directory unless
  `--write` names another file): the decision, each rule's value, threshold, estimate, interval
  and counts, the look, and the sha256 of the registration, of the run's files and of the
  review.
- The registration's `secondary` claims are computed as paired rules (the registration's seed and
  resamples unless the claim gives its own), printed in their own block, "secondary, not
  decisive", and written under `secondary` in `decision.json`. They never change PASS or NOT
  PASSED. No `secondary` is none.

**The rules.** Each cell and guard has an `id`, a `kind`, a `pair` and a `rule`. The pair is the
baseline, then the configuration compared with it; every difference and ratio is the second
minus, or over, the first. A rule reads `<statistic> <op> <threshold>`. The threshold is a number,
`margin` or `-margin` (the registration's `margin`). A cell is always `paired`; a guard without
`kind` is `paired`. Unknown keys are refused, so a misspelt key cannot pass unnoticed. A
secondary claim is written as a cell is and is always `paired`; ids are unique across cells,
guards and secondary claims, for example:

```json
"secondary": [{"id": "better-than-maximum", "pair": ["variants_maximum-p150x2", "fuzzy-maxshort-v1"],
               "unit": "word", "searches": "restricted", "estimator": "page_weighted",
               "rule": "lb95_one_sided > 0"}]
```

| `kind` | Its keys | The statistic | What it computes |
|---|---|---|---|
| `paired` | `unit` (`word`, `phrase`), `searches` (`restricted`, `unrestricted`), `estimator` | `lb95_one_sided`, with `>=` or `>` | The paired difference on the same queries, by `scripts/search_recall_stats.py::estimate` (manuscripts resampled). `estimator` is `page_weighted` or `occurrence_weighted`, followed for unrestricted searches by ` user_recall@<k>` (k at most `rank_k`). Restricted: found or not; a query either configuration answered with an error is left out, as in `summary.json`'s paired block. Unrestricted: the target among the first k rows; an error counts as not found, as in `summary.json`'s `user_recall@k`. |
| `time` | `searches`: a list of `restricted`, `unrestricted` | `mean_seconds_ratio`, with `<=` or `<` | Mean seconds per search, the second configuration over the first, on the searches (words and phrases) both answered without an error. Computed in each kind of search listed; the value is the largest ratio, so the rule holds only if it holds in each. Medians, 95th percentiles, searches stopped at the limit and stored searches more than 5 s over it (kept after a second overrun) are reported beside it. |
| `review` | `word_letters`, `rows_per_word`, `min_judgeable_per_mode`, `sheet_seed` (the sheet's shuffle, a whole number); `judging`, `words` are kept as written | `lb95_one_sided`, with `>=` or `>` | The share of judgeable rows that hold the word, the second configuration minus the first, pooled over the words. The bound comes from resampling words with replacement (the same draw for both configurations; `search_recall_stats.py::paired_share_bootstrap`). It fails when the review cannot be used, or when a configuration has fewer judgeable rows than `min_judgeable_per_mode`. |

**The scored review** (`--review`), a JSON file. The decision step reads it;
`scripts/search_recall_review.py score` writes it (below).

```json
{"format": "search-recall-review/1", "registration_id": "<the registration id>",
 "guard": "<the review guard's id>", "words": ["<word>", "..."],
 "rows": [{"word": "<word>", "mode": "<configuration id>", "rank": 1, "uid": "<page uid>",
           "verdict": "holds"}]}
```

- **`words`** must be exactly the words the guard covers: the distinct texts of the
  unrestricted word queries with `word_letters` Hebrew letters.
- **`rows`** must hold every row the run showed for each word in each configuration of the
  pair, ranks 1 to `rows_per_word` (fewer when the search returned fewer), each once. A word's
  rows are those of its first unrestricted query in query-id order. Each row's `uid` must be the
  page the run showed at that rank (`top_uids` in `outcomes_ranked.jsonl`).
- **`verdict`** is `holds` (the row holds the word), `lacks` (it does not) or `unjudgeable`
  (judgeable rows are the first two).
- Further keys (sheet ids, the judge, notes) are kept and ignored.

Any mismatch fails the guard, with the reason: a review of another registration, other words,
a missing or extra row, or a row that is not the run's.

### The blind review

```
python scripts/search_recall_review.py sheet --registration <file> --run <the run's --out> --out <dir>
python scripts/search_recall_review.py score --registration <file> --sheet-dir <dir> \
    --verdicts <the judged sheet.csv> [--write <scored_review.json>]
```

- **sheet** reads the registration's review guard and the complete run: this registration's
  holdout run, or, as a trial, a run with no `holdout.json` whose `seed` and `rank_sample` are the
  registration's. It takes every distinct word of `word_letters` letters among the unrestricted
  word searches (each word's first search in query-id order) and rows 1 to `rows_per_word` of
  each configuration in `pair`.
  - It pools them: a row both configurations return alike (the same word, page and matched text)
    is one item. It orders the items by sha256(`<sheet_seed>|<word>|<page>|<matched text>`) and
    numbers them R0001, R0002, ….
  - It writes `sheet.csv` for the judges: item, word, matched text, its line, the snippet, the
    shelfmark, the page's link, and empty `verdict` and `note` columns. The sheet names no
    configuration and no rank. The link names the page's volume as well as its number, since a
    multi-volume manuscript numbers its pages per volume; a page whose uid names no volume gets
    no link.
  - It writes `key.jsonl` (item, word, configuration, rank counted from 1, page): keep it from the
    judges. `sheet_meta.json` holds the registration, the guard, the words, the counts and the
    sha256 of the sheet and the key.
  - The text comes from what the run stored of each row (`top_snippets`, `top_sys_ids`,
    `top_shelfmarks` in `outcomes_ranked.jsonl`). A run made before the harness stored them has
    the page alone: the sheet says how many rows lack the text, and pools by word and page.
- **The judges** fill `verdict` with `holds` (the row's page holds the word), `lacks` (it does
  not) or `unjudgeable` (it cannot be told); `does not` and `cannot tell` are read as `lacks`
  and `unjudgeable`. Save it as CSV UTF-8, or give a `.jsonl` of `{item, verdict}`.
- **score** joins the verdicts with the key into the scored review: every key row with its
  item's verdict. It is refused when an item is unjudged, judged twice or not the sheet's, a
  verdict is none of the three, a row's word is not its item's (rows moved), the key is not
  the one the sheet step wrote, or the sheet is another registration's or guard's.
- For a holdout run both steps are refused unless this checkout is exactly `freeze.dev_commit`
  with no change to a tracked file, as for the run and the decision. A trial sheet is not
  checked.

## How to read the output

Everything is under `--out`:

| File | What it holds |
|---|---|
| `run.json` | the run's definition: arguments, seed, mode settings, time limit, matching route, the index's and the sidecars' fingerprints, the registration id; each invocation's code commit; the rules the run applies; the searches over the time limit (`overruns`) |
| `gold.jsonl`, `gold_meta.json` | the placed edition texts with every token's form and tag; what was left out and why; the pages refused by the text checks; the word frequencies; the gold's hash |
| `sample.jsonl`, `sample_meta.json` | the queries with their weight, strata, HTR class and page flag; the sample's counts, the tags of the sampled pages' words, the holdout slice |
| `placement_audit.csv` | 60 sampled pages for a person to mark `right` / `wrong` in the `verdict` column |
| `outcomes.jsonl` | one line per mode and query, restricted search: found, pages matched, seconds, variant budget, stopped, error |
| `outcomes_ranked.jsonl` | the subsample searched unrestricted: rank, total, the rows shown (page, snippet, sys_id, shelfmark) |
| `overruns.jsonl` | the searches dropped on their first overrun of the time limit, one line each: kind, configuration, query, seconds, the limit |
| `summary.json` | per mode: words (both estimators, the sensitivity estimate without flagged pages, by stratum, misses by group) and phrases; the page-weighted placement bound once audited; recall as a user gets it with its causes; expansion share; gold-judged precision; times; the paired differences; the placement audit; the training-overlap label; the holdout look |
| `queries.csv` | one row per query, a column per mode: for reading in a spreadsheet |
| `confusions.csv` | letter substitutions, insertions, deletions and spacing errors, by count |
| `paired_restricted.jsonl`, `paired_ranked.jsonl` | the queries every mode answered without error, in `scripts/analyze_paired_outcomes.py`'s format (unweighted) |
| `holdout.json` | a holdout run: its registration, look and configurations, and whether it is recorded in the ledger |
| `decision.json` | written by `scripts/decide_search_recall.py`: PASS or NOT PASSED, every rule's figure, the searches over the time limit, the inputs' sha256 |

The console shows a progress line every 25 queries (rate, time left, memory, found so far,
unweighted) and, at the end, the training-overlap label and the tables: words per mode with
both estimators, the sensitivity estimate without flagged pages, recall in each HTR class and
the times, and, once the audit is marked, the page-weighted placement bound; phrases; recall as a user gets
it with its causes; the placement audit's status and, for a holdout, the look.

Reading it: start from recall by HTR class, not the overall figure. A search error is never
counted as a miss (it is counted apart, and many stop the run); a search stopped by the time
limit is a miss and is counted as stopped.
