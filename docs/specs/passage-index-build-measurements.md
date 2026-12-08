# Passage Index — Build Measurements

**Status:** measured. Supersedes the size and cost estimates in the plan.
**Machine:** 24 cores, 67.8 GB RAM, 146 GB free. Dev box, not the web server.
**Slice:** the first 60,000 records of the corpus — 51,226 indexed after
Stage-0, **86,532,732 letters**, **86,327,828 postings**, 3,109,357 distinct
gram codes.

Projection to the full corpus scales the measured per-letter rates by
602,598,330 / 86,532,732 = **x6.96**. Only size-proportional files are scaled;
`gram_offsets.bin` is fixed at `(27^5 + 1) x 8` bytes regardless of corpus size.

---

## 1. Artifact size — projection confirmed

| File | 60K slice | Full corpus |
|---|---|---|
| `postings.bin` | 411.6 MB | **2.80 GB** |
| `gram_offsets.bin` | 109.5 MB | **109.5 MB** (fixed) |
| `streams.bin` | 82.5 MB | 561 MB |
| `records.bin` + `record_ids.bin` | ~3 MB | ~23 MB |
| **total** | 607.6 MB | **≈ 3.5 GB** |

Projected postings: **601,171,415**, against ~599M predicted from the counted
602,598,330 letters. The projection method holds.

The plan estimated 3.7 GB. Measured projection is 3.5 GB, the difference being
Stage-0 exclusions the estimate did not model.

**`gram_offsets.bin` is 109.5 MB whatever the corpus size.** An early version of
the benchmark scaled it with everything else and reported a 21.8 GB artifact —
a number that would have gone straight into the desktop provisioning decision.

## 2. Construction: `spool` is faster, `scatter` needs no scratch

P=4, artifacts **byte-identical in every configuration**:

| `batch_grams` | scatter wall | scatter peak RSS | spool wall | spool peak RSS | spool scratch |
|---|---|---|---|---|---|
| 1,000,000 | 66.3 s | **630 MB** | **48.8 s** | 1.1 GB | 659 MB |
| 4,000,000 | 88.2 s | 820 MB | 50.6 s | 1.2 GB | 659 MB |
| 16,000,000 | 108.4 s | 1.8 GB | 51.0 s | 1.8 GB | 659 MB |

Full-corpus projection: **spool ≈ 6 min, scatter ≈ 8 min**, with scratch of
about **4.6 GB** for spool and none for scatter.

`spool` is the default: ~1.7x faster and flat in the RAM knob. `scatter` is
kept and supported because it needs no scratch disk, which may be the binding
constraint on a user's machine. The choice cannot change what is built.

**Scatter loses on time for a structural reason.** It re-derives every gram
once per partition, so its cost is `P x derive` and it gets *slower* as P
rises — 66 s at P=4 against 97 s at P=8 in an earlier run. The external review
predicted exactly this when it argued that replacing a known sort with a novel
scatter might make the implementation worse rather than better. On wall clock,
it was right.

## 3. The RAM knob was the wrong unit, and it cost 3 GB

First measurements showed peak RSS of **3.0–3.8 GB for both constructions**,
and — the tell — it did **not** fall as partitions rose, even though scatter's
in-RAM output slice fell from 206 MB to 51 MB. So the slice was never the
driver.

The cause was batching by **record count**. At the corpus mean of 1,689
letters per record, a 20,000-record batch is 33.8M grams: 0.81 GB across three
uint64 arrays, roughly doubled again by `argsort` copies. Record length varies
by two orders of magnitude across this corpus, so record count cannot bound
memory.

Batching by **gram count** fixed it: peak RSS 3.8 GB → **630 MB**, and the
knob now means something — a batch costs about 24 bytes per gram plus copies.
Artifacts are byte-identical across a 250x range of batch sizes (200K to 50M
grams), so this is purely an operational dial.

Projected full-corpus peak RSS, tuned:

| Construction | P=8 | P=16 |
|---|---|---|
| scatter | ~760 MB | ~570 MB |
| spool | ~980 MB | ~680 MB |

Both stay under 1 GB, which was the open question for desktop builds.

## 4. Stage-0 exclusion rates, measured

Over the 60,000-record slice: **8,774 excluded (14.6%)** — `short` 7,111,
`target_sheet` 1,059, `library_stamp` 604. Every excluded id is written to
`excluded_records.tsv`; that file is the eligible-record manifest a method
comparison has to share, so it is an output rather than a side effect.

The rate is below the ~24% the research notes report for the full corpus,
which is expected: the corpus is catalog-ordered and 60,000 records is one
region of it. The full-corpus figure must be measured, not carried over.

## 5. What this does not yet establish

- **Query latency.** Nothing here measures retrieval; the acceptance table for
  warm and cold cache p50/p95/p99 is still owed.
- **Full-corpus build.** Everything above is a x6.96 projection from one
  contiguous slice, and the corpus is catalog-ordered, so a different region
  could have different letters-per-record and gram skew.
- **A desktop-class machine.** These numbers are from 24 cores and 68 GB. A
  4-core laptop will be slower; the RAM figures should carry across, since
  they are set by the tunable batch and slice rather than by the machine.
- **DF cap and stride.** Both are implemented and tested but not yet swept for
  their recall cost, which is the decision they exist for.

---

## 6. Full-corpus build (2026-08-20) — projections confirmed

`spool`, P=8, `batch_grams` 1M, dev box:

| | projected from the slice | **measured, full corpus** |
|---|---|---|
| records indexed | — | **702,466** of 948,549 (26.0% excluded — the slice's 14.6% was indeed regional, §4) |
| postings | 601.2M | **593,785,092** |
| artifact | 3.5 GB | **3.5 GB** (postings 2.8 GB) |
| wall | ~6 min | **9.2 min** (pass 1 347 s, pass 2 203 s) |
| scratch | ~4.6 GB | **4.4 GB** |
| peak RSS | ~1 GB | **3.5 GB** — the spool sort holds one whole partition (594M/8 × 8 B plus sort workspace); P=16 halves it. A desktop build should use more partitions, not more RAM. |

## 7. Query latency — the caps were pure waste

All measurements warm, on the full index, 12 deterministic self-retrieval
queries per length (each query is a cut of a real record, so its own record is
a guaranteed positive).

**Defect found and fixed first.** Verification originally ran in
`(record, bucket)` order, so when the verify cap fired, low record indices
always won — measured as self-retrieval collapsing to 5/12 at 1,000 letters
purely by catalog position. Verification now runs in **anchor-strength order**
(distinct anchors descending, then record/bucket): the cap keeps the
best-evidenced candidates, which is what a cap is for.

**Cap sweep, verbatim and 20%-corrupted queries.** Sweeping
`verify_cap` 50,000 → 1,000 and `posting_budget` 2M → 500K changed
self-retrieval **not at all** — identical scores in every row, verbatim
(7/10, 8/10, 9/10 per length band) and noisy two-sided (7/10, 5/10, 10/10) —
while p50 fell from 1.0–4.8 s to 0.09–0.7 s. True matches carry tens of
distinct anchors, so strength ordering keeps them inside even a small cap;
the generous caps bought nothing but Levenshtein calls on junk.

**Adopted defaults** (`posting_budget` 500K, `verify_cap` 3,000 — 3× headroom
over the smallest cap tested), full corpus, warm:

| query letters | p50 | p95 | p99 | self@rank-0 |
|---|---|---|---|---|
| 50 | 159 ms | 284 ms | 316 ms | 9/12 |
| 100 | 331 ms | 402 ms | 514 ms | 9/12 |
| 200 | 525 ms | 685 ms | 759 ms | 10/12 |
| 400 | 618 ms | 713 ms | 849 ms | 9/12 |
| 1,000 | 607 ms | 724 ms | 842 ms | 10/12 |
| 2,000 | 656 ms | 704 ms | 704 ms | 4/4 |

The bare presets keep these defaults. The product's normal search depth
verifies up to 50,000 candidates since 2026-12-02
(passage-matching-algorithm.md, section 10.2c).

The sub-perfect rank-0 rates at short lengths are not established as failures:
a short verbatim cut can legitimately appear in another manuscript at equal
score (ties break toward the lower record index). Characterizing them is the
comparison instruments' job, not this table's.

Still owed: cold-cache numbers (the decoy-read approximation in
`bench_passage_query.py --cold-touch-gb`), concurrency, and the web box.

## 8. Disk peak during a build (2026-12-07)

The free-space preflight's figure (`shared/passage_builder.py::estimate_build_peak_bytes`) is
the build's own peak, phase by phase:

- **Pass 1** writes `streams.bin` (1 byte a letter), `records.bin` (24 bytes a kept page),
  `record_ids.bin` and `excluded_records.tsv`. None of these is deleted.
- **Pass 2 (spool)** writes every posting once into `_spool/p{i}.bin`, 8 bytes each. Then each
  partition in turn is read, sorted and appended to `postings.bin` (5 bytes a posting), and only
  then is its spool file deleted. Disk use falls only at those deletions, so the peak is just
  before one of them: pass 1 + 8N + max over i of (5·S_i − 3·A_i), where S_i is partition i's
  postings and A_i the postings before it. That is at most pass 1 + 8N + 5·S_max. With balanced
  partitions the peak is just before `p0.bin` is deleted.
- **End:** `gram_offsets.bin` (114.8 MB, fixed) and the manifest, so pass 1 + 5N + offsets.
  This is the peak only below about 35M postings.

The figure takes the larger of the two peaks, with N at `bytes // 2` and S_max at twice the
even share, and adds 64 MiB. A partition exceeds its share by at most its heaviest gram, so twice
the share allows one 5-gram up to 1/P of all postings: 6.25% at the desktop's 16.

Text can break that: My Library builds skip Stage 0, and pages of one letter repeated put
every posting in one gram, so pass 2 peaks at pass 1 + 13N. The build therefore does not rely
on the figure alone. Once pass 1 is on disk and the partitions are cut, `build_index` checks
the free space against the same arithmetic at the real partition sizes
(`pass2_peak_bytes`), plus the 64 MiB, and refuses before writing the spool.

**Measured on the real transcriptions file and on scaled corpora.** The first row is
`Transcriptions.txt` itself (V0.8 only, the file a desktop builds from), on the dev box. The
others are real Hebrew and Aramaic from Sefaria: 17 books of Tanakh, 31 Mishnah tractates and 14
Bavli tractates, 21.5 MB, cut into pages like the corpus (log-normal around 1,700 letters, a
quarter short pages Stage 0 drops) and repeated to scale. Every row was built through
`desktop/passage_lifecycle.py::execute_build` (spool, P=16). Disk use was read from the staging
directory just before every deletion and at the end.

| corpus | letters | postings | measured peak | phase arithmetic | figure, `bytes // 2` | figure, real letters | old figure |
|---|---|---|---|---|---|---|---|
| 1,470.4 MB, the transcriptions | 596.6M | 593.8M | 5,597.6 MB (before `p0.bin`) | 5,597.6 MB | 7,143 MB | 5,809 MB | 10,475 MB |
| 21.5 MB (x1) | 5.17M | 5.16M | 146.0 MB (end) | 146.0 MB | 246.5 MB | 212.9 MB | 332.7 MB |
| 258.8 MB (x12) | 62.1M | 62.0M | 580.7 MB (before `p0.bin`) | 580.7 MB | 1,312 MB | 665 MB | 1,993 MB |
| 307.2 MB, 1.87M tiny pages | 78.2M | 74.5M | 815.7 MB (before `p0.bin`) | 815.7 MB | 1,545 MB | 820 MB | 2,332 MB |

- **Measured and arithmetic agree to the byte** in every row. On the scaled corpora, allocated
  blocks were at most 41 KB more than the file sizes.
- **The heaviest 5-gram holds 0.074% of the transcriptions' postings**, and at most 0.36% on the
  scaled text (Bavli; Tanakh 0.24%, Mishnah 0.14%). The largest partition was 1.0007 times its
  share on the transcriptions and at most 1.008 times on the scaled text.
- **The tiny-pages row is the worst case for the per-page files:** half the pages are dropped as
  short and half are the smallest kept, all under 48-byte ids. At the real letter count the
  figure clears the peak by only 4 MB. From `bytes // 2` it has 0.73 GB of room, because the
  header lines' bytes count as letters there. That is what makes the per-page files free for a
  transcriptions file. My Library's text has no header lines, so its estimate counts them
  explicitly (`desktop/passage_local.py`).
- **`bytes // 2` is loose on the scaled text** (letters are 24% of bytes; vowel points are
  bytes). On the transcriptions they are 40.6%.

**Full corpus.** The 1,470,391,571-byte file peaked at **5,597,602,429 bytes**, just before
`p0.bin` was deleted: pass 1 661.8 MB (596.6M letters plus rows, ids and the dropped-page list),
spool 4.75 GB and partition 0's postings 0.19 GB. The figure is **7.14 GB** (quoted "7.2 GB"),
where it was 10.5 GB (quoted "11 GB"). Most of the 1.55 GB of margin is `bytes // 2`: 735M
letters assumed against 596.6M. At the real letter count the figure would be 5.81 GB. The
build took 240 s (pass 1 118 s, pass 2 120 s), with a peak working set of 2.28 GB at P=16 (§6:
3.5 GB at P=8). A `scatter` build peaks at the finished index's size (pass 1 + 5N + offsets, 3.75 GB
here), below the figure.
