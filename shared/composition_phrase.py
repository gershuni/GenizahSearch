"""Composition Search, chunk method: phrase-ranked candidates and a frequency in pages.

Behind ``COMPOSITION_PHRASE_CANDIDATES_ENABLED`` (off by default, read on every call:
``shared/composition_phrase_switch.py``), for
the whole-word modes (Exact, Variants at every level, Fuzzy). With it off,
``SearchEngine.search_composition_logic`` does what it did before: each chunk reads the
first 50 documents holding its words anywhere, in BM25 order, and calls the chunk common
when more than ``max_freq`` of them hold the words.

With it on, per chunk (``collect_chunk``):

* The candidates are the pages that hold every word, in every spelling the chunk's verifier
  accepts (Fuzzy's verifier reads the maximum variant level): the same documents the old
  query asked for, or more, never fewer. Whether the words stand next to each other is
  only a ranking: the pages holding each adjacent pair as a near phrase score above every
  other page. A phrase clause cannot be the candidate set: the tokenizer keeps a lone
  bracket as a token, and any number of them may stand between two words the verifier
  accepts as adjacent.
* The pages are read down that ranking, at most ``read_budget(max_freq)`` documents, and
  each is verified. ``max_freq`` counts distinct verified pages (by ``unique_id``: a page's
  V0.8 and V0.7 copies are one page); reading stops once more than ``max_freq`` pages hold
  the phrase -- the chunk is common.
* When the pages leave it undecided, the whole-manuscript and part documents holding the
  words are read for matches across a page break (at most
  ``Config.COMPOSITION_CROSSING_READ_BUDGET`` documents, every overlapping match). A
  crossing counts on the page where it starts, so the same crossing in a part and a
  whole-manuscript document, in either version, is one page, and so is a page that also
  holds the phrase itself.
* A chunk whose candidates are not all read before it is decided keeps its pages in the
  results, and the run is marked cut off ("N+", ``partial``).
* A row is filtered as common only when every chunk that matched it is common
  (``finalize``); a chunk found in the filter text filters its rows as before.
"""
from __future__ import annotations

import logging
import math
import time

import tantivy

from shared.composition_phrase_switch import phrase_candidates_enabled
from shared.config import Config
from shared.misbound_volumes import misbound_document
from shared.search_engine import (
    _BRACKET_AFFIXES, _PROGRESS_TICK_SECONDS, SearchBudgetExceeded, _add_bracket_variants,
    _note_search_cutoff, _query_has_brackets, _Span, _strip_brackets, _top_hits, _unstripped_span,
)
from shared.text_normalize import strip_search_diacritics

LOGGER = logging.getLogger("genizah." + __name__)

MODES = frozenset({'literal', 'variants', 'variants_extended', 'variants_maximum', 'fuzzy'})

# The most transcription copies of one page in the main index (V0.8, V0.7): the read budget
# holds this many documents for each page the frequency filter may need to see.
PAGE_COPIES = 2

# The score of the phrase ranking clause: above any BM25 sum of a chunk's word clauses, so
# every phrase page ranks above every page without the phrase.
_RANK_SCORE = 100_000.0

# Characters with a meaning in a Tantivy (Rust) regex.
_REGEX_META = frozenset('\\.+*?()|[]{}^$#&-~')

# A word's start in the text a verifier reads: a non-space after a space or at the start.
_WORD_START_SPACE = frozenset(' \t\r\n\f\v')


def applies(mode) -> bool:
    """Does this search use the phrase candidates (the switch on, a whole-word mode)?"""
    return mode in MODES and phrase_candidates_enabled()


def read_budget(max_freq) -> int:
    """The documents one chunk may read among its page candidates: the base budget, or
    enough for every copy of max_freq + 1 pages, never more than the cap. No max_freq (None
    or infinite) needs no more than the base."""
    base = Config.COMPOSITION_CHUNK_READ_BUDGET
    if max_freq is None or not math.isfinite(max_freq):
        return base
    need = PAGE_COPIES * (math.floor(max(max_freq, 0)) + 1)
    return min(max(base, need), Config.COMPOSITION_CHUNK_READ_CAP)


def _regex_escape(text):
    return ''.join('\\' + ch if ch in _REGEX_META else ch for ch in text)


def _alternation(forms):
    """A regex for any of *forms* as one token, with an edge bracket on either side."""
    edges = sorted({ch for pair in _BRACKET_AFFIXES for ch in ''.join(pair)})
    edge = '[' + ''.join(_regex_escape(ch) for ch in edges) + ']?' if edges else ''
    return edge + '(?:' + '|'.join(_regex_escape(f) for f in sorted(forms)) + ')' + edge


def _regex_pair(schema, field, first, second, slop):
    """The pages where a token matching *first* is followed, within *slop* tokens, by one
    matching *second* (two regexes over *field*'s terms)."""
    return tantivy.Query.regex_phrase_query(schema, field, [first, second], slop)


class Run:
    """One composition run's state under the switch: its budgets, its restriction, the
    candidate clauses built so far (a word stands in up to chunk-size chunks), and the kind
    of chunk each row was matched by (``finalize``)."""

    def __init__(self, engine, mode, max_freq, restrict_uids, sid_restriction, progress_callback,
                 total_chunks, chunk_size):
        self.engine = engine
        self.mode = mode
        self.forms_mode = 'variants_maximum' if mode == 'fuzzy' else mode
        self.max_freq = math.inf if max_freq is None else max_freq
        self.budget = read_budget(max_freq)
        self.restrict_uids = restrict_uids
        self.sid_restriction = sid_restriction
        self.progress_callback = progress_callback
        self.total_chunks = total_chunks
        self.chunk_size = chunk_size
        self.last_tick = time.monotonic()
        self.kinds = {}          # row uid -> {'text', 'frequent', 'open'}
        self._terms = {}
        self._patterns = {}

    # --- progress ------------------------------------------------------------------

    def tick(self, chunk_index):
        """Within a chunk too, while its documents are slow to check."""
        if self.progress_callback and time.monotonic() - self.last_tick >= _PROGRESS_TICK_SECONDS:
            self.progress_callback(chunk_index, self.total_chunks)
            self.last_tick = time.monotonic()

    # --- the index a chunk reads ---------------------------------------------------

    def _side(self, local):
        eng = self.engine
        if local:
            cs = 'content_search' if getattr(eng, '_local_has_content_search', False) else None
            fields = ['content', 'content_head', 'content_tail'] + ([cs] if cs else [])
            return eng.local_index, eng.local_searcher, cs, fields
        cs = 'content_search' if getattr(eng, '_has_content_search', False) else None
        return eng.index, eng.searcher, cs, ['content']

    # --- candidates ----------------------------------------------------------------

    def _parse(self, index, query_str, fields, local):
        try:
            return index.parse_query(query_str, fields)
        except ValueError:
            if not local:
                raise
            # As My Library's own search: the parser chokes on a geresh (אמ') or gershayim
            # (רמב"ם); the verifier still decides the match.
            import re
            safe = re.sub(r"[+\-&|!(){}\[\]^\"~*?:\\/']", " ", query_str).strip()
            return index.parse_query(safe, fields) if safe else None

    def _term_clause(self, term, local):
        """One word's candidates: the old query's clause for it, or any form the verifier
        accepts as a whole token (raw on content, folded on content_search)."""
        key = (term, local)
        if key in self._terms:
            return self._terms[key]
        eng = self.engine
        index, _searcher, cs, fields = self._side(local)
        should = tantivy.Occur.Should
        clean = term.replace('"', '')
        clauses = []
        old = eng.build_tantivy_query([clean], self.mode, content_search_field=None if local else cs,
                                      note_cutoff=False)
        parsed = self._parse(index, old, fields, local) if old else None
        if parsed is not None:
            clauses.append((should, parsed))
        if self.mode != 'literal' and clean:
            forms = eng._verifier_forms(clean, self.forms_mode)
            clauses.append((should, tantivy.Query.term_set_query(
                index.schema, 'content', sorted({b for f in forms for b in _add_bracket_variants(f)}))))
            if cs:
                folded = {strip_search_diacritics(f).lower() for f in forms} - {''}
                clauses.append((should, tantivy.Query.term_set_query(
                    index.schema, cs, sorted({b for f in folded for b in _add_bracket_variants(f)}))))
        clause = tantivy.Query.boolean_query(clauses) if clauses else None
        self._terms[key] = clause
        return clause

    def candidates(self, chunk, local, scopes):
        """Every page (or, with *scopes*, every document of those scopes) holding all the
        chunk's words, within the restriction. None when a word gives no clause."""
        must = tantivy.Occur.Must
        index = self._side(local)[0]
        clauses = []
        for term in chunk:
            clause = self._term_clause(term, local)
            if clause is None:
                return None
            clauses.append((must, clause))
        if not local and scopes and self.engine._every_doc_has_scope():
            clauses.append((must, index.parse_query(
                ' OR '.join(f'scope:{s}' for s in scopes), ['content'])))
        if not local and self.sid_restriction is not None:
            clauses.append((must, self.sid_restriction))
        return tantivy.Query.boolean_query(clauses)

    # --- the phrase ranking ----------------------------------------------------------

    def _pattern(self, term, folded, local):
        key = (term, folded, local)
        if key not in self._patterns:
            forms = self.engine._verifier_forms(term, self.forms_mode)
            if folded:
                forms = {strip_search_diacritics(f).lower() for f in forms} - {''}
            self._patterns[key] = _alternation(forms or {term})
        return self._patterns[key]

    def rank_clause(self, chunk, local):
        """Each adjacent pair of the chunk's words as a near phrase (slop: the extra tokens
        a lone bracket or mark makes), at a constant score above BM25; None when it cannot
        be built here (the order then is BM25's alone, the candidates the same)."""
        eng = self.engine
        index, _searcher, cs, _fields = self._side(local)
        slop = eng._PHRASE_EXTRA_SLOP
        try:
            if self.mode == 'literal':
                query_str = eng.build_phrase_candidate_query(chunk, 0, content_search_field=cs)
                if query_str is None:
                    return None
                phrase = index.parse_query(query_str, ['content'])
            else:
                words = [t.replace('"', '') for t in chunk]
                if any(not w for w in words):
                    return None
                pairs = []
                for a, b in zip(words, words[1:]):
                    either = [(tantivy.Occur.Should, _regex_pair(
                        index.schema, 'content', self._pattern(a, False, local),
                        self._pattern(b, False, local), slop))]
                    if cs:
                        either.append((tantivy.Occur.Should, _regex_pair(
                            index.schema, cs, self._pattern(a, True, local),
                            self._pattern(b, True, local), slop)))
                    pairs.append((tantivy.Occur.Must, tantivy.Query.boolean_query(either)))
                phrase = tantivy.Query.boolean_query(pairs)
            return tantivy.Query.const_score_query(phrase, _RANK_SCORE)
        except (MemoryError, InterruptedError, SearchBudgetExceeded):
            raise
        except Exception as exc:
            LOGGER.info("Composition phrase ranking not built for %r: %r", chunk, exc)
            return None

    def fetch(self, searcher, must, rank, limit):
        """(the first *limit* candidates, ranked; whether more matched). A ranking clause
        that Tantivy refuses (too many terms for a regex) is dropped, not the search."""
        if must is None:
            return [], False
        if rank is not None:
            try:
                return _top_hits(searcher, tantivy.Query.boolean_query(
                    [(tantivy.Occur.Must, must), (tantivy.Occur.Should, rank)]), limit)
            except (MemoryError, InterruptedError, SearchBudgetExceeded):
                raise
            except Exception as exc:
                LOGGER.info("Composition phrase ranking refused: %r", exc)
        return _top_hits(searcher, must, limit)

    def note(self, uid, kind):
        self.kinds.setdefault(uid, set()).add(kind)


def overlapping_matches(regex, text):
    """Every match of *regex* in *text*, overlapping ones included: searched again from
    each word start after the previous match's start (never from its end), so a phrase that
    begins inside the previous match is found too. At most one search per word start."""
    pos = 0
    n = len(text)
    while pos <= n:
        m = regex.search(text, pos)
        if m is None:
            return
        yield m
        nxt = m.start() + 1
        while nxt < n and not (text[nxt] not in _WORD_START_SPACE
                               and text[nxt - 1] in _WORD_START_SPACE):
            nxt += 1
        if nxt >= n:
            return
        pos = nxt


def collect_chunk(engine, doc_hits, run, chunk_index, plan, regex, text_filtered, local=False):
    """Read, verify, classify and record one chunk (see the module docstring).
    Returns 'frequent', 'open' or 'undetermined'.

    The verified matches wait for the chunk's class before they become rows. When the
    reading is stopped (Stop, the website's time limit, a deadline), the matches verified
    so far become rows before the stop goes on, as 'open' (or 'text') -- an unfinished
    chunk is never common -- so a stopped search still returns them. Each match's span
    is found when it is verified, so recording them searches nothing and cannot be
    stopped halfway: no row is left without spans."""
    _index, searcher, _cs, _fields = run._side(local)
    terms = plan.local_chunk_q if local else plan.chunk
    strip = not _query_has_brackets(' '.join(plan.chunk))
    pages = set()
    found = []                     # (doc, content, match_content, match, score, (span, aggregate))
    state = None

    def verify(doc):
        content = doc['content'][0]
        match_content = _strip_brackets(content) if strip else content
        return content, match_content

    def record(kind):
        while found:
            doc, content, match_content, m, score, span = found.pop(0)
            uid = engine._record_composition_match(
                doc_hits, doc, content, match_content, m, regex=regex, chunk_index=chunk_index,
                chunk=plan.chunk, token_idx=plan.token_idx, chunk_size=run.chunk_size, score=score,
                crossed_bounds=plan.chunk_crossed_bounds, local=local, span=span)
            run.note(uid, kind)

    try:
        rank = run.rank_clause(terms, local)
        hits, more = run.fetch(searcher, run.candidates(terms, local, ('page',)), rank, run.budget)
        for score, addr in hits:
            run.tick(chunk_index)
            doc = searcher.doc(addr)
            if not local and misbound_document(doc):
                continue
            if not local and run.restrict_uids is not None and doc['unique_id'][0] not in run.restrict_uids:
                continue
            content, match_content = verify(doc)
            m = regex.search(match_content)
            if m:
                span = engine._composition_match_span(doc, content, match_content, m, regex, local)
                found.append((doc, content, match_content, m, score, span))
                pages.add(doc['unique_id'][0])
                if len(pages) > run.max_freq:
                    state = 'frequent'
                    break
        if state is None and more:
            state = 'undetermined'
        if (state is None and not local and run.sid_restriction is None
                and engine._every_doc_has_scope() and not getattr(engine, '_edition_leaf', False)):
            must = run.candidates(terms, local, ('system', 'part'))
            if must is not None:
                count = searcher.search(must, 1, count=True).count
                if count > Config.COMPOSITION_CROSSING_READ_BUDGET:
                    state = 'undetermined'
                elif count:
                    hits, _more = run.fetch(searcher, must, rank, count)
                    state = _crossings(engine, run, chunk_index, searcher, hits, regex, verify, pages, found)
    except BaseException:
        try:
            record('text' if text_filtered else 'open')
        except Exception as exc:        # the stop goes on whatever happens here
            LOGGER.warning("Composition: verified matches of a stopped chunk not kept: %r", exc)
        if state == 'undetermined':
            _note_search_cutoff(capped=True)
        raise
    if state is None:
        state = 'open'
    if state == 'undetermined':
        _note_search_cutoff(capped=True)
    record('text' if text_filtered else 'frequent' if state == 'frequent' else 'open')
    return state


def _crossings(engine, run, chunk_index, searcher, hits, regex, verify, pages, found):
    """Step 2: the whole-manuscript / part documents' matches that run across a page break,
    each counted on the page where it starts. Returns 'frequent' or None."""
    for score, addr in hits:
        run.tick(chunk_index)
        doc = searcher.doc(addr)
        if misbound_document(doc):
            continue
        content, match_content = verify(doc)
        boundaries = None
        for m in overlapping_matches(regex, match_content):
            span = (m.span() if match_content is content
                    else _unstripped_span(content, m.start(), m.end()))
            if boundaries is None:
                boundaries = engine._parse_boundaries(doc)
            placed = engine._map_span_to_pages(span, boundaries) if boundaries else {}
            if not placed.get('cross_page'):
                continue
            found.append((doc, content, match_content, m, score, (_Span(*span), True)))
            pages.add(placed['overlaps'][0]['uid'])
            if len(pages) > run.max_freq:
                return 'frequent'
    return None


def finalize(doc_hits, run):
    """Each row's filter, from the chunks that matched it: the filter text if any of them
    is in it; common only when every one of them is common; else in the results."""
    for uid, kinds in run.kinds.items():
        rec = doc_hits.get(uid)
        if rec is None:
            continue
        if 'text' in kinds:
            rec['is_filtered'], rec['filter_reason'] = True, 'source_text'
        elif kinds == {'frequent'}:
            rec['is_filtered'], rec['filter_reason'] = True, 'high_frequency'
        else:
            rec['is_filtered'] = False
            rec.pop('filter_reason', None)
