# -*- coding: utf-8 -*-
"""Tantivy index construction and browse-map assembly.

Extracted from genizah_core.py (v8.3.0 God-File Decomposition).
genizah_core.py retains a permanent same-object re-export shim so all
existing ``from genizah_core import Indexer`` callers continue working.
"""

import gc
import logging
import os
import re
import json
import time
import pickle
import uuid
from collections import defaultdict

try:
    import tantivy
except ImportError:
    # genizah_core guards its
    # `import tantivy` and raises this friendly message. The facade
    # shim `from shared.indexer import Indexer` now executes BEFORE genizah_core's
    # own guard, so this module must raise the identical ImportError — otherwise a
    # missing-tantivy install surfaces a raw ModuleNotFoundError. Plain (untranslated)
    # to match the first guard that fires in genizah_core.py.
    raise ImportError("Tantivy library missing. Please install it.")

from shared.genizah_translations import TRANSLATIONS

from shared.config import Config
from shared.search_tokenizer import register_search_tokenizers
from shared.tantivy_commit import (
    CountingWriter, CountOutOfMemory, IncompleteCommit, commit as commit_index, discard_incomplete,
    finish_build, is_access_denied, remove_folder, start_build)
from shared.text_normalize import strip_search_diacritics
from shared.browse_map_utils import dedupe_browse_map
from shared.misbound_volumes import misbound_header
from shared.index_format import write_index_format
from shared.index_provenance import input_files, write_provenance
from shared.index_swap import (
    discard_staged_index, live_index_path, staged_browse_map_path, staged_index_path)
from shared.index_seams import (
    INDEX_FORMAT_VERSION, REVERSED_WORDS_FIELD, SEAM_SCOPE, SEAM_WORDS_EACH_SIDE, SEAMS_SUBDIR, ChainStats,
    chains_for, hebword_analyzer, reversed_words, seams_of)

LOGGER = logging.getLogger("genizah." + __name__)

#: The version of the code that writes the main index's documents. Raise it with any change to
#: what a document holds or how it is analysed: a prebuilt index records it
#: (shared/index_provenance.py) and the app refuses one built by another version.
#: tests/test_index_provenance.py pins the source it covers.
#:
#: Not raised for a change that only leaves pages out, where the apps leave the same pages out of an
#: index that still holds them (shared/misbound_volumes.py): either index serves either app.
INDEX_BUILDER_VERSION = 1


def _tr(text: str) -> str:
    """Translate text if current language is Hebrew.

    Mirrors genizah_core.tr() — lazy import of CURRENT_LANG inside the
    function body so we always see the live value. The import is
    function-body-only, not module-level.
    """
    from genizah_core import CURRENT_LANG  # noqa: PLC0415 — intentional lazy
    if CURRENT_LANG == 'he':
        return TRANSLATIONS.get(text, text)
    return text


def _strip_brackets(text: str) -> str:
    """Remove all square brackets from *text*. Mirrors genizah_core._strip_brackets."""
    return text.replace('[', '').replace(']', '')


#: The garbage collection's writer: one thread and a small budget (it adds no document).
_COLLECT_HEAP = 50_000_000


def collect_merge_leftovers(path: str, *, attempts: int = 4, pause: float = 0.5) -> list:
    """Remove from the finished index at ``path`` the files of a merge Tantivy could not record.
    Returns the segment files no segment of its ``meta.json`` uses that are still there (empty:
    none, the usual case, which costs one listing of the folder).

    On Windows the replace of ``meta.json`` at the end of a merge is sometimes refused ("Access
    is denied": something else has the file open at that moment). Tantivy then drops the merge
    without a word: the index is whole, its segments unmerged, but the merged segment's files stay
    in the folder, named by no segment, and the package refuses them
    (``shared/index_package.py::stray_files``). Tantivy's garbage collection, on the index opened
    afresh once the build's writer is gone, deletes every file Tantivy wrote there (its
    ``.managed.json``) that no segment uses; nothing else is deleted. A collection refused in its
    turn, or one that leaves a file, is run again after ``pause`` seconds, ``attempts`` times in
    all; what is left after that is logged."""
    from shared.index_package import unused_segment_files  # noqa: PLC0415 -- the build's last step only
    left = unused_segment_files(path)
    for attempt in range(attempts):
        if not left:
            return []
        if attempt:
            time.sleep(pause)
        try:
            index = tantivy.Index.open(path)
            register_search_tokenizers(index)
            writer = index.writer(heap_size=_COLLECT_HEAP, num_threads=1)
            try:
                writer.garbage_collect_files()
            finally:
                writer.wait_merging_threads()
        except ValueError as exc:      # Tantivy's own errors, "Access is denied" among them
            LOGGER.info("Index build: removing an unrecorded merge's files from %s failed (%s)", path, exc)
        finally:
            index = writer = None      # no open file of the index left behind (Windows)
        left = unused_segment_files(path)
    if left:
        LOGGER.warning("Index build: %d file(s) of a merge Tantivy could not record are left in %s: %s",
                       len(left), path, ", ".join(left[:6]))
    return left


def build_main_schema(reversed_words: bool = True, *, fold_case: bool = False,
                      relation: bool = False) -> tantivy.Schema:
    """The main (Genizah) index schema. Register the search tokenizers
    (shared.search_tokenizer.register_search_tokenizers) on any index built from it.
    *reversed_words*: the reversed-words field.
    *fold_case* and *relation*: the editions index from builder 3 only: ``content_search``
    lower-cased (``hebword_lower``), and a
    ``relation`` field (``edition`` / ``translation``) a search keeps or leaves out."""
    builder = tantivy.SchemaBuilder()
    builder.add_text_field("unique_id", stored=True)
    # The hebword tokenizer makes punctuation-attached words
    # (בסגן, -> בסגן) retrievable; stored value stays original (display intact).
    # content_head/tail + line_starts/line_ends KEEP whitespace — their
    # L{n}:word colon markers would be shattered by hebword.
    builder.add_text_field("content", stored=True, tokenizer_name="hebword")
    builder.add_text_field("content_head", stored=False, tokenizer_name="whitespace")
    builder.add_text_field("content_tail", stored=False, tokenizer_name="whitespace")
    builder.add_text_field("line_starts", stored=False, tokenizer_name="whitespace")
    builder.add_text_field("line_ends", stored=False, tokenizer_name="whitespace")
    # Additive, non-stored, diacritic-folded retrieval field
    # (= strip_search_diacritics(content)) so צמאן / צ'מאן find the corpus
    # form צ̇מאן (U+0307). Lower-weighted OR fallback only; display reads `content`.
    builder.add_text_field("content_search", stored=False,
                           tokenizer_name="hebword_lower" if fold_case else "hebword")
    builder.add_text_field("source", stored=True)
    builder.add_text_field("full_header", stored=True)
    builder.add_text_field("shelfmark", stored=True)
    builder.add_text_field("scope", stored=True)
    builder.add_text_field("boundaries", stored=True)
    if reversed_words:
        _add_reversed_words_field(builder)
    if relation:
        builder.add_text_field("relation", stored=True)
    return builder.build()


def _add_reversed_words_field(builder):
    # Every content_search token written backwards (shared/index_seams.py::reversed_words),
    # so a word's ending is a prefix lookup. Pre-tokenized, so whitespace splits it;
    # 'basic': doc ids only -- a star lookup asks which documents hold such a word.
    builder.add_text_field(REVERSED_WORDS_FIELD, stored=False, tokenizer_name="whitespace",
                           index_option="basic")


def build_seam_schema(reversed_words: bool = True) -> tantivy.Schema:
    """The seam index (``tantivy_db/seams``, §6.1): one document per junction of
    consecutive pages, its text stored with per-page provenance (``boundaries``: each
    slice's page and its ``offset`` in that page) and ``cut``, the junction's offset in
    the text. A separate index, so nothing that reads the main index can meet a seam.
    ``sys_ids``: the manuscripts its pages belong to, for search-within. *reversed_words*:
    the reversed-words field, written when the main index gets it too."""
    builder = tantivy.SchemaBuilder()
    builder.add_text_field("unique_id", stored=True)
    builder.add_text_field("content", stored=True, tokenizer_name="hebword")
    builder.add_text_field("content_search", stored=False, tokenizer_name="hebword")
    if reversed_words:
        _add_reversed_words_field(builder)
    builder.add_text_field("source", stored=True)
    builder.add_text_field("full_header", stored=True)
    builder.add_text_field("sys_ids", stored=False)
    builder.add_text_field("scope", stored=True)
    builder.add_text_field("boundaries", stored=True)
    builder.add_unsigned_field("cut", stored=True)
    return builder.build()


class IndexBuildCancelled(Exception):
    """``Indexer.create_index`` stopped at its *cancel* check. Nothing of that build is kept."""


#: How many lines "the first lines of the page" and "the last lines" are.
EDGE_LINES = 3


def in_edge_lines(text_position):
    """Whether *text_position* asks for the page's first or last lines (see _validate_position_match)."""
    return bool(text_position) and text_position.partition('+')[0] in ('first_lines', 'last_lines')


class Indexer:
    """Create or update the Tantivy index and keep browse maps in sync."""
    def __init__(self, meta_mgr):
        self.meta_mgr = meta_mgr
        self._rev_analyzer = None
        self.last_build = None

    @staticmethod
    def _extract_position_fields(content, head_words=10):
        """Extract position-search fields from content text.

        Returns dict with content_head, content_tail, line_starts, line_ends.
        line_starts/line_ends include both plain tokens (for "any line" search)
        and L{n}:word positional tokens (for per-line search like L3:שלום).
        """
        words = content.split()
        head = " ".join(words[:head_words]) if words else ""
        tail = " ".join(words[-head_words:]) if words else ""
        lines = [ln.strip() for ln in content.split("\n") if ln.strip()]
        ls_parts = []
        le_parts = []
        for i, ln in enumerate(lines, 1):
            ln_words = ln.split()
            if ln_words:
                ls_parts.append(ln_words[0])
                ls_parts.append(f"L{i}:{ln_words[0]}")
                le_parts.append(ln_words[-1])
                le_parts.append(f"L{i}:{ln_words[-1]}")
        return {
            'content_head': head,
            'content_tail': tail,
            'line_starts': " ".join(ls_parts),
            'line_ends': " ".join(le_parts),
        }

    @staticmethod
    def _validate_position_match(content, match_obj, text_position, line_constraints=None, strip_brackets=True):
        """Post-filter: validate that a regex match occurs at the expected text position.

        Tantivy uses broad fields (e.g. first 10 words) for speed; this validates
        the exact position (e.g. match is literally the first/last words).

        line_constraints: {line_num: word} for per-line validation (L3:שלום syntax).
        strip_brackets: when True (bracket-free query), ignore brackets in
            prefix/suffix.  When False (bracket-containing query), enforce
            exact position against un-stripped content.

        'first_lines' / 'last_lines': the match begins in one of the page's first EDGE_LINES written lines /
        ends in one of its last. With a place in the line as well: 'first_lines+line_start'.
        'whole_line': the match is all there is on its line (or lines).
        """
        if not text_position:
            return True
        if in_edge_lines(text_position):
            lines, _plus, in_line = text_position.partition('+')
            beyond = (content[:content.rfind('\n', 0, match_obj.start()) + 1] if lines == 'first_lines'
                      else content[match_obj.end():].partition('\n')[2])
            return (sum(1 for line in beyond.split('\n') if line.strip()) < EDGE_LINES
                    and Indexer._validate_position_match(content, match_obj, in_line, None, strip_brackets))

        if text_position == 'whole_line':
            return all(Indexer._validate_position_match(content, match_obj, edge, None, strip_brackets)
                       for edge in ('line_start', 'line_end'))

        def _clean(s):
            return _strip_brackets(s).strip() if strip_brackets else s.strip()

        # Per-line constraints: validate each L{n}:word against specific lines
        if line_constraints:
            lines = [ln.strip() for ln in content.split('\n') if ln.strip()]
            for line_num, word in line_constraints.items():
                if line_num < 1 or line_num > len(lines):
                    return False
                ln_words = lines[line_num - 1].split()
                if not ln_words:
                    return False
                if text_position == 'line_start':
                    if ln_words[0] != word:
                        return False
                elif text_position == 'line_end':
                    if ln_words[-1] != word:
                        return False
            return True

        start, end = match_obj.start(), match_obj.end()
        if text_position == 'start':
            return not _clean(content[:start])
        elif text_position == 'end':
            return not _clean(content[end:])
        elif text_position == 'line_start':
            before = content[:start]
            last_nl = before.rfind('\n')
            line_prefix = before[last_nl + 1:] if last_nl >= 0 else before
            return not _clean(line_prefix)
        elif text_position == 'line_end':
            after = content[end:]
            next_nl = after.find('\n')
            line_suffix = after[:next_nl] if next_nl >= 0 else after
            return not _clean(line_suffix)
        return True

    @staticmethod
    def _validate_line_break_match(content, line_groups, line_gaps, expanded_groups):
        """Post-filter: validate that a document satisfies line-break constraints.

        Args:
            content: Full document text
            line_groups: List[LineGroup] with positional constraints
            line_gaps: List[Optional[int]] — None=consecutive, int=skip N lines
            expanded_groups: List[List[set]] — for each group, for each component,
                            the set of expanded words (lowercase) that match

        Returns:
            list of (line_index, line_text) tuples for matched lines, or None if no match.
        """
        lines = [ln.strip() for ln in content.split('\n') if ln.strip()]
        if not lines:
            return None

        # For each group, find all line indices where ALL components match
        group_candidates = []
        for gi, group in enumerate(line_groups):
            exp_words = expanded_groups[gi]  # list of sets, one per component
            matching_lines = []
            for li, line in enumerate(lines):
                line_words = line.split()
                if not line_words:
                    continue

                # Check positional constraints
                all_match = True
                for ci, word_set in enumerate(exp_words):
                    if not word_set:
                        all_match = False
                        break
                    if ci == 0 and group.line_start:
                        # First component must match first word of line
                        if line_words[0].lower() not in word_set:
                            all_match = False
                            break
                    elif ci == len(exp_words) - 1 and group.line_end:
                        # Last component must match last word of line
                        if line_words[-1].lower() not in word_set:
                            all_match = False
                            break

                    # Word must appear somewhere on the line (for unconstrained position)
                    if ci == 0 and group.line_start:
                        continue  # Already checked above
                    if ci == len(exp_words) - 1 and group.line_end:
                        continue  # Already checked above

                    # Check if any expanded word appears on this line
                    line_lower = [w.lower() for w in line_words]
                    if not any(w in word_set for w in line_lower):
                        all_match = False
                        break

                if all_match:
                    matching_lines.append(li)

            if not matching_lines:
                return None  # This group has no matching line → fail
            group_candidates.append(matching_lines)

        # Find valid assignment: ordered line indices with gap constraints
        # Use recursive backtracking (groups are typically 2-4, so this is fast)
        def _find_assignment(gi, prev_line):
            if gi >= len(group_candidates):
                return []  # All groups assigned
            gap = line_gaps[gi - 1] if gi > 0 and gi - 1 < len(line_gaps) else None
            for li in group_candidates[gi]:
                if gi == 0:
                    # First group can be any line
                    result = _find_assignment(gi + 1, li)
                    if result is not None:
                        return [(li, lines[li])] + result
                else:
                    # Check ordering and gap constraint
                    expected_distance = (gap if gap is not None else 0) + 1
                    actual_distance = li - prev_line
                    if actual_distance == expected_distance:
                        result = _find_assignment(gi + 1, li)
                        if result is not None:
                            return [(li, lines[li])] + result
            return None

        return _find_assignment(0, -1)

    def _search_fields(self, text):
        """The folded field of a document, and its reversed words when this build writes
        them (``self._rev_analyzer``, set by create_index)."""
        folded = strip_search_diacritics(text)
        fields = {'content_search': folded}
        if self._rev_analyzer is not None:
            fields[REVERSED_WORDS_FIELD] = reversed_words(folded, self._rev_analyzer)
        return fields

    def corpus_files(self):
        """The files ``iter_corpus_pages`` reads (the build's provenance record)."""
        return [Config.FILE_V8, Config.FILE_V7]

    def create_index_at(self, db_path, browse_map_path, *, cancel=None, progress_callback=None, phase_callback=None):
        """Build another index of the main one's kind, in a folder of its own, from the pages
        ``iter_corpus_pages`` gives (shared/readings_data.py). The caller removes what a build
        that fails or is cancelled leaves. The two callbacks are ``create_index``'s."""
        start_build(db_path)
        return self._build(db_path, browse_map_path, progress_callback, phase_callback, cancel,
                           seams=True, reversed_field=True, seam_words=SEAM_WORDS_EACH_SIDE)

    def iter_corpus_pages(self, progress_callback=None):
        """Every page of the corpus files (V0.8, then V0.7) in file order, as the index
        holds it: (uid, header, source, text). A page's lines are joined by line breaks,
        except a file's last page, whose lines are joined by spaces (as they always were)."""
        def count_lines(fname):
            if not os.path.exists(fname): return 0
            with open(fname, 'r', encoding='utf-8') as f: return sum(1 for line in f)

        total_lines = count_lines(Config.FILE_V8) + count_lines(Config.FILE_V7)
        processed_lines = 0

        for fpath, label in [(Config.FILE_V8, "V0.8"), (Config.FILE_V7, "V0.7")]:
            if not os.path.exists(fpath): continue
            with open(fpath, 'r', encoding='utf-8') as f:
                cid, chead, ctext = None, None, []
                for line in f:
                    processed_lines += 1
                    line = line.strip()
                    is_sep = (label == "V0.8" and line.startswith("==>")) or (label == "V0.7" and line.startswith("###"))

                    if is_sep:
                        if cid and ctext:
                            yield cid, chead, label, "\n".join(ctext)
                        chead = line.replace("==>", "").replace("<==", "").strip() if label == "V0.8" else line
                        cid = None if misbound_header(chead) else self.meta_mgr.extract_unique_id(line)
                        ctext = []
                    else: ctext.append(line)
                    if progress_callback and processed_lines % 1000 == 0:
                        progress_callback(processed_lines, total_lines)

                if cid and ctext:
                    yield cid, chead, label, " ".join(ctext)

    def system_page(self, cid, chead, label, page_content, seq_index):
        """The page's entry in its manuscript's list (whole-manuscript docs, seams), or
        None when its header names no sys_id."""
        parsed = self.meta_mgr.parse_full_id_components(chead)
        if not parsed['sys_id']:
            return None
        return {
            'p_num': int(parsed['p_num']) if parsed['p_num'] else 0,
            'uid': cid,
            'full_header': chead,
            'source': label,
            'content': page_content,
            'sys_id': parsed['sys_id'],
            'seq_index': seq_index,
        }

    def create_index(self, progress_callback=None, *, seams=True, reversed_field=True,
                     seam_words=SEAM_WORDS_EACH_SIDE, beside=False, cancel=None,
                     phase_callback=None):
        """Build the main index and the browse map. *seams*: the seam index in
        ``tantivy_db/seams`` (§6.1); *reversed_field*: the reversed-words field on every
        document (§5.6 B). With both off the index is today's (format 1, no marker).

        *beside* (shared/index_swap.py): build into ``tantivy_db.new`` and
        ``browse_map.pkl.new`` and leave them there, the live index untouched and still
        open; the caller swaps them in (``swap_in_staged_index``). Off: today's build,
        which empties ``Config.INDEX_DIR/tantivy_db`` first and builds in its place.

        *cancel*: a callable; when it answers True at a check (every few hundred pages,
        between the phases) the build stops with :class:`IndexBuildCancelled`. A build
        beside the live index that stops or fails removes what it wrote; one built in place
        removes its folder when a retried commit came out short of documents
        (shared/tantivy_commit.py: ``IncompleteCommit``), since the program would open it.
        Either way the build's marker (``tantivy_commit.start_build``), written before
        anything else and removed last, keeps a build that did not finish from being opened.

        *progress_callback(lines_read, total_lines)* ticks through the corpus files;
        *phase_callback(phase, done, total)* reports the phases after them:
        ``aggregates`` (the whole-manuscript and part documents), ``commit`` (the main
        index's commit and merges; no ticks), ``seams`` (chains), ``finish`` (the browse
        map and the marker). ``self.last_build`` holds the counts and timings. The build
        waits for Tantivy's merges before it returns (19 segments on the full corpus,
        where an index left merging had about 150), then removes the files of a merge
        Tantivy could not record (``collect_merge_leftovers``)."""
        # Validation (before anything is removed)
        if seams and (not isinstance(seam_words, int) or isinstance(seam_words, bool) or seam_words < 1):
            raise ValueError(f"seam_words must be a positive number of words, not {seam_words!r}")
        if not os.path.exists(Config.FILE_V8):
            raise FileNotFoundError(_tr("Input file not found: {}\nPlease place 'Transcriptions.txt' next to the executable.").format(Config.FILE_V8))

        # Ensure main index dir exists
        if not os.path.exists(Config.INDEX_DIR):
            os.makedirs(Config.INDEX_DIR)

        if beside:
            # A leftover of an earlier build beside the live index goes first; the live
            # index is not touched.
            discard_staged_index(Config.INDEX_DIR, Config.BROWSE_MAP)
            db_path = staged_index_path(Config.INDEX_DIR)
            browse_map_path = staged_browse_map_path(Config.BROWSE_MAP)
        else:
            # Specific Tantivy Subfolder (to avoid deleting user data)
            db_path = live_index_path(Config.INDEX_DIR)
            browse_map_path = Config.BROWSE_MAP
        # The build marker before anything of an earlier index goes: a build that does not finish
        # leaves it, and the folder is no index to the program (shared/tantivy_commit.py).
        start_build(db_path)

        try:
            return self._build(db_path, browse_map_path, progress_callback, phase_callback, cancel,
                               seams=seams, reversed_field=reversed_field, seam_words=seam_words)
        except BaseException as exc:
            if beside:
                # The failed build's writer and index are gone (_build drops them before
                # raising); its folder follows. The live index was never touched.
                gc.collect()
                discard_staged_index(Config.INDEX_DIR, Config.BROWSE_MAP)
            elif isinstance(exc, (IncompleteCommit, CountOutOfMemory)):
                # Built in place of the live index (removed above): the retried commit saved an
                # index short of documents (or one whose count ran out of memory, unchecked), and
                # the program would open it at its next start.
                discard_incomplete(db_path)
            if isinstance(exc, IncompleteCommit) and cancel is not None and cancel():
                # Cancel was pressed while the retried commit ran: its short index is gone (above),
                # and the build ends as cancelled, not with an indexing error.
                raise IndexBuildCancelled() from exc
            raise

    @staticmethod
    def _check_cancel(cancel):
        if cancel is not None and cancel():
            raise IndexBuildCancelled()

    @staticmethod
    def _report_phase(phase_callback, phase, done, total):
        if phase_callback is not None:
            phase_callback(phase, done, total)

    def _build(self, db_path, browse_map_path, progress_callback, phase_callback, cancel, *,
               seams, reversed_field, seam_words):
        started = time.perf_counter()
        self.last_build = build = {'seams': None, 'reversed_field': bool(reversed_field)}
        # The files the build reads, hashed before it reads them (its provenance record).
        inputs = input_files(self.corpus_files(), Config.LIBRARIES_CSV)
        self._rev_analyzer = hebword_analyzer() if reversed_field else None
        schema = build_main_schema() if reversed_field else build_main_schema(reversed_words=False)

        index = tantivy.Index(schema, path=db_path)
        # Register hebword (+ builtins) before the writer tokenizes content.
        register_search_tokenizers(index)
        writer = index.writer(heap_size=500_000_000)
        # Counts every document written (pages, manuscripts, parts): a commit tried again must find
        # them all (shared/tantivy_commit.py).
        counted = CountingWriter(writer)
        try:
            total_docs, system_pages, browse_map = self._write_documents(
                counted, progress_callback, phase_callback, cancel, build, started)
            self._check_cancel(cancel)
            self._report_phase(phase_callback, 'commit', 0, 0)
            LOGGER.info("Committing index (this may take a moment)...")
            # Windows may refuse it for a moment: tried again, and checked complete
            commit_index(writer, db_path, index=index, written=counted.added,
                         check_cancel=lambda: self._check_cancel(cancel))   # Cancel while it waits
            writer.wait_merging_threads()
            build['main_committed_s'] = round(time.perf_counter() - started, 1)
        finally:
            # Dropped here, inside the frame, so that a failure's traceback holds no
            # writer or index: on Windows their open files would keep the folder from
            # being removed (a failed build beside the live one) or renamed (the swap).
            writer = None
            counted = None
            index = None
        # A merge Tantivy could not record leaves its files behind (collect_merge_leftovers)
        collect_merge_leftovers(db_path)

        if seams:
            self._check_cancel(cancel)
            seam_path = os.path.join(db_path, SEAMS_SUBDIR)
            build['seams'] = self._build_seams_retried(seam_path, system_pages, seam_words,
                                                       phase_callback=phase_callback, cancel=cancel)
            collect_merge_leftovers(seam_path)
            build['seams_committed_s'] = round(time.perf_counter() - started, 1)

        self._check_cancel(cancel)
        self._report_phase(phase_callback, 'finish', 0, 0)
        for sid in browse_map: browse_map[sid].sort(key=lambda x: x['p_num'])

        total_before = sum(len(v) for v in browse_map.values())
        browse_map, deduped = dedupe_browse_map(browse_map)
        total_after = sum(len(v) for v in browse_map.values())

        if deduped:
            LOGGER.info("Removed %d duplicate browse-map entries during indexing", total_before - total_after)

        with open(browse_map_path, 'wb') as f: pickle.dump(browse_map, f)
        # Then the build record (shared/index_provenance.py), and last the marker that says the
        # index is complete in this format (shared/index_format.py) and names the record.
        if seams or reversed_field:
            build_id = uuid.uuid4().hex
            provenance_sha = write_provenance(db_path, build_id=build_id, inputs=inputs,
                                              page_docs=total_docs, seams=build['seams'],
                                              reversed_field=reversed_field,
                                              index_format=INDEX_FORMAT_VERSION)
            write_index_format(db_path, reversed_field=reversed_field, seams=build['seams'],
                               build_id=build_id, provenance_sha256=provenance_sha)
        finish_build(db_path)      # last: the index may be opened
        build['total_s'] = round(time.perf_counter() - started, 1)
        build['page_docs'] = total_docs
        self._rev_analyzer = None
        gc.collect()
        return total_docs

    def _write_documents(self, writer, progress_callback, phase_callback, cancel, build, started):
        """The page documents, then the whole-manuscript and part documents. Returns
        (page count, pages by sys_id, browse map)."""
        total_docs = 0
        browse_map = defaultdict(list)
        system_pages = defaultdict(list)
        # Preserve file-order sequencing for continuous documents
        global_seq_index = 0
        word_pattern = re.compile(Config.WORD_TOKEN_PATTERN)

        # Ensure metadata (including Oxford parts) is loaded for continuous scopes
        try:
            self.meta_mgr._load_csv_bank()
        except Exception as e:
            LOGGER.warning("Failed to load CSV bank before indexing: %s", e)
        try:
            self.meta_mgr.codico_mgr.load(csv_bank=self.meta_mgr.csv_bank)
        except Exception as e:
            LOGGER.warning("Failed to load codicological manager before indexing: %s", e)

        for cid, chead, label, page_content in self.iter_corpus_pages(progress_callback):
            if total_docs % 500 == 0:
                self._check_cancel(cancel)
            pos = self._extract_position_fields(page_content)
            shelfmark = self.meta_mgr.get_shelfmark_from_header(chead) or self.meta_mgr.meta_map.get(cid, "")
            writer.add_document(tantivy.Document(
                unique_id=str(cid), content=page_content, source=str(label),
                **self._search_fields(page_content),
                full_header=str(chead), shelfmark=str(shelfmark),
                scope="page", boundaries="",
                content_head=pos['content_head'], content_tail=pos['content_tail'],
                line_starts=pos['line_starts'], line_ends=pos['line_ends'],
            ))
            page = self.system_page(cid, chead, label, page_content, global_seq_index)
            if page is not None:
                if page['p_num']:
                    browse_map[page['sys_id']].append({'p_num': page['p_num'], 'uid': cid, 'full_header': chead})
                system_pages[page['sys_id']].append(page)
                global_seq_index += 1
            total_docs += 1

        part_to_folios = self.meta_mgr.codico_mgr.part_to_folios or {}
        # Counted in pages: a manuscript of 500 takes as long as many of one, and they are not spread evenly.
        aggregates_total = sum(map(len, system_pages.values())) + sum(
            len(system_pages.get(sid, ())) for folios in part_to_folios.values() for sid in folios)
        aggregates_done = 0
        self._report_phase(phase_callback, 'aggregates', 0, aggregates_total)

        # Build continuous documents per System ID
        for n, (sid, pages) in enumerate(system_pages.items(), 1):
            aggregates_done += len(pages)
            if n % 500 == 0:
                self._check_cancel(cancel)
                self._report_phase(phase_callback, 'aggregates', aggregates_done, aggregates_total)
            if not pages:
                continue
            pages.sort(key=lambda p: p['seq_index'])
            self._add_continuous_document(writer, pages, scope="system", unique_id=f"sys:{sid}")

        # Build continuous documents per Codicological Part (Oxford)
        if part_to_folios:
            total_parts = len(part_to_folios)
            LOGGER.info("Indexing %d Codicological Parts...", total_parts)

            for idx, (part_id, folios) in enumerate(part_to_folios.items()):
                aggregates_done += sum(len(system_pages.get(sid, ())) for sid in folios)
                if idx % 500 == 0:
                    LOGGER.info("Processing Part %d/%d...", idx, total_parts)
                    self._check_cancel(cancel)
                    self._report_phase(phase_callback, 'aggregates', aggregates_done, aggregates_total)

                part_pages = []
                for folio_sid in folios:
                    sys_p = system_pages.get(folio_sid, [])
                    sys_p.sort(key=lambda p: p['seq_index'])
                    part_pages.extend(sys_p)

                if not part_pages:
                    continue

                if len(part_pages) > 1000:
                    LOGGER.warning("Skipping massive part '%s' with %d pages (likely data error).", part_id, len(part_pages))
                    continue

                total_words = sum(len((p.get('content', '') or "").split()) for p in part_pages)

                WORD_LIMIT = 150_000

                if total_words > WORD_LIMIT:
                    num_chunks = self._add_chunked_continuous_documents(
                        writer, part_pages, scope="part", unique_id=f"part:{part_id}",
                        word_limit=WORD_LIMIT, word_pattern=word_pattern
                    )
                    LOGGER.warning(
                        "Part '%s' split into %d chunk(s) due to %d words (limit=%d).",
                        part_id, num_chunks, total_words, WORD_LIMIT
                    )
                else:
                    self._add_continuous_document(writer, part_pages, scope="part", unique_id=f"part:{part_id}")

        self._report_phase(phase_callback, 'aggregates', aggregates_total, aggregates_total)
        build['pages_and_aggregates_s'] = round(time.perf_counter() - started, 1)
        return total_docs, system_pages, browse_map

    #: Pauses before the seam index is built again after Windows refused its commit.
    SEAM_BUILD_PAUSES = (0.5, 2.0)

    def _build_seams_retried(self, seam_path, system_pages, seam_words, *, phase_callback=None,
                             cancel=None):
        """``_build_seam_index``, built again from the start when Windows refused its commit
        (shared/tantivy_commit.py: this refusal ends the build).

        Not by routing its commit through ``commit_index``: ``_build_seam_index`` writes the seam
        documents, so its source is pinned to INDEX_BUILDER_VERSION (tests/test_index_provenance.py),
        and a new version would make this build refuse every prebuilt index made before it. The
        folder of the refused attempt is removed first, so nothing of it is kept, not even the
        documents a refused writer thread may have lost: each attempt writes every seam into an
        empty folder and commits once. Its documents are the same at every attempt: the seam build
        reads only what the main build left. Cancel is honoured between attempts, before the pause
        and again before the next build, and before the last attempt's refusal is raised: Cancel
        pressed while it ran ends the build as cancelled, not with the refusal."""
        for attempt, pause in enumerate((*self.SEAM_BUILD_PAUSES, None), 1):
            try:
                return self._build_seam_index(seam_path, system_pages, seam_words,
                                              phase_callback=phase_callback, cancel=cancel)
            except ValueError as exc:
                if not is_access_denied(exc):
                    raise
                if pause is None:
                    self._check_cancel(cancel)    # pressed during the last attempt: a cancellation
                    raise
                LOGGER.warning("Seam index commit refused by Windows (attempt %d), building it again: %s",
                               attempt, exc)
                refused = exc
            self._check_cancel(cancel)    # Cancel was pressed: no pause, no second build
            gc.collect()           # the refused attempt's writer: no file of it left open
            time.sleep(pause)
            # Cancel is asked between the removal's tries too: a folder held open could keep it
            # trying for about ten seconds.
            if not remove_folder(seam_path, stop=cancel):
                self._check_cancel(cancel)    # pressed while the folder was held: a cancellation
                raise refused       # its folder could not be removed: report the refusal
            self._check_cancel(cancel)    # pressed during the pause or the removal
        raise AssertionError("unreachable")

    def _build_seam_index(self, seam_path, system_pages, seam_words, *, phase_callback=None, cancel=None):
        """The seam index (§6.1) from the pages the main build read: one document per
        junction of every chain (shared/index_seams.py). Returns its counts."""
        os.makedirs(seam_path, exist_ok=True)
        index = tantivy.Index(build_seam_schema(reversed_words=self._rev_analyzer is not None), path=seam_path)
        register_search_tokenizers(index)
        writer = index.writer(heap_size=500_000_000)
        try:
            csv_bank = getattr(self.meta_mgr, 'csv_bank', None) or {}
            codico = getattr(self.meta_mgr, 'codico_mgr', None)
            part_to_folios = getattr(codico, 'part_to_folios', None) or {}

            def folio_number(sid):
                return codico._get_folio_number((csv_bank.get(sid) or {}).get('shelfmark', ''))

            stats = ChainStats()
            for pages in system_pages.values():
                pages.sort(key=lambda p: p['seq_index'])
            chains = chains_for(system_pages, part_to_folios, folio_number if codico else None, stats=stats)
            self._report_phase(phase_callback, 'seams', 0, len(chains))
            count = chars = 0
            for n, chain in enumerate(chains, 1):
                if n % 500 == 0:
                    self._check_cancel(cancel)
                    self._report_phase(phase_callback, 'seams', n, len(chains))
                for seam in seams_of(chain, seam_words):
                    writer.add_document(tantivy.Document(
                        unique_id=seam.unique_id, content=seam.text, **self._search_fields(seam.text),
                        source=str(seam.left.get('source', '')), full_header=str(seam.left.get('full_header', '')),
                        sys_ids=' '.join(sorted({s['sys_id'] for s in seam.slices if s.get('sys_id')})),
                        scope=SEAM_SCOPE, boundaries=json.dumps(seam.slices, ensure_ascii=False), cut=seam.cut))
                    count += 1
                    chars += len(seam.text)
            self._check_cancel(cancel)
            self._report_phase(phase_callback, 'seams', len(chains), len(chains))
            LOGGER.info("Committing %d seam documents...", count)
            writer.commit()
            writer.wait_merging_threads()
        finally:
            writer = None   # see _build: no open files left in a traceback
            index = None
        return {'words_each_side': seam_words, 'count': count, 'chars': chars, 'chains': len(chains),
                'runs': stats.runs, 'run_junctions': stats.run_junctions, 'bridges': stats.bridges,
                'bridges_refused': dict(stats.bridges_refused)}

    def _add_continuous_document(self, writer, pages, scope, unique_id):
        """Add an aggregated document (system/part) with boundary metadata."""
        if not pages:
            return
        assembled = []
        boundaries = []
        cursor = 0
        for idx, page in enumerate(pages):
            text = page.get('content', '') or ''
            start = cursor
            assembled.append(text)
            cursor += len(text)
            boundaries.append({
                'uid': page.get('uid'),
                'p_num': page.get('p_num'),
                'full_header': page.get('full_header', ''),
                'source': page.get('source', ''),
                'sys_id': page.get('sys_id', '')
            })
            if idx != len(pages) - 1:
                assembled.append("\n")
                cursor += 1
            boundaries[-1]['start'] = start
            boundaries[-1]['end'] = cursor

        content = "".join(assembled)
        first_header = pages[0].get('full_header', '')
        first_source = pages[0].get('source', '')
        shelfmark = self.meta_mgr.get_shelfmark_from_header(first_header) or ""

        pos = self._extract_position_fields(content)
        writer.add_document(tantivy.Document(
            unique_id=str(unique_id),
            content=str(content),
            **self._search_fields(str(content)),
            source=str(first_source),
            full_header=str(first_header),
            shelfmark=str(shelfmark),
            scope=str(scope),
            boundaries=json.dumps(boundaries, ensure_ascii=False),
            content_head=pos['content_head'], content_tail=pos['content_tail'],
            line_starts=pos['line_starts'], line_ends=pos['line_ends'],
        ))

    def _add_chunked_continuous_documents(self, writer, pages, scope, unique_id, word_limit, word_pattern):
        """
        Split a large aggregated document into multiple chunks to avoid massive allocations.
        Returns the number of chunks created.
        """
        chunks = []
        current = []
        current_words = 0

        for page in pages:
            page_words = len(word_pattern.findall(page.get('content', '') or ""))
            if current and current_words + page_words > word_limit:
                chunks.append(current)
                current = []
                current_words = 0
            current.append(page)
            current_words += page_words

        if current:
            chunks.append(current)

        for idx, chunk_pages in enumerate(chunks, start=1):
            uid = unique_id if idx == 1 else f"{unique_id}#chunk{idx}"
            self._add_continuous_document(writer, chunk_pages, scope=scope, unique_id=uid)

        return len(chunks)
