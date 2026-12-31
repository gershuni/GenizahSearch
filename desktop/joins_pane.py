# -*- coding: utf-8 -*-
"""The Joins Lab's right side: how the other piece is looked for (``joins_find.FindPanel``) and what was found
(``joins_results.ResultsView``), with the searches, the filters and the ticked results behind them.

Each way to look keeps what it found: turning to another and back loses nothing. A way's results are

* by what it looks like: every look-alike of the fragment (shared/visual_similarity_service.py);
* by the words that stood at the tear: ``searcher.search_torn_lines``, the closest fit first;
* by a search of the texts: ``SearchThread``, and with the leaf's other side ``CrossSideWorker``.

``wb`` is the lab's window (desktop/join_workbench.py), which holds the fragment (``_anchor_sid``), the marks
(``triage``), the results shown (``filtered``) and what is done with one of them.

Tests: tests/test_desktop_joins_pane.py, tests/test_join_workbench_*.py.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from PyQt6.QtGui import QPixmap, QTextDocumentFragment
from PyQt6.QtWidgets import QLineEdit, QMessageBox, QVBoxLayout, QWidget

from desktop import join_workbench as lab
from desktop.gui_threads import SearchThread, _keep_until_finished, _retire_worker
from desktop.image_loader import ImageLoaderThread
from desktop.joins_filters import MoreFilters
from desktop.joins_find import FILL, LOOK, TEXT, FindPanel
from desktop.joins_parts import lay_out_now
from desktop.joins_results import PER_PAGE, ROWS, TABLE, VIEWS, ResultsView
from desktop.joins_workers import (
    CrossSideWorker, EnrichWorker, FillThread, PageTexts, PictureFinder, library_picture, show_picture,
)
from genizah_core import CURRENT_LANG, get_logger, tr
from shared.image_scale import image_scale_enabled
from shared.joins_lab import (
    dedup_candidates, domain_label, domain_path_of, facet_rows, filter_passes, merge_candidates,
    normalize_candidate, order_candidates, path_passes,
)
from shared.lab_measures import MEASURED_ORDERS, LabMeasures
from shared.shown_shelfmark import former_of

logger = get_logger(__name__)

#: How wide a result's picture is asked for, by the size it is shown at.
PICTURE_WIDTH = {"s": 400, "m": 400, "l": 600, "xl": 900}
#: What the order of a way's own results is called.
ORDER_NAMES = {LOOK: "Most similar", FILL: "Closest fit", TEXT: "Rank"}


@dataclass
class Run:
    """A search and what it found. ``cands``: None until its first results. ``fits``: a result's own account of
    the words it has at the tear, by its key. ``among``: the look-alikes it was kept to, None when it read the whole
    Genizah. ``partial``: it was stopped or given up. ``one_sided``: the leaf's other side, asked for too, was not
    checked. ``message``: why it could not run."""
    ask: Any
    cands: Optional[list] = None
    fits: dict = field(default_factory=dict)
    among: Optional[set] = None
    partial: bool = False
    one_sided: bool = False
    message: str = ""

    def cut_short(self) -> None:
        self.partial, self.one_sided = True, self.ask.other is not None

    def notes(self) -> list[str]:
        """What a reader of its results has to know of them."""
        return ([tr("Partial results")] if self.partial else []) + (
            [tr("The other side was not checked")] if self.one_sided else [])


class JoinCandidatePane(QWidget):
    """See the module docstring."""

    def __init__(self, wb: Any, executor: Any) -> None:
        super().__init__()
        self.wb = wb
        self.executor = executor

        self._runs: dict[str, Run] = {}
        self._running: Optional[str] = None     # the way whose search runs now
        self._stopping = False
        self._search_gen = 0                    # an answer of an earlier search is dropped
        self._search_thread: Any = None
        self._cross_worker: Any = None
        self._given_up: list = []               # the workers of dropped searches, which run until they notice
        self._enrich_worker: Any = None
        self._finders: list = []                # looking for the addresses of the pictures on show
        self._texts = PageTexts(wb.searcher)
        self._shown_way: Optional[str] = None   # whose results the list has
        self._drawn_way: Optional[str] = None   # the same, once they are drawn
        self._in_place = False                  # the results that come next are more of those on show

        self._vs_cands: Optional[list] = None   # the fragment's look-alikes
        self._vs_loaded_sid: Optional[str] = None
        self._pending_vs: Optional[bool] = None

        self.results: list = []                 # before the filters; wb.filtered after them
        self._enrich: dict = {}                 # {(sys_id, page): sizes, material, domain}
        # The line spacing and written area of the results beside the fragment's; None while the switch is off.
        self.measures: Optional[LabMeasures] = LabMeasures(lambda: wb._anchor_sid) if image_scale_enabled() else None
        self._measures_asked = False            # their last reading has ended, whatever it brought
        self._selected_keys: set = set()
        self._page = 0
        self.view_mode = ROWS
        self.card_size = lab._load_card_size()

        # Manuscript features (shared.catalog_criteria), chosen under "More filters…"; their answer for the
        # results' manuscripts comes from a CriteriaMatchWorker: _criteria_answers {(token, ids): set} keeps the
        # last few, _criteria_state is 'idle' | 'pending' | 'ready' | 'failed' for the applied ones, and
        # _criteria_tag drops a superseded answer.
        self._criteria: dict = {}
        self._criteria_answers: dict = {}
        self._criteria_key = None
        self._criteria_state = "idle"
        self._criteria_tag = 0
        self._criteria_pending: dict = {}       # worker tag -> the key it checks
        self._criteria_failed: dict = {}        # keys whose check failed (-> reason)
        self._dropped_notice = False            # a restore dropped saved features
        self.filter_in = QLineEdit()            # the words typed under "More filters…"
        self.facet_chosen: dict = {"libraries": set(), "domains": set()}
        self.facet_mode: dict = {"libraries": "show_only", "domains": "show_only"}

        self.find = FindPanel(wb.read_other_page)
        self.view = ResultsView(self)
        self.view.hide()
        self.find.find.connect(self.start_search)
        self.find.stop.connect(self.stop_search)
        self.find.turned.connect(self._way_turned)
        self.find.cleared.connect(self._search_cleared)
        self.find.alike_only_changed.connect(self.alike_changed)
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.setSpacing(8)
        layout.addWidget(self.find)
        layout.addWidget(self.view, 1)

    # -- which results are on show --------------------------------------------------------------------

    @property
    def cards(self) -> dict:
        return self.view.cards

    def run(self) -> Optional[Run]:
        """The search of the way that is open, None before it has one."""
        return self._runs.get(self.find.way)

    @property
    def hits(self) -> tuple:
        """Which words of a match were asked for (``joins_sentence.hit_lines``)."""
        run = self.run()
        return run.ask.hits if run is not None else ()

    def fit_of(self, c: Any) -> Optional[dict]:
        run = self.run()
        return run.fits.get(c.key) if run is not None else None

    def searched(self) -> list:
        """The ways that have been searched."""
        return list(self._runs)

    def _way_turned(self) -> None:
        """Another way, or a form opened or was put away."""
        form = self.find.form_open()
        self.view.setVisible(not form)
        # A form takes the height; the ways' own height with results under them.
        self.layout().setStretchFactor(self.find, 1 if form else 0)
        self.wb.form_opened(self.find.way == FILL and form)
        if self._search_the_rest():
            return
        if not form and self._shown_way != self.find.way:
            self._assemble()

    def _search_cleared(self, way: str) -> None:
        self._runs.pop(way, None)
        if self._running == way:
            self._drop_search()
        self._shown_way = None

    # -- the look-alikes --------------------------------------------------------------------------------

    def _load_visual_candidates(self, anchor_sid: Optional[str], service: Any = None) -> list:
        """The fragment's look-alikes, up to 200 of them, the most similar first. Their shelfmark, title and library
        come from the catalogue in memory."""
        if not anchor_sid:
            return []
        if service is None:
            from shared.visual_similarity_service import get_vs_service
            service = get_vs_service()
        if not service.is_available() or not service.has_suggestions(anchor_sid):
            return []
        bank = getattr(getattr(self.wb, "meta_mgr", None), "csv_bank", None) or {}
        found = []
        for one in service.get_suggestions(anchor_sid, 200):
            known = bank.get(one["alma_id"]) or {}
            found.append(normalize_candidate(lab._normalize_vs_row(
                one, shelfmark=known.get("shelfmark", ""), title=known.get("title", ""),
                library_code=known.get("library_code", ""))))
        return found

    def _on_anchor_set(self) -> None:
        """Another fragment: its look-alikes, and by them the way that opens."""
        from shared.visual_similarity_service import get_vs_service
        sid = self.wb._anchor_sid
        ready = get_vs_service().is_available()
        if self._vs_loaded_sid != sid or self._vs_cands is None:
            self._vs_cands = self._load_visual_candidates(sid)
            self._vs_loaded_sid = sid
        self.find.set_alike(len(self._vs_cands) if ready else None, ready)
        if self._pending_vs is not None and self.apply_source("visual" if self._pending_vs else "text"):
            self._pending_vs = None

    def apply_source(self, source: str) -> bool:
        """Open the look-alikes ('visual', 'combined'), if the fragment has any: whether it did. Any other source
        asks for nothing."""
        if source not in ("visual", "combined"):
            return True
        if self._vs_loaded_sid != self.wb._anchor_sid or not self._vs_cands:
            return False
        self.find.choose(LOOK)
        return True

    def forget_fragment(self) -> None:
        """Another fragment opens: nothing found for the last one stays."""
        self.close_compare()
        self._drop_search()
        self._drop_enrich()
        if self.measures is not None:
            self.measures.clear()
        self._runs.clear()
        self._vs_cands = self._vs_loaded_sid = self._shown_way = self._drawn_way = None
        self.results, self.wb.filtered = [], []
        self._enrich = {}
        self._selected_keys.clear()
        self._page = 0
        self._tick_alike(False)
        self.find.new_fragment()
        self.view.show_ticked(0)
        self.render_results()

    # -- searching --------------------------------------------------------------------------------------

    def _drop_search(self) -> None:
        """The search that runs, if any, is given up: what it found until now is all it has."""
        self._search_gen += 1
        thread, self._search_thread = self._search_thread, None
        if thread is not None:
            thread.cancel_flag = True
            self._give_up(thread, "results_signal", "error_signal", "progress_signal", "preview_signal")
        cross, self._cross_worker = self._cross_worker, None
        self._give_up(cross, "done", "refused")
        way, self._running, self._stopping = self._running, None, False
        run = self._runs.get(way) if way is not None else None
        if run is None:
            self.find.show_done()
            return
        run.cands = run.cands or []
        run.cut_short()
        self.find.show_done(way, len(run.cands))

    def _give_up(self, worker: Any, *signals: str) -> None:
        if worker is not None:
            self._given_up = [one for one in self._given_up if one.isRunning()] + [worker]
            _retire_worker(worker, *signals)

    def given_up(self) -> Any:
        """A worker of a dropped search that still reads the index, None without one."""
        return next((one for one in self._given_up if one.isRunning()), None)

    def start_search(self, ask: Any) -> None:
        """Run *ask* (``joins_sentence.Ask``) in the way it is of."""
        self._drop_search()
        way = FILL if ask.way == "fill" else TEXT
        self._runs[way] = Run(ask)
        self._running, self._shown_way = way, None
        self._selected_keys.clear()
        self.view.show_ticked(0)
        gen = self._search_gen
        # A common word is on more pages than the engine reads: the look-alikes alone are asked, not picked out of
        # what it read. The missing words find them all either way, but alone in a second.
        alike = [c.sys_id for c in self._vs_cands or []]
        among = self._runs[way].among = set(alike) if alike and self.find.alike_only.isChecked() else None
        if way == FILL:
            thread = FillThread(self.wb.searcher, list(ask.places), ask.fill, self.wb._anchor_sid or "", alike, among)
        else:
            thread = SearchThread(self.wb.searcher, ask.query, ask.mode, ask.between, responsa_options=ask.options,
                                  restrict_sys_ids=among, text_position=ask.position, corpus_scope="genizah")
        self._search_thread = thread
        thread.results_signal.connect(lambda rows, g=gen: self._on_results(rows, g))
        thread.error_signal.connect(lambda message, g=gen: self._on_search_error(message, g))
        thread.progress_signal.connect(lambda now, total, g=gen: self._on_progress(now, total, g))
        if ask.other is None:       # with the other side, a row is a result only once that side is searched
            thread.preview_signal.connect(lambda rows, g=gen: self._on_early(rows, g))
        self.find.show_running(way)
        thread.start()

    def _search_the_rest(self) -> bool:
        """A search that was kept to the look-alikes is made again without that, once its results are to be shown
        and only the look-alikes are not wanted."""
        run = self.run()
        if run is None or run.among is None or self.view.alike.isChecked() or self.find.form_open():
            return False
        self.start_search(run.ask)
        return True

    def stop_search(self) -> None:
        """Stop: what was found until now is shown, when the search gives it."""
        if self._running is None or self._stopping:
            return
        self._stopping = True
        self.find.show_stopping()
        if self._cross_worker is not None:
            cross, self._cross_worker = self._cross_worker, None
            self._give_up(cross, "done", "refused")
            self._runs[self._running].cut_short()
            self._finish()
        elif self._search_thread is not None:
            self._search_thread.cancel_flag = True

    def _on_progress(self, now: int, total: int, gen: int) -> None:
        if gen == self._search_gen and not self._stopping:
            self.find.show_progress(now, total)

    def _take(self, run: Run, rows: list) -> None:
        """*rows* of the engine as results: one of each page, without the fragment itself."""
        found, _own = dedup_candidates(rows, self.wb._anchor_sid, False)
        run.cands = list(found)
        if run.ask.way == "fill":
            run.fits = {}
            for one in rows:            # the best first, and of a page that comes twice the first is kept
                run.fits.setdefault(normalize_candidate(one).key, one.get("torn"))
            run.cands.sort(key=lambda c: -(c.score or 0))

    def _on_early(self, rows: list, gen: int) -> None:
        """The first results are shown while the search goes on; those after them come at its end, so the list
        does not move under the reader."""
        if gen != self._search_gen or self._running is None:
            return
        run = self._runs[self._running]
        if run.cands is None and rows:
            self._take(run, rows)
            if run.cands:
                self._show_run()
            else:
                run.cands = None

    def _on_search_error(self, message: str, gen: Optional[int] = None) -> None:
        """The engine refused the search, or failed: its words stand in the list's place."""
        if gen is not None and gen != self._search_gen:
            return
        run = self._runs.get(self._running or TEXT)
        if run is not None:
            run.cands, run.message = [], message
        self._finish()

    def _on_results(self, rows: list, gen: Optional[int] = None) -> None:
        if gen is not None and gen != self._search_gen or self._running is None:
            return
        run = self._runs[self._running]
        if self._stopping:
            run.cut_short()
        self._take(run, rows)
        ask = run.ask
        if ask.other is None or self._stopping or not (run.cands or ask.combine == "OR"):
            self._finish()
            return
        pattern = run.cands[0].highlight_pattern if run.cands else None
        worker = self._cross_worker = CrossSideWorker(self.executor, run.cands, ask.other, dict(ask.other_options or {}),
                                                      ask.combine, pattern, among=run.among)
        worker.done.connect(lambda merged, g=self._search_gen: self._on_cross_done(merged, g))
        # This side's results are shown (done follows), so why the other was refused is said in a window.
        worker.refused.connect(lambda message, g=self._search_gen: self._other_refused(message, g))
        worker.start()

    def _other_refused(self, message: str, gen: int) -> None:
        if gen == self._search_gen and self._running is not None:
            self._runs[self._running].one_sided = True
            QMessageBox.warning(self, tr("Other side"), message)

    def _on_cross_done(self, merged: Any, gen: Optional[int] = None) -> None:
        if gen is not None and gen != self._search_gen or self._running is None:
            return
        # A page of the fragment itself may have the other side's words.
        self._runs[self._running].cands = [c for c in merged.candidates if c.sys_id != self.wb._anchor_sid]
        self._finish()

    def _finish(self) -> None:
        """The search is over, whatever it found."""
        way, self._running, self._stopping = self._running, None, False
        thread, self._search_thread = self._search_thread, None
        _keep_until_finished(thread)
        cross, self._cross_worker = self._cross_worker, None
        _keep_until_finished(cross)
        if way is None:
            return
        run = self._runs[way]
        run.cands = run.cands or []
        self.find.show_done(way, len(run.cands))
        early, self._shown_way = self._shown_way == way, None
        if self.find.way == way:
            self._assemble(in_place=early)

    def _show_run(self) -> None:
        if self._running is not None and self.find.way != self._running:
            return
        self._assemble()

    def shutdown_background_workers(self, timeout_ms: int = 3000) -> None:
        """The window closes: the search is given up."""
        cut = self._running is not None and self._running == self.find.way
        self._drop_search()
        self._texts.forget()
        if cut:
            self.apply_filters()        # the list says so when the window is opened again

    # -- from what was found to what is shown ---------------------------------------------------------------

    def _assemble(self, in_place: bool = False) -> None:
        """The results of the way that is open. *in_place*: its first ones are on show, and the reader stays where
        they are in them."""
        way, run, alike = self.find.way, self.run(), self._vs_cands or []
        self._shown_way = way
        if way == LOOK:
            self.results = list(merge_candidates([], alike))
        else:
            # A result of the search that is a look-alike too says so; the other look-alikes are not its results.
            found = (run.cands if run else None) or []
            keys = {c.key for c in found}
            self.results = [c for c in merge_candidates(found, alike) if c.key in keys]
            if way == FILL:
                self.results.sort(key=lambda c: -(c.score or 0))
        if not in_place:
            self._page = 0
        self._in_place = in_place
        self._start_enrich()
        if self._drawn_way != way:              # another way's never stand under this one's name
            self.wb.filtered = []
            self.view.show_bars(False)
            self.view.export.setEnabled(False)
            self.render_results()

    def _drop_enrich(self) -> None:
        _retire_worker(self._enrich_worker, "enriched", "measured")
        self._enrich_worker = None
        self._measures_asked = False

    def _start_enrich(self) -> None:
        """The sizes and domains of the results, with their line spacing, then the results themselves."""
        self._drop_enrich()
        unknown = [c for c in self.results if c.key not in self._enrich]
        # The fragment's own are read with those of its results.
        unread = self.measures.unread(c.sys_id for c in self.results) if self.measures is not None and self.results else []
        service = None
        if unknown or unread:
            try:
                from shared.fjms_service import get_fjms_service
                service = get_fjms_service()
            except Exception:  # noqa: BLE001 - results without them
                service = None
        if service is None:
            self._on_enriched({})
            return
        self._enrich_worker = EnrichWorker(service, unknown, writing_of=unread)
        if self.measures is not None:
            self._enrich_worker.measured.connect(self._on_measured)
        self._enrich_worker.enriched.connect(self._on_enriched)
        self._enrich_worker.start()

    def _on_enriched(self, known: dict) -> None:
        self._enrich.update(known)
        self._measures_asked = True
        self._drawn_way = self.find.way
        run = self.run()
        if run is None or self._running != self.find.way and not run.partial and not run.message:
            self._refresh_facet_filters()
        place, self._in_place = self.view.place() if self._in_place else None, False
        self.apply_filters(place)
        if place is None:                       # another list, not where the last one was scrolled to
            self.view.to_top()
        self._tell_compare()

    def _domain_of(self, c: Any) -> str:
        """The candidate's domain as the user reads it ('' when it has none)."""
        known = self._enrich.get(c.key) or {}
        return domain_label(known.get("domain"), known.get("domain_heb"), CURRENT_LANG == "he")

    def _path_of(self, c: Any) -> list:
        """The candidate's domain path (shared.joins_lab.domain_path)."""
        return domain_path_of(self._enrich.get(c.key))

    def _refresh_facet_filters(self) -> None:
        """The results of a search that ended: a chosen library or domain that is not among them is dropped."""
        self.facet_chosen["libraries"] &= {c.library_code for c in self.results}
        self.facet_chosen["domains"] &= {step[0] for c in self.results for step in self._path_of(c)}

    # -- the filters ----------------------------------------------------------------------------------------

    def _alike_in_text(self) -> int:
        """How many results of a search of the texts are look-alikes too."""
        return 0 if self.find.way == LOOK else sum(1 for c in self.results if c.via_vs)

    def _filter_spec(self) -> dict:
        """The filters now applied."""
        return {
            "text": self.filter_in.text(),
            "triage": self.view.marks.value(),
            "criteria_ids": self._applied_criteria_ids(),
            "libraries": set(self.facet_chosen["libraries"]),
            "libraries_mode": self.facet_mode["libraries"],
            "domains": set(self.facet_chosen["domains"]),
            "domains_mode": self.facet_mode["domains"],
            "alike": self.view.alike.isChecked() and self.find.way != LOOK and bool(self._vs_cands),
            "hide_spacing": self.measures is not None and self.measures.hide_different,
        }

    def _filter_parts(self, spec: dict) -> tuple:
        """A filter spec as three predicates on a candidate: Library, Domain and the rest. Apart, so each of
        Library and Domain can be counted among the candidates the other filters keep (_facet_rows).

        ``criteria_ids``: the manuscripts the Manuscript features keep, or None (none chosen, or their answer not
        known: nothing is filtered by them then, never everything -- rule 9)."""
        words = (spec["text"] or "").strip().lower()
        # 0 = all, 1 = Fits, 2 = Maybe, 3 = No, 4 = not marked
        wanted = {1: "yes", 2: "maybe", 3: "no"}.get(spec["triage"])
        kept = spec.get("criteria_ids")

        def library_ok(c: Any) -> bool:
            return filter_passes(c.library_code, spec["libraries"], spec["libraries_mode"])

        def domain_ok(c: Any) -> bool:
            # The fragment's first domain and the branch it sits in: a chosen parent takes in its whole branch
            return path_passes(self._path_of(c), spec["domains"], spec["domains_mode"])

        def rest_ok(c: Any) -> bool:
            if words and not any(words in (part or "").lower() for part in (c.shelfmark, former_of(c.sys_id), c.full_text, c.title)):
                return False
            # Per manuscript: every candidate page of a manuscript they keep stays
            if kept is not None and c.sys_id not in kept:
                return False
            if spec.get("alike") and not c.via_vs:
                return False
            if spec.get("hide_spacing") and self.measures.is_different(c.sys_id):
                return False
            mark = self.wb.triage.get(c.sys_id)
            return not (spec["triage"] == 4 and mark or wanted and mark != wanted)

        return library_ok, domain_ok, rest_ok

    def _facet_rows(self, spec: dict) -> tuple:
        """Library and Domain options for the results under *spec*, each counting the candidates the other
        filters keep (shared.joins_lab.facet_rows)."""
        library_ok, domain_ok, rest_ok = self._filter_parts(spec)
        return facet_rows(self.results, library_ok, domain_ok, rest_ok, self._path_of, CURRENT_LANG == "he")

    # -- Manuscript features: their answer for the results ---------------

    def _criteria_universe(self) -> frozenset:
        """The results' manuscripts the features are checked over: corpus ones
        only (a LOCAL id has no catalogue data, and as "not recorded" it would
        pass every "all except")."""
        from shared.sys_id_patterns import CORPUS_SYS_ID_RE
        return frozenset(c.sys_id for c in self.results
                         if c.sys_id and CORPUS_SYS_ID_RE.fullmatch(c.sys_id))

    def _criteria_key_of(self, criteria) -> tuple:
        from shared.catalog_criteria import criteria_token
        return (criteria_token(criteria), self._criteria_universe())

    def _criteria_ids_for(self, criteria):
        """The manuscripts *criteria* keep among the results, when known; else
        None, and their check is started (its answer re-applies the filters, or
        recounts the open Filter dialog) -- unless it failed: that is tried
        again only when the features are applied (_criteria_failed)."""
        if not criteria:
            return None
        key = self._criteria_key_of(criteria)
        if key not in self._criteria_answers:
            self._start_criteria_check(criteria, key)
        # A check with no manuscripts to ask about is answered at once
        return self._criteria_answers.get(key)

    def _applied_criteria_ids(self):
        """_criteria_ids_for the applied features, keeping _criteria_state."""
        if not self._criteria:
            self._criteria_key, self._criteria_state = None, "idle"
            return None
        key = self._criteria_key_of(self._criteria)
        self._criteria_key = key
        if key not in self._criteria_answers:
            if key in self._criteria_failed:
                self._criteria_state = "failed"
                return None   # tried again when the features are applied again
            self._criteria_state = "pending"
            self._start_criteria_check(self._criteria, key)
        if key in self._criteria_answers:   # known, or answered at once
            self._criteria_state = "ready"
            return self._criteria_answers[key]
        return None

    def _retry_criteria(self, criteria):
        """The user applied *criteria*: a check of them that failed may run again."""
        if criteria:
            self._criteria_failed.pop(self._criteria_key_of(criteria), None)

    def _start_criteria_check(self, criteria, key):
        # A failed check is not started again by a re-render or a recount (a
        # lasting failure would loop through the open dialog).
        if key in self._criteria_pending.values() or key in self._criteria_failed:
            return
        if not key[1]:
            # No corpus manuscript among the results (none, or only LOCAL ones):
            # nothing to ask, and none of them has catalogue data to match.
            self._remember_criteria_answer(key, set())
            return
        from desktop.gui_threads import CriteriaMatchWorker
        self._criteria_tag += 1
        self._criteria_pending[self._criteria_tag] = key
        worker = CriteriaMatchWorker(criteria, key[1], self._criteria_tag)
        worker.matched.connect(self._on_criteria_matched)
        worker.failed.connect(self._on_criteria_failed)
        worker.start()
        _keep_until_finished(worker)  # after start(): it lets go of a worker not running

    def _remember_criteria_answer(self, key, ids):
        self._criteria_answers[key] = set(ids)
        while len(self._criteria_answers) > 8:
            self._criteria_answers.pop(next(iter(self._criteria_answers)))

    def _on_criteria_matched(self, tag, ids):
        key = self._criteria_pending.pop(tag, None)
        if key is None:
            return   # the results were cleared meanwhile
        self._remember_criteria_answer(key, ids)
        self._after_criteria_answer(key)

    def _on_criteria_failed(self, tag, reason):
        key = self._criteria_pending.pop(tag, None)
        if key is None:
            return
        logger.info("Joins Lab: the manuscript features could not be checked (%s)", reason)
        self._criteria_failed[key] = reason
        while len(self._criteria_failed) > 8:
            self._criteria_failed.pop(next(iter(self._criteria_failed)))
        if key == self._criteria_key:
            self._criteria_state = "failed"
        self._after_criteria_answer(key)

    def _after_criteria_answer(self, key):
        """An answer landed: the filters are applied again when it is the applied features'."""
        try:
            if key == self._criteria_key:
                self.apply_filters()
        except RuntimeError:
            pass   # the pane is gone

    def _criteria_notices(self) -> list:
        """What the status line says about filters not applied yet, or that
        could not be applied."""
        notices = []
        if self._criteria_state == "pending":
            notices.append(tr("Checking manuscript features…"))
        elif self._criteria_state == "failed":
            notices.append(tr("The manuscript features could not be applied to these results."))
        if self._dropped_notice:
            notices.append(tr("Some saved filters were removed: this catalog data is not available."))
        return notices

    def _note_dropped_criteria(self):
        """A restored session lost features the open catalogue file cannot answer:
        the status line says so until the filters are next applied or cleared."""
        self._dropped_notice = True

    # -- the chips -----------------------------------------------------------------------------------------------

    def _chosen_names(self, key: str) -> list:
        """The chosen libraries or domains as the user reads them; of domains, only the top of each chosen branch
        (a chosen parent stands for its branch)."""
        chosen = self.facet_chosen[key]
        if key == "libraries":
            return sorted(chosen)
        hebrew = CURRENT_LANG == "he"
        names: dict = {}
        covered = set()      # chosen domains under a chosen parent
        for c in self.results:
            path = self._path_of(c)
            for i, (step, english, hebrew_name) in enumerate(path):
                names.setdefault(step, domain_label(english, hebrew_name, hebrew))
                if step in chosen and any(above[0] in chosen for above in path[:i]):
                    covered.add(step)
        return sorted(names.get(one, one) for one in chosen - covered)

    def _more_filters_on(self) -> int:
        """How many of the filters under "More filters…" are on."""
        return bool(self.filter_in.text().strip()) + len(self._criteria)

    def _active_filters(self) -> list:
        """The filters now on: [(a chip's text, its whole text, what turns it off, whether it hides)]."""
        out = []
        words = self.filter_in.text().strip()
        if words:
            out.append((f"{tr('Text')}: {words}", None, self.filter_in.clear, False))
        if self._criteria:
            # One chip per feature, in the catalogue's own Hebrew when loaded
            from desktop.dialogs_filter import criteria_chip_texts
            try:
                chips = criteria_chip_texts(self._criteria)
            except Exception:  # noqa: BLE001 - the plain names
                from shared.catalog_criteria import criteria_chips
                chips = criteria_chips(self._criteria, "he" if CURRENT_LANG == "he" else "en")
            for key, text in chips:
                out.append((text, None, lambda k=key: self._criteria.pop(k, None), False))
        for key, label in (("libraries", tr("Library")), ("domains", tr("Domain"))):
            if not self.facet_chosen[key]:
                continue
            hides = self.facet_mode[key] == "hide"
            if hides:
                label = f"{label} · {tr('Hiding')}"
            names = self._chosen_names(key)
            shown = ", ".join(names[:2]) + (f" +{len(names) - 2}" if len(names) > 2 else "")
            out.append((f"{label}: {shown}", f"{label}: {', '.join(names)}",
                        lambda k=key: self.facet_chosen[k].clear(), hides))
        if self.view.marks.value():
            out.append((f"{tr('Your marks')}: {self.view.marks.shown()}", None, lambda: self.view.marks.set_value(0), False))
        return out

    def _show_chips(self) -> None:
        def off(clear: Callable[[], Any]) -> Callable[[], None]:
            def press() -> None:
                clear()
                self.filters_changed()
            return press
        self.view.show_filters([(text, full, off(clear), hides) for text, full, clear, hides in self._active_filters()])

    def _clear_filters(self) -> None:
        """Every filter off, the ticks beside them too."""
        for _text, _full, clear, _hides in self._active_filters():
            clear()
        for key in self.facet_mode:
            self.facet_mode[key] = "show_only"
        self._tick_alike(False)
        if self.measures is not None:
            self.measures.hide_different = False
        self._dropped_notice = False
        if not self._search_the_rest():
            self.filters_changed()

    def filters_changed(self) -> None:
        self._page = 0
        self.apply_filters()

    def alike_changed(self, on: bool) -> None:
        """Only the look-alikes of a search's results, ticked among them or beside the words to search."""
        self._tick_alike(on)
        if not self._search_the_rest():
            self.filters_changed()

    def hide_spacing_changed(self, on: bool) -> None:
        self.measures.hide_different = on
        self.filters_changed()

    def _tick_alike(self, on: bool) -> None:
        for box in (self.view.alike, self.find.alike_only):
            box.blockSignals(True)
            box.setChecked(on)
            box.blockSignals(False)

    def _open_filter_dialog(self) -> None:
        MoreFilters(self, self.wb.anchor_shelfmark()).exec()

    def _on_order_changed(self, _index: int = 0) -> None:
        """Sort changed: back to the first page, in the new order."""
        self.filters_changed()

    def _note(self) -> str:
        """What stands beside the number of results: that they are not all, and filters that are not applied."""
        run = self.run()
        return " · ".join((run.notes() if run is not None else []) + self._criteria_notices())

    # -- the line spacing and the written area ------------------------------------------------------------------

    def match_of(self, sys_id: str) -> Any:
        """How a manuscript's writing stands to the fragment's (``line_spacing.SpacingMatch``), None where there is
        nothing to say."""
        return self.measures.of(sys_id) if self.measures is not None else None

    def take_line_spacing(self, mm: Any, sys_id: Optional[str] = None) -> bool:
        """``JoinWorkbenchWindow.take_line_spacing``."""
        if self.measures is None or not self.measures.measured(mm, sys_id):
            return False
        self._measures_changed()
        return True

    def forget_line_spacing(self) -> None:
        """The reader takes their own measurement back."""
        self.measures.forget_measured()
        self._measures_changed()

    def _measures_changed(self) -> None:
        self.filters_changed()
        self._tell_compare()

    def _tell_compare(self) -> None:
        if self._compare is not None:
            self._compare.show_measures()

    def _on_measured(self, writing: dict) -> None:
        """The line spacing of some of the results: with their domains and sizes, or computed and later than they."""
        self.measures.take(writing)
        if not self._measures_asked:
            return                              # the results are not on show yet
        if self.measures.hide_different or self.view.order.currentData() in MEASURED_ORDERS:
            self.apply_filters()
        else:
            self.view.show_measures()
            self._show_spacing_box(self.wb.filtered)
        self._tell_compare()

    def _show_measures(self, spec: dict, kept: list) -> None:
        """What is said of them over the results, of which the filters of *spec* keep *kept*."""
        if self.measures is None:
            return
        hidden = len(self._kept({**spec, "hide_spacing": False})) - len(kept) if spec["hide_spacing"] else 0
        self.view.measured.show_notes(self.measures.notes(
            self.view.order.currentData(), tr, ready=self._measures_asked, hidden=hidden) if self.results else [])
        self._show_spacing_box(kept, hidden)

    def _show_spacing_box(self, kept: list, hidden: int = 0) -> None:
        """The filter's box: of the results that the other filters keep, *hidden* are hidden, and *kept* are not."""
        known = self._measures_asked and bool(self.measures.own)
        self.view.show_spacing_box(
            self.measures.hide_different, hidden + sum(self.measures.is_different(c.sys_id) for c in kept) if known else None,
            self.measures.filter_note(tr))

    def _kept(self, spec: dict) -> list:
        library_ok, domain_ok, rest_ok = self._filter_parts(spec)
        return [c for c in self.results if rest_ok(c) and library_ok(c) and domain_ok(c)]

    def apply_filters(self, place: Optional[tuple] = None) -> None:
        """The results the filters keep, in the order chosen. *place* (``ResultsView.place``): where the list is
        scrolled to, its top without one."""
        spec = self._filter_spec()
        kept = self._kept(spec)
        self.wb.filtered = order_candidates(kept, self.view.order.currentData(), self._domain_of, self.match_of)
        self._selected_keys &= {self._candidate_key(c) for c in self.wb.filtered}
        at = next((n for n, c in enumerate(self.wb.filtered) if c.key == place[0]), None) if place else None
        self._page = at // PER_PAGE if at is not None else min(self._page, max(0, (len(self.wb.filtered) - 1) // PER_PAGE))
        alike = self._alike_in_text()
        self.view.alike.setText(f"{tr('Only visual similarity suggestions')} ({alike})")
        # With none among them it cannot be ticked, and can always be unticked.
        self.view.alike.setVisible(self.find.way != LOOK and bool(self._vs_cands))
        self.view.alike.setEnabled(alike > 0 or self.view.alike.isChecked())
        self.view.show_order_name(ORDER_NAMES[self.find.way])
        self._show_chips()
        self.view.show_bars(bool(self.results))
        self.view.show_count(len(self.wb.filtered), len(self.results), self._note())
        self._show_measures(spec, kept)
        self.view.show_ticked(len(self._selected_keys))
        self.view.export.setEnabled(bool(self.wb.filtered))
        self.render_results()
        if at is not None:
            self.view.go_to(at, place[1])

    # -- drawing -------------------------------------------------------------------------------------------------

    def render_results(self) -> None:
        """The page of results on show, in the view chosen, and their pictures and texts as they come."""
        self.wb._cancel_images()
        self._texts.forget()
        self.view.show_results()
        if not self.wb.filtered:
            self.view.say_nothing(*self._why_empty())
        lay_out_now()

    def drawn(self, places: list) -> None:
        """The results at *places* are drawn: their texts, where they came with none, and their pictures."""
        for at in places:
            self.cards[at].load_vs_text()
        self._find_pictures([(at, self.cards[at].sid, self.cards[at]._card_page, self.cards[at].volume) for at in places])

    def _why_empty(self) -> tuple:
        """What stands in an empty list's place, and what can be done: (text, [(a button's text, its act)])."""
        way, run = self.find.way, self.run()
        if self._running == way and self._running is not None:
            return tr("Searching..."), []
        if self._drawn_way != way:
            return tr("Loading..."), []
        if run is not None and run.message:
            return run.message, []
        if run is not None and run.partial and not self.results:
            return tr("Search stopped"), []
        if self.results or run is not None and run.among is not None:
            return tr("No candidates match these filters."), [(tr("Clear all"), self._clear_filters)]
        if way == LOOK:
            return tr("No suggestions for this fragment"), []
        if run is None:
            return "", []
        if way == FILL:
            text, ways = self.find.fill_form.none_found()
            return text, [(name, lambda act=act: self._search_with(act)) for name, act in ways]
        return tr("No candidates found. Try different lines or broader terms."), []

    def _search_with(self, change: Callable[[], None]) -> None:
        """The form asks for less, and is searched again."""
        change()
        self.find.press_find()

    def _find_pictures(self, items: list) -> None:
        if not items:
            return
        finder = PictureFinder(self.wb.searcher, self.wb.meta_mgr, items, PICTURE_WIDTH[self.card_size])
        finder.resolved.connect(self._on_thumb_url)
        finder.start()
        self._finders.append(finder)

    def _on_thumb_url(self, at: int, page: int, address: str, down: bool = False) -> None:
        """A result's picture has an address, or none at the National Library. All of a page's pictures load at
        once, outside the window's pool: an image of Compare never waits for them."""
        card = self.cards.get(at)
        if card is None or card._card_page != page:
            return
        loader = ImageLoaderThread(address, library_picture(self.wb.meta_mgr, card.sid, page, PICTURE_WIDTH[self.card_size], card.volume))

        def show(image: Any, down: bool) -> None:
            if card._card_page == page:
                card.set_pixmap(QPixmap.fromImage(image) if image is not None else None, down)
        show_picture(loader, show, down)
        loader.start()
        self.wb._grid_img_threads.append(loader)

    def show_page_picture(self, card: Any, page: int) -> None:
        """The picture of the page a result was turned to."""
        self._find_pictures([(card.global_idx, card.sid, page, card.volume)])

    def read_text(self, sys_id: str, page: int, done: Callable[[str], None], volume: str = "") -> None:
        self._texts.read(sys_id, page, done, volume=volume)

    def _prev_page(self) -> None:
        if self._page > 0:
            self._page -= 1
            self.render_results()
            self.view.to_top()

    def _next_page(self) -> None:
        if (self._page + 1) * PER_PAGE < len(self.wb.filtered):
            self._page += 1
            self.render_results()
            self.view.to_top()

    def set_view(self, key: str) -> None:
        self.view_mode = key if key in VIEWS else ROWS
        self.render_results()

    def set_card_size(self, size: str) -> None:
        """The pictures' size, kept for the next time."""
        size = lab.normalize_card_size(size)
        if size == self.card_size:
            return
        self.card_size = size
        lab._save_card_size(size)
        if self.view_mode != TABLE:
            self.render_results()

    def marked(self, sys_id: str) -> None:
        """A mark changed: on every card of the manuscript, in the table, and in the Compare window."""
        for card in self.cards.values():
            if card.sid == sys_id:
                card._restyle()
        if self.view_mode == TABLE:
            self.view.table.show_marks()
        if self._compare is not None:
            self._compare.show_mark()

    # -- what is done with the results ---------------------------------------------------------------------------

    def act(self, key: str, c: Any, button: Optional[QWidget] = None, page: Optional[int] = None) -> None:
        """A result's own button (``joins_results.ACTIONS``). *page*: the one its card was turned to."""
        if key == "browse":
            self.wb.open_result_in_browse(c, page)
        elif key == "list":
            self.wb.open_result_in_list(c, button)
        elif key == "puzzle":
            self.wb.open_result_in_puzzle(c)
        elif key == "join":
            self.wb.open_result_as_join(c)
        elif key == "work":
            self.wb.work_from(c)

    def pick(self, c: Any) -> None:
        lab._invoke_pick(self.wb._pick_callback, c)

    def _candidate_key(self, c: Any) -> str:
        """Return a stable string key for a Candidate (sys_id + page)."""
        return f"{c.sys_id}:{c.page}"

    def _set_selected(self, key: str, on: bool) -> None:
        (self._selected_keys.add if on else self._selected_keys.discard)(key)
        self.view.show_ticked(len(self._selected_keys))

    def all_ticked(self) -> bool:
        return bool(self.wb.filtered) and len(self._selected_keys) >= len({self._candidate_key(c) for c in self.wb.filtered})

    def tick_all(self, on: bool) -> None:
        """Every result the filters keep, on every page of the list."""
        self._selected_keys = {self._candidate_key(c) for c in self.wb.filtered} if on else set()
        for card in self.cards.values():
            card.show_ticked()
        if self.view_mode == TABLE:
            self.view.table.show_ticks()
        self.view.show_ticked(len(self._selected_keys))

    def _bulk_clear(self) -> None:
        self.tick_all(False)

    def ticked(self) -> list:
        return [c for c in self.wb.filtered if self._candidate_key(c) in self._selected_keys]

    def _bulk_puzzle(self) -> None:
        """The ticked ones in the Puzzle, with the fragment itself."""
        chosen = [c.sys_id for c in self.ticked()]
        if chosen and self.wb._anchor_sid:
            self.wb._app.open_anchors_in_puzzle(lab.puzzle_add_targets(self.wb._anchor_sid, chosen))

    def _bulk_list(self) -> None:
        chosen = [{"sys_id": c.sys_id, "fl_id": "", "img": c.page or 1} for c in self.ticked()]
        if chosen:
            self.wb._app.show_add_to_list_menu(chosen, source="join_workbench", anchor_widget=self.view.list_btn)

    def open_compare(self, at: int) -> None:
        """The result beside the fragment, in a window of its own."""
        if not 0 <= at < len(self.wb.filtered) or not self.wb._anchor_sid:
            return
        from desktop.joins_compare import CompareDialog
        self.close_compare()
        self._compare = CompareDialog(self.wb, at)
        self._compare.destroyed.connect(lambda _gone=None, one=id(self._compare): self._compare_gone(one))
        self._compare.show()

    def _compare_gone(self, one: int) -> None:
        """Compare is closed; one closed for another to open is not that other."""
        if self._compare is not None and id(self._compare) == one:
            self._compare = None

    _compare: Any = None

    def close_compare(self) -> None:
        window, self._compare = self._compare, None
        if window is not None:
            try:
                window.close()
            except RuntimeError:
                pass

    # -- the workbook --------------------------------------------------------------------------------------------

    def _what_was_searched(self) -> tuple:
        """(the way's name, what was looked for) as the workbook says them."""
        run = self.run()
        name = self.find.ways[self.find.way].text()
        if run is None:
            return name, ""
        # The query is of this side alone.
        said = run.ask.query if run.ask.other is None else ""
        return name, " · ".join([said or QTextDocumentFragment.fromHtml(run.ask.sentence).toPlainText(), *run.notes()])

    def _export_xlsx(self):
        """Export candidate results to a 4-sheet xlsx.

        Scope: the checked candidates if any are selected, else all currently
        shown (filtered) candidates. Reuses the main-search 4-sheet dossier
        builder (``genizah_app._build_search_results_xlsx_bytes`` over
        :mod:`shared.export_dossier`) so the workbook structure matches the main
        Search export exactly. Per-row triage is reflected via the triage filter
        (the fixed 12-column main sheet is unchanged); triage counts are noted on
        the Credits and Info sheet.
        """
        from PyQt6.QtWidgets import QFileDialog

        if not self.wb.filtered:
            return
        results = lab.build_candidate_export_rows(self.ticked() or self.wb.filtered)

        import genizah_core
        lang = getattr(genizah_core, "CURRENT_LANG", "en") or "en"
        meta_mgr = getattr(self.wb, "meta_mgr", None)
        searcher = getattr(self.wb, "searcher", None)

        def _meta_resolver(sid):
            if not sid or meta_mgr is None:
                return None
            try:
                shelf, mtitle = meta_mgr.get_meta_for_id(sid)
            except Exception:
                shelf, mtitle = None, None
            shelf = shelf or f"ID: {sid}"
            mtitle = mtitle or ""
            try:
                lib_code = meta_mgr.get_library_for_id(sid) or ""
            except Exception:
                lib_code = ""
            try:
                lib_name = (
                    genizah_core.get_library_display(lib_code, short=False, lang=lang)
                    if lib_code else ""
                )
            except Exception:
                lib_name = lib_code
            return {
                "shelfmark": shelf, "title": mtitle,
                "library_code": lib_code, "library_name": lib_name,
            }

        # Search context for the Credits and Info sheet.
        mode_label, q_preview = self._what_was_searched()
        triage = getattr(self.wb, "triage", {}) or {}
        y = sum(1 for v in triage.values() if v == "yes")
        m = sum(1 for v in triage.values() if v == "maybe")
        n = sum(1 for v in triage.values() if v == "no")
        mode_info = f"Joins Lab — {mode_label} (✓{y} ?{m} ✗{n})"

        # Default filename includes the normalized anchor
        # shelfmark, e.g. joins_candidates_T-S_NS_324.11.xlsx.
        _norm = lab.normalize_shelfmark_for_filename(self.wb.anchor_shelfmark())
        _default_name = f"joins_candidates_{_norm}.xlsx" if _norm else "joins_candidates.xlsx"
        path, _ = QFileDialog.getSaveFileName(
            self, tr("Export candidates to XLSX"),
            _default_name, "Excel (*.xlsx)",
        )
        if not path:
            return
        if not path.lower().endswith(".xlsx"):
            path += ".xlsx"

        try:
            from genizah_app import _build_search_results_xlsx_bytes
            from shared.export_dossier import main_header_row
            try:
                from shared_export_utils import sanitize_text_for_excel as _sanitize
            except Exception:
                _sanitize = None
            content = _build_search_results_xlsx_bytes(
                results=results,
                headers_main=main_header_row(lang),
                meta_resolver=_meta_resolver,
                sanitize_fn=_sanitize,
                lang=lang,
                full_text_fetcher=(
                    lambda uid: (searcher.get_full_text_by_id(uid) or "")
                    if (uid and searcher is not None) else ""
                ),
                search_query=q_preview or "",
                search_mode=mode_info,
            )
            from desktop.export_save import save_export, write_bytes
            path = save_export(self, path, lambda p: write_bytes(p, content))
            if not path:
                return
            QMessageBox.information(
                self, tr("Export"),
                tr("Saved:") + f"\n{path}\n\n{len(results)} " + tr("candidates"),
            )
        except Exception as exc:
            logger.warning("Joins-Lab xlsx export failed: %r", exc)
            QMessageBox.critical(self, tr("Error"), f"Failed to save XLSX:\n{exc}")


__all__ = ["JoinCandidatePane", "ORDER_NAMES", "Run"]
