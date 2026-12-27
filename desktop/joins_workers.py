# -*- coding: utf-8 -*-
"""The Joins Lab's background work: ``FillThread`` runs ``searcher.search_torn_lines`` and ``CrossSideWorker``
the search of the leaf's other side; ``EnrichWorker`` reads the results' domains and sizes, ``PictureFinder``
finds each one's picture (``library_picture``: its library's own, ``show_picture``: how it is shown) and
``PageTexts`` a page's text; ``DetailsReader`` is what is known of one fragment.

A replaced worker is never dropped while it runs: ``desktop.gui_threads._retire_worker``. Nothing here makes a
QPixmap, which only the window's thread may. Tests: tests/test_desktop_joins_pane.py.
"""
from __future__ import annotations

import re
import time
import weakref
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Iterable, Iterator, Optional

from PyQt6.QtCore import QObject, QThread, pyqtSignal

from genizah_core import get_logger, get_volumes_for_sys_id, resolve_volume_suffix
from shared import nli_circuit_breaker
from shared.browse_map_utils import _extract_ie_from_header
from shared.joins_lab import domain_hebrew_names, primary_domain
from shared.lab_measures import read_writing
from shared.responsa_match import ResponsaQueryRefused

logger = get_logger(__name__)

#: Early results come at most this often, in seconds.
EARLY_EVERY = 0.9


class FillThread(QThread):
    """The pages that could be the other piece of a torn leaf (shared/torn_lines.py). Its signals are
    SearchThread's; ``cancel_flag`` stops it, and what was found until then is its result. *among*: the
    manuscripts that alone are searched, None for the whole Genizah."""

    results_signal = pyqtSignal(object)
    preview_signal = pyqtSignal(object)
    progress_signal = pyqtSignal(int, int)
    error_signal = pyqtSignal(str)

    def __init__(self, searcher: Any, places: list, options: dict, exclude: str, also: Iterable[str],
                 among: Optional[set] = None) -> None:
        super().__init__()
        self._searcher, self._places, self._options = searcher, places, dict(options)
        self._exclude, self._also, self._among = exclude, list(also), among
        self.cancel_flag = False

    def cancel(self) -> None:
        self.cancel_flag = True

    def run(self) -> None:
        # A search of the reader's: the startup builds give way to it (shared/background_work.py).
        from desktop.gui_threads import mark_user_work_ended, mark_user_work_started
        mark_user_work_started()
        try:
            self._search()
        finally:
            mark_user_work_ended()

    def _search(self) -> None:
        found: list = []
        last = [0.0]

        def progress(now: int, total: int) -> None:
            if self.cancel_flag:
                raise InterruptedError
            self.progress_signal.emit(int(now), int(total))

        def early(rows: list) -> None:
            found[:] = rows
            if time.monotonic() - last[0] >= EARLY_EVERY:
                last[0] = time.monotonic()
                self.preview_signal.emit(list(rows))
        try:
            rows = self._searcher.search_torn_lines(
                self._places, exclude_sys_id=self._exclude or None, also=self._also,
                restrict_sys_ids=self._among, progress_callback=progress, preview_callback=early, **self._options)
        except InterruptedError:
            rows = found
        except Exception as error:  # noqa: BLE001 - said in the list's place
            self.error_signal.emit(str(error))
            return
        self.results_signal.emit(list(rows))


def volume_of(sys_id: str, uid: str) -> str:
    """The volume a page is in, by its *uid*, for a manuscript of several, whose pages are numbered anew in each; else ''."""
    return (_extract_ie_from_header(uid) if get_volumes_for_sys_id(sys_id) else None) or ""


def later_volume(sys_id: str, volume: str) -> bool:
    """The images known of a manuscript without its volume are the first one's."""
    return resolve_volume_suffix(sys_id, volume) > 1


def own_page(searcher: Any, sys_id: str, page: int, volume: str = "") -> dict:
    """``searcher.get_browse_page``'s answer for *page* itself. Of a page with no transcription it gives a
    neighbour's, whose text and image are not this page's: then only how many pages there are."""
    there = searcher.get_browse_page(sys_id, page, **({"volume_ie": volume} if volume else {})) or {}
    found = there.get("p_num")
    if found is None or int(found) == int(page):
        return there
    return {"total_pages": max(int(there.get("total_pages") or 0), int(found))}


def page_picture_url(searcher: Any, meta_mgr: Any, sys_id: str, page: int, width: int = 400, volume: str = "") -> str:
    """The address of a page's picture at NLI, *width* pixels wide; '' when there is none.

    The page's own image number stands in the transcription's header, so this asks nobody. A record with no
    transcription has its first picture (which may ask NLI: never on the window's thread)."""
    from shared.shelfmark_tree_details import page_image_urls, sized_image_url, thumbnail_url
    if not sys_id:
        return ""
    try:
        there = own_page(searcher, sys_id, page, volume)
        image = (meta_mgr.parse_full_id_components(there.get("full_header") or "") or {}).get("fl_id") or ""
    except Exception:  # noqa: BLE001 - no text: the record's own pictures below
        image = ""
    if re.sub(r"\D", "", str(image)):
        return sized_image_url(meta_mgr._resolve_thumbnail([image]) or "", width)
    if later_volume(sys_id, volume):
        return ""
    if page > 1:
        pictures = page_image_urls(sys_id, meta_mgr, width)
        return pictures[page - 1] if page <= len(pictures) else ""
    return thumbnail_url(sys_id, meta_mgr, width)


def library_picture(meta_mgr: Any, sys_id: str, page: int, width: int = 400, volume: str = "") -> Callable[[], str]:
    """What an ``ImageLoaderThread`` asks when the National Library's picture does not load: the address of the
    holding library's own."""
    def address() -> str:
        from shared.library_images import library_page_image
        return "" if later_volume(sys_id, volume) else library_page_image(meta_mgr, sys_id, page, width)
    return address


def show_picture(loader: Any, show: Callable[[Any, bool], None], down: bool = False) -> None:
    """``show(image, False)`` when *loader*'s picture comes; ``show(None, down)`` when it does not, *down* where a
    server did not answer (or had not, when the address was looked for)."""
    mine = weakref.ref(loader)              # its own slots do not keep a loader

    def came(image: Any) -> None:
        usable = image is not None and not image.isNull()
        show(image if usable else None, False)
    loader.image_loaded.connect(came)
    loader.load_failed.connect(lambda: show(None, down or bool(getattr(mine(), "not_answering", False))))


class PictureFinder(QThread):
    """``resolved(index, page, address, down)`` for each (index, sys_id, page[, volume]), in order; '' with no picture, *down*
    when the National Library's server was asked for it and did not answer."""

    resolved = pyqtSignal(int, int, str, bool)

    def __init__(self, searcher: Any, meta_mgr: Any, items: Iterable[tuple], width: int = 400) -> None:
        super().__init__()
        self._searcher, self._meta_mgr, self.items, self._width = searcher, meta_mgr, list(items), width
        self._cancel = False

    def cancel(self) -> None:
        self._cancel = True

    def run(self) -> None:
        for index, sys_id, page, *volume in self.items:
            if self._cancel:
                return
            with nli_circuit_breaker.watch_trouble() as trouble:
                try:
                    address = page_picture_url(self._searcher, self._meta_mgr, sys_id, page, self._width, *volume)
                except Exception:  # noqa: BLE001 - a result without its picture, never none at all
                    address = ""
            if not self._cancel:
                self.resolved.emit(index, page, address, trouble.seen and not address)


class _Among:
    """*executor*, whose searches read only the manuscripts *sys_ids* unless fewer are asked for."""

    def __init__(self, executor: Any, sys_ids: Iterable) -> None:
        self._executor, self._sys_ids = executor, set(sys_ids)

    def execute_search(self, *args: Any, restrict_sys_ids: Any = None, **kwargs: Any) -> list:
        return self._executor.execute_search(*args, restrict_sys_ids=restrict_sys_ids or self._sys_ids, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._executor, name)


class CrossSideWorker(QThread):
    """Run cross-side AND/OR membership check off the UI thread.

    Receives an ALREADY-MERGED b_ro (the pane merges the other_builder's
    ja/flex/bidir into it before starting this worker).

    Signals: done(MergeResult); refused(message) when the other side's query is
    refused (a star shape not searched yet), before done with this side's rows.
    """

    done = pyqtSignal(object)
    refused = pyqtSignal(str)

    def __init__(self, executor, base_candidates: list, b_query,
                 b_ro: dict, combine: str, a_pattern, among=None):
        """*among*: the manuscripts the search is kept to (the look-alikes), None for the whole Genizah."""
        super().__init__()
        self.executor = _Among(executor, among) if among else executor
        self.base = list(base_candidates)   # list of Candidate
        self.b_query = b_query              # SideQuery (other side)
        self.b_ro = b_ro                    # MERGED responsa_options
        self.combine = combine              # 'AND' | 'OR'
        self.a_pattern = a_pattern
        self._cancel = False

    def cancel(self):
        self._cancel = True

    def _check_cancel(self, *_args):
        # The engine's cancellation contract: a progress_callback that raises
        # InterruptedError stops the scan (execute_search catches it and returns).
        # Without it a retired worker kept scanning to completion, so repeated
        # searches piled up concurrent full scans.
        if self._cancel:
            raise InterruptedError("cross-side search superseded")

    def run(self):
        # The other side's search over the corpus: the startup builds give way to it,
        # as to any search (shared/background_work.py).
        from desktop.gui_threads import mark_user_work_ended, mark_user_work_started
        mark_user_work_started()
        try:
            self._search()
        finally:
            mark_user_work_ended()

    def _search(self):
        from shared.joins_lab import apply_cross_side, compose, MergeResult
        try:
            b_str, _b_ro_ignored, b_pos = compose(self.b_query)
        except ValueError:
            self.done.emit(MergeResult(candidates=tuple(self.base), note=""))
            return
        if not b_str:
            self.done.emit(MergeResult(candidates=tuple(self.base), note=""))
            return
        if self._cancel:
            return
        try:
            # Pass the COMPOSED query string, never the SideQuery: execute_search
            # runs strip_search_diacritics() on it, and a SideQuery raised a
            # TypeError that the executor adapter swallowed into [] -- Narrow
            # returned nothing and Widen added nothing on desktop.
            # Pass the MERGED b_ro as b_responsa_options — do NOT re-compose here.
            result = apply_cross_side(
                self.executor,
                self.base,
                b_str,
                self.b_ro,
                self.combine,
                self.a_pattern,
                progress_callback=self._check_cancel,
                text_position=b_pos,
            )
        except ResponsaQueryRefused as exc:
            # The other side's query is refused: this side's candidates, and why.
            self.refused.emit(str(exc))
            result = MergeResult(candidates=tuple(self.base), note="")
        except Exception as exc:
            logger.warning("CrossSideWorker error: %s", exc)
            result = MergeResult(candidates=tuple(self.base), note="")
        if self._cancel:
            return  # superseded by a newer search: never clobber its candidates
        self.done.emit(result)


class EnrichWorker(QThread):
    """The sizes, materials and domains of *candidates*, read in two queries for all of them. Emits
    ``{(sys_id, page): {...}}``: two pages of one manuscript are two results.

    *writing_of*: the manuscripts whose lines' spacing and written areas are read too, the reader's fragment first:
    told in ``measured`` before ``enriched``, and again after it, what had to be computed
    (``lab_measures.read_writing``). Nothing is told of them where the measurements cannot be read."""

    enriched = pyqtSignal(dict)
    measured = pyqtSignal(dict)

    def __init__(self, fjms_svc: Any, candidates: Iterable, writing_of: Iterable[str] = ()) -> None:
        super().__init__()
        self.fjms_svc, self.candidates, self.writing_of = fjms_svc, list(candidates), list(writing_of)
        self._cancel = False

    def cancel(self) -> None:
        self._cancel = True

    def run(self) -> None:
        sys_ids = [c.sys_id for c in self.candidates]
        sizes: dict = {}
        domains: dict = {}
        hebrew_names: dict = {}
        try:
            sizes = self.fjms_svc.get_measurement_summaries_batch(sys_ids) or {}
        except Exception as exc:  # noqa: BLE001 - results without their sizes
            logger.warning("EnrichWorker sizes: %s", exc)
        try:
            domains = self.fjms_svc.get_domains_for_sys_ids(sys_ids) or {}
            hebrew_names = domain_hebrew_names(self.fjms_svc.get_domain_hierarchy())     # the tree is cached
        except Exception as exc:  # noqa: BLE001 - results without their domains
            logger.warning("EnrichWorker domains: %s", exc)
        writing = self._writing()
        self._tell(next(writing, None))
        out = {}
        for c in self.candidates:
            if self._cancel:
                return
            size = sizes.get(c.sys_id) or {}
            out[c.key] = {**{key: size.get(key) for key in ("width_cm", "height_cm", "material")},
                          # domain, domain_heb, domain_path (its place in the domain tree)
                          **primary_domain(domains.get(c.sys_id), hebrew_names)}
        self.enriched.emit(out)
        for more in writing:
            self._tell(more)

    def _writing(self) -> Iterator[dict]:
        try:
            if self.writing_of:
                # The program's exit asks it to stop too (desktop/qthread_exit.py).
                yield from read_writing(self.writing_of, self.fjms_svc,
                                        lambda: self._cancel or self.isInterruptionRequested())
        except Exception as exc:  # noqa: BLE001 - results without their line spacing
            logger.warning("EnrichWorker writing: %s", exc)

    def _tell(self, writing: Optional[dict]) -> None:
        if writing is not None and not self._cancel:
            self.measured.emit(writing)


class PageTexts(QObject):
    """The text of a page, read off the window's thread, one at a time in the order asked: ``read(sys_id, page,
    done)`` calls ``done(text)`` on the window's thread, and with a *version* (``PageVersions.on_show``)
    ``done(text, the name of the version it is)``. ``forget``: those not read yet are not wanted."""

    _read = pyqtSignal(object, tuple)

    def __init__(self, searcher: Any) -> None:
        super().__init__()
        self._searcher, self._turn = searcher, 0
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="joins-texts")
        self._read.connect(lambda done, answer: done(*answer))

    def forget(self) -> None:
        self._turn += 1

    def read(self, sys_id: str, page: int, done: Callable[..., None], version: Optional[dict] = None, volume: str = "") -> None:
        turn = self._turn

        def work() -> None:
            if turn != self._turn:
                return
            answer = ("",) if version is None else ("", "")
            try:
                there = own_page(self._searcher, sys_id, page, volume)
                if version is None:
                    answer = (there.get("text") or "",)
                else:
                    from desktop.page_versions import same_version
                    answer = same_version(version, sys_id, page, there)
            except Exception:  # noqa: BLE001 - a page with no text
                logger.debug("page %s of %s not read", page, sys_id, exc_info=True)
            try:
                self._read.emit(done, answer)
            except RuntimeError:        # the window is gone
                pass
        self._pool.submit(work)


class DetailsReader(QThread):
    """What is known of a fragment, for the line under its shelfmark and the links that open it elsewhere:
    ``shared.fragment_details`` with its size and material. The page picks the PGP document."""

    done = pyqtSignal(str, int, object)

    def __init__(self, meta_mgr: Any, sys_id: str, page: int) -> None:
        super().__init__()
        self._meta_mgr, self._sys_id, self._page = meta_mgr, sys_id, page

    def run(self) -> None:
        from shared.fjms_service import get_fjms_service
        from shared.fragment_details import fetch_fragment_details
        try:
            details = dict(fetch_fragment_details(self._sys_id, self._page, meta_mgr=self._meta_mgr) or {})
        except Exception:  # noqa: BLE001 - the fragment without its details
            details = {}
        try:
            sizes = get_fjms_service().get_measurement_summaries_batch([self._sys_id]) or {}
            details.update({key: (sizes.get(self._sys_id) or {}).get(key) for key in ("width_cm", "height_cm", "material")})
        except Exception:  # noqa: BLE001 - no size
            pass
        self.done.emit(self._sys_id, self._page, details)


__all__ = ["CrossSideWorker", "DetailsReader", "EARLY_EVERY", "EnrichWorker", "FillThread", "PageTexts", "PictureFinder",
           "later_volume", "library_picture", "own_page", "page_picture_url", "show_picture", "volume_of"]
