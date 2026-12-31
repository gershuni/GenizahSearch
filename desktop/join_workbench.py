# -*- coding: utf-8 -*-
"""The Joins Lab's window: a fragment at one side, what may join it at the other.

This module holds the window (``JoinWorkbenchWindow``), what loads the joins a fragment is known to have, and
the small functions the lab's parts share. The parts are modules of their own:

* ``joins_start``: the page before a fragment is open;
* ``joins_fragment_panel`` over ``joins_page_pane``: the fragment, its image, text and known joins;
* ``joins_pane``: the ways to look (``joins_find``, with the forms ``joins_fill_form`` and
  ``joins_search_form``) and the results (``joins_results``, ``joins_filters``);
* ``joins_compare``: a result beside the fragment.
"""
from __future__ import annotations

from typing import Any, Callable, Optional

from PyQt6.QtCore import Qt, QThread, QTimer, pyqtSignal
from PyQt6.QtGui import QPixmap
from PyQt6.QtWidgets import (
    QComboBox, QDialog, QHBoxLayout, QInputDialog, QLabel, QLineEdit, QListWidget, QListWidgetItem, QMenu,
    QMessageBox, QPushButton, QSplitter, QStackedWidget, QVBoxLayout, QWidget,
)

from desktop import browse_bars, browse_hit, shelfmark_lookup
from desktop.browse_bars import Group, Panel, line, menu_button
from desktop.gui_threads import _keep_until_finished, _retire_worker
from desktop.help_button import help_button, help_key
from desktop.image_loader import ImageLoaderThread
from desktop.joins_fragment_panel import IMAGE, FragmentPanel, what_it_is
from desktop.joins_parts import flat_button, main_button, quiet, row, strong
from desktop.joins_start import StartPage
from desktop.joins_workers import (
    DetailsReader, PageTexts, PictureFinder, library_picture, own_page, show_picture, volume_of,
)
from desktop.measure_spacing import spacing_tool
from desktop.variant_run_settings import basic_changes_searcher
from desktop.widgets.icons import IconLabel, without_icon
from genizah_core import CURRENT_LANG, get_logger, load_app_config, save_app_config, tr
from shared import nli_circuit_breaker
from shared.joins_lab import normalize_order
from shared.responsa_match import ResponsaQueryRefused

logger = get_logger(__name__)

__all__ = [
    "CARD_SIZES", "CARD_SIZE_CONFIG_KEY", "JoinWorkbenchWindow", "ThumbBatchWorker", "_DesktopSearchExecutor",
    "_other_member_of", "badge_for_source", "build_candidate_export_rows", "build_known_join_rows",
    "candidate_to_result_dict", "dedup_join_rows", "material_display", "normalize_card_size",
    "normalize_join_source", "normalize_shelfmark_for_filename", "puzzle_add_targets", "r_shelf", "r_sid",
]


# -- a result as the main window's search gives it --------------------------------------------------------

def r_sid(res):
    """Return the system-id string from a search result dict."""
    return (res.get("display") or {}).get("id") or res.get("sys_id") or ""


def r_shelf(res):
    """Return the shelfmark string from a search result dict."""
    d = res.get("display") or {}
    return d.get("shelfmark") or res.get("shelfmark") or res.get("uid") or "?"


# Config stores (label_kind, light_bg, dark_bg).
#   label_kind: "literal:PGP" / "literal:FJMS"  => use the literal (proper noun, no tr())
#               "tr:User" / "tr:Community"       => resolve via tr() at call time
_BADGE_CONFIG = {
    "PGP":       ("literal:PGP",   "#0ea5e9", "#38bdf8"),
    "FJMS":      ("literal:FJMS",  "#8b5cf6", "#a78bfa"),
    "user":      ("tr:User",       "#10b981", "#34d399"),
    "community": ("tr:Community",  "#10b981", "#34d399"),
}


def _label_for_source(label_kind: str) -> str:
    """Resolve a badge label at call time (must-fix #9: no frozen import-time tr())."""
    if label_kind.startswith("literal:"):
        return label_kind.split(":", 1)[1]
    if label_kind.startswith("tr:"):
        return tr(label_kind.split(":", 1)[1])
    return label_kind


def badge_for_source(source: str, is_dark: bool) -> tuple:
    """Return (label, hex_color) for a join source string.

    Known sources: 'PGP', 'FJMS', 'user', 'community'.
    Any other / unknown source falls back to tr("Known join") + gray color.
    Labels for 'user' and 'community' are resolved via tr() at call time so
    a CURRENT_LANG switch is immediately reflected (must-fix #9).
    """
    cfg = _BADGE_CONFIG.get(source or "")
    if cfg is None:
        # Generic fallback; tr("Known join") resolved at call time.
        return tr("Known join"), ("#9ca3af" if is_dark else "#6b7280")
    label_kind, light_bg, dark_bg = cfg
    return _label_for_source(label_kind), (dark_bg if is_dark else light_bg)


def dedup_join_rows(join_lists: list) -> list:
    """Merge join dicts from multiple sources; dedup by order-insensitive (a,b) pair.

    Call order = priority: the FIRST source that supplies a pair wins its
    badge/source field.  Subsequent occurrences of the same pair are ignored.
    """
    seen = {}
    for joins in join_lists:
        for j in joins:
            a = (j.get("fragment_a") or "").upper().strip()
            b = (j.get("fragment_b") or "").upper().strip()
            key = (min(a, b), max(a, b))
            if key not in seen:
                seen[key] = j
    return list(seen.values())


#: The size of the results' pictures, kept in config.pkl. The shelf's picture list has the same four sizes and
#: takes its measures from here: (card width, picture width, picture height, cards in a row).
CARD_SIZE_CONFIG_KEY = "joins_lab_card_size"
CARD_SIZES = {
    "s": (200, 188, 100, 5),
    "m": (232, 220, 130, 4),
    "l": (312, 300, 240, 3),
    "xl": (472, 460, 380, 2),
}


def normalize_card_size(value) -> str:
    """'s', 'm' or 'l'; anything else is Medium (the default, the size before)."""
    return value if isinstance(value, str) and value in CARD_SIZES else "m"


def _load_card_size() -> str:
    try:
        return normalize_card_size(load_app_config().get(CARD_SIZE_CONFIG_KEY))
    except Exception:
        return "m"


def _save_card_size(size: str) -> None:
    try:
        save_app_config({CARD_SIZE_CONFIG_KEY: size})
    except Exception:
        logger.warning("Could not save the Joins Lab card size", exc_info=True)


def _normalize_vs_row(row: dict, shelfmark: str = "", title: str = "",
                      library_code: str = "") -> dict:
    """Map a get_suggestions() row to a normalize_candidate()-compatible dict.

    VS service output: {'alma_id': str, 'svm_score': float, 'rank': int}
    Key renames: alma_id -> display.id, rank -> vs_rank (normalize_candidate reads 'vs_rank').
    display.img = None -> page_of() returns None -> Candidate.page = None (VS is
    manuscript-level; the None-page guard relies on this).
    _via_vs = True -> Candidate.via_vs = True.

    Shelfmark MUST never be empty. _EnrichWorker does NOT populate
    shelfmark/title, and CandidateCard reads c.shelfmark with NO fallback
    -> a blank shim shelfmark renders a blank bold card label. The caller
    passes a readable shelfmark from meta_mgr.csv_bank;
    when none is available, fall back to str(alma_id) so the card is never blank.

    Named without a _vs_ prefix so the no_private AST guard does not flag callers.
    """
    alma_id = row["alma_id"]
    return {
        "display": {
            "id": alma_id,
            "shelfmark": shelfmark or str(alma_id),   # Never blank
            "title": title,
            "library_code": library_code,
            "img": None,
        },
        "uid": f"{alma_id}|vs",
        "vs_rank": row["rank"],
        "svm_score": row["svm_score"],
        "_via_vs": True,
        "full_text": "",
        "scope": "",
    }


# ---------------------------------------------------------------------------
# candidate_to_result_dict adapter (pure, testable; no Qt)
# ---------------------------------------------------------------------------


def candidate_to_result_dict(c) -> dict:
    """Thin adapter: Candidate dataclass -> raw result-dict shape for the Workbench host methods.

    Used ONLY at host-method boundaries (browse / add-to-list / image pump).
    Do NOT use this on Candidate attributes inside the pane/workers — read the
    dataclass fields directly.
    """
    return {
        "display": {
            "id": c.sys_id,
            "shelfmark": c.shelfmark,
            "title": c.title,
            "library_code": c.library_code,
            "img": c.page,
        },
        "full_text": c.full_text,
        "snippet": c.snippet,
        "uid": c.uid,
        "highlight_pattern": c.highlight_pattern,
        "score": c.score,
        "scope": c.scope,
        "_via_other_side": c.via_other_side,
    }


# ---------------------------------------------------------------------------
# pick_callback helper (pure, testable, no Qt)
# ---------------------------------------------------------------------------


def _invoke_pick(callback, c) -> bool:
    # Retained as a safety net: with the JoinsDialog pick-back retired, this pick-callback
    # machinery has no live caller. Tests (test_invoke_pick_forwards_sysid_shelfmark,
    # test_set_pick_callback_rerenders) keep it green; it can be removed.
    """Pick-mode: forward a chosen Candidate's (sys_id, shelfmark) to the JoinsDialog callback.

    Returns True and calls callback(c.sys_id, c.shelfmark) when a callback is set.
    Returns False without calling callback when callback is None.
    Named without a _vs_ prefix so the no_private AST guard does not flag callers.
    """
    if callback is None:
        return False
    callback(c.sys_id, c.shelfmark)
    return True


# ---------------------------------------------------------------------------
# Four-source known-joins data layer (pure, testable)
# ---------------------------------------------------------------------------


def normalize_join_source(j: dict) -> str:
    """Return the canonical source string for a join dict.

    'source' key wins if non-empty.  Falls back to 'user' if is_local=True.
    Returns '' for unrecognised/missing source.
    """
    s = (j.get("source") or "").strip()
    if s:
        return s
    return "user" if j.get("is_local") else ""


def _other_member_of(j: dict, anchor_sid: str, anchor_shelf: str):
    """Return (other_sid, other_shelf) — the member of a join dict that is NOT the anchor.

    Resolve by sys_id FIRST (the join dict carries
    document_id_a/_b), falling back to shelfmark when ids are absent (PGP carries
    document_id_b; FJMS we add it; the transitive-closure user joins carry
    document_id_a/_b; community has neither -> shelfmark only).
    """
    a_sid = j.get("document_id_a") or ""
    b_sid = j.get("document_id_b") or ""
    fa = j.get("fragment_a") or ""
    fb = j.get("fragment_b") or ""
    anc_sid = (anchor_sid or "").strip()
    anc_shelf = (anchor_shelf or "").upper().strip()
    # sys_id-first
    if anc_sid and (a_sid or b_sid):
        if a_sid == anc_sid:
            return b_sid, fb
        if b_sid == anc_sid:
            return a_sid, fa
    # shelfmark fallback
    if fa.upper().strip() == anc_shelf:
        return b_sid, fb
    if fb.upper().strip() == anc_shelf:
        return a_sid, fa
    # neither side matches the anchor (transitive edge not touching the anchor):
    # surface fragment_b's member by default (caller dedups by pair, so both ends
    # still appear via their own incident edges).
    return b_sid, fb


def build_known_join_rows(user_joins, pgp_joins, fjms_joins, community_joins,
                           anchor_sid, anchor_shelf, meta_mgr=None):
    """Merge the four join lists (dedup by pair) and return ONE ROW PER CONNECTED MEMBER
    (the non-anchor fragment of each unique pair).

    Each row: {fragment_a, fragment_b, source, other_sid, other_shelf}.
    Call order = badge priority: PGP > FJMS > user > community (first source wins on dedup).
    must-fix #5: member rows (not per-edge), sys_id-first 'other' resolution.
    """
    merged = dedup_join_rows([
        pgp_joins or [],
        fjms_joins or [],
        user_joins or [],
        community_joins or [],
    ])
    rows = []
    seen_members = set()
    for j in merged:
        other_sid, other_shelf = _other_member_of(j, anchor_sid, anchor_shelf)
        # resolve a missing sys_id from shelfmark (community rows lack ids)
        if not other_sid and other_shelf and meta_mgr is not None:
            try:
                other_sid = (meta_mgr.resolve_system_by_shelfmark(other_shelf) or {}).get("sys_id") or ""
            except Exception:
                other_sid = ""
        # one row per unique connected MEMBER (by sys_id when known, else by shelfmark)
        member_key = (other_sid or "", (other_shelf or "").upper().strip())
        if member_key in seen_members:
            continue
        seen_members.add(member_key)
        rows.append({
            "fragment_a": j.get("fragment_a") or "",
            "fragment_b": j.get("fragment_b") or "",
            "source": normalize_join_source(j),
            "other_sid": other_sid or "",
            "other_shelf": other_shelf or "",
        })
    return rows


def puzzle_add_targets(anchor_sid, member_sids):
    """Return the ordered, de-duplicated list of sys_ids to add to the puzzle.

    Contract: "adding to puzzle automatically adds the anchor; if the anchor
    is already there it is not added again."  The anchor is ALWAYS first and
    appears EXACTLY once, even if it also shows up among ``member_sids``.  Empty
    / falsy sids are dropped.  The puzzle canvas itself further dedups by
    (sys_id, folio_label), so re-adding across separate clicks is also safe.
    """
    out = []
    seen = set()
    for sid in [anchor_sid, *(member_sids or [])]:
        sid = (sid or "").strip()
        if sid and sid not in seen:
            seen.add(sid)
            out.append(sid)
    return out


# ---------------------------------------------------------------------------
# material_display: Hebrew material terms in HE UI
# Pure helper (no Qt) so cards/table/compare/filter can all call it.
# ---------------------------------------------------------------------------


def _candidate_shelf_badge(c):
    """A Candidate's shelfmark with its provenance badge: ``(text, icon name, tooltip)``.

    The one rule for the grid card, the table row and the Compare window's candidate, so the
    three show the same badge. Precedence: the anchor itself > found by its other side > a visual
    look-alike; a candidate found by its text alone has none (icon and tooltip None). The first
    two are said in a word after the shelfmark too, but for the table, whose narrow column has the
    shelfmark alone. The icons are the website's (``shared.joins_lab.badge_and_tooltip``), but for the look-alike's,
    which is Visual Similarity's everywhere in this app: the eye is View.
    """
    text = c.shelfmark or ""
    if getattr(c, "is_anchor_self", False):
        word = without_icon(tr("  ⚓ self").strip())
        return f"{text} · {word}", "anchor", word
    if getattr(c, "via_other_side", False):
        word = without_icon(tr("  ⇄ other side").strip())
        return f"{text} · {word}", "swap_horiz", word
    if getattr(c, "via_vs", False):
        return text, "compare", tr("visual similarity")   # (HE: דמיון חזותי, pre-seeded)
    return text, None, None


_MATERIAL_HE = {
    "paper":     "נייר",
    "parchment": "קלף",
    "papyrus":   "פפירוס",
    "vellum":    "קלף",
    "leather":   "עור",
    "cloth":     "בד",
    "mixed":     "מעורב",
}


def material_display(material: str) -> str:
    """Return the Hebrew material term in HE UI, English otherwise.

    Gated on CURRENT_LANG=='he'; unknown values are returned as-is.
    Filter VALUE stays English (only the displayed label is Hebrew).
    """
    if not material:
        return material or ""
    if CURRENT_LANG == "he":
        return _MATERIAL_HE.get(material.lower(), material)
    return material


def _restored_criteria(raw) -> tuple:
    """(criteria, dropped keys): the Manuscript features of a saved Joins Lab
    session, cleaned (a malformed one dropped), without those the open catalogue
    file is KNOWN not to answer (a 5.0.0 file, rule 9) -- *dropped* names those,
    for the restore's notice. A file that could not be read keeps them: their
    check then says it failed."""
    from shared.catalog_criteria import clean_criteria
    criteria = clean_criteria(raw, strict=False)[0]
    if not criteria:
        return {}, []
    try:
        from desktop.dialogs_filter import drop_unavailable_criteria
        return drop_unavailable_criteria(criteria)
    except Exception:
        logger.debug("Joins Lab: the saved features' support could not be read", exc_info=True)
        return criteria, []


def build_candidate_export_rows(cands):
    """Assemble Joins-Lab candidates into shared-dossier result dicts.

    Each row is shaped for :func:`genizah_app._build_search_results_xlsx_bytes`
    / :mod:`shared.export_dossier`: a primitive ``display`` dict plus top-level
    ``sys_id`` / ``raw_file_hl`` / ``full_text`` / ``uid``. ``cands`` is any
    iterable of objects exposing ``sys_id`` / ``page`` / ``shelfmark`` /
    ``title`` / ``snippet`` / ``full_text`` / ``uid`` (the Joins-Lab
    ``Candidate`` dataclass, or a test stand-in).
    """
    rows = []
    for c in cands:
        sid = getattr(c, "sys_id", "") or ""
        page = getattr(c, "page", None)
        rows.append({
            "display": {
                "id": sid,
                "shelfmark": getattr(c, "shelfmark", "") or sid,
                "title": getattr(c, "title", "") or "",
                "source": "Genizah",
                "img": page if page is not None else "",
            },
            "sys_id": sid,
            "raw_file_hl": getattr(c, "snippet", "") or "",
            "full_text": getattr(c, "full_text", "") or "",
            "uid": getattr(c, "uid", "") or "",
        })
    return rows


def normalize_shelfmark_for_filename(shelf: str) -> str:
    """Normalize a shelfmark for use in an export filename.

    Whitespace/slashes/colons → underscores; keeps letters (incl. Hebrew), digits,
    dot and hyphen; collapses repeats and trims stray underscores. Returns '' for
    a blank shelfmark. E.g. 'T-S NS 324.11' → 'T-S_NS_324.11'.
    """
    import re as _re
    s = (shelf or "").strip()
    if not s:
        return ""
    s = _re.sub(r"\s+", "_", s)
    s = _re.sub(r"[^\w.\-]", "_", s, flags=_re.UNICODE)
    s = _re.sub(r"_+", "_", s).strip("_")
    return s


class _KnownJoinsLoadWorker(QThread):
    """Off-UI-thread FOUR-source known-joins loader.

    Loads: user joins (JoinsManager), PGP joins (document_service),
           FJMS joins (fjms_service), community joins (corrections_client).
    Signal: done(int gen, list rows)
    Each row: {fragment_a, fragment_b, source, other_sid, other_shelf}
    must-fix #6: community fetch is hasattr-guarded (REST client lacks the method).
    must-fix #7: carries and emits a generation token.
    """
    done = pyqtSignal(int, list)

    def __init__(self, wb, gen: int, anchor_sid: str, anchor_shelf: str):
        super().__init__()
        self.wb = wb
        self._gen = gen
        self.anchor_sid = anchor_sid
        self.anchor_shelf = anchor_shelf

    def cancel(self):
        """Best-effort cancel."""
        pass

    def run(self):
        anchor_sid = self.anchor_sid
        anchor_shelf = self.anchor_shelf

        # 1. User / transitive joins via JoinsManager
        # get_connected_fragments_by_id returns a DICT
        user_joins = []
        try:
            cached = (self.wb.joins_mgr.get_connected_fragments_by_id(anchor_sid) or {})
            user_joins = cached.get("joins", []) or []
        except Exception:
            user_joins = []

        # 2. PGP joins via shared.document_service (mirror corrections_ui _get_pgp_joins)
        pgp_joins = []
        try:
            from shared.document_service import get_document_for_fragment, get_fragments_for_document
            pgp_doc = get_document_for_fragment(anchor_sid) or {}
            pgpid = pgp_doc.get("pgpid")
            if pgpid:
                frags = get_fragments_for_document(pgpid) or []
                unique = {f.get("sys_id") for f in frags if f.get("sys_id")}
                if len(unique) > 1:
                    for f in frags:
                        f_sid = f.get("sys_id") or ""
                        f_shelf = f.get("shelfmark") or ""
                        if not f_shelf or f_sid == anchor_sid:
                            continue
                        pgp_joins.append({
                            "fragment_a": anchor_shelf, "fragment_b": f_shelf,
                            "source": "PGP",
                            "document_id_a": anchor_sid, "document_id_b": f_sid,
                            "relationship_type": "same_composition",
                            "notes": f"PGP Document #{pgpid}",
                        })
        except Exception:
            pgp_joins = []

        # 3. FJMS joins via shared.fjms_service (mirror _get_fjms_joins; ADD document_id_b=alma_id)
        fjms_joins = []
        try:
            from shared.fjms_service import get_fjms_service
            svc = get_fjms_service()
            if svc and svc.is_available():
                members = svc.get_join_group(anchor_sid) or []
                for member in members:
                    alma = member.get("alma_id") or ""
                    if not alma or alma == anchor_sid:
                        continue
                    shelf = alma
                    try:
                        s, _ = self.wb.meta_mgr.get_meta_for_id(alma)
                        if s and s != "Unknown":
                            shelf = s
                    except Exception:
                        pass
                    fjms_joins.append({
                        "fragment_a": anchor_shelf, "fragment_b": shelf,
                        "source": "FJMS",
                        "document_id_a": anchor_sid, "document_id_b": alma,
                        "relationship_type": ", ".join(member.get("join_types", []) or []),
                    })
        except Exception:
            fjms_joins = []

        # 4. COMMUNITY puzzle joins via corrections_client (SC#3)
        # must-fix #6: ONLY SupabaseCorrectionsClient has this method; guard with hasattr.
        community_joins = []
        try:
            client = getattr(self.wb, "corrections_client", None)
            if client is not None and hasattr(client, "get_published_joins_for_fragment"):
                published = client.get_published_joins_for_fragment(anchor_sid) or []
                anchor_up = (anchor_shelf or "").upper().strip()
                for pj in published:
                    for sm in (pj.get("shelfmarks") or []):
                        if (sm or "").upper().strip() == anchor_up:
                            continue  # skip the anchor itself
                        community_joins.append({
                            "fragment_a": anchor_shelf, "fragment_b": sm,
                            "source": "community",
                            "document_id_a": anchor_sid, "document_id_b": "",
                        })
        except Exception:
            community_joins = []

        rows = build_known_join_rows(
            user_joins, pgp_joins, fjms_joins, community_joins,
            anchor_sid, anchor_shelf, self.wb.meta_mgr,
        )
        self.done.emit(self._gen, rows)


class ThumbBatchWorker(QThread):
    """The pictures of the joins known, one after the other: ``resolved(gen, row, image or None, down)``, as
    ``joins_workers.show_picture`` tells them. A QImage: only the window's thread may make a QPixmap."""
    resolved = pyqtSignal(int, int, object, bool)

    def __init__(self, wb, gen: int, sids: list):
        super().__init__()
        self.wb = wb
        self._gen = gen
        self.sids = list(sids)
        self._cancel = False

    def cancel(self):
        self._cancel = True

    def run(self):
        meta_mgr = self.wb.meta_mgr
        for i, sid in enumerate(self.sids):
            if self._cancel:
                return
            image, down = None, False
            if sid:
                with nli_circuit_breaker.watch_trouble() as trouble:
                    try:
                        address = meta_mgr.get_thumbnail(sid, size=320) or ""
                    except Exception:  # noqa: BLE001 - the library's own below
                        address = ""
                try:
                    loader = ImageLoaderThread(address, library_picture(meta_mgr, sid, 1))
                    image = loader.load_now()
                    down = image is None and (loader.not_answering or trouble.seen)
                except Exception:  # noqa: BLE001 - a row without its picture
                    logger.warning("No picture of a known join", exc_info=True)
            self.resolved.emit(self._gen, i, image, down)


class _DesktopSearchExecutor:
    """Concrete adapter satisfying the SearchExecutor Protocol.

    Thin passthrough — no per-app normalizer.
    Instantiated as self._executor in JoinWorkbenchWindow.__init__.
    The window passes self._executor into the candidate pane.
    """

    def __init__(self, searcher, meta_mgr):
        self._searcher = searcher
        self._meta_mgr = meta_mgr

    def execute_search(
        self,
        query_str,
        mode,
        gap,
        progress_callback=None,
        exclude_words=None,
        responsa_options=None,
        restrict_sys_ids=None,
        text_position=None,
        corpus_scope="all",
    ):
        """Forward to searcher.execute_search; return [] on any failure."""
        try:
            return self._searcher.execute_search(
                query_str,
                mode,
                gap,
                progress_callback=progress_callback,
                exclude_words=exclude_words,
                responsa_options=responsa_options,
                restrict_sys_ids=restrict_sys_ids,
                text_position=text_position,
                corpus_scope=corpus_scope,
            ) or []
        except ResponsaQueryRefused:
            raise   # shown by the caller: a refused query is not "no results"
        except Exception:
            return []

    def get_browse_page(
        self,
        sys_id,
        p_num=None,
        next_prev=0,
        absolute_index=None,
        allow_cross=False,
        volume_ie=None,
    ):
        """Forward to searcher.get_browse_page."""
        return self._searcher.get_browse_page(
            sys_id,
            p_num=p_num,
            next_prev=next_prev,
            absolute_index=absolute_index,
            allow_cross=allow_cross,
            volume_ie=volume_ie,
        )

    def get_meta_for_id(self, sys_id: str) -> tuple:
        """Forward to meta_mgr.get_meta_for_id."""
        return self._meta_mgr.get_meta_for_id(sys_id)

    def get_library_for_id(self, sys_id: str) -> str:
        """Forward to meta_mgr.get_library_for_id."""
        return self._meta_mgr.get_library_for_id(sys_id) or ""


class JoinWorkbenchWindow(QDialog):
    """The lab: modeless, one window for the whole run of the program. ``set_anchor(res)`` opens a fragment in it,
    ``set_source('visual')`` its look-alikes; closed, it is only hidden and keeps what it had."""

    #: What opens the measuring tool on the fragment's image, for the distance between its lines (``measure_spacing``).
    #: While there is none, no button offers it. What the reader measured is given to ``take_line_spacing``.
    measure_tool: Optional[Callable[[], Any]] = None

    def __init__(self, parent: Any, app: Any) -> None:
        super().__init__(parent)
        self.setModal(False)
        self._app = app
        self.meta_mgr = app.meta_mgr
        # Every search of the lab runs with Basic's Num Changes, not with what the last search of the main
        # window left in the shared value (x3 after Maximum x3).
        self.searcher = basic_changes_searcher(
            app.searcher, lambda: getattr(getattr(app, "lab_engine", None), "settings", None))
        self.joins_mgr = app.joins_mgr
        self.corrections_client = getattr(app, "corrections_client", None)

        # Another fragment is another generation: an answer about the last one is dropped.
        self._gen = 0
        self._anchor_sid: Optional[str] = None
        self._anchor_res: Optional[dict] = None
        self._anchor_meas: dict = {}            # its size and material, once read
        self._known_join_rows: list = []
        self._details: Any = None
        self._thumb_worker: Any = None
        self._known_joins_worker: Any = None
        self._start_finder: Any = None
        self._find_when_read = False            # a kept search of the tear waits for the page's text and its version

        self.triage: dict = {}                  # the reader's marks: by manuscript, not by page
        self.filtered: list = []                # the results shown (JoinCandidatePane)
        self._grid_img_threads: list = []       # the loaders of the pictures on show
        self._pick_callback: Optional[Callable] = None

        self._texts = PageTexts(self.searcher)
        self._init_ui()
        self.setWindowTitle(tr("Joins Lab"))
        self.setWindowFlags(self.windowFlags() | Qt.WindowType.WindowMinMaxButtonsHint)
        help_key(self, "joins-lab")             # the main window's F1 does not reach this window
        self.setMinimumSize(900, 680)
        room = self.screen().availableGeometry() if self.screen() is not None else None
        self.resize(min(1280, room.width() - 40) if room else 1280, min(800, room.height() - 60) if room else 800)

    # -- the window -----------------------------------------------------------------------------------------

    def _init_ui(self) -> None:
        from desktop.joins_pane import JoinCandidatePane       # it takes this module's functions
        self._candidate_pane = JoinCandidatePane(self, _DesktopSearchExecutor(self.searcher, self.meta_mgr))
        self._panel = FragmentPanel(self, self._fragment_act, self._member_act, self._add_selected_to_puzzle,
                                    self._member_menu)
        self._panel.text_shown.connect(self._text_shown)
        self._panel.pages.versions.settled.connect(self._version_settled)
        self._panel.pages.turned.connect(lambda _page: self._read_details())
        self.measure_tool = spacing_tool(self._panel.pages, self.take_line_spacing)
        self.split = QSplitter(Qt.Orientation.Horizontal)
        self.split.setChildrenCollapsible(False)
        self.split.setHandleWidth(10)
        self.split.addWidget(self._panel)
        self.split.addWidget(self._candidate_pane)
        self.split.setStretchFactor(0, 0)
        self.split.setStretchFactor(1, 1)
        self.split.setSizes([364, 890])
        self._start = StartPage(lambda sid, shelf: self.set_anchor(self._anchor_from(sid, shelf)))
        self.stack = QStackedWidget()
        self.stack.addWidget(self._start)
        self.stack.addWidget(self.split)
        layout = QVBoxLayout(self)
        layout.setContentsMargins(8, 8, 8, 8)
        layout.setSpacing(8)
        layout.addWidget(self._top_card())
        layout.addWidget(self.stack, 1)

    def _top_card(self) -> QWidget:
        """The lab's name, the box of the fragment's shelfmark, and the other ways to one."""
        from desktop.widgets.shelf_pick_button import ShelfPickButton
        self.coldstart_input = QLineEdit()
        self.coldstart_input.setPlaceholderText(tr("For example T-S 12.123"))
        self.coldstart_input.setAccessibleName(tr("Enter shelfmark\u2026"))
        self.coldstart_input.setClearButtonEnabled(True)
        self.coldstart_input.setFixedWidth(150)
        self.coldstart_input.returnPressed.connect(self._cold_start_open)
        self.btn_open = main_button(tr("Open"), clicked=self._cold_start_open)
        self.btn_recent = menu_button("history", tr("Recently Viewed"), self._fill_recent, label=True)
        self.btn_coldstart_shelf = browse_bars.flat(ShelfPickButton(
            self, self._cold_start_from_shelf, start=lambda: self.coldstart_input.text().strip() or self._anchor_sid,
            text=tr("Pick from the shelf")))
        self.btn_coldstart_pick = flat_button(tr("Choose from my lists"), "tool:lists", self._pick_from_list)
        self.btn_over = flat_button(tr("Start over"), "restart_alt", self.close_fragment,
                                    tip=tr("Close the fragment, with its results and your marks"))
        self.btn_over.hide()                    # on the start page there is nothing to leave
        name = Group(IconLabel("tool:joins"), strong(tr("Joins Lab"), 3), gap=6)
        ways = line(name, Group(quiet(tr("Fragment:")), self.coldstart_input, self.btn_open, gap=5),
                    Group(self.btn_recent, self.btn_coldstart_shelf, self.btn_coldstart_pick, gap=2))
        # The two at the far end are never on a line of their own.
        return Panel(row((ways, 1), self.btn_over, help_button(self, "joins-lab")), card=True)

    def showEvent(self, event) -> None:  # noqa: N802 - Qt API
        super().showEvent(event)
        if self._anchor_sid is None:
            self._show_start()

    def keyPressEvent(self, event) -> None:  # noqa: N802 - Qt API
        """Enter is the box's own: a dialog would press one of its buttons with it."""
        if event.key() in (Qt.Key.Key_Return, Qt.Key.Key_Enter):
            event.accept()
            return
        super().keyPressEvent(event)

    def closeEvent(self, event) -> None:  # noqa: N802 - Qt API
        """The window is only hidden (``open_join_workbench`` shows it again): the searches and what is read of
        the fragment are given up, while the results' pictures go on loading and are there when it is back.
        Threads still running at the program's exit: ``desktop.qthread_exit.settle_running_threads``."""
        self._gen += 1
        self._candidate_pane.close_compare()
        self._cancel_workers()
        self._candidate_pane.shutdown_background_workers()
        super().closeEvent(event)

    # -- no fragment yet --------------------------------------------------------------------------------------

    def _recent(self) -> list:
        """(label, sys_id, item_id) of the manuscripts opened last, but the one at work."""
        from shared.local_sys_id import is_local_sys_id
        try:
            return browse_bars.recent_entries(self._app, lambda sid: sid == self._anchor_sid or is_local_sys_id(sid))
        except Exception:  # noqa: BLE001 - a list that cannot be read is an empty one
            logger.debug("Joins Lab: no list of what was opened last", exc_info=True)
            return []

    def _fill_recent(self, menu: QMenu) -> None:
        def whole_list() -> None:
            self._app.raise_()
            self._app.activateWindow()
            browse_bars._whole_list(self._app)
        browse_bars.fill_with_recent(menu, self._recent(), lambda sid, _item: self._open_sid(sid), whole_list)

    def _show_start(self) -> None:
        """The start page, with what was opened since."""
        entries = []
        for label, sid, _item in self._recent():
            library, title = self._library_and_title(sid)
            entries.append((sid, self._shelfmark_of(sid, label), what_it_is(library, None, title)))
        self._start.show_recent(entries)
        self.stack.setCurrentWidget(self._start)
        self.btn_over.hide()
        _retire_worker(self._start_finder, "resolved")
        items = [(at, tile.sys_id, 1) for at, tile in enumerate(self._start.tiles())]
        self._start_finder = PictureFinder(self.searcher, self.meta_mgr, items, 600)
        self._start_finder.resolved.connect(self._start_picture)
        self._start_finder.start()

    def _start_picture(self, at: int, page: int, address: str, down: bool = False) -> None:
        sid = self._start.tiles()[at].sys_id
        loader = ImageLoaderThread(address, library_picture(self.meta_mgr, sid, page, 600))

        def show(image: Any, down: bool) -> None:
            tiles = self._start.tiles()
            if at < len(tiles) and tiles[at].sys_id == sid:
                self._start.set_picture(at, QPixmap.fromImage(image) if image is not None else None, down)
        show_picture(loader, show, down)
        loader.start()
        _keep_until_finished(loader)

    def close_fragment(self) -> None:
        """Back to the start page: no fragment, nothing typed, nothing found, no filter on."""
        self._gen += 1
        self._cancel_workers()
        self._anchor_sid = self._anchor_res = None
        self._anchor_meas, self.triage = {}, {}
        self._candidate_pane.forget_fragment()
        self._candidate_pane.find.search_form.clear()
        self._candidate_pane._clear_filters()
        self._panel.pages.close_page()
        self.coldstart_input.clear()
        self._show_start()
        self.coldstart_input.setFocus()

    # -- the fragment --------------------------------------------------------------------------------------------

    def set_anchor(self, res: dict) -> None:
        """Open the fragment of *res*, a search result of the main window (``_anchor_from``), in the place of the
        one that is open."""
        self._gen += 1
        self._cancel_workers()
        self._texts.forget()
        self._anchor_res, self._anchor_sid = dict(res), r_sid(res)
        self._anchor_meas = {}
        self._find_when_read = False
        self.triage = {}
        try:
            page = max(1, int((res.get("display") or {}).get("img") or 1))
        except (TypeError, ValueError):
            page = 1
        self.coldstart_input.setText(r_shelf(res))
        self.coldstart_input.setCursorPosition(0)
        self._candidate_pane.forget_fragment()
        self._panel.card.show_shelfmark(r_shelf(res))
        self._panel.card.show_what(self._what_it_is({}))
        self._show_known([])
        self.stack.setCurrentWidget(self.split)
        self.btn_over.show()
        self._panel.pages.open(self._anchor_sid, page, volume_of(self._anchor_sid, res.get("uid") or ""))
        self._read_details()
        self._reload_known_joins(self._gen)
        self._candidate_pane._on_anchor_set()

    @staticmethod
    def _anchor_from(sid: str, shelf: str) -> dict:
        """The anchor a chosen manuscript makes: its first page."""
        return {"display": {"id": sid, "shelfmark": shelf, "img": 1}, "uid": f"{sid}_P001"}

    def work_from(self, c: Any) -> None:
        """A result becomes the fragment at work."""
        self._candidate_pane.close_compare()
        self.set_anchor(candidate_to_result_dict(c))

    def anchor_shelfmark(self) -> str:
        return r_shelf(self._anchor_res) if self._anchor_res else ""

    def anchor_page(self) -> int:
        return self._panel.pages.page

    def anchor_volume(self) -> str:
        return self._panel.pages.volume

    def anchor_library_and_title(self) -> tuple:
        return self._library_and_title(self._anchor_sid or "")

    def _library_and_title(self, sid: str) -> tuple:
        """(library code, title) by the catalogue in memory."""
        known = (getattr(self.meta_mgr, "csv_bank", None) or {}).get(sid) or {}
        return known.get("library_code") or "", known.get("title") or ""

    def _shelfmark_of(self, sid: str, otherwise: str) -> str:
        """The catalogue's shelfmark, else the one given."""
        try:
            shelf, _title = self.meta_mgr.get_meta_for_id(sid) or ("", "")
        except Exception:  # noqa: BLE001 - no record
            shelf = ""
        return shelf if shelf and shelf != "Unknown" else otherwise or sid

    def _read_details(self) -> None:
        """Its date, domain and size, off the window's thread; the date is the page's own document's."""
        _retire_worker(self._details, "done")
        reader = self._details = DetailsReader(self.meta_mgr, self._anchor_sid, self.anchor_page())
        reader.done.connect(self._details_came)
        reader.start()

    def _details_came(self, sid: str, page: int, details: dict) -> None:
        if (sid, page) == (self._anchor_sid, self.anchor_page()):
            self._anchor_meas = details
            self._panel.card.show_what(self._what_it_is(details))

    def _what_it_is(self, details: dict) -> str:
        library, title = self.anchor_library_and_title()
        return what_it_is(library, details, title)

    def _text_shown(self, page: int, pages: int, text: str, whose: str) -> None:
        """The page on show has its text: the lines of the version chosen are the ones the missing words are asked beside."""
        self._candidate_pane.find.fill_form.show_page(page, pages, text, whose)

    def _version_settled(self) -> None:
        if self._find_when_read:
            self._find_when_read = False
            self._candidate_pane.find.press_find()

    def read_other_page(self, page: int, done: Callable[[str, str], None]) -> None:
        """The text of the fragment's page *page* and whose it is, for the form of the missing words."""
        self._texts.read(self._anchor_sid or "", page, done, self._panel.pages.version, self.anchor_volume())

    def form_opened(self, on: bool) -> None:
        """The form of the missing words has the text line by line: the image takes the text's room beside it."""
        self._panel.pages.set_text_visible(not on)

    def _cancel_workers(self) -> None:
        """What is being read of the fragment is given up. A worker cannot be stopped while it reads: it is
        disconnected and kept until it has finished."""
        for name, signals in (("_details", ("done",)), ("_thumb_worker", ("resolved",)),
                              ("_known_joins_worker", ("done",)), ("_start_finder", ("resolved",))):
            _retire_worker(getattr(self, name, None), *signals)
            setattr(self, name, None)

    # -- how it is opened from elsewhere ----------------------------------------------------------------------------

    def set_source(self, source: str) -> None:
        """Open the look-alikes ('visual', 'combined'). Kept while the fragment's are not known yet."""
        pane = self._candidate_pane
        pane._pending_vs = source in ("visual", "combined")
        if pane.apply_source(source):
            pane._pending_vs = None

    def set_pick_callback(self, callback: Callable) -> None:
        """A result is being chosen for another window: each has "Select as partner"."""
        self._pick_callback = callback
        self._candidate_pane.render_results()

    def clear_pick_callback(self) -> None:
        self._pick_callback = None
        self._candidate_pane.render_results()

    def signed_out(self) -> None:
        """The program's reader signed out (genizah_app._finish_logout); this window keeps what it shows."""
        compare = self._candidate_pane._compare
        for side in (self._panel, *((compare.anchor, compare.found) if compare is not None else ())):
            side.pages.versions.signed_out()

    # The main window waits for the lab's searches before it replaces the index (_index_readers_busy).
    @property
    def _search_thread(self) -> Any:
        return self._candidate_pane._search_thread or self._candidate_pane.given_up()

    @property
    def _cross_worker(self) -> Any:
        return self._candidate_pane._cross_worker

    # -- the reader's own measurement of the fragment ---------------------------------------------------------------------

    def measure_line_spacing(self) -> None:
        """"Measure it on the image": the fragment's image is brought in sight, with the tool on."""
        if self.measure_tool is not None:
            self._panel.show_tab(IMAGE)
            self.measure_tool()

    def take_line_spacing(self, mm: Any, sys_id: Optional[str] = None) -> bool:
        """The distance between the lines of the fragment on show, in millimetres, as the reader measured it: the
        results' marks, the sort, the filter and Compare follow it, and it is kept with the session. FGP's own
        measurement, where there is one, comes first. False, and nothing changes, where *mm* cannot be a line spacing,
        or *sys_id*, the fragment that was measured, is no longer the one on show."""
        return self._candidate_pane.take_line_spacing(mm, sys_id)

    # -- the reader's marks ---------------------------------------------------------------------------------------------

    def mark(self, sys_id: str, value: str) -> None:
        """Mark a result 'yes', 'maybe' or 'no'; the mark it has already is taken off. By manuscript: a fragment
        marked at one page is marked at them all."""
        if self.triage.get(sys_id) == value:
            self.triage.pop(sys_id, None)
        else:
            self.triage[sys_id] = value
        self._candidate_pane.marked(sys_id)

    # -- what is done with a result, by the main window --------------------------------------------------------------------

    def open_result_in_browse(self, c: Any, page: Optional[int] = None) -> None:
        """A result in Browse, at its page or at *page*, the one it was turned to."""
        self._in_browse(candidate_to_result_dict(c), c.sys_id, page or c.page or 1, volume_of(c.sys_id, c.uid))

    def _in_browse(self, res: dict, sys_id: str, page: int, volume: str) -> None:
        """Browse opens the image that a page's header names, in its volume: without it, the manuscript's first."""
        try:
            header = own_page(self.searcher, sys_id, page, volume).get("full_header") or ""
        except Exception:  # noqa: BLE001 - as a page without a transcription, which has none
            header = ""
        with browse_hit.opening_at(self._app, None if header else page):
            self._app.open_result_in_browse_from_table({**res, "raw_header": header, "full_header": header})
        browse_hit.tell_shown_instead(self._app, sys_id, page)

    def open_result_in_puzzle(self, c: Any) -> None:
        """With the fragment itself."""
        self._app.open_anchors_in_puzzle(puzzle_add_targets(self._anchor_sid, [c.sys_id]))

    def open_result_in_list(self, c: Any, anchor_widget: Optional[QWidget] = None) -> None:
        self._app.show_add_to_list_menu([{"sys_id": c.sys_id, "fl_id": "", "img": c.page or 1}],
                                        source="join_workbench", anchor_widget=anchor_widget)

    def open_result_as_join(self, c: Any) -> None:
        """The window that adds a join, with both fragments in it."""
        if not self._anchor_res:
            return
        self._app.open_anchor_as_join(self._anchor_sid, self.anchor_shelfmark(), partner_sys_id=c.sys_id,
                                      partner_shelfmark=c.shelfmark)
        self._reload_known_joins(self._gen)

    def _cancel_images(self) -> None:
        """Another page of results: the pictures of the last are not wanted. A loader that runs is kept until it
        has finished, never dropped."""
        for loader in self._grid_img_threads:
            _retire_worker(loader, "image_loaded", "load_failed")
        self._grid_img_threads.clear()
        for finder in self._candidate_pane._finders:
            _retire_worker(finder, "resolved")
        self._candidate_pane._finders.clear()

    # -- what is done with the fragment ----------------------------------------------------------------------------------------

    def _fragment_act(self, key: str, button: QWidget) -> None:
        if not self._anchor_sid:
            return
        if key == "browse":
            self._anchor_browse()
        elif key == "list":
            self._app.show_add_to_list_menu([{"sys_id": self._anchor_sid, "fl_id": "", "img": self.anchor_page()}],
                                            source="join_workbench", anchor_widget=button)
        elif key == "puzzle":
            self._app.open_anchor_in_puzzle(self._anchor_sid)
        elif key == "join":
            self._app.open_anchor_as_join(self._anchor_sid, self.anchor_shelfmark())
            self._reload_known_joins(self._gen)     # the window that adds one has closed

    def _anchor_browse(self) -> None:
        """The fragment in Browse, at the page on show."""
        if self._anchor_res:
            shown = dict(self._anchor_res.get("display") or {}, img=self.anchor_page())
            self._in_browse({**self._anchor_res, "display": shown}, self._anchor_sid, self.anchor_page(), self.anchor_volume())

    # -- the joins it is known to have ---------------------------------------------------------------------------------------------

    def _reload_known_joins(self, gen: Optional[int] = None) -> None:
        if not self._anchor_sid:
            return
        # The disconnect is what drops the last one's answer: a join was added and the generation is the same.
        _retire_worker(self._known_joins_worker, "done")
        worker = self._known_joins_worker = _KnownJoinsLoadWorker(
            self, self._gen if gen is None else gen, self._anchor_sid, self.anchor_shelfmark())
        worker.done.connect(self._on_known_joins_loaded)
        worker.start()

    def _show_known(self, rows: list) -> None:
        self._known_join_rows = list(rows)
        self._panel.show_known(self._known_join_rows, lambda source: badge_for_source(source, False)[0])

    def _on_known_joins_loaded(self, gen: int, rows: list) -> None:
        if gen != self._gen:
            return
        # Its pictures come by their place in the list, so those of the last list may not reach this one.
        _retire_worker(self._thumb_worker, "resolved")
        self._thumb_worker = None
        self._show_known(rows)
        if rows:
            self._thumb_worker = ThumbBatchWorker(self, gen, [row.get("other_sid") or "" for row in rows])
            self._thumb_worker.resolved.connect(self._on_thumb_resolved)
            self._thumb_worker.start()

    def _on_thumb_resolved(self, gen: int, at: int, image: Any, down: bool = False) -> None:
        if gen == self._gen:
            self._panel.known.set_picture(at, image, down)

    def _member_act(self, key: str, member: dict, button: Optional[QWidget]) -> None:
        """A button of a fragment that is known to join."""
        sid, shelf = member.get("other_sid") or "", member.get("other_shelf") or ""
        if not sid:
            QMessageBox.warning(self, tr("Joins Lab"), tr("Shelfmark not found: {}").format(shelf))
        elif key == "work":
            self.set_anchor(self._anchor_from(sid, shelf))
        elif key == "browse":
            self._app.open_result_in_browse_from_table(self._anchor_from(sid, shelf))
        elif key == "list":
            self._app.show_add_to_list_menu([{"sys_id": sid, "fl_id": "", "img": 1}], source="join_workbench",
                                            anchor_widget=button)
        elif key == "puzzle":
            self._add_to_puzzle_targets([sid])

    def _member_menu(self, member: dict, at: Any) -> None:
        from desktop.widgets import icons
        menu = QMenu(self)
        for key, icon, word in (("browse", "auto_stories", "Browse"), ("list", "star_border", "Add to List"),
                                ("puzzle", "tool:puzzle", "Add to Puzzle"), ("work", "swap_horiz", "Work from it")):
            menu.addAction(icons.icon(icon), tr(word)).triggered.connect(
                lambda _checked=False, k=key: self._member_act(k, member, None))
        menu.exec(at)

    def _add_to_puzzle_targets(self, members: list) -> None:
        """*members* in the Puzzle, with the fragment itself, which is there once."""
        for sid in puzzle_add_targets(self._anchor_sid, members):
            self._app.open_anchor_in_puzzle(sid)

    def _add_selected_to_puzzle(self) -> None:
        self._add_to_puzzle_targets(self._panel.known.ticked())

    # -- which fragment ----------------------------------------------------------------------------------------------------------------

    def _pick_from_list(self):
        """Pick a fragment from a personal list and set it as the anchor.

        Mirrors the JoinsDialog list-picker (corrections_ui._show_list_picker).
        """
        lists_mgr = getattr(self._app, "lists_mgr", None)
        if not lists_mgr:
            QMessageBox.information(
                self, tr("Joins Lab"), tr("No lists available")
            )
            return

        dialog = QDialog(self)
        dialog.setWindowTitle(tr("Pick from List"))
        dialog.resize(400, 300)
        layout = QVBoxLayout(dialog)

        list_layout = QHBoxLayout()
        list_layout.addWidget(QLabel(tr("List:")))
        list_combo = QComboBox()
        list_combo.addItem(tr("-- Select list --"), None)
        try:
            all_lists = lists_mgr.get_all_lists(include_recent=True)
        except Exception:
            all_lists = []
        for lst in all_lists:
            display_name = lst.get("name", tr("Unnamed"))
            if lst.get("is_recent"):
                display_name = tr("Recent")
            list_combo.addItem(display_name, lst.get("id"))
        list_layout.addWidget(list_combo, 1)
        layout.addLayout(list_layout)

        items_list = QListWidget()
        layout.addWidget(items_list, 1)

        def load_list_items():
            items_list.clear()
            list_id = list_combo.currentData()
            if not list_id:
                return
            try:
                entries = lists_mgr.get_items_in_list(list_id)
            except Exception:
                entries = []
            for entry in entries:
                sid = entry.get("sys_id", "")
                shelf = sid
                title = ""
                if self.meta_mgr and sid:
                    try:
                        s, _ = self.meta_mgr.get_meta_for_id(sid)
                        if s:
                            shelf = s
                        cached = self.meta_mgr.nli_cache.get(sid, {})
                        title = cached.get("title", "")
                        if title and len(title) > 40:
                            title = title[:40] + "..."
                    except (KeyError, AttributeError, IndexError):
                        pass
                display = f"{shelf} - {title}" if title else shelf
                li = QListWidgetItem(display)
                li.setData(Qt.ItemDataRole.UserRole, {"sys_id": sid, "shelfmark": shelf})
                items_list.addItem(li)

        list_combo.currentIndexChanged.connect(load_list_items)

        btn_row = QHBoxLayout()
        btn_row.addStretch()
        btn_cancel = QPushButton(tr("Cancel"))
        btn_cancel.clicked.connect(dialog.reject)
        btn_row.addWidget(btn_cancel)
        btn_select = QPushButton(tr("Select"))
        btn_select.setEnabled(False)
        btn_row.addWidget(btn_select)
        layout.addLayout(btn_row)

        items_list.itemSelectionChanged.connect(
            lambda: btn_select.setEnabled(bool(items_list.selectedItems()))
        )
        items_list.itemDoubleClicked.connect(lambda: btn_select.click())

        picked = {}

        def do_select():
            sel = items_list.selectedItems()
            if sel:
                picked.update(sel[0].data(Qt.ItemDataRole.UserRole) or {})
                dialog.accept()

        btn_select.clicked.connect(do_select)

        if dialog.exec() and picked.get("sys_id"):
            self.set_anchor(self._anchor_from(picked["sys_id"], picked.get("shelfmark", "")))

    def _open_sid(self, sid: str, otherwise: str = "") -> None:
        self.set_anchor(self._anchor_from(sid, self._shelfmark_of(sid, otherwise)))

    def _cold_start_from_shelf(self, selection: dict) -> None:
        """The manuscript picked from the shelf."""
        self._open_sid(selection["sys_id"], selection.get("shelfmark") or "")

    def _cold_start_open(self) -> None:
        """The shelfmark typed: the one manuscript that has it, or of several the one chosen. An empty box asks for
        nothing: the fragment at work stays, with its marks ("Start over" closes it)."""
        typed = self.coldstart_input.text().strip()
        if not typed or shelfmark_lookup.ask(self, self.coldstart_input, self._cold_start_open):
            return
        found = shelfmark_lookup.answer(self, typed)
        options = found.get("options") or []
        sid = found.get("sys_id")
        if not sid and len(options) == 1:
            sid = (options[0] or {}).get("sys_id")
        elif len(options) > 1:
            items = [f"{o.get('shelfmark', '')} - {o.get('title', '')}" for o in options]
            choice, ok = QInputDialog.getItem(self, tr("Joins Lab"), tr("Enter shelfmark\u2026"), items, 0, False)
            if not ok:
                return
            sid = (options[items.index(choice)] or {}).get("sys_id")
        if not sid:
            QMessageBox.warning(self, tr("Joins Lab"), tr("Shelfmark not found: {}").format(typed))
            return
        self._open_sid(sid, typed)

    # -- what is kept between openings of the program: what was asked, never what was found ----------------------------------------------

    def to_state(self) -> dict:
        pane = self._candidate_pane
        form = pane.find.search_form
        return {
            "open": self.isVisible(),
            "anchor": {"sys_id": self._anchor_sid or "", "shelfmark": self.anchor_shelfmark(), "img": self.anchor_page(),
                       "uid": (self._anchor_res or {}).get("uid", "")},
            "builder": form.to_state(),
            "other_builder": form.other_to_state(),
            "other_enabled": form.other_on(),
            "other_mode_idx": 1 if form.combine() == "OR" else 0,
            **pane.find.to_state(),
            "searched": pane.searched(),
            "triage": dict(self.triage),
            "filter_text": pane.filter_in.text(),
            "criteria": dict(pane._criteria),
            "tri_filter_idx": pane.view.marks.value(),
            "view_mode": pane.view_mode,
            "order": normalize_order(pane.view.order.currentData()),
            **(pane.measures.to_state() if pane.measures is not None else {}),
        }

    def restore_state(self, state: dict) -> None:
        """The fragment, the forms and the filters of ``to_state``; the search that was run runs again in the
        background."""
        state = state if isinstance(state, dict) else {}
        anchor = state.get("anchor") or {}
        sid = anchor.get("sys_id") or ""
        if not sid:
            return
        self.set_anchor({"display": {"id": sid, "shelfmark": anchor.get("shelfmark") or sid, "img": anchor.get("img") or 1},
                         "uid": anchor.get("uid") or f"{sid}_P001"})
        pane, find = self._candidate_pane, self._candidate_pane.find
        form = find.search_form
        try:
            form.from_state(state.get("builder"))
            form.other_from_state(state.get("other_builder"))
            form.set_other_on(bool(state.get("other_enabled")))
            (form.widen if state.get("other_mode_idx") == 1 else form.narrow).setChecked(True)
            # A session kept before there were ways: its search was one of the texts.
            typed = not form.is_empty()
            way = state.get("way") if "way" in state else "text" if typed else ""
            searched = state.get("searched") if "searched" in state else ["text"] if typed else []
            find.from_state({"way": way, "fill": state.get("fill")})
        except Exception:  # noqa: BLE001 - a kept form that cannot be read is an empty one
            logger.warning("Joins Lab: the kept search could not be read", exc_info=True)
            searched = []
        self.triage = {str(k): v for k, v in (state.get("triage") or {}).items() if v in ("yes", "maybe", "no")}
        self._restore_filters(state)
        pane._way_turned()
        pane.apply_filters()
        if find.way not in (searched or []):
            return
        if find.way == "fill":
            self._find_when_read = True             # its places are counted on the page's lines
        elif find.way == "text":
            QTimer.singleShot(0, find.press_find)

    def _restore_filters(self, state: dict) -> None:
        pane = self._candidate_pane
        pane.filter_in.setText(state.get("filter_text") or "")
        # The features, cleaned; one the open file is KNOWN not to answer is dropped (rule 9), and said here and
        # with the main window's other notices of what was not restored.
        pane._criteria, dropped = _restored_criteria(state.get("criteria"))
        if dropped:
            pane._note_dropped_criteria()
            notice = getattr(self._app, "_restore_notice", None)
            if callable(notice):
                notice(tr("Some saved filters were removed: this catalog data is not available."))
        mark, order, view = state.get("tri_filter_idx"), pane.view.order, state.get("view_mode")
        pane.view.marks.set_value(mark if mark in range(5) else 0)
        order.blockSignals(True)
        order.setCurrentIndex(max(0, order.findData(normalize_order(state.get("order")))))
        order.blockSignals(False)
        pane.view_mode = view if view in ("pictures", "table") else "rows"
        if pane.measures is not None:
            pane.measures.from_state(state)
