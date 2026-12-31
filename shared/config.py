"""Config class extracted from genizah_core.py (v8.3.0 decomposition).

A leaf module: it imports only the standard library and shared/data_location.py (itself
stdlib-only), never genizah_core. Both the web process and the desktop app import Config
from here directly (web and desktop via the genizah_core.py permanent facade, shared/
modules directly from shared.config).
"""
import os
import sys

from shared import data_location


# ==============================================================================
#  CONFIG CLASS (EXE Compatible)
# ==============================================================================
class Config:
    """Static paths and limits used by the application and by bundled binaries."""

    def _pick_writable_dir(primary: str, fallback: str) -> str:
        """
        Prefer primary; if we cannot create/write there, use fallback.
        Returns a directory path that is guaranteed (best-effort) to exist and be writable.
        """
        # Try primary
        try:
            os.makedirs(primary, exist_ok=True)
            test_path = os.path.join(primary, ".__write_test__")
            with open(test_path, "w", encoding="utf-8") as f:
                f.write("ok")
            os.remove(test_path)
            return primary
        except Exception:
            pass  # Best-effort path resolution; falls through to next candidate

        # Fallback. If it cannot be made either, importing Config still must not fail: a report
        # written there later says why.
        try:
            os.makedirs(fallback, exist_ok=True)
        except OSError:
            pass
        return fallback

    def _get_documents_dir() -> str:
        """Best-effort Documents directory (Windows-aware), falling back to home."""
        documents_dir = None
        try:
            import ctypes.wintypes

            CSIDL_PERSONAL = 5  # My Documents
            buf = ctypes.create_unicode_buffer(ctypes.wintypes.MAX_PATH)
            ctypes.windll.shell32.SHGetFolderPathW(None, CSIDL_PERSONAL, None, 0, buf)
            if buf.value:
                documents_dir = buf.value
        except Exception:
            pass  # Best-effort path resolution; falls through to next candidate

        if not documents_dir or not os.path.isdir(documents_dir):
            for folder_name in ["Documents", "My Documents"]:
                candidate = os.path.join(os.path.expanduser("~"), folder_name)
                if os.path.isdir(candidate):
                    documents_dir = candidate
                    break

        return documents_dir if documents_dir and os.path.isdir(documents_dir) else os.path.expanduser("~")

    # 1. Determine Base Paths
    if getattr(sys, "frozen", False):
        BASE_DIR = os.path.dirname(sys.executable)
        _cand = os.path.join(BASE_DIR, "_internal")
        INTERNAL_DIR = _cand if os.path.isdir(_cand) else getattr(sys, "_MEIPASS", BASE_DIR)
    else:
        BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        INTERNAL_DIR = BASE_DIR

    # 2. User Data Directory (Index, Caches), first: every other data path follows it.
    # In this order: GENIZAH_INDEX_DIR, the portable folder beside the program, the data folder
    # the pointer names (only in the desktop program, which enables it: shared/data_location.py),
    # the legacy folder, %LOCALAPPDATA%\GenizahSearchPro\Index.
    _PORTABLE_INDEX_PATH = os.path.join(BASE_DIR, "Genizah_Index")
    _LEGACY_PATH = os.path.join(os.path.expanduser("~"), "Genizah_Tantivy_Index")
    # GENIZAH_INDEX_DIR names the folder outright, ahead of the others. build_index.py
    # --index-dir sets it before importing anything, so the log files opened at import go
    # into that folder, and neither <repo>/Genizah_Index nor the live folder is created or
    # written (docs/guides/ENV_VARS.md).
    _OVERRIDE_PATH = os.getenv("GENIZAH_INDEX_DIR", "").strip()
    if _OVERRIDE_PATH or os.path.exists(_PORTABLE_INDEX_PATH):
        # The folder is decided here, and with it every data path: no pointer is followed in
        # this process. A portable copy never reads data from another drive, nor asks for one.
        data_location.disable_pointer()
    _APPDATA_PATH = data_location.index_dir()
    # Whether the data folder may be used. Anything but OK (a missing drive, a folder without
    # this data set's marker, a pointer that cannot be read, a move not finished) means nothing
    # under it is created, opened or read until the start gate has dealt with it, and importing
    # Config raises nothing. With no pointer it is OK, as before.
    DATA_LOCATION_STATE = data_location.state()

    # INDEX_DIR_SOURCE says which of them decided it: Settings names the folder and the reason
    # when it is not <root>\Index (desktop/data_location_box.py).
    if _OVERRIDE_PATH:
        INDEX_DIR, INDEX_DIR_SOURCE = os.path.abspath(_OVERRIDE_PATH), "GENIZAH_INDEX_DIR"
    elif os.path.exists(_PORTABLE_INDEX_PATH):
        INDEX_DIR, INDEX_DIR_SOURCE = _PORTABLE_INDEX_PATH, "portable"
    elif data_location.active_pointer() is not None:
        INDEX_DIR, INDEX_DIR_SOURCE = _APPDATA_PATH, "pointer"
    elif os.path.exists(_LEGACY_PATH) and not os.path.exists(_APPDATA_PATH):
        INDEX_DIR, INDEX_DIR_SOURCE = _LEGACY_PATH, "legacy"
    else:
        INDEX_DIR, INDEX_DIR_SOURCE = _APPDATA_PATH, "default"

    # Ensure the directory is created
    if DATA_LOCATION_STATE == data_location.OK:
        try:
            os.makedirs(INDEX_DIR, exist_ok=True)
        except Exception:
            if _OVERRIDE_PATH:
                raise  # A folder named outright is never swapped for the one beside the code.
            # Nor is the folder the pointer names: the data would be split in two.
            if data_location.active_pointer() is None:
                # Registry/env path failed; fall back to portable index location
                INDEX_DIR, INDEX_DIR_SOURCE = _PORTABLE_INDEX_PATH, "portable"
                os.makedirs(INDEX_DIR, exist_ok=True)

    # 3. External Files (Must be placed NEXT to the EXE by the user)
    FILE_V8 = os.path.join(BASE_DIR, "Transcriptions.txt")
    FILE_V7 = os.path.join(BASE_DIR, "AllGenizah_OLD.txt")
    # The copy the desktop's Data Manager downloads (shared/data_catalog.py) when none is next
    # to the app: the local build of the search index reads it from there.
    DOWNLOADED_CORPUS = data_location.data_path("corpus", "Transcriptions.txt")
    if (DATA_LOCATION_STATE == data_location.OK and not os.path.exists(FILE_V8)
            and os.path.exists(DOWNLOADED_CORPUS)):
        FILE_V8 = DOWNLOADED_CORPUS

    # 4. Output folders: always use Documents\GenizahSearchPro\Reports. Before the start gate,
    # with the data folder not OK, nothing is created or tried: the folder is made when a report
    # is first written.
    _DOCUMENTS_REPORTS = os.path.join(_get_documents_dir(), "GenizahSearchPro", "Reports")
    if DATA_LOCATION_STATE == data_location.OK:
        REPORTS_DIR = _pick_writable_dir(_DOCUMENTS_REPORTS, os.path.join(INDEX_DIR, "Reports"))
    else:
        REPORTS_DIR = _DOCUMENTS_REPORTS

    IMAGE_CACHE_DIR = os.path.join(INDEX_DIR, "images_cache")

    # 5. Generated Files (Logs, Configs, Caches - inside Index Dir)
    CACHE_META = os.path.join(INDEX_DIR, "metadata_cache.pkl")
    CACHE_NLI = os.path.join(INDEX_DIR, "nli_cache.pkl")
    CONFIG_FILE = os.path.join(INDEX_DIR, "config.pkl")
    SESSION_FILE = os.path.join(INDEX_DIR, "session.json")
    LANGUAGE_FILE = os.path.join(INDEX_DIR, "lang.pkl")
    BROWSE_MAP = os.path.join(INDEX_DIR, "browse_map.pkl")
    LOG_FILE = os.path.join(INDEX_DIR, "genizah.log")

    # Lab Mode Paths
    LAB_DIR = os.path.join(INDEX_DIR, "lab")
    LAB_INDEX_DIR = os.path.join(INDEX_DIR, "lab_index")
    PASSAGE_INDEX_DIR = os.path.join(INDEX_DIR, "passage_index")
    LAB_CONFIG_FILE = os.path.join(LAB_DIR, "lab_config.json")
    LAB_WEIGHTS_FILE = os.path.join(LAB_DIR, "lab_weights.json")
    LAB_LOG_FILE = os.path.join(LAB_DIR, "lab_genizah.log")

    # My Library side-indexes (co-located with INDEX_DIR for
    # portable-mode inheritance).
    LOCAL_INDEX_DIR = os.path.join(INDEX_DIR, "LocalIndex")
    LOCAL_LAB_INDEX_DIR = os.path.join(INDEX_DIR, "LocalLabIndex")
    # The My Library letter-level index. Its own directory, never inside
    # LocalIndex: it is built FROM the LOCAL sidecar, read-only, and the two
    # are replaced on independent schedules.
    LOCAL_PASSAGE_INDEX_DIR = os.path.join(INDEX_DIR, "passage_index_local")

    # 6. Bundled Internal Resources (Packaged inside the EXE/_internal)
    LIBRARIES_CSV = os.path.join(INTERNAL_DIR, "libraries.csv")
    OXFORD_DB = os.path.join(INTERNAL_DIR, "oxford_full_db.json")
    HELP_FILE = os.path.join(INTERNAL_DIR, "Help.html")

    # Settings
    SEARCH_LIMIT = 50000
    # Responsa reads up to this many page candidates: a true * scores every
    # match alike, so a cut at 50,000 kept an arbitrary part (*נים *לים has about
    # 100,000 candidate pages). The whole-manuscript documents and the seams each
    # read up to SEARCH_LIMIT of their own. Beyond it the search says "N+".
    RESPONSA_PAGE_LIMIT = 150_000
    # A Responsa query with a star reads the whole-manuscript documents for its matches
    # across pages only when at most this many hold its words; more, and those matches
    # are not searched and the list says "N+". Under a broad
    # star they would be billions of characters, past the website's time limit.
    RESPONSA_STAR_AGGREGATE_LIMIT = 2_000
    # Composition Search, chunk method, with COMPOSITION_PHRASE_CANDIDATES_ENABLED
    # (shared/composition_phrase.py): the documents one chunk may read among its page
    # candidates -- at least two per page of max_freq + 1 (a page's V0.8 and V0.7 copies),
    # so the frequency filter can decide at any setting, and never more than the cap --
    # and the whole-manuscript / part documents it may read for matches across a page
    # break. A chunk left undecided by either keeps its pages and marks the run "N+".
    COMPOSITION_CHUNK_READ_BUDGET = 2_000
    COMPOSITION_CHUNK_READ_CAP = 10_000
    COMPOSITION_CROSSING_READ_BUDGET = 200
    # A website search (and an API background job) stops after this many seconds
    # and returns what it had checked, marked "N+": the
    # website has one search worker, and a stuck search would hold every other
    # visitor's search behind it. The desktop has no limit.
    WEB_SEARCH_TIME_LIMIT = 180
    VARIANT_GEN_LIMIT = 8000
    REGEX_VARIANTS_LIMIT = 8000
    WORD_TOKEN_PATTERN = r"[\w֐-׿\']+"
    # A word a query's gap may pass over: never the break of a reading's search text
    # (shared/new_readings.py::BREAK_WORD), nor what stands for a piece taken out of a page
    # (shared/text_corrections.py), or a phrase would be found across a lacuna.
    REMOVED_TEXT_MARK = chr(0x5FF)      # no text has it: the Hebrew block's last code point, unassigned
    NOT_A_BREAK = r"(?!xbreakx\b|\u05ff)"
    GAP_WORD_PATTERN = NOT_A_BREAK + WORD_TOKEN_PATTERN
    # Responsa: the most terms one query's lookup may hold, counted as they are made
    # (shared/responsa_match.py::expand_under_guard). Measured on the local
    # index: 1,200 scored terms 0.6-0.8 s, 4,800 2.9-3.7 s, 9,600 5.5-6.0 s. It was
    # 500 estimated forms, which cut #X#'s 600 (24 prefixes x 25 suffixes).
    MAX_EXPANDED_TERMS = 5000
    # Responsa: the largest check or highlight pattern a query may make. Each bounded
    # word carries its edge classes (about 9 KB; three times inside AND), so a query of
    # many short words made megabytes of pattern within the 1,000-character cap (500
    # words: 12 MB, over 300 MB and 40 s to compile, which nothing interrupts). Measured
    # 0.5 MB compiles in about 1.6 s with re and 2.3 s with regex (both run);
    # the largest real queries make under 0.15 MB (#X# AND #Y#, 1,200 forms). The cap
    # allows about 55 words in a row, 27 bidirectional, 18 under AND.
    MAX_RESPONSA_PATTERN_CHARS = 600_000
    # Responsa: the longest form (a word with its prefixes and suffixes) a query may
    # hold. Its bracket-tolerant lookup is one regex_query, and tantivy-fst refuses
    # one longer than 332 characters on content_search, 141 on content (the same
    # for Hebrew, Latin and digits): past that the lookup lost
    # the form's bracketed spellings, so the query is refused instead.
    MAX_RESPONSA_FORM_CHARS = 120
    NLI_IIIF_BASE = "https://iiif.nli.org.il/IIIFv21"
    USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36"
    HTTP_HEADERS = {"User-Agent": USER_AGENT}

    @staticmethod
    def data_may_be_opened() -> bool:
        """Whether a pickle in the data folder may be opened before the start gate (the language
        and the telemetry consent, read at import): the folder was OK at import and, with a
        pointer, its marker still carries the pointer's ids, read again now. Pickle runs what
        the file holds, so a folder that is no longer this data set's is not read."""
        return (Config.DATA_LOCATION_STATE == data_location.OK
                and data_location.marker_holds(data_location.active_pointer()))

    @staticmethod
    def resource_path(relative_path: str) -> str:
        """Return absolute path to bundled resources."""
        return os.path.join(Config.INTERNAL_DIR, relative_path)

    @staticmethod
    def relocate_index_dir(new_dir: str) -> str:
        """Point INDEX_DIR and every path under it (browse map, caches, side indexes) at
        *new_dir* (created), so a build or a measurement writes nothing into the live
        index folder (build_index.py --index-dir). Returns the absolute *new_dir*."""
        old = Config.INDEX_DIR
        new_dir = os.path.abspath(new_dir)
        os.makedirs(new_dir, exist_ok=True)
        for key, value in list(vars(Config).items()):
            if key.startswith('_') or not isinstance(value, str):
                continue
            if value == old or value.startswith(old + os.sep):
                setattr(Config, key, new_dir + value[len(old):])
        return new_dir

    @staticmethod
    def copy_shelfmark_caches(from_dir: str) -> list:
        """Copy metadata_cache.pkl and nli_cache.pkl from *from_dir* to CACHE_META and
        CACHE_NLI (after relocate_index_dir): the index's shelfmark field is read from
        them, so a build in a new folder matches one in the live folder. Returns the
        files copied; a missing one is skipped."""
        import shutil
        copied = []
        for target in (Config.CACHE_META, Config.CACHE_NLI):
            source = os.path.join(from_dir, os.path.basename(target))
            if os.path.isfile(source) and os.path.abspath(source) != os.path.abspath(target):
                shutil.copyfile(source, target)
                copied.append(source)
        return copied
