## [Unreleased] -- A warning before a download replaces a search index built on this computer (desktop, branch `claude/repair-warning-1796652040`)

- **Repair no longer replaces a self-built index without asking.** A search index built on the
  computer also holds the older V0.7 transcriptions when `AllGenizah_OLD.txt` sits beside the
  program; the published index has the V0.8 transcriptions only. The Data Manager still offers
  Repair on such an index, but clicking it now asks first, with *Keep the one built here* the
  default:
  - built with the V0.7 transcriptions: the V0.7 pages would no longer be found, until the index
    is built here again;
  - no build record (an older build): it may hold them;
  - V0.8 only: the downloaded index will replace it.
- The same question comes when a repair of the index is ticked in the window that installs from a
  folder or zip file; keeping it unticks the row.
- The index's row says when it was built with the V0.7 transcriptions.
- `shared/data_catalog.py`: `DiskState.built_from`, `replacing_built_index`;
  `desktop/data_manager.py::confirm_replace_index`.
