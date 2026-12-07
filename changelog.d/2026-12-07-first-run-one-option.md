## [Unreleased] -- The first-run window as one option, and the research data from a folder or zip file (desktop, branch `claude/first-run-one-option-1796647199`)

From the owner's review of the first-run mockups (2026-12-07).

- **One option instead of two ways.** The first-run window lists what is missing in one panel:
  - **Indexes:** the search index, ticked, and the **MiDRASH transcriptions file** under it,
    unticked.
    - The file's line says it is not needed while the index is downloaded.
    - Leave the index out (a slow connection) and the line is highlighted as recommended: the index
      is then built on this computer from that file, after the download.
    - A note says so.
  - **Research data:** the databases under one tickbox, with **choose one by one** on the same
    line.
  - The panel's last line gives the download and the size on disk, with an index built here
    counted.
  - With nothing to download, the button is **Build from Transcriptions.txt**.
- **No internet on this computer?** opens a page in the same window:
  - where the offline data is, three steps, and a tip (put the files beside the installer);
  - **Choose the folder...** or **Choose a zip file...**, and **Back**.
  - A folder gives the pack files in it (or one level down). A zip of that folder is unpacked
    beside the data first, after a disk check, and removed when the window closes; the uninstaller
    removes a copy left behind.
- **The Data Manager's button** is **From a folder or zip file...**, with **A folder...** and
  **A zip file...**. The offline files' README and Help say the same.
- **The window fits its content after every change**, deep in the panel too: each layout's measure
  is dropped before the fit, and a layout change asks for another fit only when the height no
  longer fits, so the window is still while idle.
- The new Hebrew texts address the reader in the plural throughout.
