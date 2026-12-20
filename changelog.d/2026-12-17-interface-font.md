## [Unreleased] -- The interface font is served by the site (web, branch `claude/lucid-ride-gvsmuj`)

The stylesheet named Inter first and the site never served it, so every reader saw the
interface in whatever their system had: Segoe UI on Windows, the system Hebrew on a Mac, Noto
on Android. The site now serves one font for the interface, Heebo, which has Hebrew and Latin
drawn together.

### Changed

- **`web/static/fonts/heebo/`** holds the variable-weight Hebrew, Latin and extended-Latin
  subsets (57 KB together) with the licence beside them (SIL OFL 1.1, `OFL.txt`). Nothing is
  fetched from another host. Each address carries its file's hash, so a browser and Cloudflare
  may keep it for a year; the text shows at once in the next font of the stack and changes when
  the font arrives (`font-display: swap`).
- **`web/static/common.css`**: the body's stack starts with Heebo. Transcriptions and other
  Hebrew set in an element of its own direction keep the reading stack (David, Frank Ruehl);
  which reading font to serve is a separate decision.
- **The AI strip and the AI page** are set in the interface font. Their `dir` attribute put them
  in the reading font (`web/pages/ai_tools.py::AI_STYLES`).

### Tests

- `tests/test_interface_font.py`: the files and the licence are present, every address in the
  font rules is a file of this site stamped with that file's hash, and the reading stack is
  unchanged.
