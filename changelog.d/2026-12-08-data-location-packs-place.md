## [Unreleased] -- Pack files copied by Setup ask where to keep the research data first (desktop, branch `claude/data-location-d3b`)

On a computer that never goes online, Setup copies the offline data pack beside the program, and
the program installed it at its first start without asking. It now first shows where the research
data will be kept, with its drive's free space:

- **Install here** installs the pack there, as before;
- **Change...** asks where to keep the data instead and restarts the program, which moves it there;
  the pack installs at the next start;
- **Later** installs nothing now.

It asks once: after the place was chosen here, or in the first-run window, pack files install
without asking. It does not ask when the program cannot move its data (with `GENIZAH_INDEX_DIR`
or a portable copy).
