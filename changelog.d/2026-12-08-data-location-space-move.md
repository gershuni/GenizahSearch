## [Unreleased] -- "Not enough disk space" can move the data to another drive (desktop, branch `claude/data-location-d2`)

When there is not enough room on the drive that holds the research data, these messages now say
the data can go to a drive with more room, name the drive with the most free space, and offer
**Move the data to another drive...**, which asks for the move as Settings does:

- the letter-level index's build, and My Library's;
- the search index's rebuild, when it would have to be rebuilt in place (both the offer at the
  start and the confirmation before a build).

The button is offered only when the program can move its data (not with `GENIZAH_INDEX_DIR` or in
a portable copy) and the folder that lacks room moves with the data.
