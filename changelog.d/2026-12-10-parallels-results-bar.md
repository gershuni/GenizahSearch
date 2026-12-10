## [Unreleased] -- Parallels Search: the results bar on Browse, by match and by shelfmark (web, branch `claude/sleepy-planck-msiri7`)

A manuscript opened in Browse from Parallels Search now shows the bar a Search result shows,
with two pairs of arrows, as the desktop's result viewer has: previous / next match, and
previous / next shelfmark (to the next manuscript's first match). The count reads "Result 4
of 52 · Shelfmark 2 of 26" and opens the list: each shelfmark once, as a heading with its
title and number of matches that opens its first match, and its matches under it, the
current one marked. The list holds every match in the order the result cards show; excluded
and filtered manuscripts are not in it. A match's Browse button opens Browse at that match's
place in the list, the shelfmark link at its best match (`web/pages/parallels.py::keep_parallels_trail`,
`trail_url`). In `web/components/results_trail.py` a list now knows the page it came from
(`source`, `SOURCES`: the bar names Parallels Search and its way back leads to `/parallels`,
which restores the tab's last parallels search) and a result its manuscript (`TrailItem.group`,
`group_starts`, `group_step`); Search's list has no groups and is unchanged.
