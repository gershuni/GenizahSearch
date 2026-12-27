## P3 community: On the website, Mine leaves out the reader's own items once 500 newer ones have been added
Where: `web/pages/community.py::_Front`, `web/community_feed.py::read`
Opened: 2026-12-25

The Community page reads the newest 500 rows of each table once for all visitors
(`shared/community.py::MOST_ROWS`), and Mine is that visitor's part of them. When others have
added 500 newer corrections, notes, joins or posts, a reader's older ones are no longer in Mine,
nor in its number. They stay at their own addresses. Found by reading the code while the same was fixed in the
desktop's Community tab; every table is far below 500 rows today.

Fix sketch: the desktop passes the account to `read_rows(reader=...)`, which asks for its own rows
where a table came back full. The website keeps one read for everybody, so it needs a read of its
own for the reader, beside the notices'.
