## P3 community: The website's post form cannot name an image of a manuscript without a transcription
Where: `web/pages/community_post.py::pages_of`, `web/pages/community_share.py::_count_images`
Opened: 2026-12-25

The form of a question or a finding offers as many images as the index has pages
(`get_browse_page(p_num=1).total_pages`). A manuscript without a transcription has none there, so
the choice of an image is not drawn at all (about 23,000 of 255,700 manuscripts). Where the index
skips an image, its last number is past the number of its pages (2,972 of 236,661 volumes), so the
last images are missing. Found by reading the code while the same was fixed in the desktop's form;
the numbers are from the index's browse map, not seen on the page.

Fix sketch: count as `desktop/community_pictures.py::images_of` does: up to the last page's number,
and without pages the library's list (`shared/shelfmark_tree_details.py::page_image_urls`), off the
event loop. A count that failed is not kept, so it is asked for again.
