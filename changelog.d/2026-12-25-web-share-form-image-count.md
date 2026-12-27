## [Unreleased] -- Community: every image of a manuscript can be chosen (web, branch `claude/charming-yonath-c85319`)

- In the form of a finding or a question, an image can now be chosen for a manuscript without a transcription (about
  23,000 of them, where the library has images), and the last images are offered where the index skips one. The arrows
  beside a post's picture reach the same images.
- A manuscript in several volumes, added to the form by its shelfmark, was offered the images of all of them as one run.
  It is now offered the first volume's, and an image chosen is posted with that volume. A place that was in the post
  before it was edited stays as its writer left it.
- A count that failed is asked for again when a manuscript is added, removed or changed, instead of being kept as "no
  images" (`web/pages/community_share.py::ShareForm._count_images`).
- The image the form was opened on is always shown in the choice, since it is posted with it.
- `shared/shelfmark_tree_details.py::image_count` counts the images of a manuscript, or of one volume of it, as Browse
  numbers them; `page_image_urls` takes the volume.
