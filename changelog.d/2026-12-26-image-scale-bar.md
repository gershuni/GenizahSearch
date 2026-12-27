## [Unreleased] -- A scale bar and a measuring tool on Browse's image (web, branch `claude/dazzling-edison-7bc77f`)

Behind `IMAGE_SCALE_ENABLED`, off by default.

### Added

- **A scale bar on the image in Browse** (10, 5, 2 or 1 cm by the zoom, millimetres closer in), which follows the zoom and the
  rotation, credited "Scale: FGP measurements" beside the image's credit
  (`web/static/js/image_scale.js`, `web/components/image_scale.py`).
- **Measure**, a button on the image's tools (in a phone's menu on the image): a drag between two points
  shows the distance in centimetres and the angle to the horizontal; either end can be moved again. The line stays
  on its place through zoom and rotation.
- **Where the size of the photograph is not known there is no bar**: the tool says so, still shows angles,
  and offers to set the scale by hand, by a known length on the ruler in the photograph. A scale set by hand is
  kept in the reader's browser for that image only.
- `shared/image_scale.py`: how many millimetres a page's photograph covers, from FGP's measurements
  (`FjmsService.get_photo_measurements`, `NliCrossrefService.get_photo`), only for the libraries and the
  resolutions found reliable: about 39% of the photographs, mostly Cambridge's, JTS's and AIU's. AIU's are given
  at three quarters of their resolution, as the rulers in them show, and are corrected. The bar is drawn only
  when the image shown is the page's own and has the photograph's proportions.
