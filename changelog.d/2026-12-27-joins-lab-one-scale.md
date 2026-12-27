## [Unreleased] -- Joins Lab: Compare shows both fragments at one scale (web, branch `claude/joins-lab-one-scale-e8b89e`)

Behind `IMAGE_SCALE_ENABLED`, off by default; with it off the lab is as it was.

### Added

- **Same scale in Compare**: where the size of both photographs is known the two fragments are shown at one scale,
  both whole, with one scale bar for the pair. A zoom of either is a zoom of both; dragging and rotating stay
  each its own. Another page or another candidate finds the scale anew. The switch "Same scale" turns it off. On a
  phone the switch is in the window's head, and each image keeps its own bar.
- **Where the size of one is not known** that image says so, the zooms stay separate, and "Set the scale by hand"
  opens the tool that sets it by a ruler in the photograph; the two are then at one scale.
- **The scale bar and Measure on the lab's own image** and on each of Compare's, as in Browse. A scale set by hand
  in one place holds in the other.
- `web/static/js/image_scale.js` serves any number of images on a page, each with its own row and bar;
  `window.imageScale.scaleOf(img)` gives the millimetres an image's width covers and who said so.
