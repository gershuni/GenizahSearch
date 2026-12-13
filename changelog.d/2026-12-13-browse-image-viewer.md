## [Unreleased] -- The manuscript image: the whole leaf at 100%, page buttons in full screen, a steadier view (web, branch `claude/manuscript-image-viewer`)

#### Fixed
- **The image at 100% now shows the whole leaf.** In the panel, ui.html's wrapper div had no
  height of its own, so the image's `max-height: 100%` had nothing to resolve against: a tall
  leaf ran past the bottom of its box and lost its foot until the reader zoomed out. Full screen
  already had the fix; the rule now covers the panel too (`.image-container
  .img-loading-container > div { display: contents; }` in `web/pages/browse.py`).
- **Every new image starts from the whole page, upright and unadjusted.** A page turn,
  another library's photograph of the leaf and another manuscript each reset the zoom, the
  rotation and the adjustments, in the page and in both viewers (`browse_state.reset_view`).
  The rotation used to carry over into the next manuscript. A reload of the same page, after a
  correction or a comment, keeps the view (`browse_state.image_key`); it used to reset it. A
  click on the library already on screen no longer redraws the image or resets the view.
- **Reset View resets once.** The browser reset both viewers, and then the server sent a
  second reset about 0.3 s later. That second reset undid any zoom made in between. The server
  now only records the reset.
- **A drag keeps the image in its box.** Before, a drag could move the image out of sight, and
  only Reset brought it back. On each axis, at least half of the smaller of the image and the
  box now stays inside the box. The drag also starts on the dark area around the image. The
  image follows the pointer at once, without the 0.1 s transition that made it trail behind
  (`web/static/manuscript_viewer.js`: `_clampPan`, `_follow`).
- **A pinch zooms about the fingers.** It zoomed about the middle of the image, so a pinch at
  the foot of a page sent the foot off the screen. The point under the fingers now stays under
  them, and two fingers pan.

#### Changed
- **The image adjustments respond at once.** Brightness, contrast, gamma, invert and the
  `tune` toggle are applied in the browser (`window.browseAdjust`, on both viewers). Each step
  used to go to the server and back, about 0.3 s. The page only records the values, so the
  sliders of a rebuilt page and of the fullscreen editor match what the image shows
  (`web/pages/browse_image_tools.py`). The `tune` row stays open on the next page, its sliders
  back at their defaults.
- **Each slider sits beside its icon.** Before, a slider could wrap onto the next line without
  its icon. **Reset Image** is now a text button; its icon was the same as Reset View's.
- **Full screen has its own Previous and Next buttons, with the page number.** Over 30 days,
  21 of 157 readers who turned pages left full screen to turn a page and went back in, 42 times
  in all. A page turned there stays in full screen. On a phone the page number is hidden and
  the two arrows stay.
