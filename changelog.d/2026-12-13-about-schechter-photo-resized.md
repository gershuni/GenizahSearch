## [Unreleased] -- The About page's Schechter photo is about 100 KB instead of 3.6 MB (web, branch `web-about-image-log-volume`)

### Fixed
- **`/about` loaded the Schechter photo as Wikimedia Commons' original: 3,628,141 bytes at
  5665x5000 px**, for a figure at most 728 CSS px wide. The page now serves copies resized from that
  file under `web/static/about/`, whole and uncropped: 728 px (101,338 bytes) for ordinary screens
  and 1456 px (356,591 bytes) for 2x screens, chosen by the browser through `srcset`, loaded lazily,
  with a content hash so the browser and Cloudflare keep them. The photo is public domain on Commons
  (attribution not required); the caption is unchanged, and the source file is named in
  `web/pages/about.py` (`SCHECHTER_SOURCE`). The banner image stays on Commons: its original is
  438 KB at 1894x1293, about twice the 900x320 banner, and the home page shows the same file.
  `tests/test_about_page_images.py` renders both language versions and fails on any image larger
  than 500 KB or any remote image whose size was not measured.
