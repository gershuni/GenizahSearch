## P3 web: The "Personal Lists" heading is dark green on the dark theme's card (2.05:1)
Where: `web/pages/lists.py` (the page's `h1`, class `text-green-800`)
Opened: 2026-12-18

The heading's colour is a fixed Tailwind shade, `rgb(1, 102, 48)`, in every theme. On the dark
theme's card (`#1e293b`) that is 2.05:1; it is large text, so the threshold is 3:1. Measured
2026-12-18 in a local run. Found in passing; the theme's `--text-primary` or `--primary-700`
would follow the theme.
