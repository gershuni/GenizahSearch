## [Unreleased] -- A privacy policy for the website at /privacy (web, branch `claude/clever-wiles-b169ea`)

- `/privacy` is the website's own privacy policy, in English like the other policy pages: what the
  site receives with each request, the `session` cookie and the per-browser storage on the server,
  the two analytics services (Google Analytics; PostHog with session recordings, and the account's
  email and display name while signed in), email and Google sign-in, what is private and what is
  public in the community content, Fragment Puzzle uploads, the public API's hashed-IP usage
  record, who receives information, how long it is kept, and how to make a request. It links to
  `/ai/privacy` for the AI integrations and to `/privacy-extension` for the Image Helper rather
  than repeating them, and gives the support page as the contact.
- Served like `/ai/privacy`: a static file (`web/legal/privacy.html`) registered by
  `web/public_pages.py`, session-free (`_SESSION_FREE_PATHS`), answering HEAD, and listed in
  `sitemap-static.xml`. The side menu shows "Privacy Policy" / "מדיניות פרטיות" beside the
  accessibility statement.
- The Google sign-in consent screen is to point at this page instead of `/ai/privacy` once it
  is deployed.
- `tests/test_site_privacy_page.py` pins each disclosure to the code it describes, in both
  directions, and the cookie and storage figures to the settings that set them; it also checks
  that the page names no person.
