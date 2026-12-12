## [Unreleased] -- The privacy policy names the reader surveys (web, branch `claude/posthog-tools-survey-e603a9`)

- **Privacy policy (`web/legal/privacy.html`).** The PostHog entry says that PostHog shows some
  visitors a short, optional survey about using the site, and that the answers are kept with the
  other PostHog records and, while the reader is signed in, linked to the account in the same way.
  Last updated: 12 December 2026.
- `tests/test_site_privacy_page.py` ties the sentence to the code: it is required while `web/main.py`
  lets posthog-js show surveys (no `disable_surveys: true`), and must go if that changes.
