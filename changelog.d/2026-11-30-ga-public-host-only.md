## [Unreleased] -- Google Analytics counts only the public site (web, branch `claude/ga-production-host`)

### Changed
- **The Google tag loads only on genizahsearch.com and www.genizahsearch.com.** In the 30 days to
  2026-11-30, Google Analytics received 23 users and 1,881 page views from copies of the site
  running elsewhere, such as local development, and counted them with the public site's readers.
  `web/analytics_bot_filter.py::ga_head_html` now checks the page's host name (`GA_HOSTS`) as well
  as the automated-browser test. PostHog is unchanged: its reports already filter on the host.
