"""Keep automated browsers out of Google Analytics and PostHog.

In the 28 days to 2026-11-26, 1,441 of the 1,919 "Direct" users in Google Analytics (and
1,529 PostHog persons) came from a data centre in The Dalles, Oregon: desktop Chrome on
Linux, one page, zero seconds, never returning. They were three in four of the site's
"active users". Counting them hides the real audience (about 700 a month).

The page itself stays open to them: a crawler that renders /browse may be how a search
engine indexes the manuscript pages. Only the two analytics tags are skipped.

``AUTOMATED_JS`` sets ``window.__ghAutomated`` once per page. It is included in both
tags' head HTML, so a route that adds only one of them still has it.

The Google tag also loads only on the public site's own host names (``GA_HOSTS``). In the 30
days to 2026-11-30, Google Analytics received 23 users and 1,881 page views from copies of the
site running elsewhere (local development, the server's own address), counted with the public
site's readers.
"""

import json

GA_MEASUREMENT_ID = 'G-LXT1PTKG3E'

# The host names whose pages send data to Google Analytics; any other copy of the site does not.
GA_HOSTS = ('genizahsearch.com', 'www.genizahsearch.com')

# navigator.webdriver is true in a browser driven by WebDriver / Puppeteer / Playwright
# (headless or not). The user-agent test catches crawlers that announce themselves
# (Googlebot, GoogleOther, Google-InspectionTool, bingbot, HeadlessChrome, Lighthouse).
AUTOMATED_JS = r'''<script>
window.__ghAutomated = window.__ghAutomated || (function () {
  try {
    if (navigator.webdriver) return true;
    return /bot\/|\bbot\b|crawl|spider|slurp|headless|lighthouse|googleother|google-inspectiontool|google-agent|mediapartners-google|adsbot|apis-google|feedfetcher/i
      .test(navigator.userAgent || '');
  } catch (e) { return false; }
})();
</script>
'''


def ga_head_html() -> str:
    """The Google tag, loaded only when the browser is not automated and the page is on one of
    ``GA_HOSTS``."""
    return AUTOMATED_JS + f'''<!-- Google tag (gtag.js), skipped for automated browsers and off the public host -->
<script>
  window.dataLayer = window.dataLayer || [];
  function gtag(){{dataLayer.push(arguments);}}
  if (!window.__ghAutomated && {json.dumps(list(GA_HOSTS))}.indexOf(location.hostname) !== -1) {{
    var _gs = document.createElement('script');
    _gs.async = true;
    _gs.src = 'https://www.googletagmanager.com/gtag/js?id={GA_MEASUREMENT_ID}';
    document.head.appendChild(_gs);
    gtag('js', new Date());
    gtag('config', '{GA_MEASUREMENT_ID}');
  }}
</script>
'''
