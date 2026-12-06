## [Unreleased] -- A slow library host can no longer hold the website's threads; the desktop image cache has a cap (web + desktop, branch `claude/image-fetch-caps`)

### Library image hosts other than NLI (GS-111)
- **A circuit breaker per host** (`shared/host_circuit_breaker.py`). Cambridge, Manchester,
  Princeton/JTS, Penn and the Bodleian each have their own: after 5 failures in a row
  (timeout, connection error, 5xx, 429) that host is not asked for 60 s. NLI keeps its single
  breaker, its thresholds and its telemetry; `shared/nli_circuit_breaker.py` is now a facade
  over that host's instance. A failing Cambridge does not blank NLI, nor NLI Cambridge.
- **Admission per library on the website** (`web/upstream_admission.py`). The library image
  proxies (`/api/cambridge_image`, `manchester_image`, `jts_image`, `katz_image`,
  `oxford_image`, `proxy_image`, `puzzle_ext_image`) run as async routes: at most 6 fetches per
  library at once, in that library's own threads, never in the shared pool of 40 that every
  other route uses; up to 64 more wait at most 10 s without holding a thread, and a browser that
  goes away gives its place back. A refused request, or one for a host whose breaker is open,
  is 503 with Retry-After and `no-store`. The Bodleian route still sends the browser to the
  library when its host is down.
- **Split timeouts** (`shared/upstream_fetch.py`): library images (3 s connect, 15 s read)
  instead of a single 30 s, which also meant 30 s to connect to a host that was down; library
  IIIF manifests (3, 5) instead of 5. The manifest fetch and the puzzle's direct fetch are
  counted by the same breakers, and on the desktop a library host's open breaker fails its
  images at once.
- New variables: `HOST_CIRCUIT_THRESHOLD`, `HOST_CIRCUIT_WINDOW`, `UPSTREAM_CONNECT_TIMEOUT`,
  `UPSTREAM_IMAGE_READ_TIMEOUT`, `UPSTREAM_MANIFEST_READ_TIMEOUT`, `UPSTREAM_HOST_MAX_FETCHES`,
  `UPSTREAM_HOST_QUEUE_WAIT`, `UPSTREAM_HOST_MAX_QUEUED` (docs/guides/ENV_VARS.md). The runtime
  stats show each library's admission counts and each host's breaker (`upstream_hosts`).

### The desktop image cache (GS-179)
- `images_cache/` has a cap, the app setting `image_cache_max_mb` (1024 MB; 0 for none). In the
  background, a while after the first image and after every tenth of the cap written, the least
  recently used files are removed down to 90% (`desktop/image_cache_prune.py`). A file being
  downloaded, used in the last two minutes, or open elsewhere is never removed.
- The 600-px files left behind by the `_v2` rename, and temporary files left by a crash, are
  removed.
- Settings > General > Data & Index has a "Clear image cache" button.

Deploy: code only (web); the desktop takes it with its next release.
