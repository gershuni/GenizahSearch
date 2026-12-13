## [Unreleased] -- A host breaker's Retry-After is never more than its window (web + desktop, branch `host-breaker-retry-after-rounding`)

### Fixed
- **An image host's breaker could say 61 seconds for a 60-second window.**
  `shared/host_circuit_breaker.py::HostBreaker.retry_after` rounded the time left up with
  `math.ceil`, and the end of the window (`now + window`) is itself rounded when it is stored: when
  that sum crosses a power of two, the time left with an unchanged clock comes out a hair over the
  window (60.000000000000014), and Windows' coarse monotonic clock often does give the same reading
  again. It is now rounded to the microsecond before it is rounded up, so the 503's `Retry-After`
  (`web/upstream_admission.py`), `HostUnavailable.retry_after` and the runtime stats never exceed
  the window; a breaker that is open still answers at least 1, and a closed one 0.
  This made `tests/test_host_circuit_breaker.py::test_open_breaker_raises_host_unavailable_without_calling_the_getter`
  fail now and then on CI (`61 == 60`, Windows, about one run in sixteen by simulation).
  `test_retry_after_never_exceeds_the_window_when_the_clock_has_not_moved` holds the clock at a
  reading where the sum rounds up (100.3) and fails without the fix.
