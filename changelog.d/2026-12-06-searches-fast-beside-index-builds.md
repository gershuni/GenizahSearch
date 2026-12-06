## [Unreleased] -- Searches stay fast while the app builds an index (web + desktop, branch `claude/search-fast-beside-builds`)

- **A letter-level search no longer slows to a crawl beside a background build.** On the
  desktop, a letter-level Composition search clicked while the scholarly transcriptions' index
  was being built took 0:28; right after the build, 0:01. Each candidate's letters were read
  with numpy calls that let go of Python's lock and then waited for the busy thread's time
  slice to get it back, up to 50,000 times per stage. They are now read in one call that keeps
  it (`shared/passage_index.py::decode_letters`, `PassageIndex.stream`), with the very same
  text. On a synthetic corpus of 6,000 pages, both stages beside one busy thread took 131.5 s
  and now 19.8 s (medians of 5; alone, 3.6 s before and after; the same results).
- **The desktop's build of the scholarly transcriptions' index gives way to searches**, as the
  startup builds do: it waits while a search of the user's runs and goes on when it ends
  (`desktop/editions_index.py::EditionsIndexWorker.give_way_or_stop`). A stop (exit, a
  main-index rebuild) still ends it at once.
- **A long search no longer stops background builds giving way for good.** A build gives way
  to each search for 30 s at most (`shared/background_work.py`, `MAX_WAIT`), so a search that
  never says it ended still cannot hold it back forever; until now, after one such wait it
  gave way to no later search either.
- Tests: `tests/test_passage_builder.py`, `tests/test_startup_work.py`,
  `tests/test_desktop_editions_index.py`.
