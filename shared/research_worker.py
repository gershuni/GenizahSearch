"""Private subprocess entry point for the web research queue."""
import json
import gzip
import os
from pathlib import Path
import pickle
import sys
import time

from shared.gc_pause import gc_paused


class OutputTooLarge(ValueError):
    pass


class MeasuredWriter:
    def __init__(self, stream, limit):
        self.stream, self.limit, self.size = stream, limit, 0

    def write(self, data):
        self.size += len(data)
        if self.size > self.limit:
            raise OutputTooLarge('Expanded search output exceeds its memory allowance.')
        return self.stream.write(data)


def write_progress(root, event):
    """A progress reader briefly holding the file must not abort research."""
    temporary = root / 'progress.tmp'
    try:
        temporary.write_text(json.dumps(event), encoding='utf-8')
        temporary.replace(root / 'progress.json')
    except OSError:
        # Windows can reject replacement while the parent reads. A later
        # progress update replaces this one; completion uses a separate file.
        pass


# Early rows (execute_search's preview_callback) are a few dozen rows; a bigger
# file is not written, so the parent never loads more than this before the result.
PREVIEW_MAX_BYTES = 16 * 1024**2


def write_preview(root, sequence, rows):
    """Hand the parent the rows found so far, replacing the previous preview.

    Each preview extends the one before (the engine's contract), so a preview
    lost to a reader holding the file is covered by the next one or the result.
    """
    data = pickle.dumps({'sequence': sequence, 'rows': rows}, protocol=pickle.HIGHEST_PROTOCOL)
    if len(data) > PREVIEW_MAX_BYTES:
        return
    temporary = root / 'preview.tmp'
    for attempt in range(3):
        try:
            temporary.write_bytes(data)
            temporary.replace(root / 'preview.pkl')
            return
        except OSError:
            time.sleep(0.02 * (attempt + 1))


# Edition rows past this rank are handed over without their texts (a common near spelling's
# are 100 MB): the early rows show the first ones.
HANDED_WITH_TEXT = 1000


def write_editions_result(path, result):
    """Leave the editions leg's *result* for the main leg's worker (read_editions_result), before
    it is saved for the parent, which takes longer; the parent keeps to it too, when early rows
    were shown from it and this worker then fails (web/research_jobs.py). Best effort: without
    it there are no early rows, and nothing here (the parent's directory gone, memory short) may
    cost the rows themselves, which are found and still to be saved."""
    path = Path(path)
    temporary = path.with_suffix('.tmp')
    try:
        value = result['value']
        light = [row if n < HANDED_WITH_TEXT
                 else {k: v for k, v in row.items() if k not in ('full_text', 'raw_file_hl')}
                 for n, row in enumerate(value['rows'])]
        with temporary.open('wb') as stream:
            pickle.dump({**result, 'value': {**value, 'rows': light}}, stream, protocol=pickle.HIGHEST_PROTOCOL)
        temporary.replace(path)
    except Exception:       # MemoryError too: it ends here, with what it was for
        try:
            temporary.unlink(missing_ok=True)
        except OSError:
            pass


def read_editions_result(path):
    """What write_editions_result left at *path*, or None until it has."""
    path = Path(path)
    if not path.exists():
        return None
    try:
        # Only our own subprocess writes this private temporary file.
        with path.open('rb') as stream, gc_paused():
            return pickle.load(stream)
    except (OSError, EOFError, pickle.UnpicklingError):
        return None


# A result larger than this, or than the parent takes (GENIZAH_RESEARCH_RESULT_MB), is saved
# compressed. Below it, compressing costs several times what it saves in writing and reading:
# 4.3 of the 4.7 seconds a 170 MB result took to save, and 1.2 of the 2.0 it took to load.
PLAIN_OUTPUT_MAX_BYTES = 256 * 1024**2


def save_output(path, result):
    """Save *result* at *path*, plain or, when that is too large a file, compressed (it is
    streamed, without allocating another full serialized copy). Returns its serialized size."""
    try:
        allowed = int(os.environ.get('GENIZAH_RESEARCH_RESULT_MB') or 512) * 1024**2
    except ValueError:
        allowed = PLAIN_OUTPUT_MAX_BYTES
    try:
        with open(path, 'wb') as stream:
            measured = MeasuredWriter(stream, min(PLAIN_OUTPUT_MAX_BYTES, allowed))
            pickle.dump(result, measured, protocol=pickle.HIGHEST_PROTOCOL)
        return measured.size
    except OutputTooLarge:
        pass
    with gzip.open(path, 'wb', compresslevel=1) as stream:
        measured = MeasuredWriter(stream, int(os.environ['GENIZAH_RESEARCH_MEMORY_MB']) * 1024**2)
        pickle.dump(result, measured, protocol=pickle.HIGHEST_PROTOCOL)
    return measured.size


def open_output(path):
    """A worker's output.pkl for reading, compressed or not."""
    with open(path, 'rb') as stream:
        compressed = stream.read(2) == b'\x1f\x8b'
    return gzip.open(path, 'rb') if compressed else open(path, 'rb')


def wait_for_input(root, poll=0.02):
    """A warm worker waits here, everything loaded, until the parent hands it a
    search. The parent writes input.pkl under another name and renames it, so
    the file is complete once it exists."""
    path = root / 'input.pkl'
    while not path.exists():
        time.sleep(poll)
    return pickle.loads(path.read_bytes())


def preload():
    """What every search needs before it can start, loaded before it arrives.

    The catalogue (libraries.csv and what is built from it) takes seconds to
    load; the index itself opens in milliseconds and is opened per search, under
    the index lease. A failure here is not fatal: run_query loads again and
    reports the error the normal way.
    """
    try:
        from shared.metadata_manager import MetadataManager
        import shared.lab_engine  # noqa: F401 -- imported for run_query
        import shared.local_indexer  # noqa: F401 -- LabEngine imports it as it opens
        import shared.variants  # noqa: F401
        from shared.search_engine import _shared_chars_re
        from shared.search_regex import _word_predicates

        # Found once in a process, over all of Unicode, by the first pattern compiled.
        _shared_chars_re()
        _word_predicates()

        # Started only by the web app (web/research_jobs.py): its library fetches
        # check every redirect hop, as the web's own MetadataManager does.
        meta = MetadataManager(checked_library_fetches=True)
        meta._load_heavy_caches_bg()
        return meta
    except MemoryError:
        raise
    except Exception:
        import traceback
        traceback.print_exc()
        return None


def mark_warm(root, meta):
    """Say whether this spare worker loaded the catalogue ahead of its search: ``warm.ready``
    when it did, ``warm.failed`` when preload failed (run_query then loads it again, a cold
    start a gate measuring warm searches must not take for warm)."""
    (root / ('warm.ready' if meta is not None else 'warm.failed')).touch()


def restore_settings(snapshot):
    from shared.lab_settings import LabSettings
    settings = LabSettings()
    if snapshot is not None:
        for name, value in snapshot.items():
            if name in vars(settings):
                setattr(settings, name, value)
    return settings


def protect_parent_death(parent_pid):
    """Permit GIL-holding matching only with kernel-enforced parent death."""
    if sys.platform != 'linux':
        return False
    import ctypes
    import signal
    try:
        libc = ctypes.CDLL(None, use_errno=True)
        # PR_SET_PDEATHSIG: SIGKILL requires neither Python nor a running thread.
        if libc.prctl(1, signal.SIGKILL, 0, 0, 0) != 0:
            return False
    except (AttributeError, OSError):
        return False
    # Close the race where the parent exited before prctl was armed.
    if os.getppid() != parent_pid:
        os._exit(1)
    return True


def main(directory, *, done=None):
    """*done*: called once the result is saved (the worker's process exits there: freeing what
    the search built, row by row, kept a common word's result waiting half a second)."""
    parent_pid = int(os.environ['GENIZAH_RESEARCH_PARENT'])
    native_matching = protect_parent_death(parent_pid)
    from shared.research_limits import limit_memory
    limit_memory(int(os.environ['GENIZAH_RESEARCH_MEMORY_MB']) * 1024**2)
    import psutil
    import threading

    # A crashed/restarted web process must not leave unlimited orphan searches.
    parent = psutil.Process(parent_pid)

    def watch_parent():
        while parent.is_running():
            time.sleep(1)
        os._exit(1)

    threading.Thread(target=watch_parent, daemon=True).start()

    proc = psutil.Process()
    if os.name == 'nt':
        proc.nice(psutil.BELOW_NORMAL_PRIORITY_CLASS)
    else:
        proc.nice(10)
    if hasattr(proc, 'cpu_affinity'):
        allowed = proc.cpu_affinity()
        # Leave the first allowed CPU available exclusively to non-search work.
        if len(allowed) > 1:
            search_cpus = allowed[1:]
            slot = int(os.environ.get('GENIZAH_RESEARCH_SLOT', '0'))
            proc.cpu_affinity([search_cpus[slot % len(search_cpus)]])

    root = Path(directory)
    meta = None
    if os.environ.get('GENIZAH_RESEARCH_WARM') == '1':
        # Started ahead of its search (web/research_jobs.py): load first, then
        # wait. Still one search per process, so killing it frees everything.
        meta = preload()
        # Loaded: a gate measuring warm searches waits for this (verify_editions_search.py).
        # Only when the catalogue did load: a failed preload leaves run_query to load it
        # again after the search arrives, a cold start the gate must not take for warm;
        # it says so instead.
        mark_warm(root, meta)
        payload = wait_for_input(root)
    else:
        payload = pickle.loads((root / 'input.pkl').read_bytes())
    last = [0.0]

    def report(*values):
        now = time.monotonic()
        if now - last[0] < 0.2:
            return
        last[0] = now
        progress = values if len(values) == 2 and all(isinstance(v, (int, float)) for v in values) else (0, 0)
        status = ('Checking candidate texts'
                  if payload['kind'] == 'search' and payload['method'] in ('execute_search', 'execute_search_leg')
                  else 'Searching')
        write_progress(root, {'status': status, 'progress': progress})

    from shared.config import Config
    from shared.local_index_leases import index_leases
    write_progress(root, {'status': 'Waiting for local index maintenance', 'progress': (0, 0)})
    leased = [Config.LOCAL_INDEX_DIR, Config.LOCAL_LAB_INDEX_DIR]
    if wants_editions(payload):
        # A read lease for this request on the editions generation: its promotion waits
        # for the search to end.
        from shared.editions_indexer import default_generation_dir
        leased.append(default_generation_dir())
    with index_leases(leased):
        write_progress(root, {'status': 'Starting search worker', 'progress': (0, 0)})
        try:
            run_query(root, payload, report, native_matching=native_matching, meta=meta, done=done)
        finally:
            # Drop engine cycles/native handles before releasing the read lease.
            import gc
            gc.collect()


def wants_editions(payload):
    """Does this request read the editions (its source choice ``all`` or ``editions``)? The
    web caller decided it may (the switch, and who is an editor); an
    off switch here still opens nothing."""
    if payload.get('kind') != 'search':
        return False
    from shared.dictionary_switch import OFF
    from shared.editions_search import SOURCES_AUTOMATIC, editions_switch, normalize_sources
    if payload.get('method') == 'execute_search_leg':
        # One leg of a search with editions in a worker of its own (web/research_jobs.py):
        # only the editions leg reads them.
        return (payload.get('arguments') or {}).get('leg') == 'editions' and editions_switch() != OFF
    if payload.get('method') != 'execute_search':
        return False
    try:
        # Read as execute_search reads it ("ALL", " editions ").
        sources = normalize_sources((payload.get('arguments') or {}).get('sources'))
    except ValueError:
        return False          # execute_search refuses it with its own message
    if sources == SOURCES_AUTOMATIC:
        return False
    return editions_switch() != OFF


def _time_limited(report, seconds, stopped, started=None):
    """*report*, stopping the search once *seconds* have passed: the engine treats
    the InterruptedError as a Stop and returns what it had checked, with its cut-off
    signal 'interrupted'. *stopped* records that the time limit stopped it. The time
    counts from *started* (``time.time()`` when the job left the queue, stamped by
    web/research_jobs.py), so loading and the index-lease wait count too."""
    if not seconds:
        return report
    spent = max(0.0, time.time() - started) if started else 0.0
    deadline = time.monotonic() + seconds - spent

    def progress(*args, **kwargs):
        if time.monotonic() >= deadline:
            stopped['time_limit'] = True
            raise InterruptedError('Search time limit reached')
        return report(*args, **kwargs)
    return progress


def run_query(root, payload, report, *, native_matching=False, meta=None, done=None):
    stopped = {'time_limit': False}
    try:
        from shared.metadata_manager import MetadataManager
        from shared.variants import VariantManager
        from shared.lab_engine import LabEngine
        from shared.search_engine import (SearchEngine, _consume_last_responsa_downgrade,
                                          _consume_last_responsa_downgrade_meta, consume_editions_unavailable,
                                          consume_last_search_cutoff, peek_search_cutoff)
        from shared.search_regex import isolated_matching

        if meta is None:
            # Started only by the web app (web/research_jobs.py): its library fetches
            # check every redirect hop, as the web's own MetadataManager does.
            meta = MetadataManager(checked_library_fetches=True)
            # The web initializer loads these asynchronously. A short-lived worker
            # must finish loading before it searches or serializes display metadata.
            meta._load_heavy_caches_bg()
        lab = LabEngine(meta, None, settings=restore_settings(payload.get('settings')))
        variants = VariantManager(settings=lab.settings)
        lab.var_mgr = variants
        scope = payload['arguments'].get('corpus_scope',
                                         'all' if payload['method'] in ('execute_search', 'execute_search_leg')
                                         else 'genizah')
        if payload['method'] == 'execute_search_leg' and payload['arguments'].get('leg') == 'editions':
            scope = 'genizah'      # the editions leg reads no My Library
        if payload['method'] == 'execute_search_leg' and payload['arguments'].get('leg') == 'editions':
            # The editions leg in a worker of its own: the editions index alone, no main index.
            from shared.editions_search import open_editions_engine
            searcher = open_editions_engine(meta, variants) if wants_editions(payload) else None
            if searcher is None:
                raise ValueError('The editions index is unavailable.')
        else:
            searcher = SearchEngine(meta, variants, worker_mode=True, open_local=scope != 'genizah')
            if wants_editions(payload):
                searcher.attach_editions()
        kind = payload['kind']
        if kind == 'search' and searcher.searcher is None and payload['arguments'].get('mode') not in ('Title', 'Shelfmark'):
            raise ValueError('The transcription search index is unavailable.')
        if kind == 'lab' and lab.lab_searcher is None:
            raise ValueError('The lab search index is unavailable.')
        engine = searcher if kind == 'search' else lab
        if kind == 'passage':
            from shared.passage_index import open_index
            from shared.passage_parallels import PassageSearcher
            from shared.passage_policy import compose_stages
            options = payload['options']
            index = open_index(options['path'])
            if index is None:
                raise ValueError('The passage index is unavailable.')
            # 'stage': which search of a staged length (web/passage_assets.py::get_passage_searcher).
            policy = compose_stages(options['preset'], options['length'],
                                    options['depth'])[options.get('stage', 0)]
            engine = PassageSearcher(index=index, text_fetcher=searcher, policy=policy,
                                     **({} if options['render_cap'] is None else {'render_cap': options['render_cap']}))
        allowed = {'search': {'execute_search', 'execute_search_leg', 'search_composition_logic', 'search_torn_lines'},
                   'lab': {'lab_search', 'lab_composition_search'},
                   'passage': {'search_composition_logic'}}
        if payload['method'] not in allowed[kind]:
            raise ValueError('Unsupported research operation.')
        arguments = payload['arguments']
        if arguments.get('restrict_sys_ids') is not None:
            arguments['restrict_sys_ids'] = set(arguments['restrict_sys_ids'])
        arguments['progress_callback'] = _time_limited(report, payload.get('time_limit'), stopped,
                                                       payload.get('started_at'))
        if kind == 'passage':
            # The letter-level searcher leaves progress_callback alone (the desktop's
            # drives a chunk progress bar); it is stopped through `checkpoint`.
            arguments['checkpoint'] = arguments['progress_callback']
        editions_file = payload.get('editions_file')
        from shared import new_readings
        readings = new_readings.reads_new(payload)
        # Rows shown early are the start of the final list; the readings' rows change it.
        previews = payload.get('preview') and not readings and kind == 'search' and (
            payload['method'] in ('execute_search', 'search_torn_lines')
            or (payload['method'] == 'execute_search_leg' and arguments.get('leg') == 'main' and editions_file))
        if previews:
            sent = [0]

            def preview(rows):
                sent[0] += 1
                write_preview(root, sent[0], rows)
            arguments['preview_callback'] = preview
            if payload['method'] == 'execute_search_leg':
                def edition_rows():
                    left = read_editions_result(editions_file)
                    return None if left is None else left['value']['rows']
                arguments['edition_rows'] = edition_rows
        write_progress(root, {'status': 'Preparing search', 'progress': (0, 0)})
        with isolated_matching(native=native_matching):
            value = getattr(engine, payload['method'])(**arguments)
            cut = peek_search_cutoff() if readings else {}
            if readings and not cut.get('interrupted'):
                value = new_readings.search_beside_or_alone(meta, variants, payload['method'], arguments, value,
                                                            capped=bool(cut.get('capped') or cut.get('failed')))
        # 'cutoff': the search reached its candidate limit, or was stopped (D8);
        # the web shows such a count as "N+" and completes the step before a
        # combination relies on it.
        result = {'value': value, 'downgrade': _consume_last_responsa_downgrade(),
                  'cascade': _consume_last_responsa_downgrade_meta(),
                  'cutoff': consume_last_search_cutoff(),
                  # Asked to read the editions, and none could be opened here.
                  'editions_unavailable': consume_editions_unavailable(),
                  'time_limit': stopped['time_limit']}
        if editions_file and payload['method'] == 'execute_search_leg' and arguments.get('leg') == 'editions':
            write_editions_result(editions_file, result)
    except InterruptedError:
        # The limit stopped a part of the search that cannot return what it had.
        result = {'error': 'The search reached its time limit.', 'time_limit': True}
    except ValueError as exc:
        # *code*: a refused Responsa query's (shared/responsa_match.py), so the web side
        # raises the same exception and the API answers with its code.
        result = {'error': str(exc), 'validation': True, 'code': getattr(exc, 'code', None)}
        if type(exc).__name__ == 'NoWitnessesResolved':
            result.update(exception='NoWitnessesResolved', report=exc.report)
    except Exception:
        import traceback
        traceback.print_exc()
        result = {'error': 'The search worker could not complete this query. No complete results were returned.'}
    write_progress(root, {'status': 'Saving search results', 'progress': (0, 0)})
    size = save_output(root / 'output.pkl', result)
    (root / 'output-size.json').write_text(json.dumps({'expanded_bytes': size}), encoding='utf-8')
    if done is not None:
        done()


if __name__ == '__main__':
    main(sys.argv[1], done=lambda: os._exit(0))
