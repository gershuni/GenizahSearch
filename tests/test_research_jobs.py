"""Real subprocess lifecycle tests, without loading the research corpus."""
import asyncio
import logging
import os
from pathlib import Path
import sys
import time
import subprocess

import psutil
import pytest

from web.research_jobs import (API_ORIGIN, WEBSITE_ORIGIN, IsolatedEngine, Job, ResearchJobError,
                               ResearchQueue, api_engine, run_research_call)


@pytest.fixture
def queue(tmp_path, monkeypatch):
    manager = _test_queue(tmp_path, monkeypatch, workers=1, queue_size=2)
    yield manager
    manager.close()


@pytest.fixture
def two_workers(tmp_path, monkeypatch):
    """Production's number of workers: the API must leave one to the website."""
    manager = _test_queue(tmp_path, monkeypatch, workers=2, queue_size=4)
    yield manager
    manager.close()


def _test_queue(tmp_path, monkeypatch, *, workers, queue_size):
    monkeypatch.setenv('GENIZAH_RESEARCH_WORKERS', str(workers))
    monkeypatch.setenv('GENIZAH_RESEARCH_QUEUE_SIZE', str(queue_size))
    monkeypatch.setenv('GENIZAH_WEB_RESERVE_MB', '128')
    script = tmp_path / 'worker.py'
    script.write_text('import sys\nsys.path.insert(0, ' + repr(str(Path(__file__).resolve().parents[1])) + ')\n' + '''
import gzip, json, os, pickle, sys, time
from pathlib import Path
root = Path(sys.argv[1])
request = pickle.loads((root / 'input.pkl').read_bytes())
(root / 'progress.json').write_text(json.dumps({'status': 'Searching', 'progress': [1, 2]}))
if request.get('crash'):
    os._exit(9)
if request.get('native_match'):
    from shared.search_regex import compile, isolated_matching
    pattern = compile('(a|aa)+$')
    with isolated_matching(native=True):
        (root / 'progress.json').write_text(json.dumps({'status': 'Native matching', 'progress': [0, 1]}))
        pattern.search('a' * 10000 + '!')
if request.get('block'):
    while True:
        time.sleep(0.01)
encoded = pickle.dumps({'value': request, 'pid': os.getpid()})
if request.get('compressed'):
    with gzip.open(root / 'output.pkl', 'wb') as stream:
        stream.write(encoded)
    (root / 'output-size.json').write_text(json.dumps({'expanded_bytes': len(encoded)}))
else:
    (root / 'output.pkl').write_bytes(encoded)
''', encoding='utf-8')
    return ResearchQueue(command=[sys.executable, str(script)])


def wait_for(predicate, timeout=5):
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline, 'worker did not reach expected state'
        time.sleep(0.02)


def test_executes_in_another_process_and_preserves_results(queue):
    data = {'query': 'ראובן AND שמעון', 'ids': {'a', 'b'}}
    result = queue.submit(data).future.result(timeout=5)
    assert result['pid'] != os.getpid()
    assert result['value'] == data


def test_streamed_compressed_results_preserve_transcriptions(queue):
    data = {'compressed': True, 'transcription': 'ראובן שמעון ' * 10000}
    assert queue.submit(data).future.result(timeout=5)['value'] == data


@pytest.mark.parametrize('kind', ['search', 'lab', 'passage'])
def test_worker_receives_selected_settings_snapshot(queue, monkeypatch, kind):
    from types import SimpleNamespace
    from shared.lab_settings import LabSettings
    from shared.variants import VariantManager
    from shared.research_worker import restore_settings
    from web.research_jobs import IsolatedEngine
    monkeypatch.setattr(LabSettings, 'load', lambda self: None)
    settings = LabSettings()
    settings.variant_pairs_count = 123
    settings.variant_max_changes = 1
    settings.custom_variants = {'א=ת': True}
    settings.gap_penalty = 7
    variants = VariantManager(settings)
    engine = SimpleNamespace(execute_search=lambda query_str, mode, gap: None)
    if kind == 'lab':
        engine.settings = settings
    elif kind == 'passage':
        engine.text_fetcher = SimpleNamespace(var_mgr=variants)
    else:
        engine.var_mgr = variants
    monkeypatch.setattr('web.research_jobs.get_queue', lambda: queue)
    submit = queue.submit

    def submit_then_change_live_settings(payload):
        job = submit(payload)
        settings.variant_pairs_count = 2
        settings.variant_max_changes = 4
        settings.custom_variants.clear()
        return job
    monkeypatch.setattr(queue, 'submit', submit_then_change_live_settings)
    from web.variant_preferences import WEBSITE_DEFAULTS
    # The variant values of the server's shared object never reach a job: a job
    # gets the website defaults unless its own search set them.
    received = IsolatedEngine(engine, kind).execute_search('אבג', 'variants', 0)
    restored = restore_settings(received['settings'])
    assert restored.variant_pairs_count == WEBSITE_DEFAULTS['variant_pairs_count']
    assert restored.custom_variants == WEBSITE_DEFAULTS['custom_variants']
    assert restored.gap_penalty == 7
    # Settings chosen for one search reach its job, and later changes to the
    # live object do not.
    settings.variant_pairs_count = 123
    received = IsolatedEngine(engine, kind).with_settings(
        variant_pairs_count=123, variant_max_changes=1,
        custom_variants={'א=ת': True}).execute_search('אבג', 'variants', 0)
    restored = restore_settings(received['settings'])
    worker_variants = VariantManager(restored)
    assert worker_variants._get_pairs_count() == 123
    assert worker_variants._get_max_changes_for_length(8, 4) == 1
    assert restored.custom_variants == {'א=ת': True}
    assert restored.gap_penalty == 7


def test_stream_writer_bounds_expanded_size():
    import io
    from shared.research_worker import MeasuredWriter
    writer = MeasuredWriter(io.BytesIO(), 10)
    writer.write(b'12345')
    with pytest.raises(ValueError, match='Expanded search output'):
        writer.write(b'123456')


def test_fifo_queue_and_queued_cancellation(queue):
    first = queue.submit({'block': True})
    wait_for(lambda: first.status == 'Searching')
    second = queue.submit({'query': 'second'})
    third = queue.submit({'query': 'third'})
    assert queue.position(second) == 1
    assert queue.position(third) == 2
    with pytest.raises(ResearchJobError, match='queue is full'):
        queue.submit({})
    queue.cancel(second)
    with pytest.raises(InterruptedError):
        second.future.result(timeout=2)
    assert second.process is None
    assert queue.position(third) == 1
    queue.cancel(first)
    with pytest.raises(InterruptedError):
        first.future.result(timeout=5)
    assert third.future.result(timeout=5)['value']['query'] == 'third'


API = {'origin': API_ORIGIN}
# Starting two worker processes at once is slow on a loaded machine; a broken rule
# still fails, because then the awaited job never starts.
STARTUP = 15


def test_api_jobs_leave_a_worker_to_the_website(two_workers):
    """With two workers, API jobs run on one: a second waits, and a visitor's search
    arriving after it runs at once on the other worker."""
    first = two_workers.submit({**API, 'block': True})
    wait_for(lambda: first.status == 'Searching', STARTUP)
    second = two_workers.submit({**API, 'block': True})
    time.sleep(0.5)  # long enough for a free worker to have taken it
    assert second.process is None and two_workers.position(second) == 1
    visitor = two_workers.submit({'query': 'visitor'})
    assert visitor.future.result(timeout=STARTUP)['value']['query'] == 'visitor'
    assert second.process is None  # still waiting: the API has its one worker
    two_workers.cancel(first)
    with pytest.raises(InterruptedError):
        first.future.result(timeout=STARTUP)
    wait_for(lambda: second.status == 'Searching', STARTUP)  # the API's worker is free again
    two_workers.cancel(second)
    with pytest.raises(InterruptedError):
        second.future.result(timeout=STARTUP)


def test_two_visitors_may_use_both_workers(two_workers):
    """The limit is the API's: visitors' searches still use every worker."""
    first = two_workers.submit({'block': True})
    second = two_workers.submit({'block': True})
    wait_for(lambda: first.status == 'Searching' and second.status == 'Searching', STARTUP)
    for job in (first, second):
        two_workers.cancel(job)
        with pytest.raises(InterruptedError):
            job.future.result(timeout=STARTUP)


def test_a_visitor_goes_ahead_of_waiting_api_jobs(queue):
    """With one worker the API still has it, but a visitor queued later goes first."""
    blocker = queue.submit({'block': True})
    wait_for(lambda: blocker.status == 'Searching')
    api = queue.submit({**API, 'query': 'api'})
    visitor = queue.submit({'query': 'visitor'})
    assert queue.position(visitor) == 1 and queue.position(api) == 2
    queue.cancel(blocker)
    with pytest.raises(InterruptedError):
        blocker.future.result(timeout=5)
    assert visitor.future.result(timeout=5)['value']['query'] == 'visitor'
    assert api.future.result(timeout=5)['value']['query'] == 'api'
    assert visitor.started_at < api.started_at


def test_api_jobs_keep_a_place_in_the_queue_for_a_visitor(queue):
    """Queue size 2: API jobs may wait in one place, so a visitor is never turned away
    by the API alone."""
    blocker = queue.submit({'block': True})
    wait_for(lambda: blocker.status == 'Searching')
    api = queue.submit({**API, 'query': 'api'})
    with pytest.raises(ResearchJobError, match='queue is full'):
        queue.submit({**API, 'query': 'second api'})
    visitor = queue.submit({'query': 'visitor'})
    queue.cancel(blocker)
    with pytest.raises(InterruptedError):
        blocker.future.result(timeout=5)
    assert visitor.future.result(timeout=5)['value']['query'] == 'visitor'
    assert api.future.result(timeout=5)['value']['query'] == 'api'


def test_each_job_leaves_one_log_line_without_its_query(queue, caplog):
    caplog.set_level(logging.INFO, logger='web.research_jobs')
    blocker = queue.submit({'block': True, 'method': 'execute_search'})
    wait_for(lambda: blocker.status == 'Searching')
    waiting = queue.submit({**API, 'method': 'search_composition_logic', 'query': 'שמעון'})
    queue.cancel(waiting)
    queue.cancel(blocker)
    with pytest.raises(InterruptedError):
        blocker.future.result(timeout=5)

    def lines():
        return [r.getMessage() for r in caplog.records if r.getMessage().startswith('Research job:')]
    wait_for(lambda: len(lines()) == 2)  # a running job's line follows its answer
    lines = lines()
    assert lines[0].startswith('Research job: origin=api method=search_composition_logic '
                               'outcome=stopped while waiting waited=')
    assert lines[0].endswith('ran=0.0s warm=-')
    assert lines[1].startswith('Research job: origin=website method=execute_search outcome=stopped waited=')
    assert 'שמעון' not in '\n'.join(lines)


class _RecordingQueue:
    """Stands in for ResearchQueue: records each payload, answers with no rows."""

    def __init__(self):
        self.payloads = []

    def submit(self, payload):
        self.payloads.append(payload)
        job = Job(payload)
        job.future.set_result({'value': []})
        return job

    def position(self, job):
        return 0

    def cancel(self, job):
        pass


class _Engine:
    def execute_search(self, query_str, mode, gap, progress_callback=None, max_rows=None):
        raise AssertionError('runs in a worker, never in this process')


def test_api_engine_s_jobs_are_api_jobs_and_the_website_s_are_not(monkeypatch):
    """api_engine is the one door for the API's synchronous routes, its background jobs
    and the MCP server's; every view of its engine keeps the origin."""
    from types import SimpleNamespace
    import threading
    from web import research_jobs
    recording = _RecordingQueue()
    monkeypatch.setattr(research_jobs, 'get_queue', lambda: recording)
    website = IsolatedEngine(_Engine(), 'search')
    background = SimpleNamespace(cancel=threading.Event(), update=lambda *args: None)
    synchronous = api_engine(website, SimpleNamespace(scope={}), 30)
    engines = [website, website.with_settings(), synchronous, synchronous.with_settings(),
               api_engine(website, SimpleNamespace(scope={'research_job': background}), 30)]
    for engine in engines:
        assert engine.execute_search('ראובן', 'literal', 0, max_rows=10) == []
    assert [p['origin'] for p in recording.payloads] == [
        WEBSITE_ORIGIN, WEBSITE_ORIGIN, API_ORIGIN, API_ORIGIN, API_ORIGIN]


@pytest.mark.parametrize('native', [False, True])
def test_stop_kills_busy_process_before_reusing_slot(queue, native):
    job = queue.submit({'native_match': True} if native else {'block': True})
    wait_for(lambda: job.status == ('Native matching' if native else 'Searching'))
    pid = job.process.pid
    queue.cancel(job)
    with pytest.raises(InterruptedError):
        job.future.result(timeout=5)
    assert not psutil.pid_exists(pid)
    assert queue.submit({'next': True}).future.result(timeout=5)['value']['next']


def test_memory_watchdog_kills_worker_and_queue_recovers(queue):
    job = queue.submit({'block': True})
    wait_for(lambda: job.status == 'Searching')
    pid = job.process.pid
    # Lower the allowance below this real worker's resident memory; avoid
    # allocating hundreds of megabytes just to exercise the same watchdog.
    queue.memory_mb = 1
    with pytest.raises(ResearchJobError, match='memory allowance'):
        job.future.result(timeout=5)
    assert not psutil.pid_exists(pid)
    queue.memory_mb = 2048
    assert queue.submit({}).future.result(timeout=5)['value'] == {}


def test_crashed_worker_does_not_poison_next_job(queue):
    with pytest.raises(ResearchJobError, match='unexpectedly'):
        queue.submit({'crash': True}).future.result(timeout=5)
    assert queue.submit({'ok': True}).future.result(timeout=5)['value']['ok']


def test_waiting_for_memory_can_be_cancelled_without_starting_process(queue, monkeypatch):
    from types import SimpleNamespace
    monkeypatch.setattr(psutil, 'virtual_memory', lambda: SimpleNamespace(available=0))
    job = queue.submit({})
    wait_for(lambda: job.status == 'Waiting for memory')
    queue.cancel(job)
    with pytest.raises(InterruptedError):
        job.future.result(timeout=5)
    assert job.process is None


def test_async_wait_keeps_event_loop_responsive_and_cancels_worker(queue, monkeypatch):
    from web import research_jobs
    monkeypatch.setattr(research_jobs, 'get_queue', lambda: queue)

    class FakeEngine:
        def execute_search(self, query_str, progress_callback=None):
            raise AssertionError('must execute in subprocess')

    engine = research_jobs.IsolatedEngine(FakeEngine(), 'search')

    # This fixture worker reads block at the top level, while the engine
    # adapter submits arguments. Adapt only the test transport payload.
    submit = queue.submit
    monkeypatch.setattr(queue, 'submit', lambda payload: submit({'block': True}))

    async def exercise():
        task = asyncio.create_task(run_research_call(lambda: engine.execute_search('query')))
        ticks = 0
        for _ in range(30):
            await asyncio.sleep(0.02)
            ticks += 1
        assert not task.done()
        with queue.condition:
            job = next(iter(queue.active))
        # A busy machine can take longer than those ticks to start the process.
        deadline = time.monotonic() + 30
        while job.process is None and time.monotonic() < deadline:
            await asyncio.sleep(0.02)
        pid = job.process.pid
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        while not job.future.done():
            await asyncio.sleep(0.02)
        assert not psutil.pid_exists(pid)
        assert ticks == 30
    asyncio.run(exercise())


def test_website_routes_heavy_engines_through_workers():
    source = Path('web/main.py').read_text(encoding='utf-8')
    assert "IsolatedEngine(state.searcher, 'search')" in source
    assert "IsolatedEngine(state.lab_engine, 'lab')" in source


def test_progress_file_sharing_violation_does_not_abort_search(tmp_path, monkeypatch):
    from shared.research_worker import write_progress

    def locked(*args):
        raise PermissionError('progress reader holds the file')

    monkeypatch.setattr(Path, 'replace', locked)
    write_progress(tmp_path, {'status': 'Searching', 'progress': (1, 10)})


def test_result_loading_waits_for_memory_and_remains_cancellable(queue, monkeypatch):
    holder = {}

    def available():
        job = holder.get('job')
        if job and job.status == 'Waiting for memory to load results':
            return 0
        return 16 * 1024**3

    monkeypatch.setattr('web.research_jobs.available_memory', available)
    job = holder['job'] = queue.submit({'query': 'result'})
    wait_for(lambda: job.status == 'Waiting for memory to load results')
    queue.cancel(job)
    with pytest.raises(InterruptedError):
        job.future.result(timeout=5)


def test_os_allocation_limit_rejects_large_allocation_in_child(tmp_path):
    script = tmp_path / 'limit.py'
    script.write_text(
        'import sys\n'
        f'sys.path[:] = {sys.path!r}\n'
        'from shared.research_limits import limit_memory\n'
        'limit_memory(128 * 1024**2)\n'
        'try:\n'
        '    allocation = bytearray(256 * 1024**2)\n'
        'except MemoryError:\n'
        '    print("allocation refused")\n'
        'else:\n'
        '    raise AssertionError("allocation limit was not enforced")\n', encoding='utf-8')
    result = subprocess.run([sys.executable, str(script)], capture_output=True, text=True, timeout=10)
    assert result.returncode == 0, result.stderr
    assert 'allocation refused' in result.stdout


def test_a_shutdown_leaves_no_closed_pool_behind(monkeypatch):
    """A later lifespan in the same process (the tests run several) must get a fresh pool, not
    the one the last lifespan shut down ("cannot schedule new futures after shutdown")."""
    import web.research_jobs as research_jobs

    monkeypatch.setattr(research_jobs, "_wait_executor", None)
    monkeypatch.setattr(research_jobs, "_queue", None)
    first = research_jobs.wait_executor()
    research_jobs.shutdown_research()
    second = research_jobs.wait_executor()
    try:
        assert second is not first
        assert second.submit(lambda: 7).result(timeout=5) == 7
    finally:
        research_jobs.shutdown_research()
