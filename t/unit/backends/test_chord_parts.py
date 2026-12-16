"""Chord header tasks that return more than once, on the incr backends.

A worker reports a header task through ``mark_as_done``, and the broker can
deliver a task again, so a test can report one several times. Each test runs
against the memory and memcached cache backends, DynamoDB (moto) and GCS
(in-memory fakes of its storage and Firestore).
"""
import os
import random
import time
import warnings
from contextlib import ExitStack
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from kombu.utils.encoding import bytes_to_str
from moto import mock_aws

from celery import uuid
from celery.app.task import Context
from celery.backends.cache import CacheBackend
from celery.result import ResultSet
from t.unit import conftest
from t.unit.backends.test_cache import MockPyMemcacheMixin


class Killed(BaseException):
    """Stands for a SIGKILL: no handler in the backend may catch it."""


class ChordParts:
    """A chord whose body and errback record what they were called with."""

    #: Whether the body carries the header's size, as _chord.run sets it.
    sized = False

    def __init__(self, app, backend, size=2, task_ids=None, headers=None,
                 shape=None):
        # Header results restore with the app's backend, as in a worker.
        app._backend = self.backend = backend
        self.bodies, self.errors = [], []
        bodies, errors = self.bodies, self.errors
        app.conf.task_always_eager = True
        app.conf.task_store_eager_result = True

        @app.task(name=f'chord_parts.body.{uuid()}', shared=False)
        def body(results):
            bodies.append(results)

        @app.task(name=f'chord_parts.errback.{uuid()}', shared=False)
        def errback(request, exc, traceback):
            errors.append(exc)

        self.group_id = uuid()
        task_ids = task_ids or [uuid() for _ in range(size)]
        #: The header tasks. ``shape`` puts some of them in groups, as a
        #: chain that ends in a group does: ``[0, [1, 2]]``.
        self.tasks = [app.AsyncResult(task_id) for task_id in task_ids]

        def entries(shape):
            return [app.GroupResult(uuid(), entries(part))
                    if isinstance(part, list) else self.tasks[part]
                    for part in shape]

        self.headers = headers or (
            entries(shape) if shape else list(self.tasks))
        self.body = body.s().on_error(errback.s())
        if self.sized:
            # As _chord._descend counts it: each task of a group in the
            # header returns to the chord.
            def count(results):
                return sum(count(r.results) if isinstance(r, ResultSet)
                           else 1 for r in results)
            self.body['chord_size'] = count(self.headers)
        self.body.freeze()
        backend.apply_chord((self.group_id, self.headers), self.body)

    def returns(self, index, ignore_result=False, task_id=None):
        """Report header task ``index`` as done, with its index as result."""
        request = Context(id=task_id or self.tasks[index].id,
                          group=self.group_id,
                          group_index=index, chord=self.body,
                          task='header', ignore_result=ignore_result)
        self.backend.mark_as_done(request.id, index, request=request)

    def fails(self, index, ignore_result=False):
        """Report header task ``index`` as failed, with its failure stored."""
        request = Context(id=self.tasks[index].id, group=self.group_id,
                          group_index=index, chord=self.body,
                          task='header', ignore_result=ignore_result)
        self.backend.mark_as_failure(
            request.id, ValueError('boom'), request=request)

    def killed(self, index):
        """Report header task ``index``, killed after it stored its result."""
        with ExitStack() as stack:
            stack.enter_context(
                patch.object(self.backend, 'incr', side_effect=Killed))
            # As with SIGKILL, the backend can't clean up after this run.
            for cleanup in ('delete', '_delete_chord_key'):
                if hasattr(self.backend, cleanup):
                    stack.enter_context(patch.object(self.backend, cleanup))
            try:
                self.returns(index)
            except Killed:
                pass

    def together(self, first, second):
        """Report ``second`` while ``first`` is right after its count."""
        incr = self.backend.incr

        def incr_then_second(key):
            value = incr(key)
            with patch.object(self.backend, 'incr', incr):
                self.returns(second)
            return value

        with patch.object(self.backend, 'incr', side_effect=incr_then_second):
            self.returns(first)

    def retries(self, index):
        """Report header task ``index`` as retrying, with the same task id."""
        task_id = self.tasks[index].id
        self.backend.mark_as_retry(task_id, KeyError(index))

    def expire_group(self):
        """Remove the saved group, as when the chord outlived its expiry."""
        self.backend.delete(self.backend.get_key_for_group(self.group_id))


class FakeBlob:
    def __init__(self, blobs, key):
        self.blobs, self.key = blobs, key

    def download_as_bytes(self, retry=None):
        from celery.backends.gcs import storage
        if self.key not in self.blobs:
            raise storage.blob.NotFound('no blob')
        return self.blobs[self.key]

    def upload_from_string(self, value, retry=None):
        self.blobs[self.key] = value

    def exists(self):
        return self.key in self.blobs

    def delete(self, retry=None):
        del self.blobs[self.key]


class FakeDocument:
    """A Firestore document, with the operations the GCS backend uses."""

    def __init__(self, docs, key):
        self.docs, self.key = docs, bytes_to_str(key)

    def set(self, data, merge=False, retry=None):
        from celery.backends.gcs import firestore
        doc = self.docs.setdefault(self.key, {}) if merge else {}
        for field, value in data.items():
            if isinstance(value, firestore.Increment):
                value = doc.get(field, 0) + value.value
            doc[field] = value
        self.docs[self.key] = doc
        return SimpleNamespace(transform_results=[
            SimpleNamespace(integer_value=value)])

    def create(self, data, retry=None):
        from google.api_core.exceptions import AlreadyExists
        if self.key in self.docs:
            raise AlreadyExists('document exists')
        self.docs[self.key] = dict(data)

    def get(self):
        return SimpleNamespace(to_dict=lambda: self.docs.get(self.key))

    def delete(self):
        self.docs.pop(self.key, None)


class FakeFirestore:
    def __init__(self, docs):
        self.docs = docs

    def get_all(self, documents):
        for doc in documents:
            yield SimpleNamespace(id=doc.key, exists=doc.key in self.docs)

    def batch(self):
        deletes = []
        return SimpleNamespace(
            delete=deletes.append,
            commit=lambda: [doc.delete() for doc in deletes])


@pytest.fixture(autouse=True, params=[False, True], ids=['unsized', 'sized'])
def sized(request, monkeypatch):
    # _chord.run puts the header's size in the body (#11045). A body from a
    # generator header, or from an earlier version, has none.
    monkeypatch.setattr(ChordParts, 'sized', request.param)
    return request.param


@pytest.fixture(params=['memory', 'pymemcache', 'dynamodb', 'gcs'])
def backend(request, app):
    # A chord that completes too early fails on the join.
    app.conf.result_chord_join_timeout = 0.1
    if request.param == 'memory':
        yield CacheBackend(backend='memory://', app=app)
    elif request.param == 'pymemcache':
        with MockPyMemcacheMixin().mock_pymemcache():
            with conftest.reset_modules('celery.backends.cache'):
                from celery.backends import cache
                yield cache.CacheBackend(
                    backend='memcache://127.0.0.1:11211/', app=app)
    elif request.param == 'dynamodb':
        from celery.backends.dynamodb import DynamoDBBackend

        # Its get() and set() format bytes keys with str(), which python -bb
        # turns into an error.
        with mock_aws(), warnings.catch_warnings():
            warnings.simplefilter('ignore', BytesWarning)
            yield DynamoDBBackend(app=app, url='dynamodb://@us-east-1')
    else:
        from celery.backends.gcs import GCSBackend
        app.conf.gcs_bucket, app.conf.gcs_project = 'bucket', 'project'
        with patch.object(GCSBackend, '_is_firestore_ttl_policy_enabled',
                          return_value=True):
            gcs = GCSBackend(app=app)
        blobs, docs = {}, {}
        gcs._get_blob = lambda key: FakeBlob(blobs, key)
        gcs._firestore_document = lambda key: FakeDocument(docs, key)
        gcs._firestore_client = FakeFirestore(docs)
        gcs._firestore_pid = os.getpid()
        yield gcs


def test_a_header_task_returning_twice_counts_once(app, backend):
    chord = ChordParts(app, backend)
    chord.returns(0)
    chord.returns(0)
    assert chord.bodies == []
    chord.returns(1)
    assert chord.bodies == [[0, 1]]
    assert chord.errors == []


def test_a_copy_after_completion_calls_no_errback(app, backend):
    chord = ChordParts(app, backend)
    chord.returns(0)
    chord.returns(1)
    chord.returns(1)
    chord.returns(0)
    assert chord.bodies == [[0, 1]]
    assert chord.errors == []


def test_a_header_task_killed_before_it_counted_counts_again(app, backend):
    chord = ChordParts(app, backend)
    chord.killed(0)
    chord.returns(1)
    assert chord.bodies == []
    chord.returns(0)
    assert chord.bodies == [[0, 1]]
    assert chord.errors == []


def test_an_expired_group_fails_the_chord_once(app, backend):
    chord = ChordParts(app, backend)
    chord.returns(0)
    chord.expire_group()
    chord.returns(1)
    chord.returns(1)
    assert chord.bodies == []
    assert [str(exc) for exc in chord.errors] == [
        f'GroupResult {chord.group_id} no longer exists']


def test_a_header_task_ignoring_its_result_fails_the_chord_once(app, backend):
    chord = ChordParts(app, backend, size=3)
    chord.returns(0, ignore_result=True)
    chord.returns(0, ignore_result=True)
    chord.returns(1, ignore_result=True)
    chord.returns(2)
    assert chord.bodies == []
    assert [str(exc) for exc in chord.errors] == [
        f'Chord header task header[{chord.headers[0].id}] ignores its '
        'result: header tasks must store it']


def test_a_stored_failure_of_a_header_ignoring_its_result(app, backend):
    # With store_errors_even_if_ignored the failure is stored, so the chord
    # reports that failure, as it does for any other header task.
    chord = ChordParts(app, backend)
    chord.returns(0)
    chord.fails(1, ignore_result=True)
    assert chord.bodies == []
    assert len(chord.errors) == 1
    assert "ValueError('boom')" in str(chord.errors[0])
    assert 'ignores its result' not in str(chord.errors[0])


def test_a_done_chord_keeps_only_its_done_key(app, backend):
    # Nothing else removes these keys on a backend without an expiry. The
    # done key stays, to stop a copy of a header task that returns later.
    size = 30  # more than one DynamoDB batch of 25
    chord = ChordParts(app, backend, size=size)
    part_keys = [backend._get_key_for_chord_part(chord.group_id, header.id)
                 for header in chord.headers]
    for index in range(size - 1):
        chord.returns(index)
    assert all(backend._chord_keys_exist(part_keys[:-1]))
    chord.returns(size - 1)
    assert chord.bodies == [list(range(size))]
    assert not any(backend._chord_keys_exist(part_keys))
    chord.returns(0)
    assert chord.bodies == [list(range(size))] and chord.errors == []
    assert not backend._claim_chord(chord.group_id)


def test_a_lost_header_result_fails_the_chord_once(app, backend):
    chord = ChordParts(app, backend)
    chord.returns(0)
    chord.returns(0)
    # Header task 1 hasn't returned yet: wait for its result.
    assert chord.errors == []
    # Header task 0's result is lost, as when memcached evicts it.
    backend.delete(backend.get_key_for_task(chord.headers[0].id))
    chord.returns(1)
    chord.returns(1)
    assert chord.bodies == []
    assert [str(exc) for exc in chord.errors] == [
        f'Chord header results missing: {chord.headers[0].id}']


def test_a_header_task_returning_during_the_check_is_not_lost(app, backend):
    chord = ChordParts(app, backend)
    chord.returns(0)
    keys_exist = backend._chord_keys_exist

    def header_1_returns_first(keys):
        # Header task 1 stores its result and its key right after the
        # results were read, and hasn't counted yet.
        with patch.object(backend, '_chord_keys_exist', keys_exist):
            chord.killed(1)
        return keys_exist(keys)

    with patch.object(backend, '_chord_keys_exist',
                      side_effect=header_1_returns_first):
        chord.returns(0)
    assert chord.errors == []
    assert chord.bodies == [[0, 1]]


@pytest.mark.parametrize('backend', ['pymemcache'], indirect=True)
def test_a_header_result_that_expired_fails_the_chord(app, backend):
    # A backlog stretched the chord past the lifetime of its first result,
    # while later header tasks kept the group and counter alive.
    from pymemcache.test import utils
    lifetime, start = backend._chord_result_expires, time.time()
    chord = ChordParts(app, backend, size=3)
    for index, age in enumerate((0, 0.6, 1.2)):
        clock = SimpleNamespace(time=lambda: start + age * lifetime)
        with patch.object(utils, 'time', clock):
            chord.returns(index)
    assert chord.bodies == []
    assert [str(exc) for exc in chord.errors] == [
        f'Chord header results missing: {chord.headers[0].id}']


def test_header_entries_sharing_a_task_id(app, backend):
    # A frozen signature used twice in a header has one task id.
    task_id = uuid()
    chord = ChordParts(app, backend, task_ids=[task_id, task_id])
    chord.returns(0)
    chord.returns(1)
    assert len(chord.bodies) == 1
    assert chord.errors == []


def test_a_header_chain_ending_in_a_group(app, backend):
    # Its header entry is the group: the tasks of the group return to the
    # chord, and no result is stored under the id of the group.
    group_tasks = [app.AsyncResult(uuid()), app.AsyncResult(uuid())]
    chord = ChordParts(app, backend, headers=[
        app.GroupResult(uuid(), group_tasks), app.AsyncResult(uuid())])
    chord.returns(0, task_id=group_tasks[0].id)
    chord.returns(1, task_id=group_tasks[1].id)
    assert chord.bodies == []
    chord.returns(2, task_id=chord.headers[1].id)
    assert chord.bodies == [[[0, 1], 2]]
    assert chord.errors == []
    # The keys of its header tasks are deleted with the others.
    assert not any(backend._chord_keys_exist([
        backend._get_key_for_chord_part(chord.group_id, result.id)
        for result in (*group_tasks, chord.headers[1])]))


def test_a_header_group_with_a_group_in_it(app, backend):
    # chain(a, group(b, chain(c, group(d, e)))) in a header.
    inner = [app.AsyncResult(uuid()), app.AsyncResult(uuid())]
    outer = [app.AsyncResult(uuid()), app.GroupResult(uuid(), inner)]
    chord = ChordParts(app, backend, headers=[
        app.GroupResult(uuid(), outer), app.AsyncResult(uuid())])
    chord.returns(0, task_id=outer[0].id)
    chord.returns(1, task_id=inner[0].id)
    chord.returns(2, task_id=chord.headers[1].id)
    assert chord.bodies == []
    chord.returns(3, task_id=inner[1].id)
    assert chord.bodies == [[[0, [1, 3]], 2]]
    assert chord.errors == []


def test_a_task_of_a_header_group_returning_twice_counts_once(app, backend):
    group_tasks = [app.AsyncResult(uuid()), app.AsyncResult(uuid())]
    chord = ChordParts(app, backend, headers=[
        app.GroupResult(uuid(), group_tasks), app.AsyncResult(uuid())])
    chord.returns(0, task_id=group_tasks[0].id)
    chord.returns(0, task_id=group_tasks[0].id)
    chord.returns(2, task_id=chord.headers[1].id)
    assert chord.bodies == []
    chord.returns(1, task_id=group_tasks[1].id)
    chord.returns(1, task_id=group_tasks[1].id)
    assert chord.bodies == [[[0, 1], 2]]
    assert chord.errors == []


def test_a_header_group_is_checked_once_all_its_tasks_returned(app, backend):
    # The chord waits for each task of the group: checking for the results
    # on every part after the first few reads them all again each time.
    group_tasks = [app.AsyncResult(uuid()) for _ in range(5)]
    chord = ChordParts(app, backend, headers=[
        app.GroupResult(uuid(), group_tasks), app.AsyncResult(uuid())])
    with patch.object(backend, '_complete_chord_once',
                      wraps=backend._complete_chord_once) as complete:
        for index, result in enumerate(group_tasks):
            chord.returns(index, task_id=result.id)
        assert complete.call_count == 0
        chord.returns(5, task_id=chord.headers[1].id)
    assert complete.call_count == 1
    assert chord.bodies == [[[0, 1, 2, 3, 4], 5]]


@pytest.mark.parametrize('backend', ['memory'], indirect=True)
def test_the_results_of_a_header_group_expire_as_the_others(app, backend):
    backend.expires, backend._chord_expires = 100, 600
    group_tasks = [app.AsyncResult(uuid()), app.AsyncResult(uuid())]
    chord = ChordParts(app, backend, headers=[
        app.GroupResult(uuid(), group_tasks), app.AsyncResult(uuid())])
    keys = [backend.get_key_for_task(result.id) for result in group_tasks]
    with patch.object(backend, 'expire') as expire:
        chord.returns(0, task_id=group_tasks[0].id)
        chord.returns(1, task_id=group_tasks[1].id)
        # Each part keeps its result for as long as the chord can take.
        for key in keys:
            expire.assert_any_call(key, 600)
        expire.reset_mock()
        chord.returns(2, task_id=chord.headers[1].id)
    # The chord is done: back to the lifetime of any result.
    for key in keys:
        expire.assert_any_call(key, 100)


def test_a_lost_result_in_a_header_group_fails_the_chord_once(app, backend):
    group_tasks = [app.AsyncResult(uuid()), app.AsyncResult(uuid())]
    chord = ChordParts(app, backend, headers=[
        app.GroupResult(uuid(), group_tasks), app.AsyncResult(uuid())])
    chord.returns(0, task_id=group_tasks[0].id)
    chord.returns(1, task_id=group_tasks[1].id)
    backend.delete(backend.get_key_for_task(group_tasks[0].id))
    chord.returns(2, task_id=chord.headers[1].id)
    chord.returns(2, task_id=chord.headers[1].id)
    assert chord.bodies == []
    assert len(chord.errors) == 1
    assert group_tasks[0].id in str(chord.errors[0])


def test_add_chord_key_counts_a_retried_write_as_its_own(backend):
    # A client that lost the reply to its write sends it again.
    key = backend.get_key_for_chord(uuid(), '.done')
    assert backend._add_chord_key(key, 'run 1') is True
    assert backend._add_chord_key(key, 'run 1') is True
    assert backend._add_chord_key(key, 'run 2') is False


@pytest.mark.parametrize('backend', ['memory'], indirect=True)
def test_a_worker_of_an_earlier_version_runs_a_part(app, backend):
    chord = ChordParts(app, backend)
    with patch.object(backend, 'implements_add', False):
        chord.returns(0)
    chord.returns(1)
    assert chord.bodies == [[0, 1]]
    assert chord.errors == []


def random_chord_events(rng):
    """Return a chord size and a random order of its header tasks' reports.

    Each header task returns one to three times, after zero to two retries.
    Some runs are killed before they count, some return while another part
    is right after its count, and some chords lose their saved group.
    """
    size = rng.randint(1, 4)
    pending = []
    for i in range(size):
        runs = [('returns', i)] * rng.randint(1, 3)
        if rng.random() < 0.3:
            runs.insert(rng.randrange(len(runs) + 1), ('killed', i))
        pending.append([('retries', i)] * rng.randint(0, 2) + runs)
    events = []
    while any(pending):
        event = rng.choice([p for p in pending if p]).pop(0)
        others = [p for p in pending if p and p[0][0] == 'returns']
        if event[0] == 'returns' and others and rng.random() < 0.2:
            event = ('together', (event[1], rng.choice(others).pop(0)[1]))
        events.append(event)
    if rng.random() < 0.2:
        events.insert(rng.randrange(len(events) + 1), ('expire_group', None))
    return size, events


def random_header_shape(rng, size, depth=0):
    """Return the header tasks, some of them in groups: ``[0, [1, [2, 3]]]``.

    A chain in the header that ends in a group puts the group in the header.
    """
    shape, index = [], 0
    while index < size:
        if depth < 2 and rng.random() < 0.4:
            length = rng.randint(1, size - index)
            group = random_header_shape(rng, length, depth + 1)
            shape.append(_shifted(group, index))
            index += length
        else:
            shape.append(index)
            index += 1
    return shape


def _shifted(shape, by):
    return [_shifted(part, by) if isinstance(part, list) else part + by
            for part in shape]


def test_random_chords(app, backend):
    """Check random chords against a model of the chord's bookkeeping.

    Every run stores its result, then counts. The chord completes once, at
    the first count that reaches its size once every result is stored. The
    first run that finds the group lost before that fails the chord. GCS
    counts before it reads the group, so a run killed before it counts
    doesn't see a lost group there.
    """
    gcs = type(backend).__name__ == 'GCSBackend'
    for seed in range(300 if isinstance(backend, CacheBackend) else 50):
        rng = random.Random(seed)
        size, events = random_chord_events(rng)
        # Every other chord has groups in its header.
        shape = random_header_shape(rng, size) if seed % 2 else list(range(size))
        chord = ChordParts(app, backend, size, shape=shape)
        stored, count = set(), 0
        completed = expired = done = False
        errors = 0

        def run(index, killed=False):
            # Return whether the run counted.
            nonlocal count, done, errors
            if done:
                return False
            if expired and not (gcs and killed):
                done = True
                errors += 1
                return False
            stored.add(index)
            count += not killed
            return not killed

        def check():
            nonlocal completed, done
            if not done and count >= size and len(stored) == size:
                completed = done = True

        for event, arg in events:
            if event == 'expire_group':
                expired = expired or not done
                chord.expire_group()
                continue
            getattr(chord, event)(*(arg if event == 'together' else (arg,)))
            if event == 'returns' and run(arg):
                check()
            elif event == 'killed':
                run(arg, killed=True)
            elif event == 'together' and run(arg[0]):
                if run(arg[1]):
                    check()
                check()
        context = f'seed={seed} shape={shape} events={events}'
        assert chord.bodies == ([shape] if completed else []), context
        assert len(chord.errors) == errors, context
