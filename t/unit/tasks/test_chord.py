import time
from contextlib import contextmanager
from unittest.mock import Mock, PropertyMock, patch, sentinel

import pytest
from kombu.exceptions import OperationalError
from kombu.serialization import dumps, loads

from celery import canvas, group, result, states, uuid
from celery.canvas import Signature
from celery.exceptions import ChordError, MaxRetriesExceededError, Reject, Retry
from celery.result import AsyncResult, EagerResult, GroupResult


def passthru(x):
    return x


class AnySignatureWithTask(Signature):
    def __eq__(self, other):
        return self.task == other.task


class ChordCase:

    def setup_method(self):

        @self.app.task(shared=False)
        def add(x, y):
            return x + y
        self.add = add


class TSR(GroupResult):
    is_ready = True
    value = None

    def ready(self):
        return self.is_ready

    def join(self, propagate=True, **kwargs):
        if propagate:
            for value in self.value:
                if isinstance(value, Exception):
                    raise value
        return self.value
    join_native = join

    def _failed_join_report(self):
        for value in self.value:
            if isinstance(value, Exception):
                yield EagerResult('some_id', value, 'FAILURE')


class TSRNoReport(TSR):

    def _failed_join_report(self):
        return iter([])


@contextmanager
def patch_unlock_retry(app):
    unlock = app.tasks['celery.chord_unlock']
    retry = Mock()
    retry.return_value = Retry()
    prev, unlock.retry = unlock.retry, retry
    try:
        yield unlock, retry
    finally:
        unlock.retry = prev


class test_unlock_chord_task(ChordCase):

    def test_unlock_ready(self):

        class AlwaysReady(TSR):
            is_ready = True
            value = [2, 4, 8, 6]

        with self._chord_context(AlwaysReady) as (cb, retry, _):
            cb.type.apply_async.assert_called_with(
                ([2, 4, 8, 6],), {}, task_id=cb.id,
            )
            # didn't retry
            assert not retry.call_count

    def test_unlock_ready_with_serialized_callback(self):

        @self.app.task(shared=False)
        def callback(*args, **kwargs):
            pass

        class AlwaysReady(TSR):
            is_ready = True
            value = [2, 4]

        applied = []

        def record_apply_async(args, kwargs, **options):
            applied.append(args)

        callback.apply_async = record_apply_async

        unlock_chord = self.app.tasks['celery.chord_unlock']
        unlock_chord(
            'group_id', dict(callback.s()),
            result=[],
            GroupResult=AlwaysReady,
        )

        assert applied == [([2, 4],)]

    def test_unlock_redelivered_after_dispatch_does_not_redispatch(self):
        class AlwaysReady(TSR):
            is_ready = True
            value = [2, 4, 8, 6]

        with self._chord_context(AlwaysReady) as (cb, retry, _):
            cb.type.apply_async.assert_called_once()
            # Broker redelivery after a lost worker (task_acks_late):
            # the same chord_unlock runs again with the same group id
            # and must find the body already dispatched (#11037).
            self.app.tasks['celery.chord_unlock'](
                self.chord_group_id, cb,
                result=[
                    self.app.AsyncResult(r) for r in ['1', 2, 3]
                ],
                GroupResult=AlwaysReady,
            )
            cb.type.apply_async.assert_called_once()
            assert not retry.call_count

    def test_unlock_redelivered_after_join_failure_does_not_fail_again(self):
        class Failed(TSR):
            is_ready = True
            value = [2, KeyError('foo'), 8, 6]

        with self._chord_context(Failed) as (cb, retry, fail_current):
            fail_current.assert_called_once()
            self.app.tasks['celery.chord_unlock'](
                self.chord_group_id, cb,
                result=[
                    self.app.AsyncResult(r) for r in ['1', 2, 3]
                ],
                GroupResult=Failed,
            )
            cb.type.apply_async.assert_not_called()
            fail_current.assert_called_once()

    def test_unlock_ready_failed_stores_the_failure_on_the_body(self):
        # The other tests replace fail_from_current_stack with a mock.
        # This one runs the real method, which needs an exception being
        # handled when chord_error_from_stack() calls it.
        class Failed(TSR):
            is_ready = True
            value = [2, KeyError('foo'), 8, 6]

        def setup(callback):
            del self.app.backend.fail_from_current_stack

        with self._chord_context(Failed, setup) as (cb, retry, _):
            cb.type.apply_async.assert_not_called()
            meta = self.app.backend.get_task_meta(cb.id)
            assert meta['status'] == 'FAILURE'
            assert isinstance(meta['result'], ChordError)

    def test_unlock_not_ready_does_not_claim(self):
        class NeverReady(TSR):
            is_ready = False

        class AlwaysReady(TSR):
            is_ready = True
            value = [2, 4, 8, 6]

        with self._chord_context(NeverReady, interval=10, max_retries=30) \
                as (cb, retry, fail):
            cb.type.apply_async.assert_not_called()
            retry.assert_called_with(countdown=10, max_retries=30)
            fail.assert_not_called()
            # Polling must not claim the chord: once the header is
            # ready, a later run of the same polling chain still
            # dispatches the body.
            self.app.tasks['celery.chord_unlock'](
                self.chord_group_id, cb,
                result=[
                    self.app.AsyncResult(r) for r in ['1', 2, 3]
                ],
                GroupResult=AlwaysReady,
            )
            cb.type.apply_async.assert_called_once()

    def test_unlock_while_another_worker_finishes_retries(self):
        @self.app.task(shared=False)
        def callback(*args, **kwargs):
            pass

        class AlwaysReady(TSR):
            is_ready = True
            value = [2, 4]

        group_id = uuid()
        status, _token = self.app.backend.try_claim_chord_unlock(group_id)
        assert status == 'claimed'
        callback.apply_async = Mock()
        unlock_chord = self.app.tasks['celery.chord_unlock']
        with patch_unlock_retry(self.app) as (unlock, retry):
            with pytest.raises(Retry):
                unlock_chord(
                    group_id, callback.s(), interval=10, max_retries=30,
                    result=[], GroupResult=AlwaysReady,
                )
        retry.assert_called_with(countdown=10, max_retries=30)
        callback.apply_async.assert_not_called()

    def test_unlock_takes_over_abandoned_claim(self):
        @self.app.task(shared=False)
        def callback(*args, **kwargs):
            pass

        class AlwaysReady(TSR):
            is_ready = True
            value = [2, 4]

        group_id = uuid()
        backend = self.app.backend
        backend.store_result(
            backend._chord_unlock_claim_id(group_id),
            {'token': 'lost-worker', 'claimed_at': time.time() - 3600},
            states.STARTED,
        )
        applied = []
        callback.apply_async = Mock(
            side_effect=lambda *a, **kw: applied.append(a))
        unlock_chord = self.app.tasks['celery.chord_unlock']
        unlock_chord(
            group_id, callback.s(),
            result=[], GroupResult=AlwaysReady,
        )
        assert len(applied) == 1

    def test_unlock_dispatches_body_when_the_claim_raises(self):
        # A backend that cannot answer the claim must not lose the body.
        class AlwaysReady(TSR):
            is_ready = True
            value = [2, 4, 8, 6]

        with patch.object(self.app.backend, 'try_claim_chord_unlock',
                          side_effect=RuntimeError('backend down')):
            with self._chord_context(AlwaysReady) as (cb, retry, _):
                cb.type.apply_async.assert_called_once()
                assert not retry.call_count

    def test_unlock_retry_refused_when_another_worker_finishes(self):
        # The copy that finds another worker's fresh claim retries;
        # if the retry itself cannot be scheduled, the chord is left
        # to that worker instead of being failed or dispatched twice.
        @self.app.task(shared=False)
        def callback(*args, **kwargs):
            pass

        class AlwaysReady(TSR):
            is_ready = True
            value = [2, 4]

        group_id = uuid()
        status, _token = self.app.backend.try_claim_chord_unlock(group_id)
        assert status == 'claimed'
        callback.apply_async = Mock()
        unlock_chord = self.app.tasks['celery.chord_unlock']
        with patch_unlock_retry(self.app) as (unlock, retry):
            retry.side_effect = RuntimeError('broker down')
            unlock_chord(
                group_id, callback.s(), interval=10, max_retries=30,
                result=[], GroupResult=AlwaysReady,
            )
        retry.assert_called_with(countdown=10, max_retries=30)
        callback.apply_async.assert_not_called()

    def test_deps_ready_fails(self):
        GroupResult = Mock(name='GroupResult')
        GroupResult.return_value.ready.side_effect = KeyError('foo')
        unlock_chord = self.app.tasks['celery.chord_unlock']

        callback = Mock()
        with patch.object(self.app.backend, 'chord_error_from_stack') as fail:
            with pytest.raises(KeyError):
                unlock_chord('groupid', callback, result=[Mock()],
                             GroupResult=GroupResult, result_from_tuple=Mock())
        fail.assert_called_once()
        assert isinstance(fail.call_args[1]['exc'], ChordError)

    @pytest.mark.parametrize('error', [IOError, OperationalError])
    def test_callback_fails(self, error):
        self.app.conf.task_publish_retry_policy = {
            'max_retries': 2, 'interval_start': 0, 'interval_step': 0, 'interval_max': 0,
        }

        class AlwaysReady(TSR):
            is_ready = True
            value = [2, 4, 8, 6]

        def setup(callback):
            callback.apply_async.side_effect = error()

        with self._chord_context(AlwaysReady, setup) as (cb, retry, fail):
            fail.assert_called()
            assert fail.call_args[0][0] == cb.id
            assert isinstance(fail.call_args[1]['exc'], ChordError)

    def test_callback_publish_retry_keeps_the_ready_header(self):
        from contextlib import contextmanager

        @contextmanager
        def reraise_as_library_errors():
            yield

        class AlwaysReady(TSR):
            value = [2, 4]

        from celery.app.task import Task

        producer = Mock(name='producer')
        producer.connection.recoverable_connection_errors = ()
        producer.publish.side_effect = [OperationalError('refused'), None]
        producer.connection._reraise_as_library_errors = reraise_as_library_errors

        def setup(callback):
            callback.apply_async = Task.apply_async.__get__(
                callback, callback.__class__,
            )

        acquire = Mock(name='producer_or_acquire')
        acquire.return_value.__enter__ = Mock(return_value=producer)
        acquire.return_value.__exit__ = Mock(return_value=False)
        with patch.object(self.app, 'producer_or_acquire', acquire):
            with self._chord_context(AlwaysReady, setup) as (cb, retry, fail):
                assert producer.publish.call_count == 2
                retry.assert_not_called()
                fail.assert_not_called()

    def test_retry_refused_fails_chord(self):
        class NeverReady(TSR):
            is_ready = False

        def setup(callback):
            self.app.tasks['celery.chord_unlock'].retry.side_effect = Reject(
                OSError('refused'), requeue=False)

        with pytest.raises(Reject):
            with self._chord_context(NeverReady, setup):
                pass
        fail = self.app.backend.fail_from_current_stack
        fail.assert_called()
        assert fail.call_args[0][0] == 'callback_id'
        assert isinstance(fail.call_args[1]['exc'], ChordError)

    def test_retries_exhausted_fails_chord(self):
        class NeverReady(TSR):
            is_ready = False

        def setup(callback):
            self.app.tasks['celery.chord_unlock'].retry.side_effect = (
                MaxRetriesExceededError())

        with pytest.raises(MaxRetriesExceededError):
            with self._chord_context(NeverReady, setup):
                pass
        fail = self.app.backend.fail_from_current_stack
        fail.assert_called()
        assert isinstance(fail.call_args[1]['exc'], ChordError)

    def test_ready_error_then_retry_refused_fails_chord(self):
        class ReadyRaises(TSR):
            def ready(self):
                raise KeyError('backend down')

        def setup(callback):
            self.app.tasks['celery.chord_unlock'].retry.side_effect = Reject(
                OSError('refused'), requeue=False)

        with pytest.raises(Reject):
            with self._chord_context(ReadyRaises, setup):
                pass
        fail = self.app.backend.fail_from_current_stack
        fail.assert_called()
        exc = fail.call_args[1]['exc']
        assert isinstance(exc, ChordError)
        assert 'refused' in str(exc)
        assert 'backend down' in str(exc)

    def test_unlock_ready_failed(self):

        class Failed(TSR):
            is_ready = True
            value = [2, KeyError('foo'), 8, 6]

        with self._chord_context(Failed) as (cb, retry, fail_current):
            cb.type.apply_async.assert_not_called()
            # didn't retry
            assert not retry.call_count
            fail_current.assert_called()
            assert fail_current.call_args[0][0] == cb.id
            assert isinstance(fail_current.call_args[1]['exc'], ChordError)
            assert 'some_id' in str(fail_current.call_args[1]['exc'])

    def test_unlock_ready_failed_no_culprit(self):
        class Failed(TSRNoReport):
            is_ready = True
            value = [2, KeyError('foo'), 8, 6]

        with self._chord_context(Failed) as (cb, retry, fail_current):
            fail_current.assert_called()
            assert fail_current.call_args[0][0] == cb.id
            assert isinstance(fail_current.call_args[1]['exc'], ChordError)

    @contextmanager
    def _chord_context(self, ResultCls, setup=None, **kwargs):
        @self.app.task(shared=False)
        def callback(*args, **kwargs):
            pass
        self.app.finalize()

        pts, result.GroupResult = result.GroupResult, ResultCls
        callback.apply_async = Mock()
        callback_s = callback.s()
        callback_s.id = 'callback_id'
        fail_current = self.app.backend.fail_from_current_stack = Mock()
        try:
            with patch_unlock_retry(self.app) as (unlock, retry):
                signature, canvas.maybe_signature = (
                    canvas.maybe_signature, passthru,
                )
                if setup:
                    setup(callback)
                try:
                    assert self.app.tasks['celery.chord_unlock'] is unlock
                    # A real chord run always gets a fresh group id, and
                    # chord_unlock now records its dispatch against it
                    # (#11037), so reuse across tests would look like a
                    # redelivery of an already finished chord.
                    self.chord_group_id = uuid()
                    try:
                        unlock(
                            self.chord_group_id, callback_s,
                            result=[
                                self.app.AsyncResult(r) for r in ['1', 2, 3]
                            ],
                            GroupResult=ResultCls, **kwargs
                        )
                    except Retry:
                        pass
                finally:
                    canvas.maybe_signature = signature
                yield callback_s, retry, fail_current
        finally:
            result.GroupResult = pts

    def test_when_not_ready(self):
        class NeverReady(TSR):
            is_ready = False

        with self._chord_context(NeverReady, interval=10, max_retries=30) \
                as (cb, retry, fail):
            cb.type.apply_async.assert_not_called()
            # did retry, and didn't fail the chord
            retry.assert_called_with(countdown=10, max_retries=30)
            fail.assert_not_called()

    def test_when_not_ready_preserves_exchange_type(self):
        class NeverReady(TSR):
            is_ready = False

        with self._chord_context(
            NeverReady, interval=10,
            max_retries=30, _chord_unlock_exchange_type='headers',
        ) as (cb, retry, _):
            cb.type.apply_async.assert_not_called()
            retry.assert_called_with(
                countdown=10,
                max_retries=30,
                exchange_type='headers',
            )

    def test_when_not_ready_with_configured_chord_retry_interval(self):
        class NeverReady(TSR):
            is_ready = False

        self.app.conf.result_chord_retry_interval, prev = 42, self.app.conf.result_chord_retry_interval
        try:
            with self._chord_context(NeverReady, max_retries=30) as (cb, retry, _):
                cb.type.apply_async.assert_not_called()
                # did retry
                retry.assert_called_with(countdown=42, max_retries=30)
        finally:
            self.app.conf.result_chord_retry_interval = prev

    def test_is_in_registry(self):
        assert 'celery.chord_unlock' in self.app.tasks

    def _test_unlock_join_timeout(self, timeout):
        class MockJoinResult(TSR):
            is_ready = True
            value = [(None,)]
            join = Mock(return_value=value)
            join_native = join

        self.app.conf.result_chord_join_timeout = timeout
        with self._chord_context(MockJoinResult):
            MockJoinResult.join.assert_called_with(
                timeout=timeout,
                propagate=True,
            )

    def test_unlock_join_timeout_default(self):
        self._test_unlock_join_timeout(
            timeout=self.app.conf.result_chord_join_timeout,
        )

    def test_unlock_join_timeout_custom(self):
        self._test_unlock_join_timeout(timeout=5.0)

    def test_unlock_with_chord_params_default(self):
        @self.app.task(shared=False)
        def mul(x, y):
            return x * y

        from celery import chord
        g = group(mul.s(1, 1), mul.s(2, 2))
        body = mul.s()
        ch = chord(g, body, interval=10)

        with patch.object(ch, 'run') as run:
            ch.apply_async()
            run.assert_called_once_with(
                AnySignatureWithTask(g),
                mul.s(),
                (),
                task_id=None,
                kwargs={},
                interval=10,
            )

    def test_unlock_with_chord_params_and_task_id(self):
        @self.app.task(shared=False)
        def mul(x, y):
            return x * y

        from celery import chord
        g = group(mul.s(1, 1), mul.s(2, 2))
        body = mul.s()
        ch = chord(g, body, interval=10)

        with patch.object(ch, 'run') as run:
            ch.apply_async(task_id=sentinel.task_id)

            run.assert_called_once_with(
                AnySignatureWithTask(g),
                mul.s(),
                (),
                task_id=sentinel.task_id,
                kwargs={},
                interval=10,
            )


class test_chord(ChordCase):

    def test_eager(self):
        from celery import chord

        @self.app.task(shared=False)
        def addX(x, y):
            return x + y

        @self.app.task(shared=False)
        def sumX(n):
            return sum(n)

        self.app.conf.task_always_eager = True
        x = chord(addX.s(i, i) for i in range(10))
        body = sumX.s()
        result = x(body)
        assert result.get() == sum(i + i for i in range(10))

    def test_apply(self):
        self.app.conf.task_always_eager = False
        from celery import chord

        m = Mock()
        m.app.conf.task_always_eager = False
        m.AsyncResult = AsyncResult
        prev, chord.run = chord.run, m
        try:
            x = chord(self.add.s(i, i) for i in range(10))
            body = self.add.s(2)
            result = x(body)
            assert result.id
            # does not modify original signature
            with pytest.raises(KeyError):
                body.options['task_id']
            chord.run.assert_called()
        finally:
            chord.run = prev

    def test_nested_chord_with_single_task_inner_chord(self):
        """Regression test for #3885.

        A nested chord containing an inner chord with a single task used to
        raise KeyError: 0 when submitted with apply_async().
        """
        from celery import chord

        workflow = chord(
            [
                chord(
                    [
                        self.add.s(1, 2),
                        self.add.s(3, 4),
                    ],
                    body=self.add.s(4),
                    app=self.app,
                ),
                chord(
                    [
                        self.add.s(5, 6),
                    ],
                    body=self.add.s(4),
                    app=self.app,
                ),
            ],
            body=self.add.s(4),
            app=self.app,
        )

        result = workflow.apply_async()

        assert result.id

    def test_init(self):
        from celery import chord
        from celery.utils.serialization import pickle

        @self.app.task(shared=False)
        def addX(x, y):
            return x + y

        @self.app.task(shared=False)
        def sumX(n):
            return sum(n)

        x = chord(addX.s(i, i) for i in range(10))
        # kwargs used to nest and recurse in serialization/deserialization
        # (#6810)
        assert x.kwargs['kwargs'] == {}
        assert pickle.loads(pickle.dumps(x)).kwargs == x.kwargs


class test_add_to_chord:

    def setup_method(self):

        @self.app.task(shared=False)
        def add(x, y):
            return x + y
        self.add = add

        @self.app.task(shared=False, bind=True)
        def adds(self, sig, lazy=False):
            return self.add_to_chord(sig, lazy)
        self.adds = adds

        @self.app.task(shared=False, bind=True)
        def add_to_all(self, nums, val):
            for num in nums:
                self.add_to_chord(add.s(num, val))
            return 0
        self.add_to_all = add_to_all

        @self.app.task(shared=False)
        def identity(x):
            return x
        self.identity = identity

    def test_add_to_chord_eager(self):
        # Issue #4071
        from celery import chord
        self.app.conf.task_always_eager = True
        c = chord(
            [self.add_to_all.s([1, 2], 4), self.add.si(10, 10)],
            self.identity.s(),
        )
        assert c.delay().get() == [0, 20, 5, 6]

    def test_add_to_chord_eager_apply_skips_result_backend(self):
        from celery import chord
        c = chord([self.add_to_all.s([1, 2], 4)], self.identity.s())
        with patch.object(self.app, '_backend_cache', Mock(name='backend')) as backend:
            res = c.apply()
        assert res.get() == [0, 5, 6]
        # The eager tracer reports each result with store_result=False.
        assert {(name, args[-1]) for name, args, _ in backend.mock_calls} == {
            ('mark_as_done', False),
        }

    def test_add_to_chord_eager_not_in_header(self):
        from celery import chord
        with pytest.raises(ValueError):
            self.add_to_all.apply(([1], 4), throw=True)
        c = chord([self.add.si(1, 1)], self.add_to_all.s(4))
        with pytest.raises(ValueError):
            c.apply().get()

    def test_add_to_chord_eager_lazy(self):
        from celery import chord
        add = self.add

        @self.app.task(shared=False, bind=True)
        def add_lazy(self):
            self.add_to_chord(add.s(1, 2), lazy=True)
            return 0

        # The eager chord can't pass the result of the caller's own
        # sig.delay() to the body, so lazy is refused instead.
        with pytest.raises(NotImplementedError):
            chord([add_lazy.s(), add.si(10, 10)], self.identity.s()).apply().get()
        self.app.conf.task_always_eager = True
        with pytest.raises(NotImplementedError):
            chord([add_lazy.s(), add.si(10, 10)], self.identity.s()).delay().get()

    def test_add_to_chord_eager_keeps_request_headers(self):
        from celery import chord

        @self.app.task(shared=False, bind=True)
        def headers(self):
            return self.request.headers

        assert chord([headers.s()], self.identity.s()).apply().get() == [None]

    def test_add_to_chord_eager_from_an_added_task(self):
        # A task added to the chord is a member of it, as on a worker: it
        # can add more.
        from celery import chord
        add_to_all = self.add_to_all

        @self.app.task(shared=False, bind=True)
        def add_one_that_adds(self):
            self.add_to_chord(add_to_all.s([1], 4))
            return 'outer'

        c = chord([add_one_that_adds.s()], self.identity.s())
        assert sorted(c.apply().get(), key=str) == [0, 5, 'outer']

    def test_add_to_chord_eager_after_a_retry(self):
        # The retried run is still a member of the chord.
        from celery import chord
        add = self.add

        @self.app.task(shared=False, bind=True, max_retries=1)
        def add_then_retry(self):
            if self.request.retries < 1:
                raise self.retry(countdown=0)
            self.add_to_chord(add.s(1, 2))
            return 'retried'

        c = chord([add_then_retry.s()], self.identity.s())
        assert c.apply().get() == ['retried', 3]

    def test_add_to_chord_eager_applies_the_added_task_once(self):
        from celery import chord
        ran = []

        @self.app.task(shared=False)
        def record(x):
            ran.append(x)
            return x

        @self.app.task(shared=False, bind=True)
        def add_record(self):
            self.add_to_chord(record.s(1))
            return 0

        c = chord([add_record.s()], self.identity.s())
        assert c.apply().get() == [0, 1]
        assert ran == [1]

    def test_add_to_chord_eager_added_task_fails(self):
        # A failed added task is handled like a failed header task.
        from celery import chord

        @self.app.task(shared=False)
        def fail():
            raise KeyError('added')

        @self.app.task(shared=False, bind=True)
        def add_failing(self):
            self.add_to_chord(fail.s())
            return 0

        c = chord([add_failing.s()], self.identity.s())
        with pytest.raises(KeyError):
            c.apply().get()
        res = c.apply(propagate=False).get()
        assert res[0] == 0
        assert isinstance(res[1], KeyError)

    @patch('celery.Celery.backend', new=PropertyMock(name='backend'))
    def test_add_to_chord(self):
        sig = self.add.s(2, 2)
        sig.delay = Mock(name='sig.delay')
        self.adds.request.group = uuid()
        self.adds.request.id = uuid()

        with pytest.raises(ValueError):
            # task not part of chord
            self.adds.run(sig)
        self.adds.request.chord = self.add.s()

        res1 = self.adds.run(sig, True)
        assert res1 == sig
        assert sig.options['task_id']
        assert sig.options['group_id'] == self.adds.request.group
        assert sig.options['chord'] == self.adds.request.chord
        sig.delay.assert_not_called()
        self.app.backend.add_to_chord.assert_called_with(
            self.adds.request.group, sig.freeze(), run_id=None,
        )

        self.app.backend.reset_mock()
        sig2 = self.add.s(4, 4)
        sig2.delay = Mock(name='sig2.delay')
        res2 = self.adds.run(sig2)
        assert res2 == sig2.delay.return_value
        assert sig2.options['task_id']
        assert sig2.options['group_id'] == self.adds.request.group
        assert sig2.options['chord'] == self.adds.request.chord
        sig2.delay.assert_called_with()
        self.app.backend.add_to_chord.assert_called_with(
            self.adds.request.group, sig2.freeze(), run_id=None,
        )

    @patch('celery.Celery.backend', new=PropertyMock(name='backend'))
    def test_add_to_chord_scopes_the_chord_run(self):
        # The run id embedded in the chord body scopes the backend's .t key,
        # so dynamically added tasks count toward their own execution only.
        sig = self.add.s(2, 2)
        sig.delay = Mock(name='sig.delay')
        self.adds.request.group = uuid()
        self.adds.request.id = uuid()
        chord_sig = self.add.s()
        chord_sig['chord_run'] = 'run-1'
        self.adds.request.chord = chord_sig

        self.adds.run(sig)
        self.app.backend.add_to_chord.assert_called_with(
            self.adds.request.group, sig.freeze(), run_id='run-1',
        )

    @patch('celery.Celery.backend', new=PropertyMock(name='backend'))
    def test_add_to_chord_with_backend_lacking_run_id(self):
        # A third-party backend overriding add_to_chord() without run_id
        # keeps working: the kwarg is only passed when accepted.
        calls = []
        self.app.backend.add_to_chord = (
            lambda chord_id, result: calls.append((chord_id, result)))
        sig = self.add.s(2, 2)
        sig.delay = Mock(name='sig.delay')
        self.adds.request.group = uuid()
        self.adds.request.id = uuid()
        chord_sig = self.add.s()
        chord_sig['chord_run'] = 'run-1'
        self.adds.request.chord = chord_sig

        res = self.adds.run(sig, True)
        assert res == sig
        assert len(calls) == 1
        assert calls[0][0] == self.adds.request.group

    @patch('celery.Celery.backend', new=PropertyMock(name='backend'))
    def test_add_to_chord_kwargs_backend_gets_run_id(self):
        calls = []

        def add_to_chord(chord_id, result, **kwargs):
            calls.append((chord_id, result, kwargs))
        self.app.backend.add_to_chord = add_to_chord
        sig = self.add.s(2, 2)
        sig.delay = Mock(name='sig.delay')
        self.adds.request.group = uuid()
        self.adds.request.id = uuid()
        chord_sig = self.add.s()
        chord_sig['chord_run'] = 'run-1'
        self.adds.request.chord = chord_sig

        self.adds.run(sig, True)
        assert calls[0][2] == {'run_id': 'run-1'}


class test_Chord_task(ChordCase):

    @patch('celery.Celery.backend', new=PropertyMock(name='backend'))
    def test_run(self):
        self.app.backend.cleanup = Mock()
        self.app.backend.cleanup.__name__ = 'cleanup'
        Chord = self.app.tasks['celery.chord']

        body = self.add.signature()
        Chord(group(self.add.signature((i, i)) for i in range(5)), body)
        Chord([self.add.signature((j, j)) for j in range(5)], body)
        assert self.app.backend.apply_chord.call_count == 2

    @patch('celery.Celery.backend', new=PropertyMock(name='backend'))
    def test_run__chord_size_set(self):
        Chord = self.app.tasks['celery.chord']
        body = self.add.signature()
        group_size = 4
        group1 = group(self.add.signature((i, i)) for i in range(group_size))
        result = Chord(group1, body)

        self.app.backend.set_chord_size.assert_called_once_with(
            result.parent.id, group_size, run_id=body['chord_run'])

    @patch('celery.Celery.backend', new=PropertyMock(name='backend'))
    def test_run__chord_size_in_header_request(self):
        # #11045: the header tasks carry the chord size in the body, so
        # backends counting with incr needn't restore the group to learn it.
        header = group([
            self.add.s(1, 1),
            canvas.chain(self.add.s(1, 1), group(self.add.si(2, 2),
                                                 self.add.si(3, 3))),
        ])
        body = self.add.s(0)
        with patch.object(group, 'apply_async') as apply_async:
            canvas.chord(header, body).run(header, body, ())
        apply_async.assert_called_once()
        assert body['chord_size'] == 3
        for task in header.tasks:
            last = task.tasks[-1] if isinstance(task, canvas._chain) else task
            for sig in getattr(last, 'tasks', [last]):
                assert sig.options['chord']['chord_size'] == 3

    @patch('celery.Celery.backend', new=PropertyMock(name='backend'))
    def test_run__chord_run_in_header_request(self):
        # Each run of a chord carries a run id in the body embedded in its
        # header tasks, so the backend can scope bookkeeping per execution.
        header = group([self.add.s(1, 1), self.add.s(2, 2)])
        body = self.add.s(0)
        with patch.object(group, 'apply_async') as apply_async:
            canvas.chord(header, body).run(header, body, ())
        apply_async.assert_called_once()
        run_id = body['chord_run']
        assert run_id
        for task in header.tasks:
            assert task.options['chord']['chord_run'] == run_id

    @patch('celery.Celery.backend', new=PropertyMock(name='backend'))
    def test_run__chord_run_differs_between_runs(self):
        # Reapplying a frozen chord is a new run: the run id must change even
        # though the group id and task ids stay the same.
        header = group([self.add.s(1, 1), self.add.s(2, 2)])
        body = self.add.s(0)
        with patch.object(group, 'apply_async'):
            canvas.chord(header, body).run(header, body, ())
            first = body['chord_run']
            canvas.chord(header, body).run(header, body, ())
            second = body['chord_run']
        assert first != second

    @patch('celery.Celery.backend', new=PropertyMock(name='backend'))
    def test_run__set_chord_size_with_backend_lacking_run_id(self):
        # A third-party backend overriding set_chord_size() without run_id
        # keeps working: the kwarg is only passed when accepted.
        calls = []
        self.app.backend.set_chord_size = (
            lambda group_id, chord_size: calls.append((group_id, chord_size)))
        Chord = self.app.tasks['celery.chord']
        body = self.add.signature()
        group1 = group(self.add.signature((i, i)) for i in range(4))
        result = Chord(group1, body)
        assert len(calls) == 1
        assert calls[0] == (result.parent.id, 4)

    @patch('celery.Celery.backend', new=PropertyMock(name='backend'))
    def test_run__set_chord_size_kwargs_backend_gets_run_id(self):
        calls = []

        def set_chord_size(group_id, chord_size, **kwargs):
            calls.append((group_id, chord_size, kwargs))
        self.app.backend.set_chord_size = set_chord_size
        Chord = self.app.tasks['celery.chord']
        body = self.add.signature()
        group1 = group(self.add.signature((i, i)) for i in range(4))
        Chord(group1, body)
        assert calls[0][2] == {'run_id': body['chord_run']}

    @patch('celery.Celery.backend', new=PropertyMock(name='backend'))
    def test_run__chord_run_survives_message_serialization(self):
        # The backend scopes its bookkeeping by the chord_run key of the
        # chord embed, so the run id must survive being published in a task
        # message and deserialized on the worker.
        header = group([self.add.s(1, 1)])
        body = self.add.s(0)
        with patch.object(group, 'apply_async'):
            canvas.chord(header, body).run(header, body, ())
        chord_sig = header.tasks[0].options['chord']

        message = self.app.amqp.as_task_v2(
            'task-id', self.add.name, args=(1, 1), kwargs={},
            chord=chord_sig,
        )
        # The message body crosses the wire serialized; decode it the way
        # the worker does and check the chord embed still carries the id.
        content_type, content_encoding, payload = dumps(
            message.body, serializer='json')
        _, _, embed = loads(
            payload, content_type, content_encoding,
            accept={'application/json'})
        embedded = embed['chord']
        assert embedded['chord_run'] == body['chord_run']
        assert canvas.maybe_signature(
            embedded, app=self.app).get('chord_run') == body['chord_run']

    @patch('celery.Celery.backend', new=PropertyMock(name='backend'))
    def test_run__chord_size_not_set_for_generator_header(self):
        # A generator header stays lazy (#3021): leave the size unset.
        header = group(self.add.s(i, i) for i in range(3))
        body = self.add.s(0)
        with patch.object(group, 'apply_async'):
            canvas.chord(header, body).run(header, body, ())
        assert 'chord_size' not in body

    @pytest.mark.parametrize('make_header', [
        lambda add: [add.s(1, 1), add.s(2, 2)],
        lambda add: [add.s(1, 1), canvas.chain(
            add.s(1, 1), group(add.si(2, 2), add.si(3, 3)))],
        lambda add: [group(add.s(1, 1), add.s(2, 2)), add.s(3, 3)],
        lambda add: [add.s(1, 1), canvas.chord(
            [add.s(1, 1), add.s(2, 2)], group(add.s(0), add.s(0)))],
        lambda add: [canvas.chain(add.s(1, 1), group(add.si(2, 2), add.si(3, 3)),
                                  add.s(0))],
    ], ids=['flat', 'chain-ends-in-group', 'nested-group',
            'nested-chord', 'chain-past-group'])
    def test_run__chord_size_matches_restored_header(self, make_header):
        # The sized path trusts chord_size; the unsized one counts the
        # restored group. Both must agree, or a chord fires early or hangs.
        header = group(make_header(self.add))
        body = self.add.s(0)
        gid = uuid()
        header.options['task_id'] = gid
        size = canvas._chord._descend(header)
        deps = GroupResult(*header._freeze_group_tasks(group_id=gid, chord=body),
                           app=self.app)
        assert size == self.app.backend._chord_header_size(deps)
