from unittest.mock import Mock, patch

import pytest

from celery import chord, group
from celery.app import builtins
from celery.contrib.testing.mocks import ContextMock
from celery.exceptions import Ignore, Reject, Retry
from celery.utils.functional import pass1


class BuiltinsCase:

    def setup_method(self):
        @self.app.task(shared=False)
        def xsum(x):
            return sum(x)
        self.xsum = xsum

        @self.app.task(shared=False)
        def add(x, y):
            return x + y
        self.add = add


class test_backend_cleanup(BuiltinsCase):

    def test_run(self):
        self.app.backend.cleanup = Mock()
        self.app.backend.cleanup.__name__ = 'cleanup'
        cleanup_task = builtins.add_backend_cleanup_task(self.app)
        cleanup_task()
        self.app.backend.cleanup.assert_called()


class test_accumulate(BuiltinsCase):

    def setup_method(self):
        self.accumulate = self.app.tasks['celery.accumulate']

    def test_with_index(self):
        assert self.accumulate(1, 2, 3, 4, index=0) == 1

    def test_no_index(self):
        assert self.accumulate(1, 2, 3, 4), (1, 2, 3 == 4)


class test_map(BuiltinsCase):

    def test_run(self):

        @self.app.task(shared=False)
        def map_mul(x):
            return x[0] * x[1]

        res = self.app.tasks['celery.map'](
            map_mul, [(2, 2), (4, 4), (8, 8)],
        )
        assert res, [4, 16 == 64]


class test_starmap(BuiltinsCase):

    def test_run(self):

        @self.app.task(shared=False)
        def smap_mul(x, y):
            return x * y

        res = self.app.tasks['celery.starmap'](
            smap_mul, [(2, 2), (4, 4), (8, 8)],
        )
        assert res, [4, 16 == 64]


class test_mapped_item_retry(BuiltinsCase):
    """Retry must work for tasks executed via map/starmap/chunks (#6755)."""

    def _retry_once_task(self):
        attempts = []

        @self.app.task(bind=True, shared=False, max_retries=3)
        def flaky(self_, value):
            attempts.append((value, self_.request.retries,
                             self_.request.called_directly))
            if self_.request.retries < 1:
                raise self_.retry(countdown=0)
            return value * 2

        return flaky, attempts

    def test_starmap_retries_item_instead_of_raising(self):
        flaky, attempts = self._retry_once_task()

        res = self.app.tasks['celery.starmap'](flaky, [(1,), (2,)])

        assert res == [2, 4]
        assert attempts == [
            (1, 0, False),
            (1, 1, False),
            (2, 0, False),
            (2, 1, False),
        ]

    def test_map_retries_item_instead_of_raising(self):
        flaky, attempts = self._retry_once_task()

        res = self.app.tasks['celery.map'](flaky, [3, 4])

        assert res == [6, 8]
        assert [value for value, _, _ in attempts] == [3, 3, 4, 4]
        assert all(called_directly is False for _, _, called_directly in attempts)

    def test_starmap_autoretry_for_retries_item(self):
        attempts = []

        @self.app.task(bind=True, shared=False, autoretry_for=(ValueError,),
                       max_retries=2, default_retry_delay=0)
        def flaky(self_, value):
            attempts.append(self_.request.retries)
            if self_.request.retries < 1:
                raise ValueError('transient')
            return value + 1

        res = self.app.tasks['celery.starmap'](flaky, [(10,), (20,)])
        assert res == [11, 21]
        assert attempts == [0, 1, 0, 1]

    def test_starmap_retry_does_not_skip_later_items(self):
        seen = []

        @self.app.task(bind=True, shared=False, max_retries=2)
        def maybe_retry(self_, value):
            seen.append(value)
            if value == 1 and self_.request.retries < 1:
                raise self_.retry(countdown=0)
            return value

        res = self.app.tasks['celery.starmap'](
            maybe_retry, [(1,), (2,), (3,)],
        )
        assert res == [1, 2, 3]
        assert seen == [1, 1, 2, 3]

    def test_starmap_max_retries_exceeded_still_fails(self):
        @self.app.task(bind=True, shared=False, max_retries=1)
        def always_retry(self_, value):
            raise self_.retry(countdown=0)

        with pytest.raises(always_retry.MaxRetriesExceededError):
            self.app.tasks['celery.starmap'](always_retry, [(1,)])

    def test_starmap_item_ignore_stops_batch(self):
        seen = []

        @self.app.task(shared=False)
        def maybe_ignore(value):
            seen.append(value)
            if value == 2:
                raise Ignore()
            return value

        with pytest.raises(Ignore):
            self.app.tasks['celery.starmap'](
                maybe_ignore, [(1,), (2,), (3,)],
            )
        assert seen == [1, 2]

    def test_starmap_item_reject_stops_batch(self):
        seen = []

        @self.app.task(shared=False)
        def maybe_reject(value):
            seen.append(value)
            if value == 2:
                raise Reject('nope', requeue=False)
            return value

        with pytest.raises(Reject):
            self.app.tasks['celery.starmap'](
                maybe_reject, [(1,), (2,), (3,)],
            )
        assert seen == [1, 2]

    def test_called_directly_retry_still_raises_outside_map(self):
        # Direct invocation remains non-retryable; only mapped execution
        # goes through the trace.
        flaky, _ = self._retry_once_task()
        with pytest.raises(Retry):
            flaky(1)

    def test_starmap_retries_when_eager_propagates(self):
        # apply(throw=True) re-raises Retry, so mapped items must keep
        # throw=False even if the app propagates eager exceptions.
        flaky, _ = self._retry_once_task()
        self.app.conf.task_eager_propagates = True
        try:
            res = self.app.tasks['celery.starmap'](flaky, [(5,)])
        finally:
            self.app.conf.task_eager_propagates = False
        assert res == [10]

    def test_starmap_retries_inside_worker_request(self):
        # Reproduce the original worker path: the starmap task itself is
        # not called_directly, but each item used to be.
        flaky, attempts = self._retry_once_task()
        starmap = self.app.tasks['celery.starmap']
        starmap.push_request(called_directly=False)
        try:
            res = starmap(flaky, [(9,)])
        finally:
            starmap.pop_request()
        assert res == [18]
        assert attempts == [(9, 0, False), (9, 1, False)]


class test_chunks(BuiltinsCase):

    @patch('celery.canvas.chunks.apply_chunks')
    def test_run(self, apply_chunks):

        @self.app.task(shared=False)
        def chunks_mul(l):
            return l

        self.app.tasks['celery.chunks'](
            chunks_mul, [(2, 2), (4, 4), (8, 8)], 1,
        )
        apply_chunks.assert_called()

    def test_chunks_retries_task_items(self):
        # chunks() executes each partition as celery.starmap, so a retrying
        # item must succeed the same way it would when queued on its own.
        attempts = []

        @self.app.task(bind=True, shared=False, max_retries=3)
        def flaky(self_, value):
            attempts.append((value, self_.request.retries))
            if self_.request.retries < 1:
                raise self_.retry(countdown=0)
            return value * 2

        self.app.conf.task_always_eager = True
        try:
            result = flaky.chunks([(1,), (2,), (3,)], 2).apply_async()
            assert result.get() == [[2, 4], [6]]
        finally:
            self.app.conf.task_always_eager = False

        assert attempts == [
            (1, 0), (1, 1),
            (2, 0), (2, 1),
            (3, 0), (3, 1),
        ]

    def test_chunks_autoretry_for_succeeds_after_retry(self):
        @self.app.task(bind=True, shared=False, autoretry_for=(RuntimeError,),
                       max_retries=2, default_retry_delay=0)
        def flaky(self_, value):
            if self_.request.retries < 1:
                raise RuntimeError('transient')
            return value

        self.app.conf.task_always_eager = True
        try:
            result = flaky.chunks([(7,), (8,)], 1).apply_async()
            assert result.get() == [[7], [8]]
        finally:
            self.app.conf.task_always_eager = False


class test_group(BuiltinsCase):

    def setup_method(self):
        self.maybe_signature = self.patching('celery.canvas.maybe_signature')
        self.maybe_signature.side_effect = pass1
        self.app.producer_or_acquire = Mock()
        self.app.producer_or_acquire.attach_mock(
            ContextMock(serializer='json'), 'return_value'
        )
        self.app.conf.task_always_eager = True
        self.task = builtins.add_group_task(self.app)
        super().setup_method()

    def test_apply_async_eager(self):
        self.task.apply = Mock(name='apply')
        self.task.apply_async((1, 2, 3, 4, 5))
        self.task.apply.assert_called()

    def mock_group(self, *tasks):
        g = group(*tasks, app=self.app)
        result = g.freeze()
        for task in g.tasks:
            task.clone = Mock(name='clone')
            task.clone.attach_mock(Mock(), 'apply_async')
        return g, result

    @patch('celery.app.base.Celery.current_worker_task')
    def test_task(self, current_worker_task):
        g, result = self.mock_group(self.add.s(2), self.add.s(4))
        self.task(g.tasks, result, result.id, (2,)).results
        g.tasks[0].clone().apply_async.assert_called_with(
            group_id=result.id, producer=self.app.producer_or_acquire(),
            add_to_parent=False,
        )
        current_worker_task.add_trail.assert_called_with(result)

    @patch('celery.app.base.Celery.current_worker_task')
    def test_task__disable_add_to_parent(self, current_worker_task):
        g, result = self.mock_group(self.add.s(2, 2), self.add.s(4, 4))
        self.task(g.tasks, result, result.id, None, add_to_parent=False)
        current_worker_task.add_trail.assert_not_called()


class test_chain(BuiltinsCase):

    def setup_method(self):
        super().setup_method()
        self.task = builtins.add_chain_task(self.app)

    def test_not_implemented(self):
        with pytest.raises(NotImplementedError):
            self.task()


class test_chord(BuiltinsCase):

    def setup_method(self):
        self.task = builtins.add_chord_task(self.app)
        super().setup_method()

    def test_apply_async(self):
        x = chord([self.add.s(i, i) for i in range(10)], body=self.xsum.s())
        r = x.apply_async()
        assert r
        assert r.parent

    def test_run_header_not_group(self):
        self.task([self.add.s(i, i) for i in range(10)], self.xsum.s())

    def test_forward_options(self):
        body = self.xsum.s()
        x = chord([self.add.s(i, i) for i in range(10)], body=body)
        x.run = Mock(name='chord.run(x)')
        x.apply_async(group_id='some_group_id')
        x.run.assert_called()
        resbody = x.run.call_args[0][1]
        assert resbody.options['group_id'] == 'some_group_id'
        x2 = chord([self.add.s(i, i) for i in range(10)], body=body)
        x2.run = Mock(name='chord.run(x2)')
        x2.apply_async(chord='some_chord_id')
        x2.run.assert_called()
        resbody = x2.run.call_args[0][1]
        assert resbody.options['chord'] == 'some_chord_id'

    def test_apply_eager(self):
        self.app.conf.task_always_eager = True
        x = chord([self.add.s(i, i) for i in range(10)], body=self.xsum.s())
        r = x.apply_async()
        assert r.get() == 90

    def test_apply_eager_with_arguments(self):
        self.app.conf.task_always_eager = True
        x = chord([self.add.s(i) for i in range(10)], body=self.xsum.s())
        r = x.apply_async([1])
        assert r.get() == 55
