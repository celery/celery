import gc
import logging
import platform
import time
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import billiard as multiprocessing
import pytest
from kombu.exceptions import EncodeError

import celery
from celery import chain, chord, group
from celery.app.routes import Router
from celery.backends.base import SyncBackendMixin
from celery.canvas import StampingVisitor
from celery.signals import before_task_publish, task_received
from celery.utils.serialization import UnpickleableExceptionWrapper
from celery.worker import state as worker_state

from .conftest import TEST_BACKEND, get_active_redis_channels, get_redis_connection
from .tasks import (AddParameterModel, ClassBasedAutoRetryTask, ExpectedException, add, add_ignore_result,
                    add_not_typed, add_pydantic, add_pydantic_string_annotations, add_with_result, errback_new_style,
                    fail, fail_to_store_result, fail_unpickleable, identity, print_unicode,
                    record_replaced_task_nesting, reject_then_succeed, reject_without_requeue, retry, retry_once,
                    retry_once_headers, retry_once_ignore_result, retry_once_priority, retry_once_with_result,
                    retry_unpickleable, retry_with_args_after_kwargs, retry_with_kwargs_after_args,
                    return_properties, return_request_time_limits, second_order_replace1, sleeping,
                    soft_time_limit_must_exceed_time_limit, task_with_declared_time_limits)

TIMEOUT = 10

_flaky = pytest.mark.flaky(reruns=5, reruns_delay=2)
_timeout = pytest.mark.timeout(timeout=300)


def flaky(fn):
    return _timeout(_flaky(fn))


def set_multiprocessing_start_method():
    """Set multiprocessing start method to 'fork' if not on Linux."""
    if platform.system() != "Linux":
        try:
            multiprocessing.set_start_method("fork")
        except RuntimeError:
            # The method is already set
            pass


class test_class_based_tasks:

    @flaky
    def test_class_based_task_retried(self, celery_session_app,
                                      celery_session_worker):
        task = ClassBasedAutoRetryTask()
        celery_session_app.register_task(task)
        res = task.delay()
        assert res.get(timeout=TIMEOUT) == 1


def _producer(j):
    """Single producer helper function"""
    results = []
    for i in range(20):
        results.append([i + j, add.delay(i, j)])
    for expected, result in results:
        value = result.get(timeout=10)
        assert value == expected
        assert result.status == 'SUCCESS'
        assert result.ready() is True
        assert result.successful() is True
    return j


class test_tasks:

    def test_simple_call(self):
        """Tests direct simple call of task"""
        assert add(1, 1) == 2
        assert add(1, 1, z=1) == 3

    @flaky
    def test_basic_task(self, manager):
        """Tests basic task call"""
        results = []
        # Tests calling task only with args
        for i in range(10):
            results.append([i + i, add.delay(i, i)])
        for expected, result in results:
            value = result.get(timeout=10)
            assert value == expected
            assert result.status == 'SUCCESS'
            assert result.ready() is True
            assert result.successful() is True

        results = []
        # Tests calling task with args and kwargs
        for i in range(10):
            results.append([3*i, add.delay(i, i, z=i)])
        for expected, result in results:
            value = result.get(timeout=10)
            assert value == expected
            assert result.status == 'SUCCESS'
            assert result.ready() is True
            assert result.successful() is True

    def test_task_sent_event_respects_publish_retry_limit(self, manager, monkeypatch):
        app = manager.app
        app.conf.update(
            task_send_sent_event=True,
            task_publish_retry_policy={'max_retries': 0},
        )

        with app.connection_for_write() as connection:
            producer = app.amqp.Producer(connection)
            basic_publish = producer.channel.basic_publish

            def publish(*args, **kwargs):
                # Fail the first task-sent event publish. With max_retries=0,
                # this should not be retried.
                if kwargs['routing_key'] == 'task.sent':
                    raise OSError('Broker connection lost')
                return basic_publish(*args, **kwargs)
            monkeypatch.setattr(producer.channel, 'basic_publish', publish)

            result = app.send_task(add.name, args=(1, 2), producer=producer)
            assert result.get(timeout=TIMEOUT) == 3

        buffered_events = app.amqp._event_dispatcher._outbound_buffer
        assert len(buffered_events) == 1
        event, _ = buffered_events[0]
        assert event['uuid'] == result.id

    @flaky
    @pytest.mark.skip(reason="Broken test")
    def test_multiprocess_producer(self, manager):
        """Testing multiple processes calling tasks."""
        set_multiprocessing_start_method()

        from multiprocessing import Pool
        pool = Pool(20)
        ret = pool.map(_producer, range(120))
        assert list(ret) == list(range(120))

    @flaky
    @pytest.mark.skip(reason="Broken test")
    def test_multithread_producer(self, manager):
        """Testing multiple threads calling tasks."""
        set_multiprocessing_start_method()

        from multiprocessing.pool import ThreadPool
        pool = ThreadPool(20)
        ret = pool.map(_producer, range(120))
        assert list(ret) == list(range(120))

    @flaky
    def test_ignore_result(self, manager):
        """Testing calling task with ignoring results."""
        result = add.apply_async((1, 2), ignore_result=True)
        assert result.get() is None
        # We wait since it takes a bit of time for the result to be
        # persisted in the result backend.
        time.sleep(1)
        assert result.result is None

    def test_send_task_without_ignore_result_uses_task_ignore_result(self, app, manager):
        result = app.send_task(add_ignore_result.name, args=(1, 2))

        def assert_completed():
            assert result.id in worker_state.successful_requests

        manager.wait_for(assert_completed, catch=(AssertionError,))
        meta = app.backend.get_task_meta(result.id)

        assert add_ignore_result.ignore_result is True
        assert meta['status'] == celery.states.PENDING
        assert meta['result'] is None

    def test_send_task_without_ignore_result_stores_result(self, app, manager):
        result = app.send_task(add_with_result.name, args=(1, 2))

        def assert_completed():
            assert result.id in worker_state.successful_requests

        manager.wait_for(assert_completed, catch=(AssertionError,))
        meta = app.backend.get_task_meta(result.id)

        assert add_with_result.ignore_result is False
        assert meta['status'] == celery.states.SUCCESS
        assert meta['result'] == 3

    @flaky
    def test_reject_without_requeue_stores_failure(self, manager):
        result = reject_without_requeue.delay()
        with pytest.raises(celery.exceptions.Reject):
            result.get(timeout=TIMEOUT)
        assert result.status == 'FAILURE'
        assert result.ready() is True
        assert result.failed() is True
        assert result.successful() is False

    @flaky
    def test_reject_with_requeue_redelivers_and_succeeds(self, manager):
        result = reject_then_succeed.delay()
        assert result.get(timeout=TIMEOUT) == 'second-pass'
        assert result.status == 'SUCCESS'
        assert result.ready() is True
        assert result.failed() is False
        assert result.successful() is True

    @flaky
    def test_pydantic_annotations(self, manager):
        """Tests task call with Pydantic model serialization."""
        results = []
        # Tests calling task only with args
        for i in range(10):
            results.append([i + i, add_pydantic.delay({'x': i, 'y': i})])
        for expected, result in results:
            value = result.get(timeout=10)
            assert value == {'result': expected}
            assert result.status == 'SUCCESS'
            assert result.ready() is True
            assert result.successful() is True

    @flaky
    def test_pydantic_string_annotations(self, manager):
        """Tests task call with string-annotated Pydantic model."""
        results = []
        # Tests calling task only with args
        for i in range(10):
            results.append([i + i, add_pydantic_string_annotations.delay({'x': i, 'y': i})])
        for expected, result in results:
            value = result.get(timeout=10)
            assert value == {'result': expected}
            assert result.status == 'SUCCESS'
            assert result.ready() is True
            assert result.successful() is True

    @flaky
    def test_pydantic_model_arguments(self, manager):
        """Tests task call with Pydantic models passed by the caller."""
        results = []
        for i in range(10):
            results.append([i + i, add_pydantic.delay(AddParameterModel(x=i, y=i))])
        results.append([4, add_pydantic.apply_async(kwargs={'data': AddParameterModel(x=2, y=2)})])
        results.append([6, add_pydantic.s(AddParameterModel(x=3, y=3)).delay()])
        results.append([8, add_pydantic_string_annotations.delay(AddParameterModel(x=4, y=4))])
        for expected, result in results:
            value = result.get(timeout=10)
            assert value == {'result': expected}
            assert result.status == 'SUCCESS'
            assert result.ready() is True
            assert result.successful() is True

    @flaky
    def test_timeout(self, manager):
        """Testing timeout of getting results from tasks."""
        result = sleeping.delay(10)
        with pytest.raises(celery.exceptions.TimeoutError):
            result.get(timeout=5)

    def test_wait_for_timeout_with_slow_backend(self, manager, monkeypatch):
        """A slow backend poll must count against the wait_for timeout (#11111).

        The fake clock advances 0.5s inside counting_get_task_meta, so
        each poll costs 0.5s against a 1s timeout: the wait must raise
        after exactly 2 polls. Without the fix the poll time is ignored
        and the wait only times out after 6 polls (one per 0.2s sleep).
        Advancing the clock in the mocked backend call, rather than on
        every monotonic() call, keeps the test independent of how the
        implementation reads the clock. The poll-interval sleep is
        patched out too, so the test never really sleeps. Everything
        else (real backend, real round-trip) is live. wait_for is called
        directly: AsyncResult.get() takes the async consumer path on
        backends that have one, which never polls. Skipped on backends
        without a polling wait_for (e.g. redis, rpc).
        """
        backend = manager.app.backend
        if not isinstance(backend, SyncBackendMixin):
            raise pytest.skip('Backend has no polling wait_for')
        polls = []
        orig_get_task_meta = backend.get_task_meta
        clock = [0.0]

        def counting_get_task_meta(*args, **kwargs):
            polls.append(1)
            clock[0] += 0.5
            return orig_get_task_meta(*args, **kwargs)

        def fake_monotonic():
            return clock[0]

        monkeypatch.setattr(backend, 'get_task_meta', counting_get_task_meta)
        monkeypatch.setattr('celery.backends.base.monotonic', fake_monotonic)
        monkeypatch.setattr('time.sleep', lambda s: None)
        with pytest.raises(celery.exceptions.TimeoutError):
            backend.wait_for(str(uuid4()), timeout=1, interval=0.2)
        assert len(polls) == 2

    @pytest.mark.timeout(60)
    @flaky
    def test_expired(self, manager):
        """Testing expiration of task."""
        # Fill the queue with tasks which took > 1 sec to process
        for _ in range(4):
            sleeping.delay(2)
        # Execute task with expiration = 1 sec
        result = add.apply_async((1, 1), expires=1)
        with pytest.raises(celery.exceptions.TaskRevokedError):
            result.get()
        assert result.status == 'REVOKED'
        assert result.ready() is True
        assert result.failed() is False
        assert result.successful() is False

        # Fill the queue with tasks which took > 1 sec to process
        for _ in range(4):
            sleeping.delay(2)
        # Execute task with expiration at now + 1 sec
        result = add.apply_async((1, 1), expires=datetime.now(timezone.utc) + timedelta(seconds=1))
        with pytest.raises(celery.exceptions.TaskRevokedError):
            result.get()
        assert result.status == 'REVOKED'
        assert result.ready() is True
        assert result.failed() is False
        assert result.successful() is False

    @flaky
    def test_eta(self, manager):
        """Tests tasks scheduled at some point in future."""
        start = time.perf_counter()
        # Schedule task to be executed in 3 seconds
        result = add.apply_async((1, 1), countdown=3)
        time.sleep(1)
        assert result.status == 'PENDING'
        assert result.ready() is False
        assert result.get() == 2
        end = time.perf_counter()
        assert result.status == 'SUCCESS'
        assert result.ready() is True
        # Difference between calling the task and result must be bigger than 3 secs
        assert (end - start) > 3

        start = time.perf_counter()
        # Schedule task to be executed at time now + 3 seconds
        result = add.apply_async((2, 2), eta=datetime.now(timezone.utc) + timedelta(seconds=3))
        time.sleep(1)
        assert result.status == 'PENDING'
        assert result.ready() is False
        assert result.get() == 4
        end = time.perf_counter()
        assert result.status == 'SUCCESS'
        assert result.ready() is True
        # Difference between calling the task and result must be bigger than 3 secs
        assert (end - start) > 3

    @flaky
    def test_fail(self, manager):
        """Tests that the failing task propagates back correct exception."""
        result = fail.delay()
        with pytest.raises(ExpectedException):
            result.get(timeout=5)
        assert result.status == 'FAILURE'
        assert result.ready() is True
        assert result.failed() is True
        assert result.successful() is False

    @flaky
    def test_revoked(self, manager):
        """Testing revoking of task"""
        # Fill the queue with tasks to fill the queue
        for _ in range(4):
            sleeping.delay(2)
        # Execute task and revoke it
        result = add.apply_async((1, 1))
        result.revoke()
        with pytest.raises(celery.exceptions.TaskRevokedError):
            result.get()
        assert result.status == 'REVOKED'
        assert result.ready() is True
        assert result.failed() is False
        assert result.successful() is False

    @pytest.mark.parametrize('task_state', [celery.states.STARTED, 'PROGRESS'])
    def test_revoke_keeps_state_of_task_started_elsewhere(self, manager, task_state):
        if TEST_BACKEND.startswith('rpc'):
            raise pytest.skip('Requires a backend that stores task states.')
        backend = manager.app.backend
        started, not_started = str(uuid4()), str(uuid4())
        # Play another worker that has started a task. The session worker
        # gets the revoke but doesn't run the task, so without terminate it
        # must leave the state to the other worker.
        backend.store_result(started, {'hostname': 'other@host'}, task_state)

        # The worker replies once it has handled the revoke
        assert manager.app.control.revoke([started, not_started], reply=True, timeout=10)
        assert backend.get_state(started) == task_state
        assert backend.get_state(not_started) == celery.states.REVOKED

    def test_revoked_by_headers_simple_canvas(self, manager):
        """Testing revoking of task using a stamped header"""
        target_monitoring_id = uuid4().hex

        class MonitoringIdStampingVisitor(StampingVisitor):
            def on_signature(self, sig, **headers) -> dict:
                return {'monitoring_id': target_monitoring_id}

        for monitoring_id in [target_monitoring_id, uuid4().hex, 4242, None]:
            stamped_task = add.si(1, 1)
            stamped_task.stamp(visitor=MonitoringIdStampingVisitor())
            result = stamped_task.freeze()
            result.revoke_by_stamped_headers(headers={'monitoring_id': [monitoring_id]})
            stamped_task.apply_async()
            if monitoring_id == target_monitoring_id:
                with pytest.raises(celery.exceptions.TaskRevokedError):
                    result.get()
                assert result.status == 'REVOKED'
                assert result.ready() is True
                assert result.failed() is False
                assert result.successful() is False
            else:
                assert result.get() == 2
                assert result.status == 'SUCCESS'
                assert result.ready() is True
                assert result.failed() is False
                assert result.successful() is True

            # Clear the set of revoked stamps in the worker state.
            # This step is performed in each iteration of the loop to ensure that only tasks
            # stamped with a specific monitoring ID will be revoked.
            # For subsequent iterations with different monitoring IDs, the revoked stamps will
            # not match the task's stamps, allowing those tasks to proceed successfully.
            worker_state.revoked_stamps.clear()

    @pytest.mark.timeout(20)
    @pytest.mark.flaky(reruns=2)
    def test_revoked_by_headers_complex_canvas(self, manager, subtests):
        """Testing revoking of task using a stamped header"""
        try:
            manager.app.backend.ensure_chords_allowed()
        except NotImplementedError as e:
            raise pytest.skip(e.args[0])

        for monitoring_id in ["4242", [1234, uuid4().hex]]:

            # Try to purge the queue before we start
            # to attempt to avoid interference from other tests
            manager.wait_until_idle()

            target_monitoring_id = isinstance(monitoring_id, list) and monitoring_id[0] or monitoring_id

            class MonitoringIdStampingVisitor(StampingVisitor):
                def on_signature(self, sig, **headers) -> dict:
                    return {'monitoring_id': target_monitoring_id, 'stamped_headers': ['monitoring_id']}

            stamped_task = sleeping.si(4)
            stamped_task.stamp(visitor=MonitoringIdStampingVisitor())
            result = stamped_task.freeze()

            canvas = [
                group([stamped_task]),
                chord(group([stamped_task]), sleeping.si(2)),
                chord(group([sleeping.si(2)]), stamped_task),
                chain(stamped_task),
                group([sleeping.si(2), stamped_task, sleeping.si(2)]),
                chord([sleeping.si(2), stamped_task], sleeping.si(2)),
                chord([sleeping.si(2), sleeping.si(2)], stamped_task),
                chain(sleeping.si(2), stamped_task),
                chain(sleeping.si(2), group([sleeping.si(2), stamped_task, sleeping.si(2)])),
                chain(sleeping.si(2), group([sleeping.si(2), stamped_task]), sleeping.si(2)),
                chain(sleeping.si(2), group([sleeping.si(2), sleeping.si(2)]), stamped_task),
            ]

            result.revoke_by_stamped_headers(headers={'monitoring_id': monitoring_id})

            for sig in canvas:
                sig_result = sig.apply_async()
                with subtests.test(msg='Testing if task was revoked'):
                    with pytest.raises(celery.exceptions.TaskRevokedError):
                        sig_result.get()
                    assert result.status == 'REVOKED'
                    assert result.ready() is True
                    assert result.failed() is False
                    assert result.successful() is False
            worker_state.revoked_stamps.clear()

    @flaky
    def test_revoke_by_stamped_headers_no_match(self, manager):
        response = manager.app.control.revoke_by_stamped_headers(
            {"myheader": ["myvalue"]},
            terminate=False,
            reply=True,
        )

        expected_response = "headers {'myheader': ['myvalue']} flagged as revoked, but not terminated"
        assert response[0][list(response[0].keys())[0]]["ok"] == expected_response

    @flaky
    def test_wrong_arguments(self, manager):
        """Tests that proper exceptions are raised when task is called with wrong arguments."""
        with pytest.raises(TypeError):
            add(5)

        with pytest.raises(TypeError):
            add(5, 5, wrong_arg=5)

        with pytest.raises(TypeError):
            add.delay(5)

        with pytest.raises(TypeError):
            add.delay(5, wrong_arg=5)

        # Tasks with typing=False are not checked but execution should fail
        result = add_not_typed.delay(5)
        with pytest.raises(TypeError):
            result.get(timeout=5)
        assert result.status == 'FAILURE'

        result = add_not_typed.delay(5, wrong_arg=5)
        with pytest.raises(TypeError):
            result.get(timeout=5)
        assert result.status == 'FAILURE'

    @pytest.mark.xfail(
        condition=TEST_BACKEND == "rpc",
        reason="Retry failed on rpc backend",
        strict=False,
    )
    def test_retry(self, manager):
        """Tests retrying of task."""
        # Tests when max. retries is reached
        result = retry.delay()

        tik = time.monotonic()
        while time.monotonic() < tik + 5:
            status = result.status
            if status != 'PENDING':
                break
            time.sleep(0.1)
        else:
            raise AssertionError("Timeout while waiting for the task to be retried")
        assert status == 'RETRY'
        with pytest.raises(ExpectedException):
            result.get()
        assert result.status == 'FAILURE'

        # Tests when task is retried but after returns correct result
        result = retry.delay(return_value='bar')

        tik = time.monotonic()
        while time.monotonic() < tik + 5:
            status = result.status
            if status != 'PENDING':
                break
            time.sleep(0.1)
        else:
            raise AssertionError("Timeout while waiting for the task to be retried")
        assert status == 'RETRY'
        assert result.get() == 'bar'
        assert result.status == 'SUCCESS'

    def test_retry_switches_from_kwargs_to_args(self, manager):
        result = retry_with_args_after_kwargs.apply_async(
            kwargs={'foo': 1, 'bar': 2, 'label': 'kept'},
        )
        assert result.get(timeout=TIMEOUT) == {
            'foo': 2, 'bar': 3, 'label': 'kept',
            'retries': 1, 'is_eager': False,
        }

    def test_retry_switches_from_args_to_kwargs(self, manager):
        result = retry_with_kwargs_after_args.apply_async(args=(1, 2))
        assert result.get(timeout=TIMEOUT) == {
            'foo': 2, 'bar': 2, 'retries': 1, 'is_eager': False,
        }

    def test_retry_with_unpickleable_exception(self, manager):
        """Test a task that retries with an unpickleable exception.

        We expect to be able to fetch the result (exception) correctly.
        """

        job = retry_unpickleable.delay(
            "foo",
            "bar",
            retry_kwargs={"countdown": 10, "max_retries": 1},
        )

        # Wait for the task to raise the Retry exception
        tik = time.monotonic()
        while time.monotonic() < tik + 5:
            status = job.status
            if status != 'PENDING':
                break
            time.sleep(0.1)
        else:
            raise AssertionError("Timeout while waiting for the task to be retried")

        assert status == 'RETRY'

        # Get the exception
        res = job.result
        assert job.status == 'RETRY'  # make sure that it wasn't completed yet

        # Check it. Accept both the dedicated wrapper and plain Exception
        # (some environments may return a stringified Exception instead).
        if isinstance(res, UnpickleableExceptionWrapper):
            assert res.exc_cls_name == "UnpickleableException"
            assert res.exc_args == ("foo",)
        else:
            # Fallback: ensure the exception string mentions the class and argument
            res_str = str(res)
            assert "UnpickleableException" in res_str
            assert "foo" in res_str

        job.revoke()

    def test_fail_with_unpickleable_exception(self, manager):
        """Test a task that fails with an unpickleable exception.

        We expect to be able to fetch the result (exception) correctly.
        """
        result = fail_unpickleable.delay("foo", "bar")

        # Accept either the dedicated wrapper exception or a plain Exception
        # whose string contains the class name and args (some backends
        # may return a stringified exception).
        try:
            result.get()
            pytest.fail("Expected an exception when getting result")
        except UnpickleableExceptionWrapper as exc_wrapper:
            assert exc_wrapper.exc_cls_name == "UnpickleableException"
            assert exc_wrapper.exc_args == ("foo",)
        except Exception as exc:
            # Fallback: ensure the exception string mentions the class and argument
            exc_str = str(exc)
            assert "UnpickleableException" in exc_str
            assert "foo" in exc_str

        assert result.status == 'FAILURE'

    # Requires investigation why it randomly succeeds/fails
    @pytest.mark.skip(reason="Randomly fails")
    def test_task_accepted(self, manager, sleep=1):
        r1 = sleeping.delay(sleep)
        sleeping.delay(sleep)
        manager.assert_accepted([r1.id])

    @flaky
    def test_task_retried_once(self, manager):
        res = retry_once.delay()
        assert res.get(timeout=TIMEOUT) == 1  # retried once

    @flaky
    def test_task_retried_once_with_expires(self, manager):
        res = retry_once.delay(expires=60)
        assert res.get(timeout=TIMEOUT) == 1  # retried once

    @flaky
    def test_task_retried_priority(self, manager):
        res = retry_once_priority.apply_async(priority=7)
        assert res.get(timeout=TIMEOUT) == 7  # retried once with priority 7

    @flaky
    def test_task_retried_headers(self, manager):
        res = retry_once_headers.apply_async(headers={'x-test-header': 'test-value'})
        headers = res.get(timeout=TIMEOUT)
        assert headers is not None  # retried once with headers
        assert 'x-test-header' in headers  # retry keeps custom headers

    @flaky
    def test_unicode_task(self, manager):
        manager.join(
            group(print_unicode.s() for _ in range(5))(),
            timeout=TIMEOUT, propagate=True,
        )

    @flaky
    def test_properties(self, celery_session_worker):
        res = return_properties.apply_async(app_id="1234")
        assert res.get(timeout=TIMEOUT)["app_id"] == "1234"

    def test_router_fun__returned_dict_is_not_modified(self, manager):
        # A router may return the same dict for every call, e.g. a value
        # looked up in a settings mapping.
        route = {'queue': 'celery'}
        router = Router([lambda *args, **kwargs: route],
                        manager.app.amqp.queues, app=manager.app)
        first = return_properties.apply_async(router=router,
                                              priority=7, expires=60)
        second = return_properties.apply_async(router=router)
        assert first.get(timeout=TIMEOUT)['priority'] == 7
        properties = second.get(timeout=TIMEOUT)
        assert not properties.get('priority')
        assert 'expiration' not in properties
        assert route == {'queue': 'celery'}

    def test_soft_time_limit_exceeding_time_limit(self):

        with pytest.raises(ValueError, match='soft_time_limit must be less than or equal to time_limit'):
            soft_time_limit_must_exceed_time_limit.apply_async()

    @flaky
    def test_request_time_limits_set_via_apply_async(self, manager):
        """time_limit and soft_time_limit passed to apply_async must be accessible
        via task.request.time_limit and task.request.soft_time_limit inside the task."""
        result = return_request_time_limits.apply_async(time_limit=30, soft_time_limit=20)
        data = result.get(timeout=TIMEOUT)
        assert data['time_limit'] == 30
        assert data['soft_time_limit'] == 20

    @flaky
    def test_request_time_limits_none_when_not_configured(self, manager):
        """When no time limits are set, task.request.time_limit and
        task.request.soft_time_limit must both be None."""
        result = return_request_time_limits.apply_async()
        data = result.get(timeout=TIMEOUT)
        assert data['time_limit'] is None
        assert data['soft_time_limit'] is None

    @flaky
    def test_request_time_limits_from_task_declaration(self, manager):
        """A task with time_limit and soft_time_limit declared at class level must
        expose those values via task.request.time_limit and task.request.soft_time_limit."""
        result = task_with_declared_time_limits.apply_async()
        data = result.get(timeout=TIMEOUT)
        assert data['time_limit'] == 60
        assert data['soft_time_limit'] == 45

    @flaky
    def test_apply_async_time_limits_override_task_declaration(self, manager):
        """time_limit and soft_time_limit passed to apply_async must override
        values declared at the task class level."""
        result = task_with_declared_time_limits.apply_async(time_limit=10, soft_time_limit=5)
        data = result.get(timeout=TIMEOUT)
        assert data['time_limit'] == 10
        assert data['soft_time_limit'] == 5

    @flaky
    def test_result_store_error_after_link_calls_no_errback(self, manager):
        """#10954: the link was sent and runs, so the errback must not."""
        if not manager.app.conf.result_backend.startswith('redis'):
            raise pytest.skip('Requires redis result backend.')
        redis_connection = get_redis_connection()

        link = identity.s()
        link_result = link.freeze()
        result = fail_to_store_result.apply_async(
            link=link, link_error=errback_new_style.s())

        assert link_result.get(timeout=TIMEOUT) == 1
        with pytest.raises(EncodeError):
            result.get(timeout=TIMEOUT)
        assert redis_connection.get(result.id) is None


class test_apply_tasks:
    """Tests for tasks called via apply() method."""

    def test_apply_single_task_ids(self, manager):
        """Test that a single task called via apply() has correct IDs."""
        @manager.app.task(bind=True)
        def single_apply_task(self):
            return {
                'task_id': self.request.id,
                'parent_id': self.request.parent_id,
                'root_id': self.request.root_id,
            }

        result = single_apply_task.apply()
        data = result.get()

        # Single task should have no parent and root_id should equal task_id
        assert data['parent_id'] is None
        assert data['root_id'] == data['task_id']

    def test_apply_nested_parent_child_relationship(self, manager):
        """Test parent-child relationship when one task calls another via apply()."""

        @manager.app.task(bind=True)
        def grandchild_task(task_self):
            return {
                'task_id': task_self.request.id,
                'parent_id': task_self.request.parent_id,
                'root_id': task_self.request.root_id,
                'name': 'grandchild_task'
            }

        @manager.app.task(bind=True)
        def child_task(task_self):

            # Call grandchild task via apply()
            grandchild_data = grandchild_task.apply().get()
            return {
                'task_id': task_self.request.id,
                'parent_id': task_self.request.parent_id,
                'root_id': task_self.request.root_id,
                'name': 'child_task',
                'grandchild_data': grandchild_data
            }

        @manager.app.task(bind=True)
        def parent_task(task_self):
            # Call child task via apply()
            child_data = child_task.apply().get()
            parent_data = {
                'task_id': task_self.request.id,
                'parent_id': task_self.request.parent_id,
                'root_id': task_self.request.root_id,
                'name': 'parent_task',
                'child_data': child_data
            }
            return parent_data

        result = parent_task.apply()

        parent_data = result.get()
        child_data = parent_data['child_data']
        grandchild_data = child_data['grandchild_data']

        # Verify parent task
        assert parent_data['name'] == 'parent_task'
        assert parent_data['parent_id'] is None
        assert parent_data['root_id'] == parent_data['task_id']

        # Verify child task
        assert child_data['name'] == 'child_task'
        assert child_data['parent_id'] == parent_data['task_id']
        assert child_data['root_id'] == parent_data['task_id']

        # Verify grandchild task
        assert grandchild_data['name'] == 'grandchild_task'
        assert grandchild_data['parent_id'] == child_data['task_id']
        assert grandchild_data['root_id'] == parent_data['task_id']


class test_trace_log_arguments:
    args = "CUSTOM ARGS"
    kwargs = "CUSTOM KWARGS"

    def assert_trace_log(self, caplog, result, expected):
        # wait for logs from worker
        time.sleep(.01)

        records = [(r.name, r.levelno, r.msg, r.data["args"], r.data["kwargs"])
                   for r in caplog.records
                   if r.name in {'celery.worker.strategy', 'celery.app.trace'}
                   if r.data["id"] == result.task_id
                   ]
        assert records == [(*e, self.args, self.kwargs) for e in expected]

    def call_task_with_reprs(self, task):
        return task.set(argsrepr=self.args, kwargsrepr=self.kwargs).delay()

    @flaky
    def test_task_success(self, caplog):
        result = self.call_task_with_reprs(add.s(2, 2))
        value = result.get()
        assert value == 4
        assert result.successful() is True

        self.assert_trace_log(caplog, result, [
            ('celery.worker.strategy', logging.INFO,
             celery.app.trace.LOG_RECEIVED,
             ),
            ('celery.app.trace', logging.INFO,
             celery.app.trace.LOG_SUCCESS,
             ),
        ])

    @flaky
    def test_task_failed(self, caplog):
        result = self.call_task_with_reprs(fail.s(2, 2))
        with pytest.raises(ExpectedException):
            result.get(timeout=5)
        assert result.failed() is True

        self.assert_trace_log(caplog, result, [
            ('celery.worker.strategy', logging.INFO,
             celery.app.trace.LOG_RECEIVED,
             ),
            ('celery.app.trace', logging.ERROR,
             celery.app.trace.LOG_FAILURE,
             ),
        ])


class test_task_redis_result_backend:
    @pytest.fixture()
    def manager(self, manager):
        if not manager.app.conf.result_backend.startswith('redis'):
            raise pytest.skip('Requires redis result backend.')

        return manager

    def test_ignoring_result_no_subscriptions(self, manager):
        channels_before_test = get_active_redis_channels()

        result = add_ignore_result.delay(1, 2)
        assert result.ignored is True

        new_channels = [channel for channel in get_active_redis_channels() if channel not in channels_before_test]
        assert new_channels == []

    def test_retry_preserves_ignore_result_false(self, manager):
        # Explicitly request that the task result is not ignored.
        result = retry_once_ignore_result.apply_async(ignore_result=False)

        def assert_completed():
            assert result.id in worker_state.successful_requests

        try:
            manager.wait_for(assert_completed, catch=(AssertionError,))
            meta = result.backend.get_task_meta(result.id)

            assert meta['status'] == celery.states.SUCCESS
            assert meta['result'] == 1
        finally:
            result.forget()

    def test_retry_preserves_ignore_result_true(self, manager):
        # Explicitly request that the task result is ignored.
        result = retry_once_with_result.apply_async(ignore_result=True)

        def assert_completed():
            assert result.id in worker_state.successful_requests

        try:
            manager.wait_for(assert_completed, catch=(AssertionError,))
            meta = result.backend.get_task_meta(result.id)

            assert meta['status'] == celery.states.PENDING
            assert meta['result'] is None
        finally:
            result.forget()

    @flaky
    def test_asyncresult_forget_cancels_subscription(self, manager):
        channels_before_test = get_active_redis_channels()

        result = add.delay(1, 2)
        assert set(get_active_redis_channels()) == {
            f"celery-task-meta-{result.id}".encode(), *channels_before_test
        }
        result.forget()

        new_channels = [channel for channel in get_active_redis_channels() if channel not in channels_before_test]
        assert new_channels == []

    @flaky
    def test_asyncresult_get_cancels_subscription(self, manager):
        channels_before_test = get_active_redis_channels()

        result = add.delay(1, 2)
        assert set(get_active_redis_channels()) == {
            f"celery-task-meta-{result.id}".encode(), *channels_before_test
        }
        assert result.get(timeout=3) == 3

        new_channels = [channel for channel in get_active_redis_channels() if channel not in channels_before_test]
        assert new_channels == []


class test_task_replacement:
    @pytest.mark.parametrize('replacements', (0, 1, 3))
    def test_replaced_task_nesting_increments(self, manager, replacements):
        result = record_replaced_task_nesting.delay(replacements)
        assert result.get(timeout=TIMEOUT) == list(range(replacements + 1))

    def test_replaced_task_nesting_level_0(self, manager):
        @task_received.connect
        def task_received_handler(request, **kwargs):
            nonlocal assertion_result

            try:
                # This tests mainly that the field even exists and set to default 0
                assertion_result = request.replaced_task_nesting < 1
            except Exception:
                assertion_result = False

        non_replaced_task = add.si(4, 2)
        res = non_replaced_task.delay()
        assertion_result = False
        assert res.get(timeout=TIMEOUT) == 6
        assert assertion_result

    def test_replaced_task_nesting_level_1(self, manager):
        if not manager.app.conf.result_backend.startswith("redis"):
            raise pytest.skip("Requires redis result backend.")

        redis_connection = get_redis_connection()
        redis_connection.delete("redis-echo")

        @task_received.connect
        def task_received_handler(request, **kwargs):
            nonlocal assertion_result

            try:
                assertion_result = request.replaced_task_nesting <= 2
            except Exception:
                assertion_result = False

        replaced_task = second_order_replace1.si()
        res = replaced_task.delay()
        assertion_result = False
        res.get(timeout=TIMEOUT)
        assert assertion_result
        redis_messages = list(redis_connection.lrange("redis-echo", 0, -1))
        expected_messages = [b"In A", b"In B", b"In/Out C", b"Out B", b"Out A"]
        assert redis_messages == expected_messages

    def test_replaced_task_nesting_chain(self, manager):
        if not manager.app.conf.result_backend.startswith("redis"):
            raise pytest.skip("Requires redis result backend.")

        redis_connection = get_redis_connection()
        redis_connection.delete("redis-echo")

        @task_received.connect
        def task_received_handler(request, **kwargs):
            nonlocal assertion_result

            try:
                assertion_result = request.replaced_task_nesting <= 3
            except Exception:
                assertion_result = False

        assertion_result = False
        chain_task = second_order_replace1.si() | add.si(4, 2)
        res = chain_task.delay()
        res.get(timeout=TIMEOUT)
        assert assertion_result
        redis_messages = list(redis_connection.lrange("redis-echo", 0, -1))
        expected_messages = [b"In A", b"In B", b"In/Out C", b"Out B", b"Out A"]
        assert redis_messages == expected_messages


class _SignalRecorder:
    """Records the task ids seen by bound-method signal receivers."""

    def __init__(self):
        self.published = []
        self.received = []

    def on_before_task_publish(self, headers=None, **kwargs):
        self.published.append(headers['id'])

    def on_task_received(self, request=None, **kwargs):
        self.received.append(request.id)

    def connect(self):
        before_task_publish.connect(self.on_before_task_publish)
        task_received.connect(self.on_task_received)

    def disconnect(self):
        before_task_publish.disconnect(self.on_before_task_publish)
        task_received.disconnect(self.on_task_received)


class test_signal_bound_method_receivers:
    """Bound methods of different instances are separate signal receivers.

    Covers both the publishing side (``before_task_publish``) and the worker
    side (``task_received``) with a real broker and worker.
    """

    def _run_task(self):
        res = add.delay(1, 2)
        assert res.get(timeout=TIMEOUT) == 3
        return res.id

    def test_each_instance_receives(self, manager):
        a, b = _SignalRecorder(), _SignalRecorder()
        a.connect()
        b.connect()
        try:
            task_id = self._run_task()
        finally:
            a.disconnect()
            b.disconnect()
        for recorder in (a, b):
            assert task_id in recorder.published
            assert task_id in recorder.received

    def test_disconnect_leaves_other_instance_connected(self, manager):
        a, b = _SignalRecorder(), _SignalRecorder()
        a.connect()
        b.connect()
        b.disconnect()
        try:
            task_id = self._run_task()
        finally:
            a.disconnect()
        assert task_id in a.published
        assert task_id in a.received
        assert b.published == b.received == []

    def test_other_instance_receives_after_garbage_collection(self, manager):
        a, b = _SignalRecorder(), _SignalRecorder()
        a.connect()
        b.connect()
        del a
        gc.collect()
        try:
            task_id = self._run_task()
        finally:
            b.disconnect()
        assert task_id in b.published
        assert task_id in b.received


class test_pool_acquire_timeout:
    """Integration tests for broker_pool_acquire_timeout setting (#9929)."""

    @flaky
    def test_task_succeeds_with_pool_timeout_configured(self, manager):
        """Normal task dispatch works with timeout configured."""
        app = manager.app
        orig = app.conf.broker_pool_acquire_timeout
        app.conf.broker_pool_acquire_timeout = 30
        try:
            result = add.delay(1, 2)
            assert result.get(timeout=TIMEOUT) == 3
        finally:
            app.conf.broker_pool_acquire_timeout = orig

    @flaky
    def test_pool_timeout_none_blocks_successfully(self, manager):
        """Default None timeout (block forever) still works."""
        app = manager.app
        assert app.conf.broker_pool_acquire_timeout is None
        result = add.delay(4, 5)
        assert result.get(timeout=TIMEOUT) == 9

    @flaky
    def test_concurrent_apply_async_with_timeout(self, manager):
        """Concurrent task dispatch with pool timeout doesn't block."""
        from concurrent.futures import ThreadPoolExecutor, as_completed

        app = manager.app
        orig_timeout = app.conf.broker_pool_acquire_timeout
        app.conf.broker_pool_acquire_timeout = 10
        try:
            results = []
            with ThreadPoolExecutor(max_workers=20) as executor:
                futures = [
                    executor.submit(add.delay, i, i)
                    for i in range(50)
                ]
                for future in as_completed(futures):
                    results.append(future.result())
            # All tasks should complete successfully
            for r in results:
                assert r.get(timeout=TIMEOUT) is not None
        finally:
            app.conf.broker_pool_acquire_timeout = orig_timeout
