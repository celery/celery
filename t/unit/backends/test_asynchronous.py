import gc
import logging
import os
import socket
import sys
import threading
import time
from collections import deque
from unittest.mock import Mock, patch

import pytest
from vine import promise

from celery import chain, group, states
from celery.backends.asynchronous import E_CELERY_RESTART_REQUIRED, BaseResultConsumer, greenletDrainer
from celery.backends.base import Backend
from celery.backends.redis import RedisBackend
from celery.backends.rpc import RPCBackend
from celery.utils import cached_property

# ---- helpers ---------------------------------------------------------------


def _make_consumer(app, environment='default'):
    """Create a BaseResultConsumer with a mocked drainer environment."""
    with patch('celery.backends.asynchronous.detect_environment') as det:
        det.return_value = environment
        backend = Backend(app)
        consumer = BaseResultConsumer(
            backend, app, backend.accept,
            pending_results={}, pending_messages={},
        )
    return consumer


# ---------------------------------------------------------------------------
# 1. Drainer (default / synchronous) -- no gevent / eventlet needed
# ---------------------------------------------------------------------------

class test_Drainer_without_greenlets:

    # -- drain_events_until: normal flow ------------------------------------

    def test_drain_fulfils_promise(self, app):
        """Loop exits once the promise is fulfilled."""
        consumer = _make_consumer(app)
        drainer = consumer.drainer
        p = promise()
        calls = [0]

        def wait(timeout=None):
            calls[0] += 1
            if calls[0] >= 3:
                p('done')

        for _ in drainer.drain_events_until(
                p, wait=wait, interval=0.01, timeout=5):
            pass

        assert p.ready
        assert calls[0] >= 3

    def test_drain_times_out_immediately_when_timeout_is_zero(self, app):
        drainer = _make_consumer(app).drainer
        p = promise()
        wait = Mock()

        with pytest.raises(socket.timeout):
            list(drainer.drain_events_until(p, timeout=0, wait=wait))
        wait.assert_not_called()

    def test_drain_returns_immediately_when_result_is_ready(self, app):
        drainer = _make_consumer(app).drainer
        p = promise()
        p('done')
        wait = Mock()

        list(drainer.drain_events_until(p, timeout=0, wait=wait))
        wait.assert_not_called()

    def test_drain_calls_on_interval(self, app):
        """on_interval callback is invoked every iteration."""
        consumer = _make_consumer(app)
        drainer = consumer.drainer
        p = promise()
        on_interval = Mock()
        calls = [0]

        def wait(timeout=None):
            calls[0] += 1
            if calls[0] >= 3:
                p('done')

        for _ in drainer.drain_events_until(
                p, wait=wait, interval=0.01, timeout=5,
                on_interval=on_interval):
            pass

        assert on_interval.call_count >= 2

    def test_drain_raises_timeout(self, app):
        """socket.timeout raised when total elapsed time exceeds *timeout*."""
        consumer = _make_consumer(app)
        drainer = consumer.drainer
        p = promise()

        def wait(timeout=None):
            time.sleep(0.02)

        with pytest.raises(socket.timeout):
            for _ in drainer.drain_events_until(
                    p, wait=wait, interval=0.01, timeout=0.05):
                pass

        assert not p.ready

    def test_drain_uses_result_consumer_drain_events_by_default(self, app):
        """When *wait* is None, result_consumer.drain_events is used."""
        consumer = _make_consumer(app)
        drainer = consumer.drainer
        p = promise()
        calls = [0]

        def mock_drain(timeout=None):
            calls[0] += 1
            if calls[0] >= 2:
                p('done')

        consumer.drain_events = mock_drain

        for _ in drainer.drain_events_until(p, interval=0.01, timeout=5):
            pass

        assert p.ready
        assert calls[0] >= 2

    # -- drain_events_until: socket.timeout from wait -----------------------

    def test_drain_swallows_socket_timeout_from_wait(self, app):
        """socket.timeout raised inside wait() must be silently caught."""
        consumer = _make_consumer(app)
        drainer = consumer.drainer
        p = promise()
        calls = [0]

        def wait(timeout=None):
            calls[0] += 1
            if calls[0] <= 2:
                raise socket.timeout('idle')
            p('done')

        for _ in drainer.drain_events_until(
                p, wait=wait, interval=0.01, timeout=5):
            pass

        assert p.ready

    # -- drain_events_until: OSError from wait ------------------------------

    def test_drain_catches_oserror_and_logs(self, app):
        """OSError from wait() must be caught, logged, loop continues."""
        consumer = _make_consumer(app)
        drainer = consumer.drainer
        p = promise()
        calls = [0]

        def wait(timeout=None):
            calls[0] += 1
            if calls[0] <= 2:
                raise OSError('broker away')
            p('done')

        with patch.object(logging, 'warning') as mock_warn:
            for _ in drainer.drain_events_until(
                    p, wait=wait, interval=0.01, timeout=5):
                pass

        assert p.ready
        assert mock_warn.call_count >= 2

    # -- wait_for -----------------------------------------------------------

    def test_wait_for_calls_wait_with_timeout(self, app):
        """Drainer.wait_for delegates to the wait callback."""
        consumer = _make_consumer(app)
        drainer = consumer.drainer
        p = promise()
        wait = Mock()
        drainer.wait_for(p, wait, timeout=0.5)
        wait.assert_called_once_with(timeout=0.5)


# ---------------------------------------------------------------------------
# 2. greenletDrainer -- tested synchronously (no real greenlet spawning)
# ---------------------------------------------------------------------------

class test_greenletDrainer:

    def _make_greenlet_drainer(self, app):
        consumer = _make_consumer(app)
        drainer = greenletDrainer(consumer)
        return drainer

    # -- run: normal stop ---------------------------------------------------

    def test_run_exits_when_stopped(self, app):
        """run() exits cleanly when _stopped is set."""
        drainer = self._make_greenlet_drainer(app)
        calls = [0]

        def drain(timeout=None):
            calls[0] += 1
            if calls[0] >= 3:
                drainer._stopped.set()

        drainer.result_consumer.drain_events = Mock(side_effect=drain)
        drainer.run()

        assert drainer._shutdown.is_set()
        assert drainer._exc is None

    # -- run: socket.timeout is swallowed -----------------------------------

    def test_run_swallows_socket_timeout(self, app):
        """socket.timeout inside run() must be silently caught."""
        drainer = self._make_greenlet_drainer(app)
        calls = [0]

        def drain(timeout=None):
            calls[0] += 1
            if calls[0] <= 3:
                raise socket.timeout('idle')
            drainer._stopped.set()

        drainer.result_consumer.drain_events = Mock(side_effect=drain)
        drainer.run()

        assert calls[0] >= 4
        assert drainer._exc is None

    # -- run: OSError is caught and logged ----------------------------------

    def test_run_catches_oserror_and_logs(self, app):
        """OSError in run() must be caught/logged, loop continues."""
        drainer = self._make_greenlet_drainer(app)
        calls = [0]

        def drain(timeout=None):
            calls[0] += 1
            if calls[0] <= 3:
                raise OSError('connection reset')
            drainer._stopped.set()

        drainer.result_consumer.drain_events = Mock(side_effect=drain)

        with patch.object(logging, 'warning') as mock_warn, \
                patch('celery.backends.asynchronous.time.sleep') as mock_sleep:
            drainer.run()

        assert calls[0] >= 4
        assert mock_warn.call_count >= 3
        # backoff sleep should have been called once per OSError
        assert mock_sleep.call_count >= 3
        assert drainer._exc is None

    # -- run: unexpected Exception is stored and re-raised ------------------

    def test_run_stores_and_reraises_unexpected_exception(self, app):
        """Non-OSError / non-timeout exceptions must propagate and be stored."""
        drainer = self._make_greenlet_drainer(app)

        def drain(timeout=None):
            raise RuntimeError('unexpected')

        drainer.result_consumer.drain_events = Mock(side_effect=drain)

        with pytest.raises(RuntimeError, match='unexpected'):
            drainer.run()

        assert drainer._exc is not None
        assert drainer._shutdown.is_set()

    # -- _ensure_not_shut_down ----------------------------------------------

    def test_ensure_not_shut_down_raises_stored_exc(self, app):
        """If run() failed, _ensure_not_shut_down re-raises the exception."""
        drainer = self._make_greenlet_drainer(app)
        drainer._shutdown.set()
        drainer._exc = ValueError('boom')

        with pytest.raises(ValueError, match='boom'):
            drainer._ensure_not_shut_down()

    def test_ensure_not_shut_down_raises_restart_msg(self, app):
        """If stopped cleanly, _ensure_not_shut_down raises restart msg."""
        drainer = self._make_greenlet_drainer(app)
        drainer._shutdown.set()
        drainer._exc = None

        with pytest.raises(Exception, match=E_CELERY_RESTART_REQUIRED):
            drainer._ensure_not_shut_down()

    def test_ensure_not_shut_down_noop_when_running(self, app):
        """No-op when _shutdown is not set."""
        drainer = self._make_greenlet_drainer(app)
        # Should not raise
        drainer._ensure_not_shut_down()

    # -- start / stop -------------------------------------------------------

    def test_start_spawns_and_waits(self, app):
        """start() calls spawn(run) and waits for _started."""
        drainer = self._make_greenlet_drainer(app)

        def fake_spawn(func):
            # Run synchronously with immediate stop.
            drainer._stopped.set()
            func()

        drainer.spawn = fake_spawn
        drainer.result_consumer.drain_events = Mock(
            side_effect=lambda timeout=None: drainer._stopped.set()
        )
        drainer.start()

        assert drainer._started.is_set()
        assert drainer._shutdown.is_set()

    def test_start_raises_if_already_shut_down(self, app):
        """start() raises if drainer already completed."""
        drainer = self._make_greenlet_drainer(app)
        drainer._shutdown.set()

        with pytest.raises(Exception, match=E_CELERY_RESTART_REQUIRED):
            drainer.start()

    def test_stop_signals_and_waits(self, app):
        """stop() sets _stopped and waits for _shutdown."""
        drainer = self._make_greenlet_drainer(app)
        # Pre-set _shutdown so wait returns immediately.
        drainer._shutdown.set()
        drainer.stop()

        assert drainer._stopped.is_set()


# ---------------------------------------------------------------------------
# 3. Integration tests with real greenlet runtimes (gevent + eventlet)
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def setup_eventlet():
    os.environ.update(EVENTLET_NO_GREENDNS='yes')


class DrainerTests:
    """
    Base test class for the Default / Gevent / Eventlet drainers.
    """

    interval = 0.1  # Check every tenth of a second
    MAX_TIMEOUT = 10  # Specify a max timeout so it doesn't run forever

    def get_drainer(self, environment):
        with patch('celery.backends.asynchronous.detect_environment') as d:
            d.return_value = environment
            backend = Backend(self.app)
            consumer = BaseResultConsumer(backend, self.app, backend.accept,
                                          pending_results={},
                                          pending_messages={})
            consumer.drain_events = Mock(side_effect=self.result_consumer_drain_events)
            return consumer.drainer

    @pytest.fixture(autouse=True)
    def setup_drainer(self):
        raise NotImplementedError

    @cached_property
    def sleep(self):
        """
        Sleep on the event loop.
        """
        raise NotImplementedError

    def schedule_thread(self, thread):
        """
        Set up a thread that runs on the event loop.
        """
        raise NotImplementedError

    def teardown_thread(self, thread):
        """
        Wait for a thread to stop.
        """
        raise NotImplementedError

    def result_consumer_drain_events(self, timeout=None):
        """
        Subclasses should override this method to define the behavior of
        drainer.result_consumer.drain_events.
        """
        raise NotImplementedError

    def test_drain_checks_on_interval(self):
        p = promise()

        def fulfill_promise_thread():
            self.sleep(self.interval * 2)
            p('done')

        fulfill_thread = self.schedule_thread(fulfill_promise_thread)

        on_interval = Mock()
        for _ in self.drainer.drain_events_until(p,
                                                 on_interval=on_interval,
                                                 interval=self.interval,
                                                 timeout=self.MAX_TIMEOUT):
            pass

        self.teardown_thread(fulfill_thread)

        assert p.ready, 'Should have terminated with promise being ready'
        assert on_interval.call_count < 20, 'Should have limited number of calls to on_interval'

    def test_drain_does_not_block_event_loop(self):
        """
        This test makes sure that other greenlets can still operate while drain_events_until is
        running.
        """
        p = promise()
        liveness_mock = Mock()

        def fulfill_promise_thread():
            self.sleep(self.interval * 2)
            p('done')

        def liveness_thread():
            while 1:
                if p.ready:
                    return
                self.sleep(self.interval / 10)
                liveness_mock()

        fulfill_thread = self.schedule_thread(fulfill_promise_thread)
        liveness_thread = self.schedule_thread(liveness_thread)

        on_interval = Mock()
        for _ in self.drainer.drain_events_until(p,
                                                 on_interval=on_interval,
                                                 interval=self.interval,
                                                 timeout=self.MAX_TIMEOUT):
            pass

        self.teardown_thread(fulfill_thread)
        self.teardown_thread(liveness_thread)

        assert p.ready, 'Should have terminated with promise being ready'
        assert on_interval.call_count <= liveness_mock.call_count, \
            'Should have served liveness_mock while waiting for event'

    def test_drain_timeout(self):
        p = promise()
        on_interval = Mock()

        with pytest.raises(socket.timeout):
            for _ in self.drainer.drain_events_until(p,
                                                     on_interval=on_interval,
                                                     interval=self.interval,
                                                     timeout=self.interval * 5):
                pass

        assert not p.ready, 'Promise should remain un-fulfilled'
        assert on_interval.call_count < 20, 'Should have limited number of calls to on_interval'


class GreenletDrainerTests(DrainerTests):
    def test_drain_raises_when_greenlet_already_exited(self):
        with patch.object(self.drainer.result_consumer, 'drain_events', side_effect=Exception("Test Exception")):
            thread = self.schedule_thread(self.drainer.run)

            with pytest.raises(Exception, match="Test Exception"):
                p = promise()

                for _ in self.drainer.drain_events_until(p, interval=self.interval):
                    pass

            self.teardown_thread(thread)

    def test_drain_raises_while_waiting_on_exiting_greenlet(self):
        with patch.object(self.drainer.result_consumer, 'drain_events', side_effect=Exception("Test Exception")):
            with pytest.raises(Exception, match="Test Exception"):
                p = promise()

                for _ in self.drainer.drain_events_until(p, interval=self.interval):
                    pass

    def test_start_raises_if_previous_error_in_run(self):
        with patch.object(self.drainer.result_consumer, 'drain_events', side_effect=Exception("Test Exception")):
            thread = self.schedule_thread(self.drainer.run)

            with pytest.raises(Exception, match="Test Exception"):
                self.drainer.start()

            self.teardown_thread(thread)

    def test_start_raises_if_drainer_already_stopped(self):
        with patch.object(self.drainer.result_consumer, 'drain_events', side_effect=lambda **_: self.sleep(0)):
            thread = self.schedule_thread(self.drainer.run)
            self.drainer.stop()

            with pytest.raises(Exception, match=E_CELERY_RESTART_REQUIRED):
                self.drainer.start()

            self.teardown_thread(thread)

    def test_run_catches_and_logs_oserror(self):
        def flaky(*args, **kwargs):
            if not hasattr(flaky, '_raised'):
                flaky._raised = True
                raise OSError('simulated broker restart in greenlet')
            self.drainer._stopped.set()

        with patch.object(
            self.drainer.result_consumer, 'drain_events',
            side_effect=flaky,
        ):
            with patch('logging.warning') as mock_warn:
                t = self.schedule_thread(self.drainer.run)
                self.teardown_thread(t)

        assert mock_warn.called
        assert 'connection error during drain_events' in mock_warn.call_args[0][0]
        assert self.drainer._exc is None


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="hangs forever intermittently on windows"
)
class test_EventletDrainer(GreenletDrainerTests):
    @pytest.fixture(autouse=True)
    def setup_drainer(self):
        pytest.importorskip('eventlet')
        self.drainer = self.get_drainer('eventlet')

    @cached_property
    def sleep(self):
        from eventlet import sleep
        return sleep

    def result_consumer_drain_events(self, timeout=None):
        import eventlet

        # `drain_events` of asynchronous backends with pubsub have to sleep
        # while waiting events for not more then `interval` timeout,
        # but events may coming sooner
        eventlet.sleep(timeout/10)

    def schedule_thread(self, thread):
        import eventlet
        g = eventlet.spawn(thread)
        eventlet.sleep(0)
        return g

    def teardown_thread(self, thread):
        try:
            # eventlet's wait() propagates any errors on the green thread, unlike
            # similar methods in gevent or python's threading library
            thread.wait()
        except Exception:
            pass


class test_Drainer(DrainerTests):
    @pytest.fixture(autouse=True)
    def setup_drainer(self):
        self.drainer = self.get_drainer('default')

    @cached_property
    def sleep(self):
        from time import sleep
        return sleep

    def result_consumer_drain_events(self, timeout=None):
        time.sleep(timeout)

    def schedule_thread(self, thread):
        t = threading.Thread(target=thread)
        t.start()
        return t

    def teardown_thread(self, thread):
        thread.join()

    def test_drain_catches_and_logs_oserror(self):
        result = promise()
        calls = 0

        def wait(timeout=None):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise OSError('simulated broker restart')
            result('done')

        with patch(
            'celery.backends.asynchronous.logging.warning',
        ) as mock_warn, patch(
            'celery.backends.asynchronous.time.sleep',
        ) as mock_sleep:
            list(self.drainer.drain_events_until(
                result,
                wait=wait,
                interval=0.01,
                timeout=1,
            ))

        assert result.ready
        mock_warn.assert_called_once()
        assert 'connection error during drain_events' in mock_warn.call_args.args[0]
        mock_sleep.assert_called_once_with(0.01)


class test_GeventDrainer(GreenletDrainerTests):
    @pytest.fixture(autouse=True)
    def setup_drainer(self):
        pytest.importorskip('gevent')
        self.drainer = self.get_drainer('gevent')

    @cached_property
    def sleep(self):
        from gevent import sleep
        return sleep

    def result_consumer_drain_events(self, timeout=None):
        import gevent

        # `drain_events` of asynchronous backends with pubsub have to sleep
        # while waiting events for not more then `interval` timeout,
        # but events may coming sooner
        gevent.sleep(timeout/10)

    def schedule_thread(self, thread):
        import gevent
        g = gevent.spawn(thread)
        gevent.sleep(0)
        return g

    def teardown_thread(self, thread):
        import gevent
        gevent.wait([thread])


class test_BaseResultConsumer_reconnect:

    def _make_consumer(self, app):
        return _make_consumer(app)

    def test_reconnect_on_error_no_exception_passes_through(self, app):
        consumer = self._make_consumer(app)
        result = []
        with consumer.reconnect_on_error():
            result.append('ok')
        assert result == ['ok']

    def test_reconnect_on_error_ignores_non_connection_error(self, app):
        consumer = self._make_consumer(app)
        with pytest.raises(ValueError):
            with consumer.reconnect_on_error():
                raise ValueError('unrelated')

    def test_reconnect_on_error_default_connection_errors_empty(self, app):
        consumer = self._make_consumer(app)
        assert consumer._connection_errors == ()

        class FakeConnError(Exception):
            pass

        with pytest.raises(FakeConnError):
            with consumer.reconnect_on_error():
                raise FakeConnError('dropped')

    def test_reconnect_on_error_calls_reconnect_on_connection_error(self, app):
        consumer = self._make_consumer(app)

        class FakeConnError(Exception):
            pass

        consumer._connection_errors = (FakeConnError,)
        consumer._reconnect = Mock()

        with consumer.reconnect_on_error():
            raise FakeConnError('dropped')

        consumer._reconnect.assert_called_once_with()

    def test_reconnect_on_error_raises_runtime_when_reconnect_also_fails(self, app):
        consumer = self._make_consumer(app)

        class FakeConnError(Exception):
            pass

        consumer._connection_errors = (FakeConnError,)
        consumer._reconnect = Mock(side_effect=FakeConnError('still down'))

        with pytest.raises(RuntimeError, match='Retry limit exceeded'):
            with consumer.reconnect_on_error():
                raise FakeConnError('dropped')

    def test_reconnect_on_error_runtime_chained_from_connection_error(self, app):
        consumer = self._make_consumer(app)

        class FakeConnError(Exception):
            pass

        consumer._connection_errors = (FakeConnError,)
        original = FakeConnError('still down')
        consumer._reconnect = Mock(side_effect=original)

        with pytest.raises(RuntimeError) as exc_info:
            with consumer.reconnect_on_error():
                raise FakeConnError('dropped')

        assert exc_info.value.__cause__ is original

    def test_reconnect_base_implementation_is_noop(self, app):
        consumer = self._make_consumer(app)

        assert consumer._reconnect() is None


class test_AsyncBackendMixin:

    @pytest.mark.parametrize('timeout', [0, 10])
    def test_join_native_with_ready_nested_group(self, app, timeout):
        # An already-ready group skips event draining; native joining must
        # still return its nested results.
        app._backend = RPCBackend(app)

        header = group(
            self.add.si(1, 100),
            chain(
                group(self.add.si(1, 1000), self.add.si(1, 2000)),
                app=app,
            ),
        )
        result = header.apply()

        result.on_ready()
        assert result.join_native(timeout=timeout) == [101, [1001, 2001]]

    @staticmethod
    def _backend(app, backend_cls):
        backend = backend_cls(app=app)
        backend.result_consumer.consume_from = Mock(name='consume_from')
        backend.result_consumer.cancel_for = Mock(name='cancel_for')
        app._backend = backend
        return backend

    @staticmethod
    def _success(task_id):
        return {'task_id': task_id, 'status': states.SUCCESS, 'result': 42,
                'traceback': None, 'children': None}

    @pytest.mark.parametrize('backend_cls', [RedisBackend, RPCBackend])
    def test_dropping_a_duplicate_keeps_the_pending_result(
            self, app, backend_cls):
        # Issue #4925: a throwaway AsyncResult for an id that is already
        # pending, e.g. a progress poll of a group member, must not take the
        # pending one with it when it is garbage collected.
        backend = self._backend(app, backend_cls)
        pending = app.AsyncResult('tid')
        backend.add_pending_result(pending, weak=True)

        duplicate = app.AsyncResult('tid')
        del duplicate

        backend.result_consumer.cancel_for.assert_not_called()
        backend.result_consumer.on_state_change(self._success('tid'), None)
        assert pending._cache['result'] == 42

    @pytest.mark.parametrize('backend_cls', [RedisBackend, RPCBackend])
    def test_every_waiter_for_an_id_is_resolved(self, app, backend_cls):
        # Issue #4925: AsyncResult(id).get() while another AsyncResult for
        # the same id is pending hung forever, the second one was never
        # registered so nothing ever filled its cache.
        backend = self._backend(app, backend_cls)
        first, second = app.AsyncResult('tid'), app.AsyncResult('tid')
        backend.add_pending_result(first)
        backend.add_pending_result(second)

        backend.result_consumer.on_state_change(self._success('tid'), None)

        assert first._cache['result'] == 42
        assert second._cache['result'] == 42

    def test_weak_result_freed_by_the_cycle_collector_is_untracked(self, app):
        # The cycle collector clears weak references before it calls
        # __del__, so the result is already gone from its waiters when
        # __del__ asks the backend to remove it.
        backend = self._backend(app, RedisBackend)
        result = app.AsyncResult('tid')
        backend.add_pending_result(result, weak=True)
        result.cycle = result
        del result
        gc.collect()

        assert 'tid' not in backend._pending_results.weak
        backend.result_consumer.cancel_for.assert_called_once_with('tid')

    def test_subscription_cancelled_when_last_waiter_is_removed(self, app):
        backend = self._backend(app, RedisBackend)
        cancel_for = backend.result_consumer.cancel_for
        first, second = app.AsyncResult('tid'), app.AsyncResult('tid')
        backend.add_pending_result(first)
        backend.add_pending_result(second)

        backend.remove_pending_result(first)
        cancel_for.assert_not_called()
        backend.remove_pending_result(second)
        cancel_for.assert_called_once_with('tid')

    @pytest.mark.parametrize('first_weak,second_weak', [
        (False, False), (True, True), (True, False), (False, True),
    ])
    def test_same_result_added_twice_is_tracked_once(
            self, app, first_weak, second_weak):
        # e.g. result.then() and then result.get() on the same object
        backend = self._backend(app, RedisBackend)
        result = app.AsyncResult('tid')

        backend.add_pending_result(result, weak=first_weak)
        backend.add_pending_result(result, weak=second_weak)

        backend.result_consumer.consume_from.assert_called_once_with('tid')
        assert sum(len(m.get('tid', {})) for m in backend._pending_results) == 1
        backend.remove_pending_result(result)
        assert not any(backend._pending_results)
        backend.result_consumer.cancel_for.assert_called_once_with('tid')

    @pytest.mark.parametrize('backend_cls', [RedisBackend, RPCBackend])
    def test_native_join_gets_each_member_once_with_a_duplicate_waiter(
            self, app, backend_cls):
        # Issue #4925 at the iter_native level: a member is collected into
        # the group's bucket exactly once, resolved, while another
        # AsyncResult for its id is also waiting.
        backend = self._backend(app, backend_cls)
        member = app.AsyncResult('tid')
        backend.add_pending_result(member, weak=True)
        bucket = deque()
        backend._collect_into(member, bucket)
        duplicate = app.AsyncResult('tid')
        backend.add_pending_result(duplicate)

        backend.result_consumer.on_state_change(self._success('tid'), None)

        assert [node.id for node in bucket] == ['tid']
        assert bucket[0]._cache['result'] == 42
        assert member._cache['result'] == 42
        assert duplicate._cache['result'] == 42

    @pytest.mark.parametrize('backend_cls', [RedisBackend, RPCBackend])
    @pytest.mark.parametrize('result_cls', ['ResultSet', 'GroupResult'])
    def test_native_join_of_result_already_in_the_buffer(
            self, app, backend_cls, result_cls):
        # Issue #11196: the result message of a member arrived while nothing
        # waited for it (e.g. during another get() draining the same
        # consumer), so it sits in the buffer. Building the set resolves the
        # member from the buffer, and joining the set must not wait for a
        # message that will never come again.
        backend = self._backend(app, backend_cls)
        backend.result_consumer.drain_events = Mock(
            name='drain_events', side_effect=socket.timeout)
        backend.get_many = Mock(
            name='get_many',
            side_effect=lambda *a, **kw: iter([('tid', self._success('tid'))]),
        )
        backend.result_consumer.on_state_change(self._success('tid'), None)
        assert 'tid' in backend._pending_messages

        member = app.AsyncResult('tid')
        if result_cls == 'GroupResult':
            result = app.GroupResult('gid', [member])
        else:
            result = app.ResultSet([member])

        assert member.state == states.SUCCESS
        assert result.on_ready.ready
        assert result.get(timeout=0) == [42]
