import errno
import logging
import socket
import weakref
from collections import deque
from time import monotonic
from types import SimpleNamespace
from unittest.mock import ANY, MagicMock, Mock, call, patch

import pytest
from amqp import ChannelError
from billiard.exceptions import RestartFreqExceeded
from kombu import Queue
from kombu.asynchronous import Hub
from kombu.asynchronous.timer import Timer
from kombu.common import QoS
from kombu.utils.limits import TokenBucket

from celery import bootsteps
from celery.contrib.testing.mocks import ContextMock
from celery.events.state import HEARTBEAT_DRIFT_MAX
from celery.exceptions import WorkerShutdown, WorkerTerminate
from celery.utils.collections import LimitedSet
from celery.utils.quorum_queues import detect_quorum_queues
from celery.utils.time import utcoffset
from celery.worker import state as worker_state
from celery.worker.consumer.agent import Agent
from celery.worker.consumer.consumer import (CANCEL_TASKS_BY_DEFAULT, CLOSE, COLLECT_SOCKET_TIMEOUT,
                                             CONNECTION_RETRY, TERMINATE, Consumer)
from celery.worker.consumer.events import Events
from celery.worker.consumer.gossip import Gossip
from celery.worker.consumer.heart import Heart
from celery.worker.consumer.mingle import Mingle
from celery.worker.consumer.tasks import Tasks
from celery.worker.state import active_requests, successful_requests


class FakeOnCloseRequest:
    """Minimal stand-in for a Request in the ``on_close()`` tests."""

    def __init__(self, id, entry=None):
        self.id = id
        self.name = 'test.task'
        # The real Request holds only a weak reference to its timer entry
        # (the entry's args hold the request); the test keeps the strong one.
        self.entry = entry
        self._eta_timer_entry = None if entry is None else weakref.ref(entry)


@pytest.fixture
def on_close_ctx():
    """``(state, Consumer, consumer)`` with clean global worker state.

    ``Consumer.on_close`` is called unbound on a mocked consumer so the
    global-state bookkeeping can be asserted without standing up a real
    connection, pool or timer.
    """
    from celery.worker import state

    consumer = Mock()
    consumer.controller = Mock()
    consumer.controller.semaphore = Mock()
    consumer.task_buckets = {}
    consumer._limit_timers = {}
    consumer.pool = Mock()
    consumer.pool.flush = Mock()

    state.reset_state()
    try:
        yield state, Consumer, consumer
    finally:
        state.reset_state()


class ConsumerTestCase:
    def get_consumer(self, no_hub=False, **kwargs):
        consumer = Consumer(
            on_task_request=Mock(),
            init_callback=Mock(),
            pool=Mock(),
            app=self.app,
            timer=Mock(),
            controller=Mock(),
            hub=None if no_hub else Mock(),
            **kwargs
        )
        consumer.blueprint = Mock(name='blueprint')
        if consumer.hub is not None:
            consumer.hub.timer.queue = []
        consumer.pool.num_processes = 2
        consumer._restart_state = Mock(name='_restart_state')
        consumer.connection = _amqp_connection()
        consumer.connection_errors = (socket.error, OSError,)
        consumer.conninfo = consumer.connection
        return consumer


class test_Consumer(ConsumerTestCase):
    def setup_method(self):
        @self.app.task(shared=False)
        def add(x, y):
            return x + y

        self.add = add

    def test_repr(self):
        assert repr(self.get_consumer())

    def test_taskbuckets_defaultdict(self):
        c = self.get_consumer()
        assert c.task_buckets['fooxasdwx.wewe'] is None

    def test_sets_heartbeat(self):
        c = self.get_consumer(amqheartbeat=10)
        assert c.amqheartbeat == 10
        self.app.conf.broker_heartbeat = 20
        c = self.get_consumer(amqheartbeat=None)
        assert c.amqheartbeat == 20

    def test_gevent_bug_disables_connection_timeout(self):
        with patch('celery.worker.consumer.consumer._detect_environment') as d:
            d.return_value = 'gevent'
            self.app.conf.broker_connection_timeout = 33.33
            self.get_consumer()
            assert self.app.conf.broker_connection_timeout is None

    def test_limit_moved_to_pool(self):
        with patch('celery.worker.consumer.consumer.task_reserved') as task_reserved:
            c = self.get_consumer()
            c.qos = QoS(Mock(name='set_prefetch_count'), 3)
            c.on_task_request = Mock(name='on_task_request')
            request = Mock(name='request')
            request._holds_prefetch_slot = True
            c._limit_move_to_pool(request)
            task_reserved.assert_called_with(request)
            c.on_task_request.assert_called_with(request)
            assert c.qos.value == 2

    def test_update_prefetch_count(self):
        c = self.get_consumer()
        c._update_qos_eventually = Mock(name='update_qos')
        c.initial_prefetch_count = None
        c.pool.num_processes = None
        c.prefetch_multiplier = 10
        assert c._update_prefetch_count(1) is None
        c.initial_prefetch_count = 10
        c.pool.num_processes = 10
        c._update_prefetch_count(8)
        c._update_qos_eventually.assert_called_with(8)
        assert c.initial_prefetch_count == 10 * 10

    @pytest.mark.parametrize(
        'active_requests_count,expected_initial,expected_maximum,enabled',
        [
            [0, 2, True, True],
            [1, 1, False, True],
            [2, 1, False, True],
            [0, 2, True, False],
            [1, 2, True, False],
            [2, 2, True, False],
        ]
    )
    @patch('celery.worker.consumer.consumer.active_requests', new_callable=set)
    def test_restore_prefetch_count_on_restart(self, active_requests_mock, active_requests_count,
                                               expected_initial, expected_maximum, enabled, subtests):
        self.app.conf.worker_enable_prefetch_count_reduction = enabled

        reqs = {Mock() for _ in range(active_requests_count)}
        active_requests_mock.update(reqs)

        c = self.get_consumer()
        c.qos = Mock()
        c.blueprint = Mock()

        def bp_start(*_, **__):
            if c.restart_count > 1:
                c.blueprint.state = CLOSE
            else:
                raise ConnectionError

        c.blueprint.start.side_effect = bp_start

        c.start()

        with subtests.test("initial prefetch count is never 0"):
            assert c.initial_prefetch_count != 0

        with subtests.test(f"initial prefetch count is equal to {expected_initial}"):
            assert c.initial_prefetch_count == expected_initial

        with subtests.test("maximum prefetch is reached"):
            assert c._maximum_prefetch_restored is expected_maximum

    @pytest.mark.parametrize(
        'qos_global,expected_initial,expected_maximum,expected_log_substring',
        [
            # qos_global=False (per-consumer QoS, e.g. quorum queues):
            # reduction must be skipped because basic.qos updates do not
            # propagate to the already-running consumer. See #9512.
            (False, 2, True, "Skipping prefetch count reduction"),
            # qos_global=True (classic channel-wide QoS): legacy reduction
            # still runs because basic.qos updates propagate normally.
            (True, 1, False, "Temporarily reducing the prefetch count"),
            # qos_global=None (default; Tasks bootstep has not yet recorded
            # a value): legacy reduction must still run. Guards against a
            # future regression where someone tightens the ``is False``
            # check to ``not qos_global``, which would silently skip
            # reduction in the unknown-state case too.
            (None, 1, False, "Temporarily reducing the prefetch count"),
        ],
        ids=['qos_global_false', 'qos_global_true', 'qos_global_default_none'],
    )
    @patch('celery.worker.consumer.consumer.active_requests', new_callable=set)
    def test_prefetch_count_reduction_respects_qos_global(
            self, active_requests_mock, qos_global, expected_initial,
            expected_maximum, expected_log_substring, caplog, subtests):
        """Regression coverage for celery/celery#9512.

        ``on_connection_error_after_connected`` must skip the prefetch
        reduction iff ``qos_global is False``, and emit a log explaining
        the skip. The legacy reduction path must remain unchanged for
        ``qos_global=True`` and the unknown default ``None``.
        """
        self.app.conf.worker_enable_prefetch_count_reduction = True

        # Two active in-flight requests at the moment of connection loss.
        reqs = {Mock() for _ in range(2)}
        active_requests_mock.update(reqs)

        c = self.get_consumer()
        c.qos = Mock()
        c.blueprint = Mock()
        if qos_global is None:
            # Verify the __init__ default; do not overwrite.
            assert c.qos_global is None
        else:
            # Simulate Tasks bootstep having recorded the QoS mode.
            c.qos_global = qos_global

        def bp_start(*_, **__):
            if c.restart_count > 1:
                c.blueprint.state = CLOSE
            else:
                raise ConnectionError

        c.blueprint.start.side_effect = bp_start

        with caplog.at_level(logging.INFO, logger='celery.worker.consumer.consumer'):
            c.start()

        # max_prefetch_count = pool.num_processes * prefetch_multiplier = 2 * 1 = 2
        with subtests.test(f"initial_prefetch_count == {expected_initial}"):
            assert c.initial_prefetch_count == expected_initial

        with subtests.test(f"_maximum_prefetch_restored is {expected_maximum}"):
            assert c._maximum_prefetch_restored is expected_maximum

        with subtests.test(f"log contains '{expected_log_substring}'"):
            assert any(
                expected_log_substring in record.getMessage()
                for record in caplog.records
            ), (
                f"expected a log record matching {expected_log_substring!r}, "
                f"got: {[r.getMessage() for r in caplog.records]}"
            )

    @patch('celery.worker.consumer.consumer.active_requests', new_callable=set)
    def test_on_connection_error_skip_resets_prior_reduced_state(
            self, active_requests_mock):
        """Skip path must clear state left over by an earlier legacy reduction.

        Edge case raised in PR review: if a previous reconnect took the
        legacy reduction path (because ``qos_global`` was ``None`` or
        ``True`` at that time), ``initial_prefetch_count`` may already be
        below ``max_prefetch_count``. When a subsequent reconnect takes
        the new per-consumer-QoS skip path, the stale reduced value must
        be reset; otherwise the new consumer would be created at the old
        reduced prefetch count even though we claimed to "skip" reduction.
        """
        self.app.conf.worker_enable_prefetch_count_reduction = True
        active_requests_mock.update({Mock() for _ in range(2)})

        c = self.get_consumer()
        c.qos = Mock()
        c.qos_global = False

        # Simulate state left over from a prior legacy reduction cycle.
        c.initial_prefetch_count = 1
        c._maximum_prefetch_restored = False

        c.on_connection_error_after_connected(ConnectionError('simulated'))

        # max_prefetch_count = pool.num_processes * prefetch_multiplier = 2 * 1 = 2
        assert c.initial_prefetch_count == c.max_prefetch_count
        assert c._maximum_prefetch_restored is True

    @pytest.mark.parametrize(
        'active_requests_count,expected_initial,expected_maximum',
        [
            # Idle worker at reconnect (the common case during a broker
            # maintenance roll): nothing in flight, keep the full prefetch.
            (0, 50, True),
            # Busy worker: reduce by the in-flight count, restore gradually.
            (3, 47, False),
        ],
        ids=['idle', 'busy'],
    )
    @patch('celery.worker.consumer.consumer.active_requests', new_callable=set)
    def test_prefetch_reduction_uses_green_pool_capacity_not_running_greenlets(
            self, active_requests_mock, active_requests_count, expected_initial,
            expected_maximum):
        """Reconnect-time prefetch reduction must size from pool capacity.

        Regression test for the gevent pool reporting ``num_processes`` as
        the number of greenlets running *right now* (0 when idle) instead of
        the configured concurrency. With that, ``max_prefetch_count`` was 0
        on an idle worker, the reduction dropped the channel to
        ``prefetch_multiplier`` (1) and the restore step immediately treated
        ``min(0, qos + 1)`` as "restored", so a worker that lost its broker
        connection once stayed at prefetch=1 for the rest of its life.
        Fixed on the pool side by #10361; this pins the consumer-side
        outcome against a real green pool.
        """
        pytest.importorskip('gevent')
        from celery.concurrency.gevent import TaskPool

        self.app.conf.worker_enable_prefetch_count_reduction = True
        active_requests_mock.update({Mock() for _ in range(active_requests_count)})

        c = self.get_consumer()
        c.qos = Mock()
        c.qos_global = True
        c.prefetch_multiplier = 1
        c.pool = TaskPool(50)
        # A *started* green pool tracks only the greenlets currently
        # running; that number must not leak into the prefetch math.
        c.pool._pool = [object()] * active_requests_count
        c.initial_prefetch_count = 50
        c._maximum_prefetch_restored = True

        c.on_connection_error_after_connected(ConnectionError('simulated'))

        assert c.max_prefetch_count == 50
        assert c.initial_prefetch_count == expected_initial
        assert c._maximum_prefetch_restored is expected_maximum

    def test_restore_prefetch_count_after_connection_restart_negative(self):
        self.app.conf.worker_enable_prefetch_count_reduction = False

        c = self.get_consumer()
        c.qos = Mock()

        # Overcome TypeError: 'Mock' object does not support the context manager protocol
        class MutexMock:
            def __enter__(self):
                pass

            def __exit__(self, *args):
                pass

        c.qos._mutex = MutexMock()

        assert c._restore_prefetch_count_after_connection_restart(None) is None

    def test_create_task_handler(self, subtests):
        c = self.get_consumer()
        c.qos = MagicMock()
        c.qos.value = 1
        c._maximum_prefetch_restored = False

        sig = self.add.s(2, 2)
        message = self.task_message_from_sig(self.app, sig)

        def raise_exception(*args, **kwargs):
            raise KeyError('Foo')

        def strategy(_, __, ack_log_error_promise, ___, ____):
            ack_log_error_promise()

        c.strategies[sig.task] = strategy
        c.call_soon_ack = raise_exception
        on_task_received = c.create_task_handler()
        on_task_received(message)

        with subtests.test("initial prefetch count is never 0"):
            assert c.initial_prefetch_count != 0

        with subtests.test("initial prefetch count is 2"):
            assert c.initial_prefetch_count == 2

        with subtests.test("maximum prefetch is reached"):
            assert c._maximum_prefetch_restored is True

    def test_flush_events(self):
        c = self.get_consumer()
        c.event_dispatcher = None
        c._flush_events()
        c.event_dispatcher = Mock(name='evd')
        c._flush_events()
        c.event_dispatcher.flush.assert_called_with()

    def test_on_send_event_buffered(self):
        c = self.get_consumer()
        c.hub = None
        c.on_send_event_buffered()
        c.hub = Mock(name='hub')
        c.on_send_event_buffered()
        c.hub.call_soon.assert_called_with(c._flush_events_promise)

    def test_on_send_event_buffered_schedules_one_flush(self):
        c = self.get_consumer()
        c.event_dispatcher = Mock(name='evd')
        c.hub = Hub()
        try:
            c.on_send_event_buffered()
            c.on_send_event_buffered()
            next(c.hub.loop)
        finally:
            c.hub.close()
        c.event_dispatcher.flush.assert_called_once_with()

    def test_schedule_bucket_request(self):
        c = self.get_consumer()
        c.timer = Mock()

        bucket = Mock()
        request = Mock()
        bucket.pop = lambda: bucket.contents.popleft()
        bucket.can_consume.return_value = True
        bucket.contents = deque()

        with patch(
            'celery.worker.consumer.consumer.Consumer._limit_move_to_pool'
        ) as task_reserved:
            bucket.contents.append((request, 3))
            c._schedule_bucket_request(bucket)
            bucket.can_consume.assert_called_with(3)
            task_reserved.assert_called_with(request)

        bucket.can_consume.return_value = False
        bucket.contents = deque()
        bucket.expected_time.return_value = 3.33
        bucket.contents.append((request, 4))
        limit_order = c._limit_order
        c._schedule_bucket_request(bucket)
        assert c._limit_order == limit_order + 1
        bucket.can_consume.assert_called_with(4)
        c.timer.call_after.assert_called_with(
            3.33, c._on_bucket_wakeup, (bucket, ANY),
            priority=c._limit_order,
        )
        bucket.expected_time.assert_called_with(4)
        assert bucket.pop() == (request, 4)

        bucket.contents = deque()
        bucket.can_consume.reset_mock()
        c._schedule_bucket_request(bucket)
        bucket.can_consume.assert_not_called()

    def test_limit_task(self):
        c = self.get_consumer()
        c.qos = QoS(Mock(name='set_prefetch_count'), 2)
        bucket = Mock()
        request = Mock()

        with patch(
            'celery.worker.consumer.consumer.Consumer._schedule_bucket_request'
        ) as task_reserved:
            c._limit_task(request, bucket, 1)
            bucket.add.assert_called_with((request, 1))
            task_reserved.assert_called_with(bucket)

    def _empty_bucket(self):
        # Holds every request until can_consume() is told to return True.
        bucket = Mock(name='bucket')
        bucket.contents = deque()
        bucket.add.side_effect = bucket.contents.append
        bucket.pop.side_effect = bucket.contents.popleft
        bucket.can_consume.return_value = False
        bucket.expected_time.return_value = 1.0
        return bucket

    @pytest.mark.parametrize('prefetch,eta_task_limit,held', [
        (2, None, 5),
        # worker_eta_task_limit caps the slots, and releasing them must
        # not push the prefetch count below 2.
        (2, 3, 3),
        (2, 0, 2),
        # prefetch disabled
        (0, None, 0),
    ])
    @patch('celery.worker.consumer.consumer.task_reserved')
    def test_limit_task_holds_prefetch_slot_until_moved_to_pool(
            self, _task_reserved, prefetch, eta_task_limit, held):
        # Issue #8119: rate limited requests waiting for a token must not
        # use up the prefetch window needed to fetch other tasks.
        c = self.get_consumer()
        c.qos = QoS(Mock(name='set_prefetch_count'), prefetch,
                    max_prefetch=eta_task_limit)
        bucket = self._empty_bucket()
        requests = [Mock(name=f'request{i}') for i in range(3)]

        for request in requests:
            c._limit_task(request, bucket, 1)
        assert c.qos.value == held
        c.on_task_request.assert_not_called()

        bucket.can_consume.return_value = True
        c._schedule_bucket_request(bucket)
        assert c.on_task_request.call_args_list == [call(r) for r in requests]
        assert c.qos.value == prefetch

    @patch('celery.worker.consumer.consumer.task_reserved')
    def test_limit_task_with_token_keeps_prefetch_count(self, _task_reserved):
        c = self.get_consumer()
        c.qos = QoS(Mock(name='set_prefetch_count'), 2)
        bucket = self._empty_bucket()
        bucket.can_consume.return_value = True
        request = Mock(name='request')

        c._limit_task(request, bucket, 1)

        c.on_task_request.assert_called_once_with(request)
        assert c.qos.value == 2

    @patch('celery.worker.consumer.consumer.task_reserved')
    def test_post_eta(self, _task_reserved):
        c = self.get_consumer()
        c.qos = QoS(Mock(name='set_prefetch_count'), 2)
        c.qos.increment_eventually()  # taken by the strategy for the ETA
        bucket = self._empty_bucket()
        request = Mock(name='request')

        c._limit_post_eta(request, bucket, 1)
        assert c.qos.value == 3
        assert list(bucket.contents) == [(request, 1)]

        bucket.can_consume.return_value = True
        c._schedule_bucket_request(bucket)
        c.on_task_request.assert_called_once_with(request)
        assert c.qos.value == 2

    def waiting_bucket(self):
        bucket = Mock(name='bucket')
        bucket.contents = deque()
        bucket.add = bucket.contents.append
        bucket.pop = bucket.contents.popleft
        bucket.can_consume.return_value = False
        bucket.expected_time.return_value = 1.0
        return bucket

    def fire_bucket_timer(self, c, bucket):
        """Run the callback of the last timer armed for ``bucket``."""
        _, callback, args = c.timer.call_after.call_args.args
        assert args[0] is bucket
        callback(*args)

    def test_limit_task_arms_one_timer_per_bucket(self):
        # Each request that waits for tokens must not arm a timer of its
        # own: every such timer re-arms itself until the bucket is empty,
        # so on a busy queue the timers would grow with the requests.
        c = self.get_consumer()
        c.timer = Timer()
        bucket = TokenBucket(fill_rate=1, capacity=1)
        assert bucket.can_consume(1)  # use the only token

        with patch(
            'celery.worker.consumer.consumer.Consumer._limit_move_to_pool'
        ) as move_to_pool:
            for _ in range(10):
                c._limit_task(Mock(), bucket, 1)

        move_to_pool.assert_not_called()
        assert len(bucket.contents) == 10
        assert len(c.timer.queue) == 1

    def test_limit_task_arms_a_timer_for_each_bucket(self):
        c = self.get_consumer()
        c.timer = Mock()
        first, second = self.waiting_bucket(), self.waiting_bucket()

        c._limit_task(Mock(), first, 1)
        c._limit_task(Mock(), second, 1)
        c._limit_task(Mock(), first, 1)

        assert c.timer.call_after.call_count == 2

    def test_on_bucket_wakeup_arms_the_next_timer(self):
        c = self.get_consumer()
        c.timer = Mock()
        bucket = self.waiting_bucket()
        first, second = Mock(), Mock()
        c._limit_task(first, bucket, 1)
        c._limit_task(second, bucket, 1)
        assert c.timer.call_after.call_count == 1
        bucket.can_consume.side_effect = [True, False]

        with patch(
            'celery.worker.consumer.consumer.Consumer._limit_move_to_pool'
        ) as move_to_pool:
            self.fire_bucket_timer(c, bucket)

        move_to_pool.assert_called_once_with(first)
        assert list(bucket.contents) == [(second, 1)]
        assert c.timer.call_after.call_count == 2
        assert c._limit_timers[bucket][1] is c.timer.call_after.return_value

    def test_on_bucket_wakeup_of_a_replaced_timer_does_nothing(self):
        # If two timers were armed for one bucket, for example by the timer
        # thread and the consumer at the same time, the timer that is no
        # longer recorded must stop.  Otherwise both chains of timers would
        # serve the bucket until it is empty.
        c = self.get_consumer()
        c.timer = Mock()
        bucket = self.waiting_bucket()
        c._limit_task(Mock(), bucket, 1)
        _, callback, stale_args = c.timer.call_after.call_args.args
        c._limit_timers.clear()
        c._limit_task(Mock(), bucket, 1)  # arms the recorded timer
        armed = c._limit_timers[bucket]

        callback(*stale_args)

        assert c.timer.call_after.call_count == 2
        assert c._limit_timers[bucket] is armed
        bucket.can_consume.assert_called_with(1)
        assert len(bucket.contents) == 2

    def test_on_bucket_wakeup_forgets_the_timer_of_an_empty_bucket(self):
        c = self.get_consumer()
        c.timer = Mock()
        bucket = self.waiting_bucket()
        request = Mock()
        c._limit_task(request, bucket, 1)
        bucket.can_consume.return_value = True

        with patch(
            'celery.worker.consumer.consumer.Consumer._limit_move_to_pool'
        ) as move_to_pool:
            self.fire_bucket_timer(c, bucket)

        move_to_pool.assert_called_once_with(request)
        assert c.timer.call_after.call_count == 1
        assert bucket not in c._limit_timers

        c._limit_task(Mock(), bucket, 1)  # tokens are available

        assert c.timer.call_after.call_count == 1

    def test_limit_task_arms_a_timer_again_after_on_close(self):
        # on_close() empties the buckets and cancels their timers, so the
        # cancelled timers never fire.  A bucket must not count as armed
        # after that, or its requests would wait for ever.
        c = self.get_consumer()
        c.timer = Mock()
        bucket = self.waiting_bucket()
        c._limit_task(Mock(), bucket, 1)
        _, entry = c._limit_timers[bucket]

        c.on_close()
        c._limit_task(Mock(), bucket, 1)

        c.timer.cancel.assert_called_once_with(entry)
        assert c.timer.call_after.call_count == 2

    def test_max_restarts_exceeded(self):
        c = self.get_consumer()

        def se(*args, **kwargs):
            c.blueprint.state = CLOSE
            raise RestartFreqExceeded()

        c._restart_state.step.side_effect = se
        c.blueprint.start.side_effect = socket.error()

        with patch('celery.worker.consumer.consumer.sleep') as sleep:
            c.start()
            sleep.assert_called_with(1)

    def test_records_timer_entries_before_start(self):
        # asynloop cancels the timer entries added after this point when the
        # connection is lost, e.g. the periodic entries the transport
        # registers when connecting (#10888).
        c = self.get_consumer()
        worker_entry = Mock(name='worker_entry')
        c.hub.timer.queue = [Mock(entry=worker_entry)]

        def bp_start(*args, **kwargs):
            assert c.timer_entries_before_start == {worker_entry}
            c.hub.timer.queue.append(Mock(entry=Mock(name='transport')))
            c.blueprint.state = CLOSE

        c.blueprint.start.side_effect = bp_start
        with patch('celery.worker.consumer.consumer.sleep'):
            c.start()
        c.blueprint.start.assert_called_once_with(c)

    def test_no_timer_entries_recorded_without_hub(self):
        c = self.get_consumer(no_hub=True)

        def bp_start(*args, **kwargs):
            c.blueprint.state = CLOSE

        c.blueprint.start.side_effect = bp_start
        with patch('celery.worker.consumer.consumer.sleep'):
            c.start()
        assert c.timer_entries_before_start is None

    def _restart_once_with_real_timer(self, c):
        c.app.conf['broker_connection_retry'] = True
        c.app.conf['broker_connection_retry_on_startup'] = True
        c.hub.timer = Timer()
        # stops test from running indefinitely in the while loop
        c.blueprint.restart.side_effect = self._closer(c)

    def test_cancels_timer_entries_when_connection_fails_before_loop(self):
        # The connection can fail after the transport registered its timer
        # entries but before asynloop records them, e.g. in a later
        # bootstep.  These entries must still be cancelled: otherwise they
        # are part of the next attempt's snapshot and are never cancelled.
        c = self.get_consumer()
        self._restart_once_with_real_timer(c)
        worker_entry = c.hub.timer.call_repeatedly(5, Mock())
        transport_entries = []

        def bp_start(*args, **kwargs):
            transport_entries.append(c.hub.timer.call_repeatedly(10, Mock()))
            raise OSError('connection lost')

        c.blueprint.start.side_effect = bp_start
        c.start()
        c.blueprint.restart.assert_called_once_with(c)
        assert transport_entries[0].canceled
        assert not worker_entry.canceled

    def test_cancels_only_loop_entries_once_the_loop_started(self):
        # Once asynloop has recorded the entries it registered for the
        # connection, entries added while it ran (e.g. the time limits of
        # tasks that keep running across the reconnect) must survive.
        c = self.get_consumer()
        self._restart_once_with_real_timer(c)
        loop_entries, time_limits = [], []

        def bp_start(*args, **kwargs):
            loop_entry = c.hub.timer.call_repeatedly(10, Mock())
            c.timer_entries_registered = {loop_entry}
            loop_entries.append(loop_entry)
            time_limits.append(c.hub.timer.call_after(60, Mock()))
            raise OSError('connection lost')

        c.blueprint.start.side_effect = bp_start
        c.start()
        assert loop_entries[0].canceled
        assert not time_limits[0].canceled

    def test_timer_entries_registered_reset_before_each_attempt(self):
        c = self.get_consumer()
        c.timer_entries_registered = {Mock(name='previous_connection')}

        def bp_start(*args, **kwargs):
            assert c.timer_entries_registered is None
            c.blueprint.state = CLOSE

        c.blueprint.start.side_effect = bp_start
        with patch('celery.worker.consumer.consumer.sleep'):
            c.start()

    def test_do_not_restart_when_closed(self):
        c = self.get_consumer()

        c.blueprint.state = None

        def bp_start(*args, **kwargs):
            c.blueprint.state = CLOSE

        c.blueprint.start.side_effect = bp_start
        with patch('celery.worker.consumer.consumer.sleep'):
            c.start()

        c.blueprint.start.assert_called_once_with(c)

    def test_do_not_restart_when_terminated(self):
        c = self.get_consumer()

        c.blueprint.state = None

        def bp_start(*args, **kwargs):
            c.blueprint.state = TERMINATE

        c.blueprint.start.side_effect = bp_start

        with patch('celery.worker.consumer.consumer.sleep'):
            c.start()

        c.blueprint.start.assert_called_once_with(c)

    def test_too_many_open_files_raises_error(self):
        c = self.get_consumer()
        err = OSError()
        err.errno = errno.EMFILE
        c.blueprint.start.side_effect = err
        with pytest.raises(WorkerTerminate):
            c.start()

    def _closer(self, c):
        def se(*args, **kwargs):
            c.blueprint.state = CLOSE

        return se

    @pytest.mark.parametrize("broker_connection_retry", [True, False])
    def test_blueprint_restart_when_state_not_in_stop_conditions(self, broker_connection_retry):
        c = self.get_consumer()

        # ensure that WorkerShutdown is not raised
        c.app.conf['broker_connection_retry'] = broker_connection_retry
        c.app.conf['broker_connection_retry_on_startup'] = True
        c.restart_count = -1

        # ensure that blueprint state is not in stop conditions
        c.blueprint.state = bootsteps.RUN
        c.blueprint.start.side_effect = ConnectionError()

        # stops test from running indefinitely in the while loop
        c.blueprint.restart.side_effect = self._closer(c)

        c.start()
        c.blueprint.restart.assert_called_once()

    @pytest.mark.parametrize("broker_channel_error_retry", [True, False])
    def test_blueprint_restart_for_channel_errors(self, broker_channel_error_retry):
        c = self.get_consumer()

        # ensure that WorkerShutdown is not raised
        c.app.conf['broker_connection_retry'] = True
        c.app.conf['broker_connection_retry_on_startup'] = True
        c.app.conf['broker_channel_error_retry'] = broker_channel_error_retry
        c.restart_count = -1

        # ensure that blueprint state is not in stop conditions
        c.blueprint.state = bootsteps.RUN
        c.blueprint.start.side_effect = ChannelError()

        # stops test from running indefinitely in the while loop
        c.blueprint.restart.side_effect = self._closer(c)

        # restarted only when broker_channel_error_retry is True
        if broker_channel_error_retry:
            c.start()
            c.blueprint.restart.assert_called_once()
        else:
            with pytest.raises(ChannelError):
                c.start()

    def test_collects_at_restart(self):
        c = self.get_consumer()
        old_conn = c.connection
        old_conn.collect.side_effect = MemoryError()
        c.blueprint.start.side_effect = socket.error()
        c.blueprint.restart.side_effect = self._closer(c)
        c.start()
        old_conn.collect.assert_called_with(socket_timeout=COLLECT_SOCKET_TIMEOUT)
        # The broken connection is closed and cleared by the error handler
        old_conn.close.assert_called_once()
        assert c.connection is None

    def test_collects_with_socket_timeout_on_connection_error(self):
        # collect() must always be called with an explicit socket_timeout to
        # prevent the cleanup path from blocking indefinitely on a dead socket.
        c = self.get_consumer()
        old_conn = c.connection
        c.on_connection_error_after_connected(Mock())
        old_conn.collect.assert_called_once_with(socket_timeout=COLLECT_SOCKET_TIMEOUT)
        # The broken connection must be closed and cleared so that
        # blueprint.restart() starts fresh.
        old_conn.close.assert_called_once()
        assert c.connection is None

    def test_connection_error_traceback_is_logged_at_debug_level(self, caplog):
        c = self.get_consumer()
        exc = ConnectionError('broker went away')

        with caplog.at_level(logging.DEBUG, logger='celery.worker.consumer.consumer'):
            c.on_connection_error_after_connected(exc)

        warning = next(record for record in caplog.records
                       if record.levelno == logging.WARNING
                       and record.getMessage().startswith(CONNECTION_RETRY))

        assert warning.exc_info is None
        assert warning.getMessage() == f'{CONNECTION_RETRY} ({exc!r})'
        debug_record = next(record for record in caplog.records
                            if record.levelno == logging.DEBUG
                            and record.getMessage() == f'Connection error: {exc!r}')
        assert debug_record.exc_info[1] is exc

    def test_bounds_already_open_sockets_before_collect(self):
        # ``collect(socket_timeout=...)`` only sets the *default* timeout,
        # which applies to sockets created afterwards.  It cannot bound a
        # socket that is already open, so cleanup reads on a half-open
        # connection (e.g. draining a pending BRPOP in the redis transport's
        # ``Channel.close()``) block forever.  See GH-9705.
        sock, peer = socket.socketpair()
        try:
            # Do not assume the process default; an earlier test may have
            # changed it.
            sock.settimeout(None)
            c = self.get_consumer()
            c.connection.transport.channels = [
                SimpleNamespace(client=SimpleNamespace(
                    connection=SimpleNamespace(_sock=sock))),
            ]
            # Record the timeout as seen by collect(), so this also proves the
            # bound is applied *before* the cleanup reads from the socket.
            seen = {}
            c.connection.collect.side_effect = (
                lambda **kw: seen.update(timeout=sock.gettimeout()))

            c.on_connection_error_after_connected(Mock())

            assert seen['timeout'] == COLLECT_SOCKET_TIMEOUT
        finally:
            sock.close()
            peer.close()

    def test_register_with_event_loop(self):
        c = self.get_consumer()
        c.register_with_event_loop(Mock(name='loop'))

    def test_on_close_clears_semaphore_and_reqs(self):
        with patch('celery.worker.consumer.consumer.reserved_requests') as res:
            c = self.get_consumer()
            c.on_close()
            c.controller.semaphore.clear.assert_called_with()
            res.clear.assert_called_with()
            c.pool.flush.assert_called_with()

            c.controller = None
            c.timer = None
            c.pool = None
            c.on_close()

    def test_on_close_purges_orphan_reservations_from_requests_dict(self, on_close_ctx):
        """A Request reserved but never accepted must be dropped from
        ``state.requests`` (regression for the broken loop in PR #7771,
        which compared Request objects against a dict keyed by id).
        """
        state, Consumer, consumer = on_close_ctx
        orphan = FakeOnCloseRequest('orphan-1')
        state.requests[orphan.id] = orphan
        state.reserved_requests.add(orphan)

        Consumer.on_close(consumer)

        assert orphan.id not in state.requests

    def test_on_close_purges_scheduled_requests_from_requests_dict(self, on_close_ctx):
        """Scheduled (ETA/countdown) Requests never reach
        ``reserved_requests``, so they need their own cleanup or they leak
        in ``state.requests`` after a connection loss.
        """
        state, Consumer, consumer = on_close_ctx
        scheduled = FakeOnCloseRequest('scheduled-1')
        state.task_scheduled(scheduled)

        Consumer.on_close(consumer)

        assert scheduled.id not in state.requests
        assert scheduled not in state.scheduled_requests

    def test_on_close_cancels_pending_timer_entry_for_scheduled_requests(self, on_close_ctx):
        """The ETA timer entry must be cancelled too, otherwise the stale
        callback can still fire on transports whose loop doesn't clear the
        timer on error (synloop) and re-add the request via
        ``task_reserved()``.

        Cancellation goes through ``self.timer.cancel(entry)`` rather than
        ``entry.cancel()``: the Eventlet timer's entries are greenlets and
        ``Timer.cancel()`` is what swallows the ``GreenletExit`` that
        cancelling one can raise.
        """
        state, Consumer, consumer = on_close_ctx
        scheduled = FakeOnCloseRequest('scheduled-1', entry=Mock())
        state.task_scheduled(scheduled)

        Consumer.on_close(consumer)

        consumer.timer.cancel.assert_called_once_with(scheduled.entry)
        scheduled.entry.cancel.assert_not_called()

    def test_on_close_logs_and_continues_if_timer_cancel_raises(self, on_close_ctx):
        """A failing cancellation must not abort the rest of the cleanup."""
        state, Consumer, consumer = on_close_ctx
        consumer.timer.cancel.side_effect = RuntimeError('boom')
        scheduled = FakeOnCloseRequest('scheduled-1', entry=Mock())
        state.task_scheduled(scheduled)

        Consumer.on_close(consumer)

        assert scheduled.id not in state.requests
        assert scheduled not in state.scheduled_requests

    def test_on_close_keeps_running_task_that_is_also_scheduled(self, on_close_ctx):
        """A request can be in both sets: with a threaded timer an ETA
        already in the past fires straight away, so the request can be
        reserved/active before the strategy registers it as scheduled.
        Popping it unconditionally would hide a running task from
        ``inspect``/``revoke``.
        """
        state, Consumer, consumer = on_close_ctx
        running = FakeOnCloseRequest('running-1', entry=Mock())
        state.task_accepted(running)
        state.scheduled_requests.add(running)

        Consumer.on_close(consumer)

        assert state.requests.get(running.id) is running
        assert running in state.active_requests
        assert running not in state.scheduled_requests

    def test_on_close_cancels_and_forgets_rate_limit_timers(self, on_close_ctx):
        """The buckets are emptied, so their pending timers have nothing
        to do.  They must be cancelled through ``self.timer.cancel(entry)``
        and forgotten, so that the next connection can arm new ones.
        """
        state, Consumer, consumer = on_close_ctx
        bucket, entry = Mock(name='bucket'), Mock(name='entry')
        consumer._limit_timers = {bucket: (object(), entry)}

        Consumer.on_close(consumer)

        consumer.timer.cancel.assert_called_once_with(entry)
        entry.cancel.assert_not_called()
        assert consumer._limit_timers == {}

    def test_on_close_forgets_rate_limit_timers_if_cancel_raises(self, on_close_ctx):
        state, Consumer, consumer = on_close_ctx
        consumer.timer.cancel.side_effect = RuntimeError('boom')
        consumer._limit_timers = {
            Mock(name='bucket'): (object(), Mock(name='entry')),
        }

        Consumer.on_close(consumer)

        assert consumer._limit_timers == {}

    def test_on_close_forgets_rate_limit_timers_without_timer(self, on_close_ctx):
        """A consumer can have no timer.  on_close() must not try to cancel
        the timer entries then, but it must still forget them.
        """
        state, Consumer, consumer = on_close_ctx
        consumer.timer = None
        entry = Mock(name='entry')
        consumer._limit_timers = {Mock(name='bucket'): (object(), entry)}

        Consumer.on_close(consumer)

        entry.cancel.assert_not_called()
        assert consumer._limit_timers == {}

    def test_connect_error_handler(self):
        self.app._connection = _amqp_connection()
        conn = self.app._connection.return_value
        c = self.get_consumer()
        assert c.connect()
        conn.ensure_connection.assert_called()
        errback = conn.ensure_connection.call_args[0][0]
        errback(Mock(), 0)

    @patch('celery.worker.consumer.consumer.error')
    def test_connect_error_handler_progress(self, error):
        self.app.conf.broker_connection_retry = True
        self.app.conf.broker_connection_max_retries = 3
        self.app._connection = _amqp_connection()
        conn = self.app._connection.return_value
        # Placeholder alt connection to satisfy failover condition
        conn.alt = [conn]
        c = self.get_consumer()
        assert c.connect()
        errback = conn.ensure_connection.call_args[0][0]
        errback(Mock(), 2)
        assert error.call_args[0][3] == 'Trying again in 2.00 seconds... (1/3)'
        errback(Mock(), 4)
        assert error.call_args[0][3] == 'Trying again in 4.00 seconds... (2/3)'
        errback(Mock(), 12)
        assert error.call_args[0][3] == 'Trying again in 12.00 seconds... (3/3)'
        errback(Mock(), 0)
        assert getattr(c, 'broker_connection_retry_attempt', 0) == 3

    def test_cancel_long_running_tasks_on_connection_loss(self):
        c = self.get_consumer()
        c.app.conf.worker_cancel_long_running_tasks_on_connection_loss = True

        mock_request_acks_late_not_acknowledged = Mock()
        mock_request_acks_late_not_acknowledged.task.acks_late = True
        mock_request_acks_late_not_acknowledged.acknowledged = False
        mock_request_acks_late_acknowledged = Mock()
        mock_request_acks_late_acknowledged.task.acks_late = True
        mock_request_acks_late_acknowledged.acknowledged = True
        mock_request_acks_early = Mock()
        mock_request_acks_early.task.acks_late = False
        mock_request_acks_early.acknowledged = False

        active_requests.add(mock_request_acks_late_not_acknowledged)
        active_requests.add(mock_request_acks_late_acknowledged)
        active_requests.add(mock_request_acks_early)

        c.on_connection_error_after_connected(Mock())

        mock_request_acks_late_not_acknowledged.cancel.assert_called_once_with(c.pool)
        mock_request_acks_late_acknowledged.cancel.assert_not_called()
        mock_request_acks_early.cancel.assert_not_called()

        active_requests.clear()

    def test_cancel_long_running_tasks_on_connection_loss__warning(self):
        c = self.get_consumer()
        c.app.conf.worker_cancel_long_running_tasks_on_connection_loss = False

        with pytest.deprecated_call(match=CANCEL_TASKS_BY_DEFAULT):
            c.on_connection_error_after_connected(Mock())

    def test_cancel_long_running_tasks_on_connection_loss__cancel_error_is_swallowed(self):
        c = self.get_consumer()
        c.app.conf.worker_cancel_long_running_tasks_on_connection_loss = True

        mock_request_cancel_raises = Mock()
        mock_request_cancel_raises.task.acks_late = True
        mock_request_cancel_raises.acknowledged = False
        mock_request_cancel_raises.cancel.side_effect = ConnectionResetError('Connection reset by peer')
        mock_request_cancel_succeeds = Mock()
        mock_request_cancel_succeeds.task.acks_late = True
        mock_request_cancel_succeeds.acknowledged = False

        active_requests.add(mock_request_cancel_raises)
        active_requests.add(mock_request_cancel_succeeds)

        try:
            c.on_connection_error_after_connected(Mock())

            mock_request_cancel_raises.cancel.assert_called_once_with(c.pool)
            mock_request_cancel_succeeds.cancel.assert_called_once_with(c.pool)
        finally:
            active_requests.clear()

    @pytest.mark.usefixtures('depends_on_current_app')
    def test_cancel_active_requests(self):
        c = self.get_consumer()

        mock_request_acks_late_not_acknowledged = Mock(id='1')
        mock_request_acks_late_not_acknowledged.task.acks_late = True
        mock_request_acks_late_not_acknowledged.acknowledged = False
        mock_request_acks_late_acknowledged = Mock(id='2')
        mock_request_acks_late_acknowledged.task.acks_late = True
        mock_request_acks_late_acknowledged.acknowledged = True
        mock_request_acks_early = Mock(id='3')
        mock_request_acks_early.task.acks_late = False

        active_requests.add(mock_request_acks_late_not_acknowledged)
        active_requests.add(mock_request_acks_late_acknowledged)
        active_requests.add(mock_request_acks_early)

        c.cancel_active_requests()

        # acks_late unacknowledged tasks should be cancelled without RETRY
        mock_request_acks_late_not_acknowledged.cancel.assert_called_once_with(c.pool, emit_retry=False)
        # acks_late acknowledged tasks should NOT be cancelled
        mock_request_acks_late_acknowledged.cancel.assert_not_called()
        # Non-acks_late tasks are cancelled with emit_retry=True; the
        # request itself stores FAILURE instead of RETRY for them since
        # their message was already acknowledged (#11079, see
        # test_request.py::test_cancel__acknowledged_stores_failure_not_retry)
        mock_request_acks_early.cancel.assert_called_once_with(c.pool, emit_retry=True)

        active_requests.clear()

    @pytest.mark.usefixtures('depends_on_current_app')
    def test_cancel_active_requests_preserves_successful_tasks(self):
        c = self.get_consumer()

        mock_successful_request = Mock(id='successful-task')
        mock_successful_request.task.acks_late = True
        mock_successful_request.acknowledged = False

        active_requests.add(mock_successful_request)

        successful_requests.add('successful-task')

        try:
            c.cancel_active_requests()
            mock_successful_request.cancel.assert_not_called()
        finally:
            active_requests.clear()
            successful_requests.clear()

    @pytest.mark.usefixtures('depends_on_current_app')
    def test_cancel_active_requests_leaves_running_thread_tasks_alone(self, monkeypatch):
        from celery.concurrency.thread import TaskPool

        c = self.get_consumer()
        request = Mock()
        request.task.acks_late = False
        monkeypatch.setattr('celery.worker.consumer.consumer.active_requests', {request})
        c.pool = TaskPool(limit=1)
        try:
            c.cancel_active_requests()
            request.cancel.assert_not_called()
        finally:
            c.pool.stop()

    def test_ensure_connected_uses_legacy_retry_when_startup_retry_is_undefined(self):
        c = self.get_consumer()
        c.first_connection_attempt = True
        c.app.conf.broker_connection_retry_on_startup = None
        c.app.conf.broker_connection_retry = True
        conn = Mock()

        c.ensure_connected(conn)

        conn.ensure_connection.assert_called_once()
        conn.connect.assert_not_called()
        assert c.first_connection_attempt is False

    def test_ensure_connected_warns_when_legacy_retry_disables_startup_retry(self):
        c = self.get_consumer()
        c.first_connection_attempt = True
        c.app.conf.broker_connection_retry_on_startup = None
        c.app.conf.broker_connection_retry = False
        conn = Mock()

        with pytest.deprecated_call(
            match="broker_connection_retry configuration setting will no longer determine",
        ):
            c.ensure_connected(conn)

        conn.connect.assert_called_once_with()
        conn.ensure_connection.assert_not_called()
        assert c.first_connection_attempt is False

    def test_ensure_connected_raises_when_legacy_retry_disables_startup_retry(self):
        c = self.get_consumer()
        c.first_connection_attempt = True
        c.app.conf.broker_connection_retry_on_startup = None
        c.app.conf.broker_connection_retry = False
        conn = Mock()
        conn.connect.side_effect = ConnectionError()

        with pytest.deprecated_call(
            match="broker_connection_retry configuration setting will no longer determine",
        ):
            with pytest.raises(ConnectionError):
                c.ensure_connected(conn)

        conn.connect.assert_called_once_with()
        conn.ensure_connection.assert_not_called()

    def test_ensure_connected_startup_retry_overrides_legacy_retry(self):
        c = self.get_consumer()
        c.first_connection_attempt = True
        c.app.conf.broker_connection_retry_on_startup = True
        c.app.conf.broker_connection_retry = False
        conn = Mock()

        c.ensure_connected(conn)

        conn.ensure_connection.assert_called_once()
        conn.connect.assert_not_called()
        assert c.first_connection_attempt is False

    def test_ensure_connected_startup_retry_disabled_only_affects_first_attempt(self):
        c = self.get_consumer()
        c.first_connection_attempt = True
        c.app.conf.broker_connection_retry_on_startup = False
        c.app.conf.broker_connection_retry = True
        conn = Mock()

        c.ensure_connected(conn)

        conn.connect.assert_called_once_with()
        conn.ensure_connection.assert_not_called()
        assert c.first_connection_attempt is False

        reconnect_conn = Mock()
        c.ensure_connected(reconnect_conn)

        reconnect_conn.ensure_connection.assert_called_once()
        reconnect_conn.connect.assert_not_called()

    def test_ensure_connected_raises_when_startup_retry_is_disabled(self):
        c = self.get_consumer()
        c.first_connection_attempt = True
        c.app.conf.broker_connection_retry_on_startup = False
        c.app.conf.broker_connection_retry = True
        conn = Mock()
        conn.connect.side_effect = ConnectionError()

        with pytest.raises(ConnectionError):
            c.ensure_connected(conn)

        conn.connect.assert_called_once_with()
        conn.ensure_connection.assert_not_called()

    def test_ensure_connected_uses_legacy_retry_after_startup(self):
        c = self.get_consumer()
        c.first_connection_attempt = False
        c.app.conf.broker_connection_retry_on_startup = True
        c.app.conf.broker_connection_retry = False
        conn = Mock()
        conn.connect.side_effect = ConnectionError()

        with pytest.raises(ConnectionError):
            c.ensure_connected(conn)

        conn.connect.assert_called_once_with()
        conn.ensure_connection.assert_not_called()

    def test_recreated_task_consumer_does_not_consume_late_added_queue(self):
        default_queue = self.app.conf.task_default_queue

        def _fake_consumer(channel, *, accept=None, queues=None, **kwargs):
            c = Mock()
            c.queues = queues
            return c

        with patch.object(self.app.amqp, 'Consumer', side_effect=_fake_consumer):
            with self.app.pool.acquire(block=True) as con:
                task_consumer = self.app.amqp.TaskConsumer(con)
                assert {q.name for q in task_consumer.queues} == {default_queue}

                self.app.amqp.queues.add('next')
                task_consumer = self.app.amqp.TaskConsumer(con)
                assert {q.name for q in task_consumer.queues} == {default_queue}

    @pytest.mark.parametrize('queue', ['foo', 'barfoo'])
    def test_cancel_task_queue_stops_consuming_by_name_or_alias(self, queue):
        self.app.conf.task_queues = (Queue('foo', alias='barfoo'),)
        consumer = self.get_consumer()

        with self.app.connection_for_read() as connection:
            with self.app.amqp.TaskConsumer(connection) as task_consumer:
                consumer.task_consumer = task_consumer
                assert task_consumer.consuming_from('foo')

                consumer.cancel_task_queue(queue)
                assert not task_consumer.consuming_from('foo')
                assert not task_consumer.queues
                assert not self.app.amqp.queues.consume_from

    @pytest.mark.parametrize('create_missing', [True, False])
    def test_cancel_unknown_task_queue_does_not_create_queue(self, create_missing):
        self.app.conf.task_queues = (Queue('foo'),)
        self.app.conf.task_create_missing_queues = create_missing
        consumer = self.get_consumer()

        with self.app.connection_for_read() as connection:
            with self.app.amqp.TaskConsumer(connection) as task_consumer:
                consumer.task_consumer = task_consumer

                consumer.cancel_task_queue('missing')
                assert list(self.app.amqp.queues) == ['foo']
                assert list(self.app.amqp.queues.consume_from) == ['foo']
                assert task_consumer.consuming_from('foo')

    def test_readd_cancelled_queue_restores_consume_from(self):
        queues = self.app.amqp.queues
        default_queue = self.app.conf.task_default_queue
        consumer = self.get_consumer()
        consumer.task_consumer = Mock()
        consumer.task_consumer.consuming_from.return_value = False
        assert default_queue in queues.consume_from

        consumer.cancel_task_queue(default_queue)
        assert default_queue not in queues.consume_from

        consumer.add_task_queue(default_queue)
        assert default_queue in queues.consume_from
        consumer.task_consumer.add_queue.assert_called_once()
        consumer.task_consumer.consume.assert_called_once()

    def test_disable_prefetch_not_enabled(self):
        """Test that disable_prefetch doesn't affect behavior when disabled"""
        self.app.conf.worker_disable_prefetch = False

        # Test the core logic by creating a mock consumer and Tasks instance
        from celery.worker.consumer.tasks import Tasks
        consumer = Mock()
        consumer.app = self.app
        consumer.pool = Mock()
        consumer.pool.num_processes = 4
        consumer.controller = Mock()
        consumer.controller.max_concurrency = None
        consumer.initial_prefetch_count = 16
        consumer.connection = Mock()
        consumer.connection.connection_errors = ()
        consumer.connection.channel_errors = ()
        consumer.connection.default_channel = Mock()
        consumer.connection.transport = Mock()
        consumer.connection.transport.driver_type = 'redis'
        consumer.update_strategies = Mock()
        consumer.on_decode_error = Mock()

        # Mock task consumer
        consumer.task_consumer = Mock()
        consumer.task_consumer.channel = Mock()
        consumer.task_consumer.channel.qos = Mock()
        original_can_consume = Mock(return_value=True)
        consumer.task_consumer.channel.qos.can_consume = original_can_consume
        consumer.task_consumer.qos = Mock()

        consumer.app.amqp = Mock()
        consumer.app.amqp.TaskConsumer = Mock(return_value=consumer.task_consumer)

        tasks_instance = Tasks(consumer)
        tasks_instance.start(consumer)

        # Should not modify can_consume method when disabled
        assert consumer.task_consumer.channel.qos.can_consume == original_can_consume

    def test_disable_prefetch_enabled_basic(self):
        """Test that disable_prefetch modifies can_consume when enabled"""
        self.app.conf.worker_disable_prefetch = True

        # Test the core logic by creating a mock consumer and Tasks instance
        from celery.worker.consumer.tasks import Tasks
        consumer = Mock()
        consumer.app = self.app
        consumer.pool = Mock()
        consumer.pool.num_processes = 4
        consumer.controller = Mock()
        consumer.controller.max_concurrency = None
        consumer.initial_prefetch_count = 16
        consumer.connection = Mock()
        consumer.connection.connection_errors = ()
        consumer.connection.channel_errors = ()
        consumer.connection.default_channel = Mock()
        consumer.connection.transport = Mock()
        consumer.connection.transport.driver_type = 'redis'
        consumer.update_strategies = Mock()
        consumer.on_decode_error = Mock()

        # Mock task consumer
        consumer.task_consumer = Mock()
        consumer.task_consumer.channel = Mock()
        consumer.task_consumer.channel.qos = Mock()
        original_can_consume = Mock(return_value=True)
        consumer.task_consumer.channel.qos.can_consume = original_can_consume
        consumer.task_consumer.qos = Mock()

        consumer.app.amqp = Mock()
        consumer.app.amqp.TaskConsumer = Mock(return_value=consumer.task_consumer)

        tasks_instance = Tasks(consumer)

        with patch('celery.worker.state.reserved_requests', []):
            tasks_instance.start(consumer)

            # Should modify can_consume method when enabled
            assert callable(consumer.task_consumer.channel.qos.can_consume)
            assert consumer.task_consumer.channel.qos.can_consume != original_can_consume

    def test_disable_prefetch_respects_reserved_requests_limit(self):
        """Test that disable_prefetch respects reserved requests limit"""
        self.app.conf.worker_disable_prefetch = True

        # Test the core logic by creating a mock consumer and Tasks instance
        from celery.worker.consumer.tasks import Tasks
        consumer = Mock()
        consumer.app = self.app
        consumer.pool = Mock()
        consumer.pool.num_processes = 4
        consumer.controller = Mock()
        consumer.controller.max_concurrency = None
        consumer.initial_prefetch_count = 16
        consumer.connection = Mock()
        consumer.connection.connection_errors = ()
        consumer.connection.channel_errors = ()
        consumer.connection.default_channel = Mock()
        consumer.connection.transport = Mock()
        consumer.connection.transport.driver_type = 'redis'
        consumer.update_strategies = Mock()
        consumer.on_decode_error = Mock()

        # Mock task consumer
        consumer.task_consumer = Mock()
        consumer.task_consumer.channel = Mock()
        consumer.task_consumer.channel.qos = Mock()
        consumer.task_consumer.channel.qos.can_consume = Mock(return_value=True)
        consumer.task_consumer.qos = Mock()

        consumer.app.amqp = Mock()
        consumer.app.amqp.TaskConsumer = Mock(return_value=consumer.task_consumer)

        tasks_instance = Tasks(consumer)

        # Mock 4 reserved requests (at limit of 4)
        mock_requests = [Mock(), Mock(), Mock(), Mock()]
        with patch('celery.worker.state.reserved_requests', mock_requests):
            tasks_instance.start(consumer)

            # Should not be able to consume when at limit
            assert consumer.task_consumer.channel.qos.can_consume() is False

    def test_disable_prefetch_respects_autoscale_max_concurrency(self):
        """Test that disable_prefetch respects autoscale max_concurrency limit"""
        self.app.conf.worker_disable_prefetch = True

        # Test the core logic by creating a mock consumer and Tasks instance
        from celery.worker.consumer.tasks import Tasks
        consumer = Mock()
        consumer.app = self.app
        consumer.pool = Mock()
        consumer.pool.num_processes = 4
        consumer.controller = Mock()
        consumer.controller.max_concurrency = 2  # Lower than pool processes
        consumer.initial_prefetch_count = 16
        consumer.connection = Mock()
        consumer.connection.connection_errors = ()
        consumer.connection.channel_errors = ()
        consumer.connection.default_channel = Mock()
        consumer.connection.transport = Mock()
        consumer.connection.transport.driver_type = 'redis'
        consumer.update_strategies = Mock()
        consumer.on_decode_error = Mock()

        # Mock task consumer
        consumer.task_consumer = Mock()
        consumer.task_consumer.channel = Mock()
        consumer.task_consumer.channel.qos = Mock()
        consumer.task_consumer.channel.qos.can_consume = Mock(return_value=True)
        consumer.task_consumer.qos = Mock()

        consumer.app.amqp = Mock()
        consumer.app.amqp.TaskConsumer = Mock(return_value=consumer.task_consumer)

        tasks_instance = Tasks(consumer)

        # Mock 2 reserved requests (at autoscale limit of 2)
        mock_requests = [Mock(), Mock()]
        with patch('celery.worker.state.reserved_requests', mock_requests):
            tasks_instance.start(consumer)

            # Should not be able to consume when at autoscale limit
            assert consumer.task_consumer.channel.qos.can_consume() is False

    def test_disable_prefetch_after_connection_loss_keeps_gate_closed(self):
        """Regression: ``can_consume`` must still refuse new messages while a
        task from before a broker reconnect is still running in the pool.

        With ``worker_disable_prefetch`` enabled and concurrency=1, after a
        channel/connection interruption ``Consumer.on_close()`` clears
        ``state.reserved_requests``. The disable-prefetch gate then sees an
        empty set and lets a new message through, even though the pool is
        still busy with the in-flight task. The gate must remain closed.
        """
        from celery.worker import state
        from celery.worker.consumer.consumer import Consumer
        from celery.worker.consumer.tasks import Tasks

        self.app.conf.worker_disable_prefetch = True

        # Plain class so it supports weakref (Mock() does not, and WeakSet
        # would silently reject it).
        class FakeRequest:
            def __init__(self, id):
                self.id = id

        consumer = Mock()
        consumer.app = self.app
        consumer.pool = Mock()
        consumer.pool.num_processes = 1
        consumer.pool.flush = Mock()
        consumer.controller = Mock()
        consumer.controller.max_concurrency = None
        consumer.controller.semaphore = Mock()
        consumer.task_buckets = {}
        consumer._limit_timers = {}
        consumer.initial_prefetch_count = 1
        consumer.connection = Mock()
        consumer.connection.connection_errors = ()
        consumer.connection.channel_errors = ()
        consumer.connection.default_channel = Mock()
        consumer.connection.transport = Mock()
        consumer.connection.transport.driver_type = 'redis'
        consumer.update_strategies = Mock()
        consumer.on_decode_error = Mock()

        consumer.task_consumer = Mock()
        consumer.task_consumer.channel = Mock()
        consumer.task_consumer.channel.qos = Mock()
        consumer.task_consumer.channel.qos.can_consume = Mock(return_value=True)
        consumer.task_consumer.qos = Mock()
        consumer.app.amqp = Mock()
        consumer.app.amqp.TaskConsumer = Mock(return_value=consumer.task_consumer)

        # Install the disable-prefetch gate on the (mocked) channel.
        Tasks(consumer).start(consumer)
        can_consume = consumer.task_consumer.channel.qos.can_consume

        state.reset_state()
        try:
            # One task running in the pool: by the normal lifecycle
            # (task_reserved + task_accepted) it lives in BOTH sets.
            in_flight = FakeRequest('task-1')
            state.reserved_requests.add(in_flight)
            state.active_requests.add(in_flight)

            # Pre-condition: gate refuses; concurrency is 1 and slot is taken.
            assert can_consume() is False

            # Simulate a broker channel/connection interruption.
            Consumer.on_close(consumer)

            # Pool still has the task running — active_requests is
            # intentionally not cleared by on_close(). The gate must still
            # refuse so we don't over-fetch a second message into a
            # concurrency=1 pool.
            assert in_flight in state.active_requests
            assert can_consume() is False, (
                "After a connection loss, can_consume() returned True while "
                "a task is still running in the pool. Consumer.on_close() "
                "cleared reserved_requests, hiding the in-flight task from "
                "the worker_disable_prefetch gate."
            )
        finally:
            state.reset_state()

    def test_disable_prefetch_ignored_for_non_redis_brokers(self):
        """Test that disable_prefetch is ignored for non-Redis brokers."""
        self.app.conf.worker_disable_prefetch = True

        # Test the core logic by creating a mock consumer and Tasks instance
        from celery.worker.consumer.tasks import Tasks
        consumer = Mock()
        consumer.app = self.app
        consumer.pool = Mock()
        consumer.pool.num_processes = 4
        consumer.controller = Mock()
        consumer.controller.max_concurrency = None
        consumer.initial_prefetch_count = 16
        consumer.connection = Mock()
        consumer.connection.connection_errors = ()
        consumer.connection.channel_errors = ()
        consumer.connection.default_channel = Mock()
        consumer.connection.transport = Mock()
        consumer.connection.transport.driver_type = 'amqp'  # RabbitMQ
        consumer.connection.qos_semantics_matches_spec = True
        consumer.update_strategies = Mock()
        consumer.on_decode_error = Mock()

        # Mock task consumer
        consumer.task_consumer = Mock()
        consumer.task_consumer.channel = Mock()
        consumer.task_consumer.channel.qos = Mock()
        original_can_consume = Mock(return_value=True)
        consumer.task_consumer.channel.qos.can_consume = original_can_consume
        consumer.task_consumer.qos = Mock()

        consumer.app.amqp = Mock()
        consumer.app.amqp.TaskConsumer = Mock(return_value=consumer.task_consumer)
        consumer.app.amqp.queues = {}  # Empty dict for quorum queue detection

        tasks_instance = Tasks(consumer)
        tasks_instance.start(consumer)

        # Should not modify can_consume method for non-Redis brokers
        assert consumer.task_consumer.channel.qos.can_consume == original_can_consume


@pytest.mark.parametrize(
    "broker_connection_retry_on_startup,is_connection_loss_on_startup",
    [
        pytest.param(False, True, id='shutdown on connection loss on startup'),
        pytest.param(None, True, id='shutdown on connection loss on startup when retry on startup is undefined'),
        pytest.param(False, False, id='shutdown on connection loss not on startup but startup is defined as false'),
        pytest.param(None, False, id='shutdown on connection loss not on startup and startup is not defined'),
        pytest.param(True, False, id='shutdown on connection loss not on startup but startup is defined as true'),
    ]
)
class test_Consumer_WorkerShutdown(ConsumerTestCase):

    def test_start_raises_connection_error(self,
                                           broker_connection_retry_on_startup,
                                           is_connection_loss_on_startup,
                                           caplog, subtests):
        c = self.get_consumer()
        c.first_connection_attempt = True if is_connection_loss_on_startup else False
        c.app.conf['broker_connection_retry'] = False
        c.app.conf['broker_connection_retry_on_startup'] = broker_connection_retry_on_startup
        c.blueprint.start.side_effect = ConnectionError()

        with subtests.test("Consumer raises WorkerShutdown on connection restart"):
            with pytest.raises(WorkerShutdown):
                c.start()

        record = caplog.records[0]
        with subtests.test("Critical error log message is outputted to the screen"):
            assert record.levelname == "CRITICAL"
            action = "establish" if is_connection_loss_on_startup else "re-establish"
            expected_prefix = f"Retrying to {action}"
            assert record.msg.startswith(expected_prefix)
            conn_type_name = c._get_connection_retry_type(
                is_connection_loss_on_startup
            )
            expected_connection_retry_type = f"app.conf.{conn_type_name}=False"
            assert expected_connection_retry_type in record.msg


class test_Consumer_PerformPendingOperations(ConsumerTestCase):

    def test_perform_pending_operations_all_success(self):
        """
        Test that all pending operations are processed successfully when `once=False`.
        """
        c = self.get_consumer(no_hub=True)

        # Create mock operations
        mock_operation_1 = Mock()
        mock_operation_2 = Mock()

        # Add mock operations to _pending_operations
        c._pending_operations = deque([mock_operation_1, mock_operation_2])

        # Call perform_pending_operations
        c.perform_pending_operations()

        # Assert that all operations were called
        mock_operation_1.assert_called_once()
        mock_operation_2.assert_called_once()

        # Ensure all pending operations are cleared
        assert len(c._pending_operations) == 0

    def test_perform_pending_operations_in_scheduling_order(self):
        c = self.get_consumer(no_hub=True)
        operations = []

        c.call_soon(operations.append, 'first')
        c.call_soon(operations.append, 'second')

        c.perform_pending_operations()

        assert operations == ['first', 'second']
        assert len(c._pending_operations) == 0

    def test_perform_pending_operations_with_exception(self):
        """
        Test that pending operations are processed even if one raises an exception, and
        the exception is logged when `once=False`.
        """
        c = self.get_consumer(no_hub=True)

        # Mock operations: one failing, one successful
        mock_operation_fail = Mock(side_effect=Exception("Test Exception"))
        mock_operation_success = Mock()

        # Add operations to _pending_operations
        c._pending_operations = deque([mock_operation_fail, mock_operation_success])

        # Patch logger to avoid logging during the test
        with patch('celery.worker.consumer.consumer.logger.exception') as mock_logger:
            # Call perform_pending_operations
            c.perform_pending_operations()

            # Assert that both operations were attempted
            mock_operation_fail.assert_called_once()
            mock_operation_success.assert_called_once()

            # Ensure the exception was logged
            mock_logger.assert_called_once()

            # Ensure all pending operations are cleared
            assert len(c._pending_operations) == 0


class test_Consumer_CallSoonAck(ConsumerTestCase):

    def test_call_soon_ack_executes_immediately_without_hub(self):
        """With no hub (synloop / gevent), ack/reject callbacks must run
        immediately to avoid the 50-400ms inter-task latency caused by
        deferred ACK."""
        c = self.get_consumer(no_hub=True)
        callback = Mock()

        c.call_soon_ack(callback)

        callback.assert_called_once()
        assert len(c._pending_operations) == 0

    def test_call_soon_ack_delegates_to_hub_when_present(self):
        """When a hub exists (asynloop), call_soon_ack goes through the hub."""
        c = self.get_consumer(no_hub=False)
        callback = Mock()

        c.call_soon_ack(callback)

        c.hub.call_soon.assert_called_once()
        callback.assert_not_called()

    def test_call_soon_ack_returns_ppartial_without_hub(self):
        """Without hub, call_soon_ack must return the wrapped ppartial."""
        c = self.get_consumer(no_hub=True)
        callback = Mock()

        result = c.call_soon_ack(callback, 1, key='val')

        assert result is not None
        callback.assert_called_once_with(1, key='val')

    def test_call_soon_ack_logs_callback_exception(self):
        """Exceptions raised by the callback must be logged, not propagated."""
        c = self.get_consumer(no_hub=True)
        callback = Mock(side_effect=RuntimeError('boom'))

        with patch('celery.worker.consumer.consumer.logger.exception') as mock_logger:
            result = c.call_soon_ack(callback)

        callback.assert_called_once()
        mock_logger.assert_called_once()
        assert result is not None

    def test_call_soon_ack_does_not_append_to_pending_ops(self):
        """Ack/reject callbacks must not be deferred to _pending_operations."""
        c = self.get_consumer(no_hub=True)
        c._pending_operations = deque()
        callback = Mock()

        c.call_soon_ack(callback)
        c.call_soon_ack(Mock())

        assert len(c._pending_operations) == 0


class test_Heart:

    def test_start(self):
        c = Mock()
        c.timer = Mock()
        c.event_dispatcher = Mock()

        with patch('celery.worker.heartbeat.Heart') as hcls:
            h = Heart(c)
            assert h.enabled
            assert h.heartbeat_interval is None
            assert c.heart is None

            h.start(c)
            assert c.heart
            hcls.assert_called_with(c.timer, c.event_dispatcher,
                                    h.heartbeat_interval)
            c.heart.start.assert_called_with()

    def test_start_heartbeat_interval(self):
        c = Mock()
        c.timer = Mock()
        c.event_dispatcher = Mock()

        with patch('celery.worker.heartbeat.Heart') as hcls:
            h = Heart(c, False, 20)
            assert h.enabled
            assert h.heartbeat_interval == 20
            assert c.heart is None

            h.start(c)
            assert c.heart
            hcls.assert_called_with(c.timer, c.event_dispatcher,
                                    h.heartbeat_interval)
            c.heart.start.assert_called_with()


class test_Events:

    def test_start_dispatcher_does_not_register_on_consumer_hub(self):
        c = Mock()
        Events(c).start(c)
        c.connection_for_write.assert_called_once_with(heartbeat=c.amqheartbeat)
        conn = c.connection_for_write.return_value
        conn.transport.register_with_event_loop.assert_not_called()

    def test_start_without_hub_does_not_register(self):
        c = Mock()
        c.hub = None
        Events(c).start(c)
        conn = c.connection_for_write.return_value
        conn.transport.register_with_event_loop.assert_not_called()

    def test_start_without_heartbeat_does_not_register(self):
        c = Mock()
        c.amqheartbeat = 0
        Events(c).start(c)
        conn = c.connection_for_write.return_value
        conn.transport.register_with_event_loop.assert_not_called()


class test_EventsReconnect:

    def _start(self, step, c):
        step.start(c)
        return c.event_dispatcher

    def test_reconnect_keeps_all_groups_disabled(self):
        # worker started with -E: disable_events, reconnect, enable_events
        c = Mock()
        c.hub = None
        c.event_dispatcher = None
        step = Events(c, task_events=True)
        c.app.events.Dispatcher.side_effect = (
            lambda *a, groups=None, **kw: Mock(groups=set(groups or []),
                                               _all_groups_disabled=False))
        dis = self._start(step, c)
        assert dis.groups == set()

        # what the disable_events command does
        dis.groups.add('worker')
        dis._all_groups_disabled = True

        step.start(c)
        new = c.event_dispatcher
        assert new is not dis
        assert new.groups == {'worker'}
        assert new._all_groups_disabled is True

        # enable_events and a second reconnect
        new.groups.clear()
        new._all_groups_disabled = False
        step.start(c)
        assert c.event_dispatcher.groups == set()
        assert c.event_dispatcher._all_groups_disabled is False

    def test_reconnect_without_disable_events(self):
        c = Mock()
        c.hub = None
        c.event_dispatcher = None
        step = Events(c, task_events=True)
        c.app.events.Dispatcher.side_effect = (
            lambda *a, groups=None, **kw: Mock(groups=set(groups or []),
                                               _all_groups_disabled=False))
        step.start(c)
        step.start(c)
        assert c.event_dispatcher._all_groups_disabled is False
        assert c.event_dispatcher.groups == set()

    def test_reconnect_real_dispatcher(self):
        app = self.app
        c = Mock()
        c.app = app
        c.hub = None
        c.event_dispatcher = None
        c.hostname = 'w@h'
        c.amqheartbeat = 0
        c.connection_for_write.return_value.transport.driver_type = 'amqp'
        step = Events(c, task_events=True)
        step.start(c)
        dis = c.event_dispatcher
        assert dis._all_groups_disabled is False
        dis.groups.add('worker')
        dis._all_groups_disabled = True
        step.start(c)
        assert c.event_dispatcher is not dis
        assert c.event_dispatcher.groups == {'worker'}
        assert c.event_dispatcher._all_groups_disabled is True


class test_Tasks:

    def setup_method(self):
        self.c = Mock()
        self.c.app.conf.worker_detect_quorum_queues = True
        self.c.connection.qos_semantics_matches_spec = False

    def test_stop(self):
        c = self.c
        tasks = Tasks(c)
        assert c.task_consumer is None
        assert c.qos is None

        c.task_consumer = Mock()
        tasks.stop(c)

    def test_stop_already_stopped(self):
        c = self.c
        tasks = Tasks(c)
        tasks.stop(c)

    def test_detect_quorum_queues_positive(self):
        c = self.c
        self.c.connection.transport.driver_type = 'amqp'
        c.app.amqp.queues = {"celery": Mock(queue_arguments={"x-queue-type": "quorum"})}
        result, name = detect_quorum_queues(c.app, c.connection.transport.driver_type)
        assert result
        assert name == "celery"

    def test_detect_quorum_queues_negative(self):
        c = self.c
        self.c.connection.transport.driver_type = 'amqp'
        c.app.amqp.queues = {"celery": Mock(queue_arguments=None)}
        result, name = detect_quorum_queues(c.app, c.connection.transport.driver_type)
        assert not result
        assert name == ""

    def test_detect_quorum_queues_not_rabbitmq(self):
        c = self.c
        self.c.connection.transport.driver_type = 'redis'
        result, name = detect_quorum_queues(c.app, c.connection.transport.driver_type)
        assert not result
        assert name == ""

    def test_qos_global_worker_detect_quorum_queues_false(self):
        c = self.c
        c.app.conf.worker_detect_quorum_queues = False
        tasks = Tasks(c)
        assert tasks.qos_global(c) is True

    def test_qos_global_worker_detect_quorum_queues_true_no_quorum_queues(self):
        c = self.c
        c.app.amqp.queues = {"celery": Mock(queue_arguments=None)}
        tasks = Tasks(c)
        assert tasks.qos_global(c) is True

    def test_qos_global_worker_detect_quorum_queues_true_with_quorum_queues(self):
        c = self.c
        self.c.connection.transport.driver_type = 'amqp'
        c.app.amqp.queues = {"celery": Mock(queue_arguments={"x-queue-type": "quorum"})}
        tasks = Tasks(c)
        assert tasks.qos_global(c) is False

    def test_log_when_qos_is_false(self, caplog):
        c = self.c
        c.connection.transport.driver_type = 'amqp'
        c.app.conf.broker_native_delayed_delivery = True
        c.app.conf.worker_disable_prefetch = False  # Prevent our warning from interfering
        c.app.amqp.queues = {"celery": Mock(queue_arguments={"x-queue-type": "quorum"})}
        tasks = Tasks(c)

        with caplog.at_level(logging.INFO):
            tasks.start(c)

        assert len(caplog.records) == 1

        record = caplog.records[0]
        assert record.levelname == "INFO"
        assert record.msg == "Global QoS is disabled. Prefetch count is now static."

    def test_start_records_qos_global_on_consumer_quorum(self):
        """Tasks.start() must store the effective qos_global on the consumer.

        Regression test for celery/celery#9512: the connection-error path
        in Consumer.on_connection_error_after_connected needs to know the
        QoS mode to decide whether prefetch reduction is safe.
        """
        c = self.c
        c.connection.transport.driver_type = 'amqp'
        c.app.amqp.queues = {"celery": Mock(queue_arguments={"x-queue-type": "quorum"})}
        tasks = Tasks(c)

        tasks.start(c)

        assert c.qos_global is False

    def test_start_records_qos_global_on_consumer_classic(self):
        """Classic queues keep the legacy channel-wide QoS mode."""
        c = self.c
        c.app.amqp.queues = {"celery": Mock(queue_arguments=None)}
        tasks = Tasks(c)

        tasks.start(c)

        assert c.qos_global is True

    def test_qos_with_worker_eta_task_limit(self):
        """Test QoS is instantiated with worker_eta_task_limit as max_prefetch."""
        c = self.c
        c.app.conf.worker_eta_task_limit = 100
        c.initial_prefetch_count = 10
        c.task_consumer = Mock()
        c.app.amqp.TaskConsumer = Mock(return_value=c.task_consumer)
        c.connection.default_channel.basic_qos = Mock()
        c.update_strategies = Mock()
        c.on_decode_error = Mock()

        tasks = Tasks(c)

        with patch('celery.worker.consumer.tasks.QoS') as mock_qos:
            tasks.start(c)

            # Verify QoS was called with max_prefetch set to worker_eta_task_limit
            mock_qos.assert_called_once()
            args, kwargs = mock_qos.call_args
            assert len(args) == 2  # callback and initial_value
            assert kwargs.get('max_prefetch') == 100

    def test_qos_without_worker_eta_task_limit(self):
        """Test QoS is instantiated with None max_prefetch when worker_eta_task_limit is None."""
        c = self.c
        c.app.conf.worker_eta_task_limit = None
        c.initial_prefetch_count = 10
        c.task_consumer = Mock()
        c.app.amqp.TaskConsumer = Mock(return_value=c.task_consumer)
        c.connection.default_channel.basic_qos = Mock()
        c.update_strategies = Mock()
        c.on_decode_error = Mock()

        tasks = Tasks(c)

        with patch('celery.worker.consumer.tasks.QoS') as mock_qos:
            tasks.start(c)

            # Verify QoS was called with max_prefetch set to None
            mock_qos.assert_called_once()
            args, kwargs = mock_qos.call_args
            assert len(args) == 2  # callback and initial_value
            assert kwargs.get('max_prefetch') is None

    def test_qos_with_zero_worker_eta_task_limit(self):
        """Test that QoS respects zero as a valid worker_eta_task_limit value."""
        c = self.c
        c.app.conf.worker_eta_task_limit = 0
        c.initial_prefetch_count = 10
        c.task_consumer = Mock()
        c.app.amqp.TaskConsumer = Mock(return_value=c.task_consumer)
        c.connection.default_channel.basic_qos = Mock()
        c.update_strategies = Mock()
        c.on_decode_error = Mock()

        tasks = Tasks(c)

        with patch('celery.worker.consumer.tasks.QoS') as mock_qos:
            tasks.start(c)

            # Verify QoS was called with max_prefetch set to 0
            mock_qos.assert_called_once()
            args, kwargs = mock_qos.call_args
            assert len(args) == 2  # callback and initial_value
            assert kwargs.get('max_prefetch') == 0


class test_Agent:

    def test_start(self):
        c = Mock()
        agent = Agent(c)
        agent.instantiate = Mock()
        agent.agent_cls = 'foo:Agent'
        assert agent.create(c) is not None
        agent.instantiate.assert_called_with(agent.agent_cls, c.connection)


class test_Mingle:

    def test_start_no_replies(self):
        c = Mock()
        c.app.connection_for_read = _amqp_connection()
        mingle = Mingle(c)
        c.controller.state.revoked = LimitedSet()
        I = c.app.control.inspect.return_value = Mock()
        I.hello.return_value = {}
        mingle.start(c)

    def test_start(self):
        c = Mock()
        c.app.connection_for_read = _amqp_connection()
        mingle = Mingle(c)
        assert mingle.enabled

        Aig = LimitedSet()
        Big = LimitedSet()
        Aig.add('Aig-1')
        Aig.add('Aig-2')
        Big.add('Big-1')

        I = c.app.control.inspect.return_value = Mock()
        I.hello.return_value = {
            'A@example.com': {
                'clock': 312,
                'revoked': Aig._data,
            },
            'B@example.com': {
                'clock': 29,
                'revoked': Big._data,
            },
            'C@example.com': {
                'error': 'unknown method',
            },
        }

        our_revoked = LimitedSet()
        our_revoked.add('ours')
        with patch.object(worker_state, 'revoked', our_revoked):
            c.controller.state = worker_state
            mingle.start(c)
        I.hello.assert_called_with(c.hostname, ['ours'])
        c.app.clock.adjust.assert_has_calls([
            call(312), call(29),
        ], any_order=True)
        assert 'Aig-1' in our_revoked
        assert 'Aig-2' in our_revoked
        assert 'Big-1' in our_revoked

    def test_start_stamps_received_revoked_items_locally(self):
        # The stamps of a neighbour count from the boot of its host; taken
        # as they are, the ones ahead of the local clock never expire and,
        # once they fill the set, evict every id revoked here as the
        # oldest one the moment it is added (#4300).
        c = Mock()
        c.app.connection_for_read = _amqp_connection()
        mingle = Mingle(c)

        Aig = LimitedSet()
        Aig.add('Aig-1', now=monotonic() + 10 ** 6)
        I = c.app.control.inspect.return_value = Mock()
        I.hello.return_value = {
            'A@example.com': {'clock': 312, 'revoked': Aig._data},
        }

        our_revoked = LimitedSet(maxlen=1, expires=3600)
        with patch.object(worker_state, 'revoked', our_revoked):
            c.controller.state = worker_state
            mingle.start(c)
        assert 'Aig-1' in our_revoked
        assert our_revoked.as_dict()['Aig-1'] <= monotonic()

        our_revoked.add('ours')
        assert 'ours' in our_revoked
        assert 'Aig-1' not in our_revoked


def _amqp_connection():
    connection = ContextMock(name='Connection')
    connection.return_value = ContextMock(name='connection')
    connection.return_value.transport.driver_type = 'amqp'
    return connection


class test_ConnectionStep:
    """Tests for the Connection bootstep (celery.worker.consumer.connection)."""

    def _get_step_and_consumer(self):
        from celery.worker.consumer.connection import Connection
        c = Mock(name='consumer')
        c.connect.return_value = Mock(name='kombu_conn')
        c.connect.return_value.as_uri.return_value = 'redis://localhost/0'
        step = Connection.__new__(Connection)
        step.obj = None  # mirrors StartStopStep default
        return step, c

    # ------------------------------------------------------------------
    # shutdown() - closes the connection for final cleanup
    # ------------------------------------------------------------------

    def test_shutdown_closes_connection(self):
        """shutdown() closes c.connection and sets it to None."""
        step, c = self._get_step_and_consumer()
        conn = Mock(name='conn')
        c.connection = conn

        step.shutdown(c)

        conn.close.assert_called_once()
        assert c.connection is None

    def test_shutdown_is_safe_when_connection_is_none(self):
        """shutdown() does not crash when c.connection is already None."""
        step, c = self._get_step_and_consumer()
        c.connection = None

        step.shutdown(c)  # must not raise

    # ------------------------------------------------------------------
    # close_connection() - used by error handler and shutdown
    # ------------------------------------------------------------------

    def test_close_connection_closes_and_clears(self):
        """close_connection() closes c.connection and sets it to None."""
        step, c = self._get_step_and_consumer()
        conn = Mock(name='conn')
        c.connection = conn

        step.close_connection(c)

        conn.close.assert_called_once()
        assert c.connection is None

    def test_close_connection_ignores_close_errors(self):
        """close_connection() swallows exceptions from connection.close()."""
        step, c = self._get_step_and_consumer()
        conn = Mock(name='conn')
        conn.connection_errors = (OSError,)
        conn.channel_errors = ()
        conn.close.side_effect = OSError('socket already closed')
        c.connection = conn

        step.close_connection(c)  # must not raise

        assert c.connection is None

    # ------------------------------------------------------------------
    # info() - consumed by `inspect stats`
    # ------------------------------------------------------------------

    def test_info_represents_unserializable_values_as_repr(self):
        """info() JSON-represents values the reply serializer cannot encode.

        broker_transport_options entries such as a redis-py Retry object made
        kombu's dumps() raise EncodeError, so `inspect stats` got no reply
        and the worker dropped its pidbox (#11056).
        """
        step, c = self._get_step_and_consumer()
        unserializable = object()
        conn = Mock(name='conn')
        conn.info.return_value = {
            'hostname': 'localhost',
            'transport_options': {'retry': unserializable},
        }
        c.connection = conn

        result = step.info(c)

        assert result['broker']['hostname'] == 'localhost'
        assert result['broker']['transport_options']['retry'] == \
            repr(unserializable)

    def test_close_connection_is_safe_when_none(self):
        """close_connection() does not crash when c.connection is None."""
        step, c = self._get_step_and_consumer()
        c.connection = None

        step.close_connection(c)  # must not raise

    def test_info_censors_password_and_alternates(self):
        """info() removes top-level password and censors failover URLs."""
        step, c = self._get_step_and_consumer()
        c.connection = Mock(name='conn')
        c.connection.info.return_value = {
            'transport': 'amqp',
            'password': 'supersecret',
            'alternates': [
                'amqp://user:' + 'secret1' + '@host-1:5672//',
                'amqp://user:' + 'secret2' + '@host-2:5672//',
            ],
        }

        stats = step.info(c)
        broker = stats['broker']
        assert 'password' not in broker
        assert 'secret1' not in broker['alternates'][0]
        assert 'secret2' not in broker['alternates'][1]
        assert '**' in broker['alternates'][0]
        assert '**' in broker['alternates'][1]

    def test_info_censors_alternates_string(self):
        """info() censors alternates when represented as a single URL."""
        step, c = self._get_step_and_consumer()
        c.connection = Mock(name='conn')
        c.connection.info.return_value = {
            'alternates': 'amqp://user:secret@host:5672//',
        }

        stats = step.info(c)
        assert 'secret' not in stats['broker']['alternates']
        assert '**' in stats['broker']['alternates']

    # ------------------------------------------------------------------
    # start() - sanity check that the connection is stored on c
    # ------------------------------------------------------------------

    def test_start_stores_connection_on_consumer(self):
        """start() calls c.connect() and stores the result on c.connection."""
        from celery.worker.consumer.connection import Connection
        c = Mock(name='consumer')
        step = Connection(c)

        fake_conn = Mock(name='kombu_conn')
        fake_conn.as_uri.return_value = 'redis://localhost/0'
        c.connect.return_value = fake_conn

        step.start(c)

        assert c.connection is fake_conn


class test_Gossip:

    def test_init(self):
        c = self.Consumer()
        c.app.connection_for_read = _amqp_connection()
        g = Gossip(c)
        assert g.enabled
        assert c.gossip is g

    def test_callbacks(self):
        c = self.Consumer()
        c.app.connection_for_read = _amqp_connection()
        g = Gossip(c)
        on_node_join = Mock(name='on_node_join')
        on_node_join2 = Mock(name='on_node_join2')
        on_node_leave = Mock(name='on_node_leave')
        on_node_lost = Mock(name='on.node_lost')
        g.on.node_join.add(on_node_join)
        g.on.node_join.add(on_node_join2)
        g.on.node_leave.add(on_node_leave)
        g.on.node_lost.add(on_node_lost)

        worker = Mock(name='worker')
        g.on_node_join(worker)
        on_node_join.assert_called_with(worker)
        on_node_join2.assert_called_with(worker)
        g.on_node_leave(worker)
        on_node_leave.assert_called_with(worker)
        g.on_node_lost(worker)
        on_node_lost.assert_called_with(worker)

    def test_election(self):
        c = self.Consumer()
        c.app.connection_for_read = _amqp_connection()
        g = Gossip(c)
        g.start(c)
        g.election('id', 'topic', 'action')
        assert g.consensus_replies['id'] == []
        g.dispatcher.send.assert_called_with(
            'worker-elect', id='id', topic='topic', cver=1, action='action',
        )

    def test_call_task(self):
        c = self.Consumer()
        c.app.connection_for_read = _amqp_connection()
        g = Gossip(c)
        g.start(c)
        signature = g.app.signature = Mock(name='app.signature')
        task = Mock()
        g.call_task(task)
        signature.assert_called_with(task)
        signature.return_value.apply_async.assert_called_with()

        signature.return_value.apply_async.side_effect = MemoryError()
        with patch('celery.worker.consumer.gossip.logger') as logger:
            g.call_task(task)
            logger.exception.assert_called()

    def Event(self, id='id', clock=312,
              hostname='foo@example.com', pid=4312,
              topic='topic', action='action', cver=1):
        return {
            'id': id,
            'clock': clock,
            'hostname': hostname,
            'pid': pid,
            'topic': topic,
            'action': action,
            'cver': cver,
        }

    def test_on_elect(self):
        c = self.Consumer()
        c.app.connection_for_read = _amqp_connection()
        g = Gossip(c)
        g.start(c)

        event = self.Event('id1')
        g.on_elect(event)
        in_heap = g.consensus_requests['id1']
        assert in_heap
        g.dispatcher.send.assert_called_with('worker-elect-ack', id='id1')

        event.pop('clock')
        with patch('celery.worker.consumer.gossip.logger') as logger:
            g.on_elect(event)
            logger.exception.assert_called()

    def Consumer(self, hostname='foo@x.com', pid=4312):
        c = Mock()
        c.app.connection = _amqp_connection()
        c.hostname = hostname
        c.pid = pid
        c.app.events.Receiver.return_value = Mock(accept=[])
        return c

    def setup_election(self, g, c):
        g.start(c)
        g.clock = self.app.clock
        assert 'idx' not in g.consensus_replies
        assert g.on_elect_ack({'id': 'idx'}) is None

        g.state.alive_workers.return_value = [
            'foo@x.com', 'bar@x.com', 'baz@x.com',
        ]
        g.consensus_replies['id1'] = []
        g.consensus_requests['id1'] = []
        e1 = self.Event('id1', 1, 'foo@x.com')
        e2 = self.Event('id1', 2, 'bar@x.com')
        e3 = self.Event('id1', 3, 'baz@x.com')
        g.on_elect(e1)
        g.on_elect(e2)
        g.on_elect(e3)
        assert len(g.consensus_requests['id1']) == 3

        with patch('celery.worker.consumer.gossip.info'):
            g.on_elect_ack(e1)
            assert len(g.consensus_replies['id1']) == 1
            g.on_elect_ack(e2)
            assert len(g.consensus_replies['id1']) == 2
            g.on_elect_ack(e3)
            with pytest.raises(KeyError):
                g.consensus_replies['id1']

    def test_on_elect_ack_win(self):
        c = self.Consumer(hostname='foo@x.com')  # I will win
        c.app.connection_for_read = _amqp_connection()
        g = Gossip(c)
        handler = g.election_handlers['topic'] = Mock()
        self.setup_election(g, c)
        handler.assert_called_with('action')

    def test_on_elect_ack_lose(self):
        c = self.Consumer(hostname='bar@x.com')  # I will lose
        c.app.connection_for_read = _amqp_connection()
        g = Gossip(c)
        handler = g.election_handlers['topic'] = Mock()
        self.setup_election(g, c)
        handler.assert_not_called()

    def test_on_elect_ack_win_but_no_action(self):
        c = self.Consumer(hostname='foo@x.com')  # I will win
        c.app.connection_for_read = _amqp_connection()
        g = Gossip(c)
        g.election_handlers = {}
        with patch('celery.worker.consumer.gossip.logger') as logger:
            self.setup_election(g, c)
            logger.exception.assert_called()

    def test_on_node_join(self):
        c = self.Consumer()
        c.app.connection_for_read = _amqp_connection()
        g = Gossip(c)
        with patch('celery.worker.consumer.gossip.debug') as debug:
            g.on_node_join(c)
            debug.assert_called_with('%s joined the party', 'foo@x.com')

    def test_on_node_leave(self):
        c = self.Consumer()
        c.app.connection_for_read = _amqp_connection()
        g = Gossip(c)
        with patch('celery.worker.consumer.gossip.debug') as debug:
            g.on_node_leave(c)
            debug.assert_called_with('%s left', 'foo@x.com')

    def test_on_node_lost(self):
        c = self.Consumer()
        c.app.connection_for_read = _amqp_connection()
        g = Gossip(c)
        with patch('celery.worker.consumer.gossip.info') as info:
            g.on_node_lost(c)
            info.assert_called_with('missed heartbeat from %s', 'foo@x.com')

    def test_register_timer(self):
        c = self.Consumer()
        c.app.connection_for_read = _amqp_connection()
        g = Gossip(c)
        g.register_timer()
        c.timer.call_repeatedly.assert_called_with(g.interval, g.periodic)
        tref = g._tref
        g.register_timer()
        tref.cancel.assert_called_with()

    def test_periodic(self):
        c = self.Consumer()
        c.app.connection_for_read = _amqp_connection()
        g = Gossip(c)
        g.on_node_lost = Mock()
        state = g.state = Mock()
        worker = Mock()
        state.workers = {'foo': worker}
        worker.alive = True
        worker.hostname = 'foo'
        g.periodic()

        worker.alive = False
        g.periodic()
        g.on_node_lost.assert_called_with(worker)
        with pytest.raises(KeyError):
            state.workers['foo']

    def test_on_message__task(self):
        c = self.Consumer()
        c.app.connection_for_read = _amqp_connection()
        g = Gossip(c)
        assert g.enabled
        message = Mock(name='message')
        message.delivery_info = {'routing_key': 'task.failed'}
        g.on_message(Mock(name='prepare'), message)

    def test_on_message(self):
        c = self.Consumer()
        c.app.connection_for_read = _amqp_connection()
        g = Gossip(c)
        assert g.enabled
        prepare = Mock()
        prepare.return_value = 'worker-online', {}
        c.app.events.State.assert_called_with(
            on_node_join=g.on_node_join,
            on_node_leave=g.on_node_leave,
            max_tasks_in_memory=1,
        )
        g.update_state = Mock()
        worker = Mock()
        g.on_node_join = Mock()
        g.on_node_leave = Mock()
        g.update_state.return_value = worker, 1
        message = Mock()
        message.delivery_info = {'routing_key': 'worker-online'}
        message.headers = {'hostname': 'other'}

        handler = g.event_handlers['worker-online'] = Mock()
        g.on_message(prepare, message)
        handler.assert_called_with(message.payload)
        g.event_handlers = {}

        g.on_message(prepare, message)

        message.delivery_info = {'routing_key': 'worker-offline'}
        prepare.return_value = 'worker-offline', {}
        g.on_message(prepare, message)

        message.delivery_info = {'routing_key': 'worker-baz'}
        prepare.return_value = 'worker-baz', {}
        g.update_state.return_value = worker, 0
        g.on_message(prepare, message)

        message.headers = {'hostname': g.hostname}
        g.on_message(prepare, message)
        g.clock.forward.assert_called_with()

    def test_worker_event_across_timezones_causes_no_drift_warning(self):
        c = self.Consumer()
        c.app = self.app
        c.app.connection_for_read = _amqp_connection()
        g = Gossip(c)

        with self.app.connection_for_write() as conn:
            channel = conn.default_channel
            consumer = g.get_consumers(channel)[0]
            consumer.consume()

            dispatcher = self.app.events.Dispatcher(
                conn, hostname='other@x.com', channel=channel,
            )
            # simulate a sender in a timezone 7 hours from the gossip
            with patch(
                'celery.events.dispatcher.utcoffset',
                return_value=utcoffset() + 7
            ):
                dispatcher.send('worker-heartbeat', freq=5)

            with patch('celery.events.state._warn_drift') as warn_drift:
                conn.drain_events(timeout=5)

        worker = g.state.workers['other@x.com']
        assert worker.utcoffset != utcoffset()
        drift = abs(int(worker.local_received) - int(worker.timestamp))
        assert drift <= HEARTBEAT_DRIFT_MAX
        warn_drift.assert_not_called()


class test_Consumer_on_unknown_task(ConsumerTestCase):

    def test_on_unknown_task_passes_chord_chain_errbacks_proto2(self):
        c = self.get_consumer()
        c.app.backend.mark_as_failure = Mock()

        message = Mock(name='message')
        message.body = b'{"mock": "body"}'
        message.headers = {
            'id': 'task-id-proto2',
            'task': 'unregistered.task',
            'root_id': 'root-id-proto2',
            'parent_id': 'parent-id-proto2',
            'group': 'group-id-proto2',
            'group_index': 2,
        }
        message.properties = {
            'correlation_id': 'corr-id-1',
            'reply_to': 'reply-queue-1',
        }
        message.delivery_info = {'routing_key': 'celery', 'is_eager': False}
        message.decode.return_value = (
            (), {}, {
                'chord': {'chord_sig': 'sig'},
                'errbacks': [{'errback_sig': 'err'}],
                'chain': [{'chain_sig': 'chain'}],
                'callbacks': [{'callback_sig': 'cb'}],
            }
        )

        c.on_unknown_task(None, message, KeyError('unregistered.task'))

        c.app.backend.mark_as_failure.assert_called_once()
        task_id, exc = c.app.backend.mark_as_failure.call_args[0]
        request = c.app.backend.mark_as_failure.call_args[1]['request']

        assert task_id == 'task-id-proto2'
        assert exc.args[0] == 'unregistered.task'
        assert request.id == 'task-id-proto2'
        assert request.task_id == 'task-id-proto2'
        assert request.name == 'unregistered.task'
        assert request.root_id == 'root-id-proto2'
        assert request.parent_id == 'parent-id-proto2'
        assert request.group == 'group-id-proto2'
        assert request.group_index == 2
        assert request.chord == {'chord_sig': 'sig'}
        assert request.errbacks == [{'errback_sig': 'err'}]
        assert request.chain == [{'chain_sig': 'chain'}]
        assert request.callbacks == [{'callback_sig': 'cb'}]
        assert request.correlation_id == 'corr-id-1'
        assert request.reply_to == 'reply-queue-1'
        message.reject_log_error.assert_called_once()

    def test_on_unknown_task_passes_chord_chain_errbacks_proto1(self):
        c = self.get_consumer()
        c.app.backend.mark_as_failure = Mock()

        message = Mock(name='message')
        message.body = b'{"mock": "body"}'
        message.headers = {}
        payload = {
            'id': 'task-id-proto1',
            'task': 'unregistered.proto1.task',
            'root_id': 'root-id-proto1',
            'parent_id': 'parent-id-proto1',
            'group': 'group-id-proto1',
            'group_index': 0,
            'chord': {'chord_sig_p1': 'sig'},
            'errbacks': [{'errback_sig_p1': 'err'}],
            'chain': [{'chain_sig_p1': 'chain'}],
            'callbacks': None,
        }
        message.payload = payload
        message.properties = {'correlation_id': 'corr-p1', 'reply_to': 'reply-p1'}
        message.delivery_info = {'routing_key': 'celery'}

        c.on_unknown_task(payload, message, KeyError('unregistered.proto1.task'))

        c.app.backend.mark_as_failure.assert_called_once()
        task_id, exc = c.app.backend.mark_as_failure.call_args[0]
        request = c.app.backend.mark_as_failure.call_args[1]['request']

        assert task_id == 'task-id-proto1'
        assert exc.args[0] == 'unregistered.proto1.task'
        assert request.id == 'task-id-proto1'
        assert request.chord == {'chord_sig_p1': 'sig'}
        assert request.errbacks == [{'errback_sig_p1': 'err'}]
        assert request.chain == [{'chain_sig_p1': 'chain'}]
        assert request.group == 'group-id-proto1'
        assert request.group_index == 0
        message.reject_log_error.assert_called_once()

    def test_on_unknown_task_end_to_end_triggers_chord_and_chain_and_errbacks(self):
        c = self.get_consumer()
        backend = c.app.backend
        backend.on_chord_part_return = Mock()
        backend._fail_chain = Mock()
        backend._call_task_errbacks = Mock()

        message = Mock(name='message')
        message.body = b'{"mock": "body"}'
        message.headers = {
            'id': 'task-e2e',
            'task': 'missing.task',
            'group': 'chord-group-1',
            'group_index': 0,
        }
        message.properties = {}
        message.delivery_info = {}
        message.decode.return_value = (
            (), {}, {
                'chord': {'header': 'h'},
                'errbacks': ['err_sig'],
                'chain': ['next_task_sig'],
            }
        )

        c.on_unknown_task(None, message, KeyError('missing.task'))

        backend.on_chord_part_return.assert_called_once()
        backend._fail_chain.assert_called_once()
        backend._call_task_errbacks.assert_called_once()

        # Check call arguments
        req = backend.on_chord_part_return.call_args[0][0]
        assert req.chord == {'header': 'h'}
        assert req.group == 'chord-group-1'

        chain_arg = backend._fail_chain.call_args[0][0]
        assert chain_arg == ['next_task_sig']

        errback_req = backend._call_task_errbacks.call_args[0][0]
        assert errback_req.errbacks == ['err_sig']

    def test_on_unknown_task_does_not_retry_lazy_payload_decode(self):
        c = self.get_consumer()
        c.app.backend.mark_as_failure = Mock()

        class MalformedMessage:
            body = b'{'
            headers = {
                'id': 'malformed-task-id',
                'task': 'unregistered.malformed',
            }
            properties = {}
            delivery_info = {}

            def decode(self):
                raise ValueError('malformed message body')

            @property
            def payload(self):
                raise ValueError('lazy payload decode must not be retried')

            def reject_log_error(self, *args):
                pass

        message = MalformedMessage()
        c.on_unknown_task(None, message, KeyError('unregistered.malformed'))

        c.app.backend.mark_as_failure.assert_called_once()
        assert c.app.backend.mark_as_failure.call_args.args[0] == 'malformed-task-id'

    @pytest.mark.parametrize(
        'headers, payload',
        [
            ({'task': 'unregistered.missing_id'}, None),
            ({}, {'task': 'unregistered.missing_id'}),
        ],
        ids=['protocol-v2-missing-id', 'protocol-v1-missing-id'],
    )
    def test_on_unknown_task_without_id_is_rejected(self, headers, payload):
        c = self.get_consumer()
        c.app.backend.mark_as_failure = Mock()

        message = Mock(name='message')
        message.body = b'{}'
        message.headers = headers
        message.properties = {}
        message.delivery_info = {}

        c.on_unknown_task(payload, message, KeyError('unregistered.missing_id'))

        c.app.backend.mark_as_failure.assert_not_called()
        message.reject_log_error.assert_called_once()

    def test_task_handler_passes_a_protocol_1_payload_on(self):
        # Protocol 1 keeps chord and errback metadata in the decoded body.
        c = self.get_consumer()
        c.app.backend.mark_as_failure = Mock()
        c.strategies = {}
        payload = {
            'id': 'task-id-proto1-handler',
            'task': 'unregistered.proto1.task',
            'chord': {'chord_sig_p1': 'sig'},
            'errbacks': [{'errback_sig_p1': 'err'}],
        }
        message = Mock(name='message')
        message.body = b'{}'
        message.headers = {}
        message.decode.return_value = payload
        message.properties = {}
        message.delivery_info = {'routing_key': 'celery'}

        c.create_task_handler()(message)

        request = c.app.backend.mark_as_failure.call_args[1]['request']
        assert request.id == 'task-id-proto1-handler'
        assert request.chord == {'chord_sig_p1': 'sig'}
        assert request.errbacks == [{'errback_sig_p1': 'err'}]
        assert request.delivery_info == {'routing_key': 'celery'}

    @pytest.mark.parametrize(
        'field, value',
        [
            ('chain', ['not-a-signature']),
            ('chain', 'not-a-signature'),
            ('chord', 'not-a-signature'),
            ('errbacks', 5),
            ('group', 5),
            ('group', {'unexpected': 'mapping'}),
        ],
    )
    def test_on_unknown_task_survives_malformed_canvas_fields(self, field, value):
        c = self.get_consumer()
        embed = {'callbacks': None, 'errbacks': None, 'chain': None, 'chord': None}
        embed[field] = value
        message = Mock(name='message')
        message.body = b'[]'
        message.headers = {'id': 'task-id-bad-fields', 'task': 'unregistered.task'}
        message.properties = {}
        message.delivery_info = {}
        message.decode.return_value = [[], {}, embed]

        c.on_unknown_task(None, message, KeyError('unregistered.task'))

        # Rejection happens before result-backend propagation; malformed
        # canvas metadata must never escape the consumer callback.
        message.reject_log_error.assert_called_once()
