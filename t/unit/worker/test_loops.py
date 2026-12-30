import errno
import socket
import threading
from queue import Empty
from unittest.mock import Mock

import pytest
from kombu.asynchronous import ERR, READ, WRITE, Hub
from kombu.asynchronous.timer import Timer
from kombu.exceptions import ChannelError, DecodeError, OperationalError

from celery.bootsteps import CLOSE, RUN
from celery.exceptions import InvalidTaskError, WorkerLostError, WorkerShutdown, WorkerTerminate
from celery.platforms import EX_FAILURE, EX_OK
from celery.utils.threads import COLLECT_SOCKET_TIMEOUT
from celery.worker import state
from celery.worker.consumer import Consumer
from celery.worker.loops import _enable_event_heartbeats, _quick_drain, asynloop, synloop


class PromiseEqual:

    def __init__(self, fun, *args, **kwargs):
        self.fun = fun
        self.args = args
        self.kwargs = kwargs

    def __eq__(self, other):
        return (other.fun == self.fun and
                other.args == self.args and
                other.kwargs == self.kwargs)

    def __repr__(self):
        return '<promise: {0.fun!r} {0.args!r} {0.kwargs!r}>'.format(self)


class X:

    def __init__(self, app, heartbeat=None, on_task_message=None,
                 transport_driver_type=None):
        hub = Hub()
        (
            self.obj,
            self.connection,
            self.consumer,
            self.blueprint,
            self.hub,
            self.qos,
            self.heartbeat,
            self.clock,
        ) = self.args = [Mock(name='obj'),
                         Mock(name='connection'),
                         Mock(name='consumer'),
                         Mock(name='blueprint'),
                         hub,
                         Mock(name='qos'),
                         heartbeat,
                         Mock(name='clock')]
        self.connection.supports_heartbeats = True
        self.connection.get_heartbeat_interval.side_effect = (
            lambda: self.heartbeat
        )
        self.consumer.callbacks = []
        self.obj.strategies = {}
        self.obj.event_dispatcher = None
        self.connection.connection_errors = (socket.error,)
        if transport_driver_type:
            self.connection.transport.driver_type = transport_driver_type
        self.hub.readers = {}
        self.hub.timer = Mock(name='hub.timer')
        self.hub.timer._queue = [Mock()]
        self.hub.timer.queue = []
        self.obj.timer_entries_before_start = None
        self.hub.fire_timers = Mock(name='hub.fire_timers')
        self.hub.fire_timers.return_value = 1.7
        self.hub.poller = Mock(name='hub.poller')
        self.hub.close = Mock(name='hub.close()')  # asynloop calls hub.close
        self.Hub = self.hub
        self.blueprint.state = RUN
        # need this for create_task_handler
        self._consumer = _consumer = Consumer(
            Mock(), timer=Mock(), controller=Mock(), app=app)
        _consumer.on_task_message = on_task_message or []
        self.obj.create_task_handler = _consumer.create_task_handler
        self.on_unknown_message = self.obj.on_unknown_message = Mock(
            name='on_unknown_message',
        )
        _consumer.on_unknown_message = self.on_unknown_message
        self.on_unknown_task = self.obj.on_unknown_task = Mock(
            name='on_unknown_task',
        )
        _consumer.on_unknown_task = self.on_unknown_task
        self.on_invalid_task = self.obj.on_invalid_task = Mock(
            name='on_invalid_task',
        )
        _consumer.on_invalid_task = self.on_invalid_task
        self.on_decode_error = self.obj.on_decode_error = Mock(
            name='on_decode_error',
        )
        _consumer.on_decode_error = self.on_decode_error
        _consumer.strategies = self.obj.strategies

    def timeout_then_error(self, mock):

        def first(*args, **kwargs):
            mock.side_effect = socket.error()
            raise socket.timeout()
        mock.side_effect = first

    def close_then_error(self, mock=None, mod=0, exc=None):
        mock = Mock() if mock is None else mock

        def first(*args, **kwargs):
            if not mod or mock.call_count > mod:
                self.close()
                raise (socket.error() if exc is None else exc)
        mock.side_effect = first
        return mock

    def close(self, *args, **kwargs):
        self.blueprint.state = CLOSE

    def closer(self, mock=None, mod=0):
        mock = Mock() if mock is None else mock

        def closing(*args, **kwargs):
            if not mod or mock.call_count >= mod:
                self.close()
        mock.side_effect = closing
        return mock


def get_task_callback(*args, **kwargs):
    x = X(*args, **kwargs)
    x.blueprint.state = CLOSE
    asynloop(*x.args)
    return x, x.consumer.on_message


class test_event_heartbeats:

    def setup_method(self):
        self.connection = Mock(connection_errors=(OSError,),
                               channel_errors=(ChannelError,))
        self.connection.get_heartbeat_interval.return_value = 20
        self.dispatcher = Mock(connection=self.connection,
                               mutex=threading.Lock())
        self.timer = Mock()

    def tick(self):
        _enable_event_heartbeats(self.timer, self.dispatcher)
        _, callback, args = self.timer.call_repeatedly.call_args.args
        return lambda: callback(*args)

    @pytest.mark.parametrize('stage', ['drain_events', 'heartbeat_check'])
    def test_reconnect_after_connection_error(self, stage):
        tick = self.tick()
        getattr(self.connection, stage).side_effect = OSError('reset')
        tick()
        self.connection.collect.assert_called_once_with()
        self.dispatcher.flush.assert_not_called()

        self.connection.connected = False
        getattr(self.connection, stage).side_effect = None
        tick()
        self.connection.ensure_connection.assert_called_once_with(max_retries=0)
        self.dispatcher.producer.revive.assert_called_once_with(
            self.connection.channel.return_value)
        self.dispatcher.flush.assert_called_once_with()
        assert self.timer.call_repeatedly.call_count == 1

    def test_bounds_socket_before_collect(self):
        sock = self.connection._connection._transport.sock
        self.connection.heartbeat_check.side_effect = OSError('reset')
        self.connection.collect.side_effect = (
            lambda: sock.settimeout.assert_called_once_with(COLLECT_SOCKET_TIMEOUT))
        self.tick()()
        self.connection.collect.assert_called_once_with()

    def test_channel_closed_during_drain(self):
        self.connection.drain_events.side_effect = [ChannelError(), None, None]
        tick = self.tick()
        tick()
        self.dispatcher.flush.assert_not_called()

        tick()
        tick()
        self.connection.collect.assert_not_called()
        self.connection.ensure_connection.assert_not_called()
        self.connection.channel.assert_called_once_with()
        self.dispatcher.producer.revive.assert_called_once_with(
            self.connection.channel.return_value)
        assert self.dispatcher.flush.call_count == 2

    def test_channel_open_fails_after_reconnect(self):
        self.connection.connected = False
        channel = Mock()
        self.connection.channel.side_effect = [ChannelError(), channel]
        tick = self.tick()
        tick()
        self.connection.drain_events.assert_not_called()
        self.dispatcher.flush.assert_not_called()

        self.connection.connected = True
        tick()
        self.connection.ensure_connection.assert_called_once_with(max_retries=0)
        self.connection.collect.assert_not_called()
        self.dispatcher.producer.revive.assert_called_once_with(channel)
        self.dispatcher.flush.assert_called_once_with()

    @pytest.mark.parametrize('stage', ['ensure_connection', 'channel'])
    def test_failed_reconnect_waits_for_next_tick(self, stage):
        self.connection.connected = False
        getattr(self.connection, stage).side_effect = OperationalError('offline')
        tick = self.tick()
        tick()
        tick()
        assert self.connection.ensure_connection.call_count == 2
        assert self.connection.collect.call_count == 2
        self.connection.ensure_connection.assert_called_with(max_retries=0)
        self.connection.drain_events.assert_not_called()
        self.dispatcher.flush.assert_not_called()
        assert self.timer.call_repeatedly.call_count == 1

    @pytest.mark.parametrize('error', [
        socket.timeout(), OSError(errno.EAGAIN, 'again'),
        OSError(errno.EINTR, 'interrupted'),
    ])
    def test_empty_drain_still_checks_heartbeat(self, error):
        self.connection.drain_events.side_effect = error
        self.tick()()
        self.connection.drain_events.assert_called_once_with(timeout=0.001)
        self.connection.heartbeat_check.assert_called_once_with(2.0)
        self.connection.collect.assert_not_called()
        self.dispatcher.flush.assert_called_once_with()

    def test_closed_dispatcher_does_not_reconnect(self):
        self.dispatcher.producer = None
        self.tick()()
        self.connection.ensure_connection.assert_not_called()
        self.connection.drain_events.assert_not_called()

    @pytest.mark.parametrize('enabled', ['no_connection', 'no_support', 'zero'])
    def test_no_heartbeat(self, enabled):
        if enabled == 'no_connection':
            self.dispatcher.connection = None
        elif enabled == 'no_support':
            self.connection.supports_heartbeats = False
        else:
            self.connection.get_heartbeat_interval.return_value = 0
        _enable_event_heartbeats(self.timer, self.dispatcher)
        self.timer.call_repeatedly.assert_not_called()

    def test_unexpected_error_is_not_connection_recovery(self):
        self.connection.heartbeat_check.side_effect = ValueError('invalid')
        with pytest.raises(ValueError, match='invalid'):
            self.tick()()
        self.connection.collect.assert_not_called()

    def test_collect_connection_error_is_ignored(self):
        self.connection.heartbeat_check.side_effect = OSError('reset')
        self.connection.collect.side_effect = OSError('already closed')
        self.tick()()
        self.dispatcher.flush.assert_not_called()

    def test_serializes_connection_access_with_publish(self):
        def heartbeat_check(rate):
            assert self.dispatcher.mutex.locked()

        def flush():
            assert not self.dispatcher.mutex.locked()

        self.connection.heartbeat_check.side_effect = heartbeat_check
        self.dispatcher.flush.side_effect = flush
        self.tick()()

    def test_recovery_retains_and_flushes_both_event_buffers(self):
        dispatcher = self.app.events.Dispatcher(self.connection, enabled=False)
        dispatcher.producer = self.dispatcher.producer
        dispatcher._outbound_buffer.append(({'type': 'worker-heartbeat'}, 'worker.heartbeat'))
        dispatcher._group_buffer['task'].append({'type': 'task-succeeded'})
        self.dispatcher = dispatcher
        tick = self.tick()
        self.connection.heartbeat_check.side_effect = OSError('reset')
        tick()
        assert len(dispatcher._outbound_buffer) == 1
        assert len(dispatcher._group_buffer['task']) == 1

        self.connection.connected = False
        self.connection.heartbeat_check.side_effect = None
        tick()
        assert not dispatcher._outbound_buffer
        assert not dispatcher._group_buffer['task']
        assert dispatcher.producer.publish.call_count == 2


class test_asynloop:

    def setup_method(self):
        @self.app.task(shared=False)
        def add(x, y):
            return x + y
        self.add = add

    def test_drain_after_consume(self):
        x, _ = get_task_callback(self.app, transport_driver_type='amqp')
        assert _quick_drain in [p.fun for p in x.hub._ready]

    def test_pool_did_not_start_at_startup(self):
        x = X(self.app)
        x.obj.restart_count = 0
        x.obj.pool.did_start_ok.return_value = False
        with pytest.raises(WorkerLostError):
            asynloop(*x.args)

    def test_setup_heartbeat(self):
        x = X(self.app, heartbeat=10)
        x.hub.timer.call_repeatedly = Mock(name='x.hub.call_repeatedly()')
        x.blueprint.state = CLOSE
        asynloop(*x.args)
        x.consumer.consume.assert_called_with()
        x.obj.on_ready.assert_called_with()
        last_call_args, _ = x.hub.timer.call_repeatedly.call_args

        assert last_call_args[0] == 10 / 2.0
        assert last_call_args[2] == (2.0,)

    def test_setup_dispatcher_heartbeat(self):
        x = X(self.app, heartbeat=10)
        x.hub.timer.call_repeatedly = Mock(name='x.hub.call_repeatedly()')
        x.obj.event_dispatcher = Mock(name='event_dispatcher')
        x.obj.event_dispatcher.connection.get_heartbeat_interval.return_value = 20
        x.blueprint.state = CLOSE
        asynloop(*x.args)

        assert x.hub.timer.call_repeatedly.call_count == 2
        last_call_args, _ = x.hub.timer.call_repeatedly.call_args

        assert last_call_args[0] == 20 / 2.0
        assert last_call_args[2] == (2.0,)

    def test_no_dispatcher_skips_dispatcher_heartbeat(self):
        x = X(self.app, heartbeat=10)
        x.hub.timer.call_repeatedly = Mock(name='x.hub.call_repeatedly()')
        x.blueprint.state = CLOSE
        asynloop(*x.args)
        assert x.hub.timer.call_repeatedly.call_count == 1

    def task_context(self, sig, **kwargs):
        x, on_task = get_task_callback(self.app, **kwargs)
        message = self.task_message_from_sig(self.app, sig)
        strategy = x.obj.strategies[sig.task] = Mock(name='strategy')
        return x, on_task, message, strategy

    def test_on_task_received(self):
        x, on_task, msg, strategy = self.task_context(self.add.s(2, 2))
        on_task(msg)
        strategy.assert_called_with(
            msg, None,
            PromiseEqual(x._consumer.call_soon_ack, msg.ack_log_error),
            PromiseEqual(x._consumer.call_soon_ack, msg.reject_log_error), [],
        )

    def test_on_task_received_executes_on_task_message(self):
        cbs = [Mock(), Mock(), Mock()]
        x, on_task, msg, strategy = self.task_context(
            self.add.s(2, 2), on_task_message=cbs,
        )
        on_task(msg)
        strategy.assert_called_with(
            msg, None,
            PromiseEqual(x._consumer.call_soon_ack, msg.ack_log_error),
            PromiseEqual(x._consumer.call_soon_ack, msg.reject_log_error),
            cbs,
        )

    def test_on_task_message_missing_name(self):
        x, on_task, msg, strategy = self.task_context(self.add.s(2, 2))
        msg.headers.pop('task')
        on_task(msg)
        x.on_unknown_message.assert_called_with(msg.decode(), msg)

    def test_on_task_pool_raises(self):
        x, on_task, msg, strategy = self.task_context(self.add.s(2, 2))
        strategy.side_effect = ValueError()
        with pytest.raises(ValueError):
            on_task(msg)

    def test_on_task_InvalidTaskError(self):
        x, on_task, msg, strategy = self.task_context(self.add.s(2, 2))
        exc = strategy.side_effect = InvalidTaskError()
        on_task(msg)
        x.on_invalid_task.assert_called_with(None, msg, exc)

    def test_on_task_DecodeError(self):
        x, on_task, msg, strategy = self.task_context(self.add.s(2, 2))
        exc = strategy.side_effect = DecodeError()
        on_task(msg)
        x.on_decode_error.assert_called_with(msg, exc)

    @pytest.mark.parametrize('should_stop', (None, False, True, EX_OK))
    def test_should_terminate(self, should_stop):
        x = X(self.app)
        state.should_stop = should_stop
        state.should_terminate = True
        try:
            with pytest.raises(WorkerTerminate):
                asynloop(*x.args)
        finally:
            state.should_stop = None
            state.should_terminate = None

    def test_should_terminate_hub_close_raises(self):
        x = X(self.app)
        # XXX why aren't the errors propagated?!?
        state.should_terminate = EX_FAILURE
        x.hub.close.side_effect = MemoryError()
        try:
            with pytest.raises(WorkerTerminate):
                asynloop(*x.args)
        finally:
            state.should_terminate = None

    def test_should_stop(self):
        x = X(self.app)
        state.should_stop = 303
        try:
            with pytest.raises(WorkerShutdown):
                asynloop(*x.args)
        finally:
            state.should_stop = None

    def test_updates_qos(self):
        x = X(self.app)
        x.qos.prev = 3
        x.qos.value = 3
        x.hub.on_tick.add(x.closer(mod=2))
        x.hub.timer._queue = [1]
        asynloop(*x.args)
        x.qos.update.assert_not_called()

        x = X(self.app)
        x.qos.prev = 1
        x.qos.value = 6
        x.hub.on_tick.add(x.closer(mod=2))
        asynloop(*x.args)
        x.qos.update.assert_called_with()
        x.hub.fire_timers.assert_called_with(propagate=(socket.error,))

    def test_poll_empty(self):
        x = X(self.app)
        x.hub.readers = {6: Mock()}
        x.hub.timer._queue = [1]
        x.close_then_error(x.hub.poller.poll)
        x.hub.fire_timers.return_value = 33.37
        poller = x.hub.poller
        poller.poll.return_value = []
        with pytest.raises(socket.error):
            asynloop(*x.args)
        poller.poll.assert_called_with(33.37)

    def test_poll_readable(self):
        x = X(self.app)
        reader = Mock(name='reader')
        x.hub.add_reader(6, reader, 6)
        x.hub.on_tick.add(x.close_then_error(Mock(name='tick'), mod=4))
        poller = x.hub.poller
        poller.poll.return_value = [(6, READ)]
        with pytest.raises(socket.error):
            asynloop(*x.args)
        reader.assert_called_with(6)
        poller.poll.assert_called()

    def test_poll_readable_raises_Empty(self):
        x = X(self.app)
        reader = Mock(name='reader')
        x.hub.add_reader(6, reader, 6)
        x.hub.on_tick.add(x.close_then_error(Mock(name='tick'), 2))
        poller = x.hub.poller
        poller.poll.return_value = [(6, READ)]
        reader.side_effect = Empty()
        with pytest.raises(socket.error):
            asynloop(*x.args)
        reader.assert_called_with(6)
        poller.poll.assert_called()

    def test_poll_writable(self):
        x = X(self.app)
        writer = Mock(name='writer')
        x.hub.add_writer(6, writer, 6)
        x.hub.on_tick.add(x.close_then_error(Mock(name='tick'), 2))
        poller = x.hub.poller
        poller.poll.return_value = [(6, WRITE)]
        with pytest.raises(socket.error):
            asynloop(*x.args)
        writer.assert_called_with(6)
        poller.poll.assert_called()

    def test_poll_writable_none_registered(self):
        x = X(self.app)
        writer = Mock(name='writer')
        x.hub.add_writer(6, writer, 6)
        x.hub.on_tick.add(x.close_then_error(Mock(name='tick'), 2))
        poller = x.hub.poller
        poller.poll.return_value = [(7, WRITE)]
        with pytest.raises(socket.error):
            asynloop(*x.args)
        poller.poll.assert_called()

    def test_poll_unknown_event(self):
        x = X(self.app)
        writer = Mock(name='reader')
        x.hub.add_writer(6, writer, 6)
        x.hub.on_tick.add(x.close_then_error(Mock(name='tick'), 2))
        poller = x.hub.poller
        poller.poll.return_value = [(6, 0)]
        with pytest.raises(socket.error):
            asynloop(*x.args)
        poller.poll.assert_called()

    def test_poll_keep_draining_disabled(self):
        x = X(self.app)
        x.hub.writers = {6: Mock()}
        poll = x.hub.poller.poll

        def se(*args, **kwargs):
            poll.side_effect = socket.error()
        poll.side_effect = se

        poller = x.hub.poller
        poll.return_value = [(6, 0)]
        with pytest.raises(socket.error):
            asynloop(*x.args)
        poller.poll.assert_called()

    def test_poll_err_writable(self):
        x = X(self.app)
        writer = Mock(name='writer')
        x.hub.add_writer(6, writer, 6, 48)
        x.hub.on_tick.add(x.close_then_error(Mock(), 2))
        poller = x.hub.poller
        poller.poll.return_value = [(6, ERR)]
        with pytest.raises(socket.error):
            asynloop(*x.args)
        writer.assert_called_with(6, 48)
        poller.poll.assert_called()

    def test_poll_write_generator(self):
        x = X(self.app)
        x.hub.remove_writer = Mock(name='hub.remove_writer()')

        def Gen():
            yield 1
            yield 2
        gen = Gen()

        x.hub.add_writer(6, gen)
        x.hub.on_tick.add(x.close_then_error(Mock(name='tick'), 2))
        x.hub.poller.poll.return_value = [(6, WRITE)]
        with pytest.raises(socket.error):
            asynloop(*x.args)
        assert gen.gi_frame.f_lasti != -1
        x.hub.remove_writer.assert_not_called()

    def test_poll_write_generator_stopped(self):
        x = X(self.app)

        def Gen():
            if 0:
                yield
        gen = Gen()
        x.hub.add_writer(6, gen)
        x.hub.on_tick.add(x.close_then_error(Mock(name='tick'), 2))
        x.hub.poller.poll.return_value = [(6, WRITE)]
        x.hub.remove_writer = Mock(name='hub.remove_writer()')
        with pytest.raises(socket.error):
            asynloop(*x.args)
        assert gen.gi_frame is None

    def test_poll_write_generator_raises(self):
        x = X(self.app)

        def Gen():
            raise ValueError('foo')
            yield
        gen = Gen()
        x.hub.add_writer(6, gen)
        x.hub.remove = Mock(name='hub.remove()')
        x.hub.on_tick.add(x.close_then_error(Mock(name='tick'), 2))
        x.hub.poller.poll.return_value = [(6, WRITE)]
        with pytest.raises(ValueError):
            asynloop(*x.args)
        assert gen.gi_frame is None
        x.hub.remove.assert_called_with(6)

    def test_poll_err_readable(self):
        x = X(self.app)
        reader = Mock(name='reader')
        x.hub.add_reader(6, reader, 6, 24)
        x.hub.on_tick.add(x.close_then_error(Mock(), 2))
        poller = x.hub.poller
        poller.poll.return_value = [(6, ERR)]
        with pytest.raises(socket.error):
            asynloop(*x.args)
        reader.assert_called_with(6, 24)
        poller.poll.assert_called()

    def test_poll_raises_ValueError(self):
        x = X(self.app)
        x.hub.readers = {6: Mock()}
        poller = x.hub.poller
        x.close_then_error(poller.poll, exc=ValueError)
        asynloop(*x.args)
        poller.poll.assert_called()

    def test_heartbeat_error(self):
        x = X(self.app, heartbeat=10)
        x.connection.heartbeat_check = Mock(
            side_effect=RuntimeError("Heartbeat error")
        )

        def call_repeatedly(rate, fn, args):
            fn(*args)

        x.hub.timer.call_repeatedly = call_repeatedly
        with pytest.raises(RuntimeError):
            asynloop(*x.args)

    def test_dispatcher_heartbeat_error(self):
        x = X(self.app, heartbeat=10)
        x.obj.event_dispatcher = Mock(name='event_dispatcher')
        x.obj.event_dispatcher.mutex = threading.Lock()
        dispatcher_connection = x.obj.event_dispatcher.connection
        dispatcher_connection.connection_errors = (OSError,)
        dispatcher_connection.get_heartbeat_interval.return_value = 20
        dispatcher_connection.heartbeat_check = Mock(
            side_effect=OSError('Dispatcher heartbeat error')
        )

        def call_repeatedly(rate, fn, args):
            fn(*args)

        x.hub.timer.call_repeatedly = call_repeatedly

        def loop():
            x.close()
            yield

        x.hub.create_loop = loop
        x.hub.reset = Mock()
        asynloop(*x.args)
        dispatcher_connection.collect.assert_called_once_with()
        x.connection.close.assert_not_called()
        x.hub.reset.assert_not_called()
        x.consumer.consume.assert_called_once_with()

    def test_no_heartbeat_support(self):
        x = X(self.app)
        x.connection.supports_heartbeats = False
        x.hub.timer.call_repeatedly = Mock(
            name='x.hub.timer.call_repeatedly()'
        )
        x.hub.on_tick.add(x.closer(mod=2))
        asynloop(*x.args)

        x.hub.timer.call_repeatedly.assert_not_called()

    def test_hub_reset_on_connection_error(self):
        x = X(self.app)
        x.hub.readers = {6: Mock()}
        x.hub.timer._queue = [1]
        x.hub.reset = Mock(name='hub.reset()')
        x.close_then_error(x.hub.poller.poll)
        x.hub.fire_timers.return_value = 33.37
        poller = x.hub.poller
        poller.poll.return_value = []
        with pytest.raises(socket.error):
            asynloop(*x.args)
        x.hub.reset.assert_called_once()

    def _with_real_timer(self, x):
        # Use a real timer, and register a periodic entry with the event loop
        # the way the transport does (e.g. maybe_restore_messages).
        x.hub.timer = Timer()
        x.loop_entries = []

        def register_with_event_loop(hub):
            x.loop_entries.append(hub.timer.call_repeatedly(10, Mock()))
        x.obj.register_with_event_loop.side_effect = register_with_event_loop
        return x

    def _error_after_first_poll(self, x):
        x.hub.readers = {6: Mock()}
        x.hub.reset = Mock(name='hub.reset()')
        x.close_then_error(x.hub.poller.poll)
        x.hub.fire_timers.return_value = 33.37
        x.hub.poller.poll.return_value = []
        return x

    def _queued(self, timer):
        return [scheduled.entry for scheduled in timer.queue]

    def test_hub_timer_entries_cancelled_on_connection_error(self):
        # Stale timer entries (e.g. maybe_restore_messages) must be cancelled
        # when the event loop exits due to a connection error.  Without this,
        # entries accumulated across reconnects can fire against the broken
        # connection and crash the loop again before the new connection is
        # fully established, causing a rapid restart loop.
        x = self._error_after_first_poll(self._with_real_timer(X(self.app)))
        with pytest.raises(socket.error):
            asynloop(*x.args)
        assert x.loop_entries
        assert all(entry.canceled for entry in x.loop_entries)

    def test_hub_timer_entries_cancelled_across_reconnects(self):
        x = self._error_after_first_poll(self._with_real_timer(X(self.app)))
        for _ in range(3):
            x.blueprint.state = RUN
            with pytest.raises(socket.error):
                asynloop(*x.args)
        assert len(x.loop_entries) == 3
        assert all(entry.canceled for entry in x.loop_entries)

    def test_hub_timer_entries_registered_when_connecting_cancelled(self):
        # The transport registers its periodic entries when the consumer
        # connects, before asynloop is called.  The consumer records the
        # timer entries before it starts connecting, so these are cancelled
        # as well.
        x = self._error_after_first_poll(self._with_real_timer(X(self.app)))
        worker_entry = x.hub.timer.call_repeatedly(5, Mock())
        x.obj.timer_entries_before_start = {worker_entry}
        transport_entry = x.hub.timer.call_repeatedly(10, Mock())
        with pytest.raises(socket.error):
            asynloop(*x.args)
        assert transport_entry.canceled
        assert not worker_entry.canceled

    def test_hub_timer_keeps_other_entries_on_connection_error(self):
        # The timer is shared with the rest of the worker: e.g. the
        # soft/hard time limits of tasks that keep running across the
        # reconnect are not registered again, so they must survive (#10888).
        x = self._error_after_first_poll(self._with_real_timer(X(self.app)))
        existing = x.hub.timer.call_after(60, Mock())
        added_while_running = []

        def fire_timers(propagate=()):
            if not added_while_running:
                added_while_running.append(
                    x.hub.timer.call_after(60, Mock()))
            return 33.37
        x.hub.fire_timers.side_effect = fire_timers
        with pytest.raises(socket.error):
            asynloop(*x.args)
        assert added_while_running
        for entry in (existing, *added_while_running):
            assert not entry.canceled
            assert entry in self._queued(x.hub.timer)

    def test_hub_timer_entries_kept_on_graceful_shutdown(self):
        # On graceful shutdown the timer entries must be left intact so that
        # periodic timers (e.g. heartbeat) keep firing while the pool drains.
        x = self._with_real_timer(X(self.app))
        x.hub.reset = Mock(name='hub.reset()')
        x.hub.on_tick.add(x.closer(mod=2))
        asynloop(*x.args)
        assert x.loop_entries
        assert not any(entry.canceled for entry in x.loop_entries)

    def test_hub_timer_entries_kept_on_worker_shutdown(self):
        x = self._with_real_timer(X(self.app))
        x.hub.reset = Mock(name='hub.reset()')
        state.should_stop = 303
        try:
            with pytest.raises(WorkerShutdown):
                asynloop(*x.args)
        finally:
            state.should_stop = None
        assert not any(entry.canceled for entry in x.loop_entries)

    def test_hub_timer_entries_kept_on_worker_terminate(self):
        x = self._with_real_timer(X(self.app))
        x.hub.reset = Mock(name='hub.reset()')
        state.should_terminate = True
        try:
            with pytest.raises(WorkerTerminate):
                asynloop(*x.args)
        finally:
            state.should_terminate = None
        assert not any(entry.canceled for entry in x.loop_entries)

    def test_hub_timer_cancel_error_still_reraises_original(self):
        # If cancelling the timer entries raises, the original connection
        # error must still be propagated, not the cleanup error.
        x = self._error_after_first_poll(self._with_real_timer(X(self.app)))
        x.hub.timer.cancel = Mock(
            name='hub.timer.cancel()', side_effect=RuntimeError('cancel failed')
        )
        with pytest.raises(socket.error):
            asynloop(*x.args)
        x.hub.timer.cancel.assert_called_once()

    def test_hub_timer_cancel_error_does_not_skip_other_entries(self):
        # A failure to cancel one entry must not leave the connection's
        # other entries live.
        x = self._error_after_first_poll(self._with_real_timer(X(self.app)))

        def register_with_event_loop(hub):
            x.loop_entries.append(hub.timer.call_repeatedly(10, Mock()))
            x.loop_entries.append(hub.timer.call_repeatedly(20, Mock()))
        x.obj.register_with_event_loop.side_effect = register_with_event_loop
        cancel, attempted = x.hub.timer.cancel, []

        def cancel_failing_once(entry):
            attempted.append(entry)
            if len(attempted) == 1:
                raise RuntimeError('cancel failed')
            return cancel(entry)
        x.hub.timer.cancel = cancel_failing_once
        with pytest.raises(socket.error):
            asynloop(*x.args)
        assert sorted(attempted, key=id) == sorted(x.loop_entries, key=id)
        assert sum(entry.canceled for entry in x.loop_entries) == 1

    def test_registered_timer_entries_recorded_on_consumer(self):
        # The consumer cancels these if the connection fails before the
        # loop is running (see Consumer._cancel_connection_timer_entries).
        x = self._with_real_timer(X(self.app))
        x.hub.on_tick.add(x.closer(mod=2))
        asynloop(*x.args)
        assert x.obj.timer_entries_registered == set(x.loop_entries)

    def test_hub_timer_entries_cancelled_even_when_reset_raises(self):
        # The timer entries must still be cancelled even if hub.reset()
        # raises.  The two cleanup steps are in separate try/except blocks so
        # that a failure in hub.reset() does not prevent stale timer entries
        # from being discarded.
        x = self._error_after_first_poll(self._with_real_timer(X(self.app)))
        x.hub.reset.side_effect = RuntimeError('reset failed')
        with pytest.raises(socket.error):
            asynloop(*x.args)
        assert all(entry.canceled for entry in x.loop_entries)

    def test_hub_not_reset_on_graceful_shutdown(self):
        x = X(self.app)
        x.hub.reset = Mock(name='hub.reset()')
        x.hub.on_tick.add(x.closer(mod=2))
        asynloop(*x.args)
        x.hub.reset.assert_not_called()

    def test_hub_not_reset_on_worker_shutdown(self):
        x = X(self.app)
        x.hub.reset = Mock(name='hub.reset()')
        state.should_stop = 303
        try:
            with pytest.raises(WorkerShutdown):
                asynloop(*x.args)
        finally:
            state.should_stop = None
        x.hub.reset.assert_not_called()

    def test_hub_not_reset_on_worker_terminate(self):
        x = X(self.app)
        x.hub.reset = Mock(name='hub.reset()')
        state.should_terminate = True
        try:
            with pytest.raises(WorkerTerminate):
                asynloop(*x.args)
        finally:
            state.should_terminate = None
        x.hub.reset.assert_not_called()

    def test_hub_reset_error_still_reraises_original(self):
        x = X(self.app)
        x.hub.readers = {6: Mock()}
        x.hub.timer._queue = [1]
        x.hub.reset = Mock(name='hub.reset()', side_effect=RuntimeError('reset failed'))
        x.close_then_error(x.hub.poller.poll)
        x.hub.fire_timers.return_value = 33.37
        poller = x.hub.poller
        poller.poll.return_value = []
        # The original socket.error should still be raised, not the RuntimeError from reset()
        with pytest.raises(socket.error):
            asynloop(*x.args)
        x.hub.reset.assert_called_once()


class test_synloop:

    def test_timeout_ignored(self):
        x = X(self.app)
        x.timeout_then_error(x.connection.drain_events)
        with pytest.raises(socket.error):
            synloop(*x.args)
        assert x.connection.drain_events.call_count == 2

    def test_updates_qos_when_changed(self):
        x = X(self.app)
        x.qos.prev = 2
        x.qos.value = 2
        x.timeout_then_error(x.connection.drain_events)
        with pytest.raises(socket.error):
            synloop(*x.args)
        x.qos.update.assert_not_called()

        x.qos.value = 4
        x.timeout_then_error(x.connection.drain_events)
        with pytest.raises(socket.error):
            synloop(*x.args)
        x.qos.update.assert_called_with()

    def test_ignores_socket_errors_when_closed(self):
        x = X(self.app)
        x.close_then_error(x.connection.drain_events)
        assert synloop(*x.args) is None

    def test_no_connection(self):
        x = X(self.app)
        x.connection = None
        x.hub.timer.call_repeatedly = Mock(
            name='x.hub.timer.call_repeatedly()'
        )
        x.blueprint.state = CLOSE
        synloop(*x.args)

        x.hub.timer.call_repeatedly.assert_not_called()

    def test_heartbeat_error(self):
        x = X(self.app, heartbeat=10)
        x.obj.pool.is_green = True

        def heartbeat_check(rate):
            raise RuntimeError('Heartbeat error')

        def call_repeatedly(rate, fn, args):
            fn(*args)

        x.connection.heartbeat_check = Mock(
            name='heartbeat_check', side_effect=heartbeat_check
        )
        x.obj.timer.call_repeatedly = call_repeatedly
        with pytest.raises(RuntimeError):
            synloop(*x.args)

    def test_setup_dispatcher_heartbeat(self):
        x = X(self.app, heartbeat=10)
        x.obj.pool.is_green = True
        x.obj.timer.call_repeatedly = Mock(
            name='x.obj.timer.call_repeatedly()'
        )
        x.obj.event_dispatcher = Mock(name='event_dispatcher')
        x.obj.event_dispatcher.connection.get_heartbeat_interval.return_value = 20

        def drain_events(timeout):
            x.blueprint.state = CLOSE
        x.connection.drain_events.side_effect = drain_events
        synloop(*x.args)

        assert x.obj.timer.call_repeatedly.call_count == 2
        last_call_args, _ = x.obj.timer.call_repeatedly.call_args
        assert last_call_args[0] == 20 / 2.0
        x.obj.event_dispatcher.mutex = threading.Lock()
        x.obj.event_dispatcher.connection.connection_errors = (OSError,)
        x.obj.event_dispatcher.connection.drain_events.assert_not_called()
        last_call_args[1](*last_call_args[2])
        x.obj.event_dispatcher.connection.drain_events.assert_called_once_with(timeout=0.001)

    def test_dispatcher_heartbeat_error(self):
        x = X(self.app, heartbeat=10)
        x.obj.pool.is_green = True
        x.obj.event_dispatcher = Mock(name='event_dispatcher')
        x.obj.event_dispatcher.mutex = threading.Lock()
        dispatcher_connection = x.obj.event_dispatcher.connection
        dispatcher_connection.connection_errors = (OSError,)
        dispatcher_connection.get_heartbeat_interval.return_value = 20
        dispatcher_connection.heartbeat_check = Mock(
            name='heartbeat_check',
            side_effect=OSError('Dispatcher heartbeat error')
        )

        def call_repeatedly(rate, fn, args):
            fn(*args)

        x.obj.timer.call_repeatedly = call_repeatedly
        x.connection.drain_events.side_effect = x.close
        x.hub.reset = Mock()
        synloop(*x.args)
        dispatcher_connection.collect.assert_called_once_with()
        x.connection.drain_events.assert_called_once_with(timeout=2.0)
        x.connection.close.assert_not_called()
        x.hub.reset.assert_not_called()
        x.consumer.consume.assert_called_once_with()

    def test_dispatcher_drain_error_when_running(self):
        x = X(self.app, heartbeat=10)
        x.obj.pool.is_green = True
        x.obj.event_dispatcher = Mock(name='event_dispatcher')
        x.obj.event_dispatcher.mutex = threading.Lock()
        x.obj.event_dispatcher.connection.connection_errors = (OSError,)
        x.obj.event_dispatcher.connection.get_heartbeat_interval.return_value = 20
        x.obj.event_dispatcher.connection.drain_events.side_effect = (
            socket.error(errno.ECONNRESET, 'reset')
        )
        x.obj.timer.call_repeatedly.side_effect = lambda rate, fn, args: fn(*args)
        x.connection.drain_events.side_effect = x.close
        synloop(*x.args)
        x.obj.event_dispatcher.connection.collect.assert_called_once_with()
        x.connection.drain_events.assert_called_once_with(timeout=2.0)

    def test_dispatcher_drain_error_ignored_when_closed(self):
        x = X(self.app, heartbeat=10)
        x.obj.pool.is_green = True
        x.obj.event_dispatcher = Mock(name='event_dispatcher')
        x.obj.event_dispatcher.connection.get_heartbeat_interval.return_value = 20
        x.obj.event_dispatcher.connection.drain_events.side_effect = (
            socket.error(errno.ECONNRESET, 'reset')
        )

        def drain_events(timeout):
            x.blueprint.state = CLOSE
        x.connection.drain_events.side_effect = drain_events
        synloop(*x.args)
        x.obj.event_dispatcher.connection.drain_events.assert_not_called()

    def test_no_dispatcher_drain_without_heartbeat_support(self):
        x = X(self.app, heartbeat=10)
        x.obj.pool.is_green = True
        x.obj.event_dispatcher = Mock(name='event_dispatcher')
        x.obj.event_dispatcher.connection.supports_heartbeats = False

        def drain_events(timeout):
            x.blueprint.state = CLOSE
        x.connection.drain_events.side_effect = drain_events
        synloop(*x.args)
        x.obj.event_dispatcher.connection.drain_events.assert_not_called()

    def test_no_heartbeat_support(self):
        x = X(self.app)
        x.connection.supports_heartbeats = False
        x.obj.pool.is_green = True
        x.obj.timer.call_repeatedly = Mock(
            name='x.obj.timer.call_repeatedly()'
        )

        def drain_events(timeout):
            x.blueprint.state = CLOSE
        x.connection.drain_events.side_effect = drain_events
        synloop(*x.args)

        x.obj.timer.call_repeatedly.assert_not_called()

    def test_hub_reset_on_connection_error(self):
        x = X(self.app)
        x.hub.reset = Mock(name='hub.reset()')
        x.timeout_then_error(x.connection.drain_events)
        with pytest.raises(socket.error):
            synloop(*x.args)
        x.hub.reset.assert_called_once()

    def test_hub_not_reset_on_graceful_shutdown(self):
        x = X(self.app)
        x.hub.reset = Mock(name='hub.reset()')

        def drain_events(timeout):
            x.blueprint.state = CLOSE
        x.connection.drain_events.side_effect = drain_events
        synloop(*x.args)
        x.hub.reset.assert_not_called()

    def test_hub_reset_with_none_hub(self):
        x = X(self.app)
        x.args[4] = None  # hub is None
        x.timeout_then_error(x.connection.drain_events)
        with pytest.raises(socket.error):
            synloop(*x.args)

    def test_hub_reset_error_is_logged(self):
        x = X(self.app)
        reset_error = RuntimeError('reset failed')
        x.hub.reset = Mock(name='hub.reset()', side_effect=reset_error)
        x.timeout_then_error(x.connection.drain_events)
        with pytest.raises(socket.error):
            synloop(*x.args)
        x.hub.reset.assert_called_once()

    def test_hub_reset_error_logs_exception(self, caplog):
        x = X(self.app)
        reset_error = RuntimeError('reset failed')
        x.hub.reset = Mock(name='hub.reset()', side_effect=reset_error)
        x.timeout_then_error(x.connection.drain_events)
        with pytest.raises(socket.error):
            synloop(*x.args)
        assert 'Error cleaning up after sync event loop' in caplog.text


class test_quick_drain:

    def setup_method(self):
        self.connection = Mock(name='connection')

    def test_drain(self):
        _quick_drain(self.connection, timeout=33.3)
        self.connection.drain_events.assert_called_with(timeout=33.3)

    def test_drain_error(self):
        exc = KeyError()
        exc.errno = 313
        self.connection.drain_events.side_effect = exc
        with pytest.raises(KeyError):
            _quick_drain(self.connection, timeout=33.3)

    def test_drain_error_EAGAIN(self):
        exc = KeyError()
        exc.errno = errno.EAGAIN
        self.connection.drain_events.side_effect = exc
        _quick_drain(self.connection, timeout=33.3)
