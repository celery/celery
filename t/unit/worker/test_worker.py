import os
import socket
import sys
from collections import deque
from datetime import datetime, timedelta
from functools import partial
from queue import Empty
from queue import Queue as FastQueue
from threading import Event
from unittest.mock import Mock, patch

import pytest
from amqp import ChannelError
from kombu import Connection
from kombu.asynchronous import get_event_loop
from kombu.common import QoS, ignore_errors
from kombu.transport.base import Message
from kombu.transport.memory import Transport
from kombu.utils.uuid import uuid

import t.skip
from celery import signals
from celery.apps.worker import safe_say
from celery.bootsteps import CLOSE, RUN, TERMINATE, StartStopStep
from celery.concurrency.base import BasePool
from celery.exceptions import (ImproperlyConfigured, InvalidTaskError, TaskRevokedError, WorkerShutdown,
                               WorkerTerminate)
from celery.platforms import EX_FAILURE
from celery.utils.nodenames import worker_direct
from celery.utils.serialization import pickle
from celery.utils.sysinfo import CpuBudget
from celery.utils.timer2 import Timer
from celery.worker import autoscale, components, consumer, state
from celery.worker import worker as worker_module
from celery.worker.consumer import Consumer
from celery.worker.pidbox import gPidbox
from celery.worker.request import Request
from t.unit.conftest import restore_execv_state


def MockStep(step=None):
    if step is None:
        step = Mock(name='step')
    else:
        step.blueprint = Mock(name='step.blueprint')
    step.blueprint.name = 'MockNS'
    step.name = f'MockStep({id(step)})'
    return step


def mock_event_dispatcher():
    evd = Mock(name='event_dispatcher')
    evd.groups = ['worker']
    evd._outbound_buffer = deque()
    evd.connection.get_heartbeat_interval.return_value = 0
    return evd


def find_step(obj, typ):
    return obj.blueprint.steps[typ.name]


def create_message(channel, **data):
    data.setdefault('id', uuid())
    m = Message(body=pickle.dumps(dict(**data)),
                channel=channel,
                content_type='application/x-python-serialize',
                content_encoding='binary',
                delivery_info={'consumer_tag': 'mock'})
    m.accept = ['application/x-python-serialize']
    return m


class ConsumerCase:

    def create_task_message(self, channel, *args, **kwargs):
        m = self.TaskMessage(*args, **kwargs)
        m.channel = channel
        m.delivery_info = {'consumer_tag': 'mock'}
        return m


class test_Consumer(ConsumerCase):

    def setup_method(self):
        self.buffer = FastQueue()
        self.timer = Timer()

        @self.app.task(shared=False)
        def foo_task(x, y, z):
            return x * y * z
        self.foo_task = foo_task

    def teardown_method(self):
        self.timer.stop()

    def LoopConsumer(self, buffer=None, controller=None, timer=None, app=None,
                     without_mingle=True, without_gossip=True,
                     without_heartbeat=True, **kwargs):
        if controller is None:
            controller = Mock(name='.controller')
        buffer = buffer if buffer is not None else self.buffer.put
        timer = timer if timer is not None else self.timer
        app = app if app is not None else self.app
        c = Consumer(
            buffer,
            timer=timer,
            app=app,
            controller=controller,
            without_mingle=without_mingle,
            without_gossip=without_gossip,
            without_heartbeat=without_heartbeat,
            **kwargs
        )
        c.task_consumer = Mock(name='.task_consumer')
        c.qos = QoS(c.task_consumer.qos, 10)
        c.connection = Mock(name='.connection')
        c.connection.connection_errors = ()
        c.connection.channel_errors = ()
        c.controller = c.app.WorkController()
        c.heart = Mock(name='.heart')
        c.controller.consumer = c
        c.pool = c.controller.pool = Mock(name='.controller.pool')
        c.node = Mock(name='.node')
        c.event_dispatcher = mock_event_dispatcher()
        return c

    def NoopConsumer(self, *args, **kwargs):
        c = self.LoopConsumer(*args, **kwargs)
        c.loop = Mock(name='.loop')
        return c

    def test_info(self):
        c = self.NoopConsumer()
        c.connection.info.return_value = {'foo': 'bar'}
        c.controller.pool.info.return_value = [Mock(), Mock()]
        info = c.controller.stats()
        assert info['prefetch_count'] == 10
        assert info['broker']

    def test_start_when_closed(self):
        c = self.NoopConsumer()
        c.blueprint.state = CLOSE
        c.start()

    def test_connection(self):
        c = self.NoopConsumer()

        c.blueprint.start(c)
        assert isinstance(c.connection, Connection)

        c.blueprint.state = RUN
        c.event_dispatcher = None
        c.blueprint.restart(c)
        assert c.connection

        c.blueprint.state = RUN
        c.shutdown()
        assert c.connection is None
        assert c.task_consumer is None

        c.blueprint.start(c)
        assert isinstance(c.connection, Connection)
        c.blueprint.restart(c)

        c.stop()
        c.shutdown()
        assert c.connection is None
        assert c.task_consumer is None

    def test_close_connection(self):
        c = self.NoopConsumer()
        c.blueprint.state = RUN
        step = find_step(c, consumer.Connection)
        connection = c.connection
        step.shutdown(c)
        connection.close.assert_called()
        assert c.connection is None

    def test_close_connection__heart_shutdown(self):
        c = self.NoopConsumer()
        event_dispatcher = c.event_dispatcher
        heart = c.heart
        c.event_dispatcher.enabled = True
        c.blueprint.state = RUN
        Events = find_step(c, consumer.Events)
        Events.shutdown(c)
        Heart = find_step(c, consumer.Heart)
        Heart.shutdown(c)
        event_dispatcher.disable.assert_called()
        heart.stop.assert_called_with()

    def test_events_start_updates_request_eventers_on_reconnect(self):
        c = self.NoopConsumer()
        events = find_step(c, consumer.Events)
        prev = c.event_dispatcher
        req = Mock(name='request')
        req.eventer = prev
        with patch('celery.worker.consumer.events.reserved_requests', {req}):
            events.start(c)
        assert c.event_dispatcher is not prev
        assert req.eventer is c.event_dispatcher

    @patch('celery.worker.consumer.consumer.warn')
    def test_receive_message_unknown(self, warn):
        c = self.LoopConsumer()
        c.blueprint.state = RUN
        c.steps.pop()
        channel = Mock(name='.channeol')
        m = create_message(channel, unknown={'baz': '!!!'})

        callback = self._get_on_message(c)
        callback(m)
        warn.assert_called()

    @patch('celery.worker.strategy.to_timestamp')
    def test_receive_message_eta_OverflowError(self, to_timestamp):
        to_timestamp.side_effect = OverflowError()
        c = self.LoopConsumer()
        c.blueprint.state = RUN
        c.steps.pop()
        m = self.create_task_message(
            Mock(), self.foo_task.name,
            args=('2, 2'), kwargs={},
            eta=datetime.now().isoformat(),
        )
        c.update_strategies()
        callback = self._get_on_message(c)
        callback(m)
        assert m.acknowledged

    @patch('celery.worker.consumer.consumer.error')
    def test_receive_message_InvalidTaskError(self, error):
        c = self.LoopConsumer()
        c.blueprint.state = RUN
        c.steps.pop()
        m = self.create_task_message(
            Mock(), self.foo_task.name,
            args=(1, 2), kwargs='foobarbaz', id=1)
        c.update_strategies()
        strategy = c.strategies[self.foo_task.name] = Mock(name='strategy')
        strategy.side_effect = InvalidTaskError()

        callback = self._get_on_message(c)
        callback(m)
        error.assert_called()
        assert 'Received invalid task message' in error.call_args[0][0]

    @patch('celery.worker.consumer.consumer.crit')
    def test_on_decode_error(self, crit):
        c = self.LoopConsumer()

        class MockMessage(Mock):
            content_type = 'application/x-msgpack'
            content_encoding = 'binary'
            body = 'foobarbaz'

        message = MockMessage()
        c.on_decode_error(message, KeyError('foo'))
        assert message.ack.call_count
        assert "Can't decode message body" in crit.call_args[0][0]

    def _get_on_message(self, c):
        if c.qos is None:
            c.qos = Mock()
        c.task_consumer = Mock()
        c.event_dispatcher = mock_event_dispatcher()
        c.connection = Mock(name='.connection')
        c.connection.connection_errors = ()
        c.connection.channel_errors = ()
        c.connection.get_heartbeat_interval.return_value = 0
        c.connection.drain_events.side_effect = WorkerShutdown()

        with pytest.raises(WorkerShutdown):
            c.loop(*c.loop_args())
        assert c.task_consumer.on_message
        return c.task_consumer.on_message

    def test_receieve_message(self):
        c = self.LoopConsumer()
        c.blueprint.state = RUN
        m = self.create_task_message(
            Mock(), self.foo_task.name,
            args=[2, 4, 8], kwargs={},
        )
        c.update_strategies()
        callback = self._get_on_message(c)
        callback(m)

        in_bucket = self.buffer.get_nowait()
        assert isinstance(in_bucket, Request)
        assert in_bucket.name == self.foo_task.name
        assert in_bucket.execute() == 2 * 4 * 8
        assert self.timer.empty()

    def test_start_channel_error(self):
        def loop_side_effect():
            yield KeyError('foo')
            yield SyntaxError('bar')

        c = self.NoopConsumer(task_events=False, pool=BasePool())
        c.loop.side_effect = loop_side_effect()
        c.channel_errors = (KeyError,)
        try:
            with pytest.raises(KeyError):
                c.start()
        finally:
            c.timer and c.timer.stop()

    def test_start_connection_error(self):
        def loop_side_effect():
            yield KeyError('foo')
            yield SyntaxError('bar')
        c = self.NoopConsumer(task_events=False, pool=BasePool())
        c.loop.side_effect = loop_side_effect()
        c.pool.num_processes = 2
        c.connection_errors = (KeyError,)
        try:
            with pytest.raises(SyntaxError):
                c.start()
        finally:
            c.timer and c.timer.stop()

    def test_loop_ignores_socket_timeout(self):

        class Connection(self.app.connection_for_read().__class__):
            obj = None

            def drain_events(self, **kwargs):
                self.obj.connection = None
                raise socket.timeout(10)

        c = self.NoopConsumer()
        c.connection = Connection(self.app.conf.broker_url)
        c.connection.obj = c
        c.qos = QoS(c.task_consumer.qos, 10)
        c.loop(*c.loop_args())

    def test_loop_when_socket_error(self):

        class Connection(self.app.connection_for_read().__class__):
            obj = None

            def drain_events(self, **kwargs):
                self.obj.connection = None
                raise OSError('foo')

        c = self.LoopConsumer()
        c.blueprint.state = RUN
        conn = c.connection = Connection(self.app.conf.broker_url)
        c.connection.obj = c
        c.qos = QoS(c.task_consumer.qos, 10)
        with pytest.raises(socket.error):
            c.loop(*c.loop_args())

        c.blueprint.state = CLOSE
        c.connection = conn
        c.loop(*c.loop_args())

    def test_loop(self):

        class Connection(self.app.connection_for_read().__class__):
            obj = None

            def drain_events(self, **kwargs):
                self.obj.connection = None

            @property
            def supports_heartbeats(self):
                return False

        c = self.LoopConsumer()
        c.blueprint.state = RUN
        c.connection = Connection(self.app.conf.broker_url)
        c.connection.obj = c
        c.connection.get_heartbeat_interval = Mock(return_value=None)
        c.qos = QoS(c.task_consumer.qos, 10)

        c.loop(*c.loop_args())
        c.loop(*c.loop_args())
        assert c.task_consumer.consume.call_count
        c.task_consumer.qos.assert_called_with(prefetch_count=10)
        assert c.qos.value == 10
        c.qos.decrement_eventually()
        assert c.qos.value == 9
        c.qos.update()
        assert c.qos.value == 9
        c.task_consumer.qos.assert_called_with(prefetch_count=9)

    def test_ignore_errors(self):
        c = self.NoopConsumer()
        c.connection_errors = (AttributeError, KeyError,)
        c.channel_errors = (SyntaxError,)
        ignore_errors(c, Mock(side_effect=AttributeError('foo')))
        ignore_errors(c, Mock(side_effect=KeyError('foo')))
        ignore_errors(c, Mock(side_effect=SyntaxError('foo')))
        with pytest.raises(IndexError):
            ignore_errors(c, Mock(side_effect=IndexError('foo')))

    def test_apply_eta_task(self):
        c = self.NoopConsumer()
        c.qos = QoS(None, 10)
        task = Mock(name='task', id='1234213')
        qos = c.qos.value
        c.apply_eta_task(task)
        assert task in state.reserved_requests
        assert c.qos.value == qos - 1
        assert self.buffer.get_nowait() is task

    def test_receieve_message_eta_isoformat(self):
        c = self.LoopConsumer()
        c.blueprint.state = RUN
        c.steps.pop()
        m = self.create_task_message(
            Mock(), self.foo_task.name,
            eta=(datetime.now() + timedelta(days=1)).isoformat(),
            args=[2, 4, 8], kwargs={},
        )

        c.qos = QoS(c.task_consumer.qos, 1)
        current_pcount = c.qos.value
        c.event_dispatcher.enabled = False
        c.update_strategies()
        callback = self._get_on_message(c)
        callback(m)
        c.timer.stop()
        c.timer.join(1)

        items = [entry[2] for entry in self.timer.queue]
        found = 0
        for item in items:
            if item.args[0].name == self.foo_task.name:
                found = True
        assert found
        assert c.qos.value > current_pcount
        c.timer.stop()

    def test_pidbox_callback(self):
        c = self.NoopConsumer()
        con = find_step(c, consumer.Control).box
        con.node = Mock()
        con.reset = Mock()

        con.on_message('foo', 'bar')
        con.node.handle_message.assert_called_with('foo', 'bar')

        con.node = Mock()
        con.node.handle_message.side_effect = KeyError('foo')
        con.on_message('foo', 'bar')
        con.node.handle_message.assert_called_with('foo', 'bar')

        con.node = Mock()
        con.node.handle_message.side_effect = ValueError('foo')
        con.on_message('foo', 'bar')
        con.node.handle_message.assert_called_with('foo', 'bar')
        con.reset.assert_called()

    def test_revoke(self):
        c = self.LoopConsumer()
        c.blueprint.state = RUN
        c.steps.pop()
        channel = Mock(name='channel')
        id = uuid()
        t = self.create_task_message(
            channel, self.foo_task.name,
            args=[2, 4, 8], kwargs={}, id=id,
        )

        state.revoked.add(id)

        callback = self._get_on_message(c)
        callback(t)
        assert self.buffer.empty()

    def test_receieve_message_not_registered(self):
        c = self.LoopConsumer()
        c.blueprint.state = RUN
        c.steps.pop()
        channel = Mock(name='channel')
        m = self.create_task_message(
            channel, 'x.X.31x', args=[2, 4, 8], kwargs={},
        )

        callback = self._get_on_message(c)
        assert not callback(m)
        with pytest.raises(Empty):
            self.buffer.get_nowait()
        assert self.timer.empty()

    @patch('celery.worker.consumer.consumer.warn')
    @patch('celery.worker.consumer.consumer.logger')
    def test_receieve_message_ack_raises(self, logger, warn):
        c = self.LoopConsumer()
        c.blueprint.state = RUN
        channel = Mock(name='channel')
        m = self.create_task_message(
            channel, self.foo_task.name,
            args=[2, 4, 8], kwargs={},
        )
        m.headers = None

        c.update_strategies()
        c.connection_errors = (socket.error,)
        m.reject = Mock()
        m.reject.side_effect = socket.error('foo')
        callback = self._get_on_message(c)
        assert not callback(m)
        warn.assert_called()
        with pytest.raises(Empty):
            self.buffer.get_nowait()
        assert self.timer.empty()
        m.reject_log_error.assert_called_with(logger, c.connection_errors)

    def test_receive_message_eta(self):
        if os.environ.get('C_DEBUG_TEST'):
            pp = partial(print, file=sys.__stderr__)
        else:
            def pp(*args, **kwargs):
                pass
        pp('TEST RECEIVE MESSAGE ETA')
        pp('+CREATE MYKOMBUCONSUMER')
        c = self.LoopConsumer()
        pp('-CREATE MYKOMBUCONSUMER')
        c.steps.pop()
        channel = Mock(name='channel')
        pp('+ CREATE MESSAGE')
        m = self.create_task_message(
            channel, self.foo_task.name,
            args=[2, 4, 8], kwargs={},
            eta=(datetime.now() + timedelta(days=1)).isoformat(),
        )
        pp('- CREATE MESSAGE')

        try:
            pp('+ BLUEPRINT START 1')
            c.blueprint.start(c)
            pp('- BLUEPRINT START 1')
            p = c.app.conf.broker_connection_retry
            c.app.conf.broker_connection_retry = False
            pp('+ BLUEPRINT START 2')
            c.blueprint.start(c)
            pp('- BLUEPRINT START 2')
            c.app.conf.broker_connection_retry = p
            pp('+ BLUEPRINT RESTART')
            c.blueprint.restart(c)
            pp('- BLUEPRINT RESTART')
            pp('+ GET ON MESSAGE')
            callback = self._get_on_message(c)
            pp('- GET ON MESSAGE')
            pp('+ CALLBACK')
            callback(m)
            pp('- CALLBACK')
        finally:
            pp('+ STOP TIMER')
            c.timer.stop()
            pp('- STOP TIMER')
            try:
                pp('+ JOIN TIMER')
                c.timer.join()
                pp('- JOIN TIMER')
            except RuntimeError:
                pass

        in_hold = c.timer.queue[0]
        assert len(in_hold) == 3
        eta, priority, entry = in_hold
        task = entry.args[0]
        assert isinstance(task, Request)
        assert task.name == self.foo_task.name
        assert task.execute() == 2 * 4 * 8
        with pytest.raises(Empty):
            self.buffer.get_nowait()

    def test_reset_pidbox_node(self):
        c = self.NoopConsumer()
        con = find_step(c, consumer.Control).box
        con.node = Mock()
        chan = con.node.channel = Mock()
        chan.close.side_effect = socket.error('foo')
        c.connection_errors = (socket.error,)
        con.reset()
        chan.close.assert_called_with()

    def test_reset_pidbox_node_green(self):
        c = self.NoopConsumer(pool=Mock(is_green=True))
        con = find_step(c, consumer.Control)
        assert isinstance(con.box, gPidbox)
        con.start(c)
        c.pool.spawn_n.assert_called_with(con.box.loop, c)

    def test_green_pidbox_node(self):
        pool = Mock()
        pool.is_green = True
        c = self.NoopConsumer(pool=Mock(is_green=True))
        controller = find_step(c, consumer.Control)

        class BConsumer(Mock):

            def __enter__(self):
                self.consume()
                return self

            def __exit__(self, *exc_info):
                self.cancel()

        controller.box.node.listen = BConsumer()
        connections = []

        class Connection:
            calls = 0

            def __init__(self, obj):
                connections.append(self)
                self.obj = obj
                self.default_channel = self.channel()
                self.closed = False

            def __enter__(self):
                return self

            def __exit__(self, *exc_info):
                self.close()

            def channel(self):
                return Mock()

            def as_uri(self):
                return 'dummy://'

            def drain_events(self, **kwargs):
                if not self.calls:
                    self.calls += 1
                    raise socket.timeout()
                self.obj.connection = None
                controller.box._node_shutdown.set()

            def close(self):
                self.closed = True

        c.connection_for_read = lambda: Connection(obj=c)
        controller = find_step(c, consumer.Control)
        controller.box.loop(c)

        controller.box.node.listen.assert_called()
        assert controller.box.consumer
        controller.box.consumer.consume.assert_called_with()

        assert c.connection is None
        assert connections[0].closed

    @patch('kombu.connection.Connection._establish_connection')
    @patch('kombu.utils.functional.sleep')
    def test_connect_errback(self, sleep, connect):
        def connect_side_effect():
            yield Mock()
            while True:
                yield ChannelError('error')

        c = self.NoopConsumer()
        Transport.connection_errors = (ChannelError,)
        connect.side_effect = connect_side_effect()
        c.connect()
        connect.assert_called_with()

    def test_stop_pidbox_node(self):
        c = self.NoopConsumer()
        cont = find_step(c, consumer.Control)
        cont._node_stopped = Event()
        cont._node_shutdown = Event()
        cont._node_stopped.set()
        cont.stop(c)

    def test_start__loop(self):

        class _QoS:
            prev = 3
            value = 4

            def update(self):
                self.prev = self.value

        init_callback = Mock(name='init_callback')
        c = self.NoopConsumer(init_callback=init_callback)
        c.qos = _QoS()
        c.connection = Connection(self.app.conf.broker_url)
        c.connection.get_heartbeat_interval = Mock(return_value=None)
        c.iterations = 0

        def raises_KeyError(*args, **kwargs):
            c.iterations += 1
            if c.qos.prev != c.qos.value:
                c.qos.update()
            if c.iterations >= 2:
                raise KeyError('foo')

        c.loop = raises_KeyError
        with pytest.raises(KeyError):
            c.start()
        assert c.iterations == 2
        assert c.qos.prev == c.qos.value

        init_callback.reset_mock()
        c = self.NoopConsumer(task_events=False, init_callback=init_callback)
        c.qos = _QoS()
        c.connection = Connection(self.app.conf.broker_url)
        c.connection.get_heartbeat_interval = Mock(return_value=None)
        c.loop = Mock(side_effect=socket.error('foo'))
        with pytest.raises(socket.error):
            c.start()
        c.loop.assert_called()

    def test_reset_connection_with_no_node(self):
        c = self.NoopConsumer()
        c.steps.pop()
        c.blueprint.start(c)


class test_WorkController(ConsumerCase):

    def setup_method(self):
        self.worker = self.create_worker()
        self._logger = worker_module.logger
        self._comp_logger = components.logger
        self.logger = worker_module.logger = Mock()
        self.comp_logger = components.logger = Mock()

        @self.app.task(shared=False)
        def foo_task(x, y, z):
            return x * y * z
        self.foo_task = foo_task

    def teardown_method(self):
        worker_module.logger = self._logger
        components.logger = self._comp_logger

    def create_worker(self, **kw):
        worker = self.app.WorkController(concurrency=1, loglevel=0, **kw)
        worker.blueprint.shutdown_complete.set()
        return worker

    def test_on_consumer_ready(self):
        self.worker.on_consumer_ready(Mock())

    def test_pool_start_method_default(self):
        assert self.worker.pool_start_method == 'fork'

    def test_pool_start_method_spawn(self):
        worker = self.create_worker(pool_start_method='spawn')
        assert worker.pool_start_method == 'spawn'

    def test_pool_start_method_invalid(self):
        with pytest.raises(ImproperlyConfigured):
            self.create_worker(pool_start_method='invalid')

    def test_forkserver_start_method_reaches_the_pool(self):
        with patch.object(worker_module, 'get_all_start_methods', return_value=['forkserver']), \
                patch.object(worker_module.sys, 'platform', 'linux'):
            self.app.conf.worker_pool_start_method = 'forkserver'
            self.app.conf.worker_forkserver_preload = ['app.tasks']
            worker = self.create_worker()
        assert worker.pool.start_method == 'forkserver'
        assert worker.pool.forkserver_preload == ['app.tasks']

    @pytest.mark.parametrize('platform, methods', [
        ('win32', ['spawn']),
        ('linux', ['fork', 'spawn']),
    ])
    def test_forkserver_unavailable(self, platform, methods):
        with patch.object(worker_module, 'get_all_start_methods', return_value=methods), \
                patch.object(worker_module.sys, 'platform', platform), \
                pytest.raises(ImproperlyConfigured, match='unavailable on this platform'):
            self.create_worker(pool_start_method='forkserver')

    @pytest.mark.parametrize('preload', ['app.tasks', [42], ['']])
    def test_forkserver_preload_invalid(self, preload):
        with pytest.raises(ImproperlyConfigured, match='must be a list of module names'):
            self.create_worker(forkserver_preload=preload)

    @pytest.mark.parametrize('method', ['fork', 'spawn'])
    def test_forkserver_preload_requires_forkserver(self, method):
        with pytest.raises(ImproperlyConfigured, match='requires'):
            self.create_worker(pool_start_method=method, forkserver_preload=['app.tasks'])

    def test_setup_queues_worker_direct(self):
        self.app.conf.worker_direct = True
        self.app.amqp.__dict__['queues'] = Mock()
        self.worker.setup_queues({})
        self.app.amqp.queues.select_add.assert_called_with(
            worker_direct(self.worker.hostname),
        )

    def test_setup_queues__missing_queue(self):
        self.app.amqp.queues.select = Mock(name='select')
        self.app.amqp.queues.deselect = Mock(name='deselect')
        self.app.amqp.queues.select.side_effect = KeyError()
        self.app.amqp.queues.deselect.side_effect = KeyError()
        with pytest.raises(ImproperlyConfigured):
            self.worker.setup_queues('x,y', exclude='foo,bar')
        self.app.amqp.queues.select = Mock(name='select')
        with pytest.raises(ImproperlyConfigured):
            self.worker.setup_queues('x,y', exclude='foo,bar')

    def test_send_worker_shutdown(self):
        with patch('celery.signals.worker_shutdown') as ws:
            self.worker._send_worker_shutdown()
            ws.send.assert_called_with(sender=self.worker)

    @pytest.mark.skip('TODO: unstable test')
    def test_process_shutdown_on_worker_shutdown(self):
        from celery.concurrency.asynpool import Worker
        from celery.concurrency.prefork import process_destructor
        with patch('celery.signals.worker_process_shutdown') as ws:
            with patch('os._exit') as _exit:
                worker = Worker(None, None, on_exit=process_destructor)
                worker._do_exit(22, 3.1415926)
                ws.send.assert_called_with(
                    sender=None, pid=22, exitcode=3.1415926,
                )
                _exit.assert_called_with(3.1415926)

    def test_process_task_revoked_release_semaphore(self):
        self.worker._quick_release = Mock()
        req = Mock()
        req.execute_using_pool.side_effect = TaskRevokedError
        self.worker._process_task(req)
        self.worker._quick_release.assert_called_with()

        delattr(self.worker, '_quick_release')
        self.worker._process_task(req)

    def test_shutdown_no_blueprint(self):
        self.worker.blueprint = None
        self.worker._shutdown()

    def test_warm_shutdown_does_not_cap_the_broker_socket(self):
        # A warm shutdown runs against a healthy broker and still has acks to
        # flush.  Capping those writes would turn a slow broker into lost acks
        # and redelivered - so twice-executed - tasks, which is worse than the
        # hang it would prevent.  Bounding belongs in on_cold_shutdown, where
        # the caller has already asked to stop now.
        sock, peer = socket.socketpair()
        try:
            sock.settimeout(None)
            connection = Mock(name='connection')
            connection.transport.channels = None
            connection._connection._transport.sock = sock
            self.worker.consumer = Mock(name='consumer')
            self.worker.consumer.connection = connection

            seen = {}
            self.worker.blueprint = Mock(name='blueprint')
            self.worker.blueprint.stop.side_effect = (
                lambda *a, **kw: seen.update(timeout=sock.gettimeout()))

            self.worker._shutdown()

            assert seen['timeout'] is None, (
                'warm shutdown must leave the broker socket unbounded so '
                'in-flight acks can still be flushed'
            )
        finally:
            sock.close()
            peer.close()

    def test_cold_shutdown_bounds_open_broker_sockets(self):
        # Issue 975 has an earlier entry point than _shutdown(): the cold
        # shutdown handler cancels the task consumer itself, and for amqp that
        # is a basic_cancel which waits for a reply.  Reaching it means
        # _shutdown() never runs, so the bound has to be applied here too.
        from celery.apps.worker import on_cold_shutdown
        # Import the module the same way on_cold_shutdown does, so the flags
        # restored below are the ones it actually mutates.
        from celery.worker import state as worker_state

        sock, peer = socket.socketpair()
        # on_cold_shutdown sets the global shutdown flags; leaving them set
        # trips the sanity_no_shutdown_flags_set fixture for every test that
        # runs after this one.
        prev_flags = (worker_state.should_stop, worker_state.should_terminate)
        try:
            sock.settimeout(None)

            connection = Mock(name='connection')
            connection.transport.channels = None
            connection._connection._transport.sock = sock

            worker = Mock(name='worker')
            worker.consumer.connection = connection
            seen = {}
            worker.consumer.task_consumer.cancel.side_effect = (
                lambda *a, **kw: seen.update(timeout=sock.gettimeout()))

            with patch('celery.apps.worker.install_worker_term_hard_handler'), \
                    patch('celery.apps.worker.safe_say'):
                on_cold_shutdown(worker)

            assert seen['timeout'] == worker_module.SHUTDOWN_SOCKET_TIMEOUT
        finally:
            worker_state.should_stop, worker_state.should_terminate = prev_flags
            sock.close()
            peer.close()

    def test_cold_shutdown_survives_cancel_timeout(self):
        # With the socket bounded, cancel() raises on a silent peer instead
        # of hanging.  The handler must still cancel active requests and set
        # the terminate flag, or the worker never shuts down.
        from celery.apps.worker import on_cold_shutdown
        from celery.worker import state as worker_state

        prev_flags = (worker_state.should_stop, worker_state.should_terminate)
        try:
            worker = Mock(name='worker')
            worker.consumer.connection = None
            worker.consumer.connection_errors = (OSError,)
            worker.consumer.channel_errors = ()
            worker.consumer.task_consumer.cancel.side_effect = (
                socket.timeout('timed out'))

            with patch('celery.apps.worker.install_worker_term_hard_handler'), \
                    patch('celery.apps.worker.safe_say'):
                on_cold_shutdown(worker)

            worker.consumer.cancel_active_requests.assert_called_once_with()
            assert worker_state.should_terminate is True
        finally:
            worker_state.should_stop, worker_state.should_terminate = prev_flags

    def test_terminate_without_consumer(self):
        # terminate() must tolerate a worker whose consumer was never
        # created, as signal_consumer_close() already does.
        self.worker.__dict__.pop('consumer', None)
        self.worker.blueprint = Mock(name='blueprint')
        self.worker.blueprint.state = RUN
        self.worker.terminate()
        self.worker.blueprint.stop.assert_called_once()

    def test_terminate_sends_worker_shutdown(self):
        # Issue 11092: a cold shutdown (SIGQUIT) never sent worker_shutdown,
        # so handlers that flush metrics or close connections there never ran.
        with patch('celery.signals.worker_shutdown') as ws:
            self.worker.blueprint = Mock(name='blueprint')
            self.worker.blueprint.state = RUN
            self.worker.terminate()
            ws.send.assert_called_once_with(sender=self.worker)

    def test_terminate_sends_worker_shutdown_once(self):
        # terminate() is a no-op once the blueprint is already terminating,
        # so a second cold shutdown must not re-fire the signal.
        with patch('celery.signals.worker_shutdown') as ws:
            self.worker.blueprint = Mock(name='blueprint')
            self.worker.blueprint.state = RUN
            self.worker.terminate()
            self.worker.blueprint.state = TERMINATE
            self.worker.terminate()
            ws.send.assert_called_once_with(sender=self.worker)

    def test_stop_then_terminate_sends_worker_shutdown_once(self):
        # A warm stop() leaves the blueprint in TERMINATE, so a later
        # terminate() must not re-fire the signal.  This guards against a
        # future Blueprint.stop() change that stops setting the state.
        with patch('celery.signals.worker_shutdown') as ws:
            self.worker.blueprint = Mock(name='blueprint')
            self.worker.blueprint.state = RUN

            def stop(*args, **kwargs):
                self.worker.blueprint.state = TERMINATE
            self.worker.blueprint.stop.side_effect = stop

            self.worker.stop()
            self.worker.terminate()
            ws.send.assert_called_once_with(sender=self.worker)

    def test_terminate_sends_worker_shutdown_after_the_teardown(self):
        # As stop() does: a handler runs once the pool and consumer are down.
        calls = []
        self.worker.blueprint = Mock(name='blueprint')
        self.worker.blueprint.state = RUN
        with patch.object(self.worker, '_shutdown',
                          side_effect=lambda **kw: calls.append('teardown')), \
                patch('celery.signals.worker_shutdown') as ws:
            ws.send.side_effect = lambda **kw: calls.append('worker_shutdown')
            self.worker.terminate()
        assert calls == ['teardown', 'worker_shutdown']

    def test_terminate_in_sighandler_sends_worker_shutdown(self):
        # A pool that is not signal safe is not torn down from a signal
        # handler.  The signal is still sent, as stop() sends it.
        self.worker.blueprint = Mock(name='blueprint')
        self.worker.blueprint.state = RUN
        self.worker.pool = Mock(name='pool', signal_safe=False)
        with patch.object(self.worker, '_shutdown') as shutdown, \
                patch('celery.signals.worker_shutdown') as ws:
            self.worker.terminate(in_sighandler=True)
        shutdown.assert_not_called()
        ws.send.assert_called_once_with(sender=self.worker)

    @pytest.mark.parametrize('calls', [
        ('stop',), ('terminate',),
        ('stop', 'stop'), ('stop', 'terminate'),
        ('terminate', 'terminate'), ('terminate', 'stop'),
        ('stop', 'terminate', 'stop'), ('terminate', 'stop', 'terminate'),
    ])
    def test_worker_shutdown_is_sent_once_for_any_order_of_stops(self, calls):
        # Whatever order the warm and cold paths run in, with the blueprint
        # moving to TERMINATE as the real one does.
        self.worker.blueprint = Mock(name='blueprint')
        self.worker.blueprint.state = RUN

        def teardown(*args, **kwargs):
            self.worker.blueprint.state = TERMINATE
        self.worker.blueprint.stop.side_effect = teardown

        with patch('celery.signals.worker_shutdown') as ws:
            for call in calls:
                getattr(self.worker, call)()
        ws.send.assert_called_once_with(sender=self.worker)

    def test_terminate_bounds_open_broker_sockets(self):
        # Cold paths that never run on_cold_shutdown (WorkerTerminate raised
        # by the consumer, embedded callers) all land in terminate().
        sock, peer = socket.socketpair()
        try:
            sock.settimeout(None)
            connection = Mock(name='connection')
            connection.transport.channels = None
            connection._connection._transport.sock = sock
            self.worker.consumer = Mock(name='consumer')
            self.worker.consumer.connection = connection

            seen = {}
            self.worker.blueprint = Mock(name='blueprint')
            self.worker.blueprint.state = RUN
            self.worker.blueprint.stop.side_effect = (
                lambda *a, **kw: seen.update(timeout=sock.gettimeout()))

            self.worker.terminate()

            assert seen['timeout'] == worker_module.SHUTDOWN_SOCKET_TIMEOUT
        finally:
            sock.close()
            peer.close()

    def test_shutdown_without_consumer_connection(self):
        # Shutdown can run before the consumer ever connected.
        self.worker.consumer = None
        self.worker.blueprint = Mock(name='blueprint')
        self.worker._shutdown()
        self.worker.blueprint.stop.assert_called_once()

    @patch('celery.worker.worker.create_pidlock')
    def test_use_pidfile(self, create_pidlock):
        create_pidlock.return_value = Mock()
        worker = self.create_worker(pidfile='pidfilelockfilepid')
        worker.steps = []
        worker.start()
        create_pidlock.assert_called()
        worker.stop()
        worker.pidlock.release.assert_called()

    def test_attrs(self):
        worker = self.worker
        assert worker.timer is not None
        assert isinstance(worker.timer, Timer)
        assert worker.pool is not None
        assert worker.consumer is not None
        assert worker.steps

    def test_with_embedded_beat(self):
        worker = self.app.WorkController(concurrency=1, loglevel=0, beat=True)
        assert worker.beat
        assert worker.beat in [w.obj for w in worker.steps]

    def test_with_autoscaler(self):
        worker = self.create_worker(
            autoscale=[10, 3], send_events=False,
            timer_cls='celery.utils.timer2.Timer',
        )
        assert worker.autoscaler

    def test_concurrency_explicit_int_unchanged(self):
        worker = self.app.WorkController(
            concurrency=4, pool_cls='prefork', loglevel=0,
        )
        assert worker.concurrency == 4

    def test_concurrency_string_int_is_coerced(self):
        # Env vars and direct ``app.conf.worker_concurrency = "4"`` set
        # the value as a string; worker.setup_instance must coerce it.
        worker = self.app.WorkController(
            concurrency='4', pool_cls='prefork', loglevel=0,
        )
        assert worker.concurrency == 4

    def test_concurrency_string_garbage_falls_back_to_cpu_count(self):
        # Invalid strings are treated as unset and fall through to cpu_count,
        # with a warning so the operator sees their config was rejected.
        # self.logger is worker_module.logger, mocked in setup_method.
        with patch('celery.worker.worker.cpu_count', return_value=7):
            worker = self.app.WorkController(
                concurrency='not-a-number',
                pool_cls='prefork',
                loglevel=0,
            )
        assert worker.concurrency == 7
        # The message is deferred to on_start() because setup_instance()
        # runs before logging is configured.
        worker.on_start()
        warning_calls = [
            call for call in self.logger.warning.call_args_list
            if any('not-a-number' in str(a) for a in call.args)
        ]
        assert warning_calls, (
            f"expected warning mentioning 'not-a-number'; "
            f"got: {self.logger.warning.call_args_list}"
        )

    @patch('celery.worker.worker.cpu_budget')
    def test_concurrency_auto_resolution_logged_on_start(
        self, mock_budget,
    ):
        # setup_instance() runs before logging handlers exist, so the
        # resolution message must be deferred to on_start() or it is
        # silently dropped in a real worker (caught by the smoke tests).
        mock_budget.return_value = CpuBudget(2, 8, 2.0)
        worker = self.app.WorkController(
            concurrency='auto', pool_cls='prefork', loglevel=0,
        )
        assert not self.logger.info.called
        assert worker._pending_concurrency_log is not None
        worker.on_start()
        info_calls = [
            call for call in self.logger.info.call_args_list
            if "worker_concurrency='auto' resolved to" in str(call.args)
        ]
        assert info_calls
        assert worker._pending_concurrency_log is None

    @patch('celery.worker.worker.cpu_budget')
    def test_concurrency_auto_prefork_caps_to_cgroup(
        self, mock_budget,
    ):
        mock_budget.return_value = CpuBudget(2, 8, 2.0)
        worker = self.app.WorkController(
            concurrency='auto', pool_cls='prefork', loglevel=0,
        )
        mock_budget.assert_called_once_with(use_cgroup_quota=True)
        assert worker.concurrency == 2

    @patch('celery.worker.worker.cpu_budget')
    def test_concurrency_auto_solo_no_cap(self, mock_budget):
        # solo.TaskPool hard-codes ``limit = 1``; ``concurrency`` only feeds
        # prefetch there, so the cgroup quota is not consulted.
        mock_budget.return_value = CpuBudget(8, 8, None)
        worker = self.app.WorkController(
            concurrency='auto', pool_cls='solo', loglevel=0,
        )
        mock_budget.assert_called_once_with(use_cgroup_quota=False)
        assert worker.concurrency == 8
        worker.on_start()
        assert any(
            "only sizes the prefork pool" in call.args[0]
            and 'solo' in call.args
            for call in self.logger.info.call_args_list
        )

    @patch('celery.worker.worker.cpu_budget')
    def test_concurrency_auto_prefork_subclass_caps_to_cgroup(
        self, mock_budget,
    ):
        # Classification is by ``issubclass``, so a user subclass living in
        # an arbitrary module is still treated as CPU-bound.
        from celery.concurrency.prefork import TaskPool as PreforkPool

        class MyPool(PreforkPool):
            pass
        MyPool.__module__ = 'myproj.pools'

        mock_budget.return_value = CpuBudget(2, 8, 2.0)
        worker = self.app.WorkController(
            concurrency='auto', pool_cls=MyPool, loglevel=0,
        )
        mock_budget.assert_called_once_with(use_cgroup_quota=True)
        assert worker.concurrency == 2
        assert worker.pool_cls is MyPool
        assert worker._pending_concurrency_log[2][1].startswith('myproj.pools:')

    @patch('celery.worker.worker.cpu_budget')
    def test_concurrency_auto_no_quota_logged(self, mock_budget):
        # No cgroup quota anywhere in the chain: the INFO line says so
        # instead of silently reporting the host count.
        mock_budget.return_value = CpuBudget(8, 8, None)
        worker = self.app.WorkController(
            concurrency='auto', pool_cls='prefork', loglevel=0,
        )
        assert worker.concurrency == 8
        worker.on_start()
        assert any(
            'no cgroup cpu quota found' in str(call.args)
            for call in self.logger.info.call_args_list
        )

    @patch('celery.worker.worker.cpu_budget')
    def test_concurrency_auto_resolved_after_worker_init(self, mock_budget):
        # worker_init handlers may monkey-patch (gevent/eventlet), so the pool
        # class must not be imported before the signal is sent.
        mock_budget.return_value = CpuBudget(2, 8, 2.0)
        from celery.concurrency.prefork import TaskPool as PreforkPool
        seen = []

        def on_worker_init(sender, **kwargs):
            seen.append((sender.pool_cls, sender.concurrency))

        signals.worker_init.connect(on_worker_init, weak=False)
        try:
            with patch(
                'celery.worker.worker._concurrency.get_implementation',
                wraps=worker_module._concurrency.get_implementation,
            ) as gi:
                worker = self.app.WorkController(
                    concurrency='auto', pool_cls='prefork', loglevel=0,
                )
        finally:
            signals.worker_init.disconnect(on_worker_init)
        assert seen == [('prefork', 'auto')]
        gi.assert_called_once_with('prefork')
        assert worker.pool_cls is PreforkPool
        assert worker.concurrency == 2

    @patch('celery.worker.worker.cpu_budget')
    def test_concurrency_auto_gevent_no_cap(self, mock_budget):
        # gevent is an optional extra; skip if not installed in this env.
        pytest.importorskip('gevent')
        mock_budget.return_value = CpuBudget(8, 8, None)
        worker = self.app.WorkController(
            concurrency='auto', pool_cls='gevent', loglevel=0,
        )
        mock_budget.assert_called_once_with(use_cgroup_quota=False)
        assert worker.concurrency == 8

    @patch('celery.worker.worker.cpu_budget')
    def test_concurrency_auto_eventlet_no_cap(self, mock_budget):
        # eventlet is an optional extra; skip if not installed in this env.
        pytest.importorskip('eventlet')
        mock_budget.return_value = CpuBudget(8, 8, None)
        worker = self.app.WorkController(
            concurrency='auto', pool_cls='eventlet', loglevel=0,
        )
        mock_budget.assert_called_once_with(use_cgroup_quota=False)
        assert worker.concurrency == 8

    @patch('celery.worker.worker.cpu_budget')
    def test_concurrency_auto_threads_no_cap(self, mock_budget):
        mock_budget.return_value = CpuBudget(8, 8, None)
        worker = self.app.WorkController(
            concurrency='auto', pool_cls='threads', loglevel=0,
        )
        mock_budget.assert_called_once_with(use_cgroup_quota=False)
        assert worker.concurrency == 8

    @patch('celery.worker.worker.cpu_budget')
    def test_concurrency_auto_case_insensitive(self, mock_budget):
        mock_budget.return_value = CpuBudget(2, 8, 2.0)
        worker = self.app.WorkController(
            concurrency='AUTO', pool_cls='prefork', loglevel=0,
        )
        mock_budget.assert_called_once_with(use_cgroup_quota=True)
        assert worker.concurrency == 2

    @patch('celery.worker.worker.cpu_budget')
    def test_concurrency_auto_processes_alias_caps_to_cgroup(
        self, mock_budget,
    ):
        # ``processes`` is the legacy alias for prefork; treat as CPU-bound.
        mock_budget.return_value = CpuBudget(2, 8, 2.0)
        worker = self.app.WorkController(
            concurrency='auto', pool_cls='processes', loglevel=0,
        )
        mock_budget.assert_called_once_with(use_cgroup_quota=True)
        assert worker.concurrency == 2

    @patch('celery.worker.worker.cpu_budget')
    def test_concurrency_auto_dotted_import_path_caps_to_cgroup(
        self, mock_budget,
    ):
        # Celery docs use the dotted-path form for custom pool registration:
        # ``worker_pool = 'celery.concurrency.prefork:TaskPool'``.
        # It resolves to the prefork class, so ``auto`` must cap to cgroup.
        mock_budget.return_value = CpuBudget(2, 8, 2.0)
        worker = self.app.WorkController(
            concurrency='auto',
            pool_cls='celery.concurrency.prefork:TaskPool',
            loglevel=0,
        )
        mock_budget.assert_called_once_with(use_cgroup_quota=True)
        assert worker.concurrency == 2

    @patch('celery.worker.worker.cpu_budget')
    def test_concurrency_auto_class_object_caps_to_cgroup(
        self, mock_budget,
    ):
        # If a caller passes the resolved class directly (instead of a name),
        # branching must still recognize it as CPU-bound.
        from celery.concurrency.prefork import TaskPool as PreforkPool
        mock_budget.return_value = CpuBudget(2, 8, 2.0)
        worker = self.app.WorkController(
            concurrency='auto', pool_cls=PreforkPool, loglevel=0,
        )
        mock_budget.assert_called_once_with(use_cgroup_quota=True)
        assert worker.concurrency == 2
        # The CLI passes a class; the log must still name the alias.
        assert worker._pending_concurrency_log[2][1] == 'prefork'

    @patch('celery.worker.worker.cpu_budget')
    def test_concurrency_auto_cli_overrides_config(self, mock_budget):
        # The explicit ``concurrency`` arg (CLI ``-c``) wins over
        # ``worker_concurrency`` in config via ``either``; ``auto`` rides
        # through that precedence like any other value.
        mock_budget.return_value = CpuBudget(2, 8, 2.0)
        self.app.conf.worker_concurrency = 4
        worker = self.app.WorkController(
            concurrency='auto', pool_cls='prefork', loglevel=0,
        )
        mock_budget.assert_called_once_with(use_cgroup_quota=True)
        assert worker.concurrency == 2  # auto-resolved, not the config 4

    @patch('celery.worker.worker.cpu_budget')
    def test_concurrency_auto_from_config(self, mock_budget):
        # ``worker_concurrency = "auto"`` set in config (no CLI override)
        # resolves the same way.
        mock_budget.return_value = CpuBudget(2, 8, 2.0)
        self.app.conf.worker_concurrency = 'auto'
        worker = self.app.WorkController(pool_cls='prefork', loglevel=0)
        mock_budget.assert_called_once_with(use_cgroup_quota=True)
        assert worker.concurrency == 2

    @patch('celery.worker.worker.cpu_budget')
    def test_concurrency_int_cli_overrides_config_auto(self, mock_budget):
        # The reverse: an explicit integer on the CLI wins over
        # ``worker_concurrency = "auto"`` in config, and the cgroup read is
        # never attempted.
        self.app.conf.worker_concurrency = 'auto'
        worker = self.app.WorkController(
            concurrency=8, pool_cls='prefork', loglevel=0,
        )
        mock_budget.assert_not_called()
        assert worker.concurrency == 8

    @patch('celery.worker.worker.cpu_budget')
    def test_concurrency_auto_with_autoscale(self, mock_budget):
        # ``auto`` resolves without crashing when ``--autoscale`` is also
        # given; the autoscale bounds take over sizing (max/min), while the
        # resolved value is what min falls back to when autoscale is absent.
        mock_budget.return_value = CpuBudget(2, 8, 2.0)
        worker = self.app.WorkController(
            concurrency='auto', autoscale=[10, 3], pool_cls='prefork',
            loglevel=0,
        )
        assert worker.concurrency == 2
        assert worker.max_concurrency == 10
        assert worker.min_concurrency == 3

    @t.skip.if_win32
    @pytest.mark.sleepdeprived_patched_module(autoscale)
    def test_with_autoscaler_file_descriptor_safety(self, sleepdeprived):
        # Given: a test celery worker instance with auto scaling
        worker = self.create_worker(
            autoscale=[10, 5], use_eventloop=True,
            timer_cls='celery.utils.timer2.Timer',
            threads=False,
        )
        # Given: This test requires a QoS defined on the worker consumer
        worker.consumer.qos = qos = QoS(lambda prefetch_count: prefetch_count, 2)
        qos.update()

        # Given: We have started the worker pool
        worker.pool.start()

        # Then: the worker pool is the same as the autoscaler pool
        auto_scaler = worker.autoscaler
        assert worker.pool == auto_scaler.pool

        # Given: Utilize kombu to get the global hub state
        hub = get_event_loop()
        # Given: Initial call the Async Pool to register events works fine
        worker.pool.register_with_event_loop(hub)

        # Create some mock queue message and read from them
        _keep = [Mock(name=f'req{i}') for i in range(20)]
        [state.task_reserved(m) for m in _keep]
        auto_scaler.body()

        # Simulate a file descriptor from the list is closed by the OS
        # auto_scaler.force_scale_down(5)
        # This actually works -- it releases the semaphore properly
        # Same with calling .terminate() on the process directly
        for fd, proc in worker.pool._pool._fileno_to_outq.items():
            # however opening this fd as a file and closing it will do it
            queue_worker_socket = open(str(fd), "w")
            queue_worker_socket.close()
            break  # Only need to do this once

        # When: Calling again to register with event loop ...
        worker.pool.register_with_event_loop(hub)

        # Then: test did not raise "OSError: [Errno 9] Bad file descriptor!"

        # Finally:  Clean up so the threads before/after fixture passes
        worker.terminate()
        worker.pool.terminate()

    @t.skip.if_win32
    @pytest.mark.sleepdeprived_patched_module(autoscale)
    def test_with_file_descriptor_safety(self, sleepdeprived):
        # Given: a test celery worker instance
        worker = self.create_worker(
            autoscale=[10, 5], use_eventloop=True,
            timer_cls='celery.utils.timer2.Timer',
            threads=False,
        )

        # Given: This test requires a QoS defined on the worker consumer
        worker.consumer.qos = qos = QoS(lambda prefetch_count: prefetch_count, 2)
        qos.update()

        # Given: We have started the worker pool
        worker.pool.start()

        # Given: Utilize kombu to get the global hub state
        hub = get_event_loop()
        # Given: Initial call the Async Pool to register events works fine
        worker.pool.register_with_event_loop(hub)

        # Given: Mock the Hub to return errors for add and remove
        def throw_file_not_found_error(*args, **kwargs):
            raise OSError()

        hub.add = throw_file_not_found_error
        hub.add_reader = throw_file_not_found_error
        hub.remove = throw_file_not_found_error

        # When: Calling again to register with event loop ...
        worker.pool.register_with_event_loop(hub)
        worker.pool._pool.register_with_event_loop(hub)
        # Then: test did not raise OSError
        # Note: worker.pool is prefork.TaskPool whereas
        # worker.pool._pool is the asynpool.AsynPool class.

        # When: Calling the tic method on_poll_start
        worker.pool._pool.on_poll_start()
        # Then: test did not raise OSError

        # Given: a mock object that fakes what's required to do what's next
        proc = Mock(_sentinel_poll=42)

        # When: Calling again to register with event loop ...
        worker.pool._pool._track_child_process(proc, hub)
        # Then: test did not raise OSError

        # Given:
        worker.pool._pool._flush_outqueue = throw_file_not_found_error

        # Finally:  Clean up so the threads before/after fixture passes
        worker.terminate()
        worker.pool.terminate()

    def test_dont_stop_or_terminate(self):
        worker = self.app.WorkController(concurrency=1, loglevel=0)
        worker.stop()
        assert worker.blueprint.state != CLOSE
        worker.terminate()
        assert worker.blueprint.state != CLOSE

        sigsafe, worker.pool.signal_safe = worker.pool.signal_safe, False
        try:
            worker.blueprint.state = RUN
            worker.stop(in_sighandler=True)
            assert worker.blueprint.state != CLOSE
            worker.terminate(in_sighandler=True)
            assert worker.blueprint.state != CLOSE
        finally:
            worker.pool.signal_safe = sigsafe

    def test_on_timer_error(self):
        worker = self.app.WorkController(concurrency=1, loglevel=0)

        try:
            raise KeyError('foo')
        except KeyError as exc:
            components.Timer(worker).on_timer_error(exc)
            msg, args = self.comp_logger.error.call_args[0]
            assert 'KeyError' in msg % args

    def test_on_timer_tick(self):
        worker = self.app.WorkController(concurrency=1, loglevel=10)

        components.Timer(worker).on_timer_tick(30.0)
        xargs = self.comp_logger.debug.call_args[0]
        fmt, arg = xargs[0], xargs[1]
        assert arg == 30.0
        assert 'Next ETA %s secs' in fmt

    def test_process_task(self):
        worker = self.worker
        worker.pool = Mock()
        channel = Mock()
        m = self.create_task_message(
            channel, self.foo_task.name,
            args=[4, 8, 10], kwargs={},
        )
        task = Request(m, app=self.app)
        worker._process_task(task)
        assert worker.pool.apply_async.call_count == 1
        worker.pool.stop()

    def test_process_task_raise_base(self):
        worker = self.worker
        worker.pool = Mock()
        worker.pool.apply_async.side_effect = KeyboardInterrupt('Ctrl+C')
        channel = Mock()
        m = self.create_task_message(
            channel, self.foo_task.name,
            args=[4, 8, 10], kwargs={},
        )
        task = Request(m, app=self.app)
        worker.steps = []
        worker.blueprint.state = RUN
        with pytest.raises(KeyboardInterrupt):
            worker._process_task(task)

    def test_process_task_raise_WorkerTerminate(self):
        worker = self.worker
        worker.pool = Mock()
        worker.pool.apply_async.side_effect = WorkerTerminate()
        channel = Mock()
        m = self.create_task_message(
            channel, self.foo_task.name,
            args=[4, 8, 10], kwargs={},
        )
        task = Request(m, app=self.app)
        worker.steps = []
        worker.blueprint.state = RUN
        with pytest.raises(SystemExit):
            worker._process_task(task)

    def test_process_task_raise_regular(self):
        worker = self.worker
        worker.pool = Mock()
        worker.pool.apply_async.side_effect = KeyError('some exception')
        channel = Mock()
        m = self.create_task_message(
            channel, self.foo_task.name,
            args=[4, 8, 10], kwargs={},
        )
        task = Request(m, app=self.app)
        with pytest.raises(KeyError):
            worker._process_task(task)
        worker.pool.stop()

    def test_start_catches_base_exceptions(self):
        worker1 = self.create_worker()
        worker1.blueprint.state = RUN
        stc = MockStep()
        stc.start.side_effect = WorkerTerminate()
        worker1.steps = [stc]
        worker1.start()
        stc.start.assert_called_with(worker1)
        assert stc.terminate.call_count

        worker2 = self.create_worker()
        worker2.blueprint.state = RUN
        sec = MockStep()
        sec.start.side_effect = WorkerShutdown()
        sec.terminate = None
        worker2.steps = [sec]
        worker2.start()
        assert sec.stop.call_count

    def test_statedb(self):
        from celery.worker import state
        Persistent = state.Persistent

        state.Persistent = Mock()
        try:
            worker = self.create_worker(statedb='statefilename')
            assert worker._persistence
        finally:
            state.Persistent = Persistent

    def test_process_task_sem(self):
        worker = self.worker
        worker._quick_acquire = Mock()

        req = Mock()
        worker._process_task_sem(req)
        worker._quick_acquire.assert_called_with(worker._process_task, req)

    def test_signal_consumer_close(self):
        worker = self.worker
        worker.consumer = Mock()

        worker.signal_consumer_close()
        worker.consumer.close.assert_called_with()

        worker.consumer.close.side_effect = AttributeError()
        worker.signal_consumer_close()

    def test_rusage__no_resource(self):
        from celery.worker import worker
        prev, worker.resource = worker.resource, None
        try:
            self.worker.pool = Mock(name='pool')
            with pytest.raises(NotImplementedError):
                self.worker.rusage()
            self.worker.stats()
        finally:
            worker.resource = prev

    def test_repr(self):
        assert repr(self.worker)

    def test_str(self):
        assert str(self.worker) == self.worker.hostname

    def test_start__stop(self):
        worker = self.worker
        worker.blueprint.shutdown_complete.set()
        worker.steps = [MockStep(StartStopStep(self)) for _ in range(4)]
        worker.blueprint.state = RUN
        worker.blueprint.started = 4
        for w in worker.steps:
            w.start = Mock()
            w.close = Mock()
            w.stop = Mock()

        worker.start()
        for w in worker.steps:
            w.start.assert_called()
        worker.consumer = Mock()
        worker.stop(exitcode=3)
        for stopstep in worker.steps:
            stopstep.close.assert_called()
            stopstep.stop.assert_called()

        # Doesn't close pool if no pool.
        worker.start()
        worker.pool = None
        worker.stop()

        # test that stop of None is not attempted
        worker.steps[-1] = None
        worker.start()
        worker.stop()

    def test_start__KeyboardInterrupt(self):
        worker = self.worker
        worker.blueprint = Mock(name='blueprint')
        worker.blueprint.start.side_effect = KeyboardInterrupt()
        worker.stop = Mock(name='stop')
        worker.start()
        worker.stop.assert_called_with(exitcode=EX_FAILURE)

    def test_register_with_event_loop(self):
        worker = self.worker
        hub = Mock(name='hub')
        worker.blueprint = Mock(name='blueprint')
        worker.register_with_event_loop(hub)
        worker.blueprint.send_all.assert_called_with(
            worker, 'register_with_event_loop', args=(hub,),
            description='hub.register',
        )

    def test_step_raises(self):
        worker = self.worker
        step = Mock()
        worker.steps = [step]
        step.start.side_effect = TypeError()
        worker.stop = Mock()
        worker.start()
        worker.stop.assert_called_with(exitcode=EX_FAILURE)

    def test_state(self):
        assert self.worker.state

    def test_start__terminate(self):
        worker = self.worker
        worker.blueprint.shutdown_complete.set()
        worker.blueprint.started = 5
        worker.blueprint.state = RUN
        worker.steps = [MockStep() for _ in range(5)]
        worker.start()
        for w in worker.steps[:3]:
            w.start.assert_called()
        assert worker.blueprint.started == len(worker.steps)
        assert worker.blueprint.state == RUN
        worker.terminate()
        for step in worker.steps:
            step.terminate.assert_called()
        worker.blueprint.state = TERMINATE
        worker.terminate()

    def test_Hub_create(self):
        w = Mock()
        x = components.Hub(w)
        x.create(w)
        assert w.timer.max_interval

    def test_Pool_create_threaded(self):
        w = Mock()
        w._conninfo.connection_errors = w._conninfo.channel_errors = ()
        w.pool_cls = Mock()
        w.use_eventloop = False
        pool = components.Pool(w)
        pool.create(w)

    def test_Pool_pool_no_sem(self):
        w = Mock()
        w.pool_cls.uses_semaphore = False
        components.Pool(w).create(w)
        assert w.process_task is w._process_task

    def test_Pool_create(self):
        from kombu.asynchronous.semaphore import LaxBoundedSemaphore
        w = Mock()
        w._conninfo.connection_errors = w._conninfo.channel_errors = ()
        w.hub = Mock()

        PoolImp = Mock()
        poolimp = PoolImp.return_value = Mock()
        poolimp._pool = [Mock(), Mock()]
        poolimp._cache = {}
        poolimp._fileno_to_inq = {}
        poolimp._fileno_to_outq = {}

        from celery.concurrency.prefork import TaskPool as _TaskPool

        class MockTaskPool(_TaskPool):
            Pool = PoolImp

            @property
            def timers(self):
                return {Mock(): 30}

        w.pool_cls = MockTaskPool
        w.use_eventloop = True
        w.consumer.restart_count = -1
        pool = components.Pool(w)
        # Starting the pool can mark this process as a spawned pool child,
        # which changes how @app.task binds for every test that follows.
        with restore_execv_state():
            pool.create(w)
            pool.register_with_event_loop(w, w.hub)
            if sys.platform != 'win32':
                assert isinstance(w.semaphore, LaxBoundedSemaphore)
                P = w.pool
                P.start()

    def test_wait_for_soft_shutdown(self):
        worker = self.worker
        worker.app.conf.worker_soft_shutdown_timeout = 10
        request = Mock(name='task', id='1234213')
        state.task_accepted(request)
        with patch("celery.worker.worker.sleep") as sleep:
            worker.wait_for_soft_shutdown()
            sleep.assert_called_with(worker.app.conf.worker_soft_shutdown_timeout)

    def test_wait_for_soft_shutdown_no_tasks(self):
        worker = self.worker
        worker.app.conf.worker_soft_shutdown_timeout = 10
        worker.app.conf.worker_enable_soft_shutdown_on_idle = True
        state.active_requests.clear()
        with patch("celery.worker.worker.sleep") as sleep:
            worker.wait_for_soft_shutdown()
            sleep.assert_called_with(worker.app.conf.worker_soft_shutdown_timeout)

    def test_wait_for_soft_shutdown_no_wait(self):
        worker = self.worker
        request = Mock(name='task', id='1234213')
        state.task_accepted(request)
        with patch("celery.worker.worker.sleep") as sleep:
            worker.wait_for_soft_shutdown()
            sleep.assert_not_called()

    def test_wait_for_soft_shutdown_no_wait_no_tasks(self):
        worker = self.worker
        worker.app.conf.worker_enable_soft_shutdown_on_idle = True
        with patch("celery.worker.worker.sleep") as sleep:
            worker.wait_for_soft_shutdown()
            sleep.assert_not_called()


class test_WorkerApp:

    def test_safe_say_defaults_to_stderr(self, capfd):
        safe_say("hello")
        captured = capfd.readouterr()
        assert "\nhello\n" == captured.err
        assert "" == captured.out

    def test_safe_say_writes_to_std_out(self, capfd):
        safe_say("out", sys.stdout)
        captured = capfd.readouterr()
        assert "\nout\n" == captured.out
        assert "" == captured.err

    def test_safe_say_uses_original_os_write(self):
        from celery import _original_os_write
        from celery.apps.worker import _original_os_write as worker_os_write

        assert _original_os_write is not None
        assert callable(_original_os_write)
        assert worker_os_write is _original_os_write
        assert _original_os_write.__name__ == 'write'

    def test_safe_say_works_with_patched_os_write(self, capfd):
        original_write = os.write

        def patched_write(fd, data):
            raise RuntimeError("do not call blocking functions from the mainloop")

        try:
            os.write = patched_write
            safe_say("test message")
            captured = capfd.readouterr()
            assert "\ntest message\n" == captured.err
        finally:
            os.write = original_write
