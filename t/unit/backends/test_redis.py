import itertools
import json
import random
import socket
import ssl
import threading
import time
from contextlib import contextmanager
from datetime import timedelta
from pickle import dumps, loads
from unittest.mock import ANY, Mock, call, patch

import pytest

try:
    from redis import CredentialProvider, exceptions
except ImportError:
    exceptions = None
    CredentialProvider = None

from kombu.exceptions import OperationalError
from kombu.utils.encoding import ensure_bytes

from celery import signature, states, uuid
from celery.app.amqp import _callback_publish_retry
from celery.backends.base import COMPRESSED_PAYLOAD_MAGIC
from celery.backends.redis import CHORD_CLAIM_EXTEND_LUA, CHORD_CLEANUP_LUA, CHORD_PART_RETURN_LUA
from celery.canvas import Signature
from celery.contrib.testing.mocks import ContextMock
from celery.exceptions import BackendStoreError, ChordError, ImproperlyConfigured, WorkerLostError
from celery.result import AsyncResult, GroupResult
from celery.utils.collections import AttributeDict
from t.unit import conftest


class ConnectionError(Exception):
    pass


class Connection:
    connected = True

    def disconnect(self):
        self.connected = False


class Pipeline:
    def __init__(self, client):
        self.client = client
        self.steps = []

    def __getattr__(self, attr):
        def add_step(*args, **kwargs):
            self.steps.append((getattr(self.client, attr), args, kwargs))
            return self

        return add_step

    def __enter__(self):
        return self

    def __exit__(self, type, value, traceback):
        pass

    def execute(self):
        return [step(*a, **kw) for step, a, kw in self.steps]


class PubSub(conftest.MockCallbacks):
    def __init__(self, ignore_subscribe_messages=False):
        self._subscribed_to = set()

    def close(self):
        self._subscribed_to = set()

    def subscribe(self, *args):
        self._subscribed_to.update(args)

    def unsubscribe(self, *args):
        self._subscribed_to.difference_update(args)

    def get_message(self, timeout=None):
        pass


class Redis(conftest.MockCallbacks):
    Connection = Connection
    Pipeline = Pipeline
    pubsub = PubSub

    def __init__(self, host=None, port=None, db=None, password=None, **kw):
        self.host = host
        self.port = port
        self.db = db
        self.password = password
        self.keyspace = {}
        self.expiry = {}  # Maps key -> absolute expiration timestamp
        self.current_time = 0  # Controllable clock for TTL simulation
        self.connection = self.Connection()

    def advance_time(self, seconds):
        """Advance the mock clock by the specified number of seconds."""
        self.current_time += seconds
        # Clean up expired keys
        expired_keys = [
            key for key, expiry in self.expiry.items()
            if expiry <= self.current_time
        ]
        for key in expired_keys:
            self.keyspace.pop(key, None)
            self.expiry.pop(key, None)

    def get(self, key):
        # Check if key has expired
        if key in self.expiry and self.expiry[key] <= self.current_time:
            self.keyspace.pop(key, None)
            self.expiry.pop(key, None)
            return None
        return self.keyspace.get(key)

    def mget(self, keys):
        return [self.get(key) for key in keys]

    def setex(self, key, expires, value):
        self.set(key, value)
        self.expire(key, expires)

    def set(self, key, value, ex=None, nx=False):
        if nx and key in self.keyspace:
            return None  # Key already exists, NX fails
        self.keyspace[key] = value
        if ex:
            self.expire(key, ex)
        return True

    def expire(self, key, expires):
        # Store absolute expiration timestamp (current_time + expires)
        self.expiry[key] = self.current_time + expires
        return expires

    def delete(self, key):
        return bool(self.keyspace.pop(key, None))

    def pipeline(self):
        return self.Pipeline(self)

    def _get_unsorted_list(self, key):
        # We simply store the values in append (rpush) order
        return self.keyspace.setdefault(key, list())

    def rpush(self, key, value):
        self._get_unsorted_list(key).append(value)

    def lrange(self, key, start, stop):
        return self._get_unsorted_list(key)[start:stop]

    def llen(self, key):
        return len(self._get_unsorted_list(key))

    def _get_sorted_set(self, key):
        # We store 2-tuples of (score, value) and sort after each append (zadd)
        return self.keyspace.setdefault(key, list())

    def zadd(self, key, mapping):
        # Store elements as 2-tuples with the score first so we can sort it
        # once the new items have been inserted
        fake_sorted_set = self._get_sorted_set(key)
        fake_sorted_set.extend(
            (score, value) for value, score in mapping.items()
        )
        fake_sorted_set.sort()

    def zrange(self, key, start, stop):
        # `stop` is inclusive in Redis so we use `stop + 1` unless that would
        # cause us to move from negative (right-most) indices to positive
        stop = stop + 1 if stop != -1 else None
        return [e[1] for e in self._get_sorted_set(key)[start:stop]]

    def zrangebyscore(self, key, min_, max_):
        return [
            e[1] for e in self._get_sorted_set(key)
            if (min_ == "-inf" or e[0] >= min_) and
            (max_ == "+inf" or e[1] <= max_)
        ]

    def zcount(self, key, min_, max_):
        return len(self.zrangebyscore(key, min_, max_))

    def sadd(self, key, value):
        members = self.keyspace.setdefault(key, set())
        if value in members:
            return 0
        members.add(value)
        return 1

    def register_script(self, script):
        if script == CHORD_CLEANUP_LUA:
            def chord_cleanup(keys, args, client=None):
                ckey, jkey, tkey, skey, dkey = keys
                token = args[0]
                done_expires = int(args[1]) if len(args) > 1 else None
                current = self.get(ckey)
                if current == token.encode() if isinstance(token, str) else token:
                    self.delete(jkey)
                    self.delete(tkey)
                    self.delete(skey)
                    self.delete(dkey)
                    if done_expires and done_expires > 0:
                        self.set(ckey, b'done', ex=done_expires)
                    return 1
                else:
                    return 0
            return chord_cleanup
        if script == CHORD_CLAIM_EXTEND_LUA:
            def chord_claim_extend(keys, args, client=None):
                ckey, skey = keys
                token, expires = args
                current = self.get(ckey)
                token = token.encode() if isinstance(token, str) else token
                if current == token:
                    return int(bool(self.expire(ckey, int(expires))))
                if current is None and self.exists(skey):
                    return int(bool(self.set(
                        ckey, token, ex=int(expires), nx=True,
                    )))
                return 0
            return chord_claim_extend
        if script == CHORD_PART_RETURN_LUA:
            def chord_part_return(keys, args, client=None):
                jkey, tkey, skey, dkey, gkey, ckey = keys
                tid, value, ordered, score, expires, group_expires, claim_expires, claim_token = args

                current_ckey = self.get(ckey)
                if current_ckey == b'done':
                    return [-1, 0, 0, 0]

                member = f'{tid}:{score}'
                if member not in self.keyspace.get(dkey, set()):
                    if ordered:
                        self.zadd(jkey, {value: score})
                    else:
                        self.rpush(jkey, value)
                    self.sadd(dkey, member)
                if ordered:
                    readycount = self.zcount(jkey, '-inf', '+inf')
                else:
                    readycount = self.llen(jkey)
                if expires:
                    for key in (jkey, tkey, skey, dkey):
                        self.expire(key, expires)
                    if group_expires:
                        self.expire(gkey, group_expires)

                totaldiff = self.get(tkey)
                size = self.get(skey)
                claimed = 0
                if size and readycount == int(size) + int(totaldiff or 0):
                    if ckey not in self.keyspace or self.get(ckey) is None:
                        token_bytes = (
                            claim_token.encode() if isinstance(claim_token, str)
                            else claim_token
                        )
                        self.set(ckey, token_bytes, ex=claim_expires)
                        claimed = 1

                return [readycount, totaldiff, size, claimed]
            return chord_part_return
        raise AssertionError('Unrecognized Redis chord script')


class Sentinel(conftest.MockCallbacks):
    def __init__(self, sentinels, min_other_sentinels=0, sentinel_kwargs=None,
                 **connection_kwargs):
        self.sentinel_kwargs = sentinel_kwargs
        self.sentinels = [Redis(hostname, port, **self.sentinel_kwargs)
                          for hostname, port in sentinels]
        self.min_other_sentinels = min_other_sentinels
        self.connection_kwargs = connection_kwargs

    def master_for(self, service_name, redis_class, **kwargs):
        self.master_for_kwargs = kwargs
        return random.choice(self.sentinels)


class redis:
    StrictRedis = Redis

    class ConnectionPool:
        def __init__(self, **kwargs):
            pass

    class UnixDomainSocketConnection:
        def __init__(self, **kwargs):
            pass


class sentinel:
    Sentinel = Sentinel


class test_RedisResultConsumer:
    def get_backend(self):
        from celery.backends.redis import RedisBackend

        class _RedisBackend(RedisBackend):
            redis = redis

        return _RedisBackend(app=self.app)

    def get_consumer(self):
        consumer = self.get_backend().result_consumer
        consumer._connection_errors = (ConnectionError,)
        return consumer

    @patch('celery.backends.asynchronous.BaseResultConsumer.on_after_fork')
    def test_on_after_fork(self, parent_method):
        consumer = self.get_consumer()
        consumer.start('none')
        consumer.on_after_fork()
        parent_method.assert_called_once()
        consumer.backend.client.connection_pool.reset.assert_called_once()
        consumer._pubsub.close.assert_called_once()
        # PubSub instance not initialized - exception would be raised
        # when calling .close()
        consumer._pubsub = None
        parent_method.reset_mock()
        consumer.backend.client.connection_pool.reset.reset_mock()
        consumer.on_after_fork()
        parent_method.assert_called_once()
        consumer.backend.client.connection_pool.reset.assert_called_once()

        # Continues on KeyError
        consumer._pubsub = Mock()
        consumer._pubsub.close = Mock(side_effect=KeyError)
        parent_method.reset_mock()
        consumer.backend.client.connection_pool.reset.reset_mock()
        consumer.on_after_fork()
        parent_method.assert_called_once()

    @patch('celery.backends.redis.ResultConsumer.cancel_for')
    @patch('celery.backends.asynchronous.BaseResultConsumer.on_state_change')
    def test_on_state_change(self, parent_method, cancel_for):
        consumer = self.get_consumer()
        meta = {'task_id': 'testing', 'status': states.SUCCESS}
        message = 'hello'
        consumer.on_state_change(meta, message)
        parent_method.assert_called_once_with(meta, message)
        cancel_for.assert_called_once_with(meta['task_id'])

        # Does not call cancel_for for other states
        meta = {'task_id': 'testing2', 'status': states.PENDING}
        parent_method.reset_mock()
        cancel_for.reset_mock()
        consumer.on_state_change(meta, message)
        parent_method.assert_called_once_with(meta, message)
        cancel_for.assert_not_called()

    def test_drain_events_before_start(self):
        consumer = self.get_consumer()
        # drain_events shouldn't crash when called before start
        consumer.drain_events(0.001)

    def test_consume_from_connection_error(self):
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer._pubsub.subscribe.side_effect = (ConnectionError(), None)
        consumer.consume_from('some-task')
        assert consumer._pubsub._subscribed_to == {b'celery-task-meta-initial', b'celery-task-meta-some-task'}

    def test_cancel_for_connection_error(self):
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer._pubsub.unsubscribe.side_effect = ConnectionError()
        consumer.consume_from('some-task')
        consumer.cancel_for('some-task')
        assert consumer._pubsub._subscribed_to == {b'celery-task-meta-initial'}

    def _reenter_on(self, pubsub, method, consumer, *task_ids, error=None):
        # Make the next call to pubsub.<method> behave like the garbage
        # collector running AsyncResult.__del__ -> cancel_for(task_id)
        # while that command is still in flight.  Records, per call, how
        # many UNSUBSCRIBEs had been sent before it returned.
        real = getattr(pubsub, method)
        calls = []

        def reentrant(*args):
            calls.append(args)
            if len(calls) == 1:
                for task_id in task_ids:
                    consumer.cancel_for(task_id)
                if error is not None:
                    raise error
            return real(*args)

        setattr(pubsub, method, reentrant)
        return calls

    def test_cancel_for_reentry_during_subscribe_is_deferred(self):
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer.consume_from('inner')
        pubsub = consumer._pubsub
        pubsub.unsubscribe.reset_mock()
        unsubscribes_in_flight = []

        def subscribe(*args):
            consumer.cancel_for('inner')
            unsubscribes_in_flight.append(pubsub.unsubscribe.call_count)
            pubsub._subscribed_to.update(args)

        pubsub.subscribe = subscribe
        consumer.consume_from('outer')

        # one pubsub operation at a time (redis-py < 6.4 deadlocks
        # otherwise): no UNSUBSCRIBE while the SUBSCRIBE is in flight.
        assert unsubscribes_in_flight == [0]
        pubsub.unsubscribe.assert_called_once_with(b'celery-task-meta-inner')
        assert consumer.subscribed_to == {
            b'celery-task-meta-initial', b'celery-task-meta-outer'}
        assert not consumer._pending_unsubscribe
        assert consumer._lock_depth.value == 0

    def test_cancel_for_reentry_during_unsubscribe_is_deferred(self):
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer.consume_from('outer')
        consumer.consume_from('inner')
        pubsub = consumer._pubsub
        calls = self._reenter_on(pubsub, 'unsubscribe', consumer, 'inner')
        in_flight = []
        real = pubsub.unsubscribe

        def unsubscribe(*args):
            assert not in_flight, 'nested UNSUBSCRIBE'
            in_flight.append(args)
            try:
                return real(*args)
            finally:
                in_flight.pop()

        pubsub.unsubscribe = unsubscribe
        consumer.cancel_for('outer')

        assert calls == [
            (b'celery-task-meta-outer',), (b'celery-task-meta-inner',)]
        assert consumer.subscribed_to == {b'celery-task-meta-initial'}
        assert not consumer._pending_unsubscribe

    def test_cancel_for_reentry_during_reconnect_subscribe_is_deferred(self):
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer.consume_from('inner')
        fresh = consumer.backend.client.pubsub()
        unsubscribes_in_flight = []

        def subscribe(*args):
            consumer.cancel_for('inner')
            unsubscribes_in_flight.append(fresh.unsubscribe.call_count)
            fresh._subscribed_to.update(args)

        fresh.subscribe = subscribe
        consumer.backend.client.pubsub = Mock(return_value=fresh)
        consumer._reconnect_pubsub()

        assert unsubscribes_in_flight == [0]
        fresh.unsubscribe.assert_called_once_with(b'celery-task-meta-inner')
        assert consumer.subscribed_to == {b'celery-task-meta-initial'}
        assert not consumer._pending_unsubscribe

    def test_cancel_for_reentry_during_drain_is_deferred(self):
        # redis-py can reconnect and re-subscribe from inside can_read() or
        # get_message(), so a finalizer running there must not unsubscribe.
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer.consume_from('inner')
        pubsub = consumer._pubsub
        pubsub.unsubscribe.reset_mock()
        unsubscribes_in_flight = []

        def get_message(timeout=None):
            consumer.cancel_for('inner')
            unsubscribes_in_flight.append(pubsub.unsubscribe.call_count)

        pubsub.get_message = get_message
        consumer.drain_events(timeout=0)

        assert unsubscribes_in_flight == [0]
        pubsub.unsubscribe.assert_called_once_with(b'celery-task-meta-inner')
        assert not consumer._pending_unsubscribe

    def test_cancel_for_in_nested_locked_is_sent_by_outermost(self):
        # an inner _locked() exiting inside an outer one (e.g.
        # _reconnect_pubsub() during _drain_one()) must not unsubscribe
        # while the outer operation is still using the connection.
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer.consume_from('inner')
        pubsub = consumer._pubsub
        pubsub.unsubscribe.reset_mock()
        with consumer._locked():
            with consumer._locked():
                consumer.cancel_for('inner')
            pubsub.unsubscribe.assert_not_called()
            assert consumer._pending_unsubscribe == {
                b'celery-task-meta-inner'}
        pubsub.unsubscribe.assert_called_once_with(b'celery-task-meta-inner')
        assert not consumer._pending_unsubscribe

    def test_reconnect_does_not_resubscribe_ready_tasks(self):
        meta = {'task_id': 'done', 'status': states.SUCCESS}
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer.consume_from('done')
        consumer.backend._set_with_state(
            b'celery-task-meta-done', json.dumps(meta), states.SUCCESS)
        fresh = consumer.backend.client.pubsub()
        consumer.backend.client.pubsub = Mock(return_value=fresh)
        consumer._reconnect_pubsub()
        fresh.subscribe.assert_called_once_with(b'celery-task-meta-initial')
        # never subscribed on the new connection, so nothing to unsubscribe
        fresh.unsubscribe.assert_not_called()
        assert consumer.subscribed_to == {b'celery-task-meta-initial'}
        assert not consumer._pending_unsubscribe

    def test_resubscribe_after_reconnect_before_flush(self):
        # A task that finished while disconnected is subscribed again before
        # the queued cancels are flushed: it must really be subscribed on
        # the new connection, or its result never arrives.
        meta = {'task_id': 'again', 'status': states.SUCCESS}
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer.consume_from('again')
        consumer.backend._set_with_state(
            b'celery-task-meta-again', json.dumps(meta), states.SUCCESS)
        fresh = consumer.backend.client.pubsub()
        consumer.backend.client.pubsub = Mock(return_value=fresh)
        with consumer._locked():
            consumer._reconnect_pubsub()
            consumer.backend._set_with_state(
                b'celery-task-meta-again', json.dumps(
                    {'task_id': 'again', 'status': states.PENDING}),
                states.PENDING)
            consumer.consume_from('again')
        assert fresh.subscribe.call_args_list == [
            call(b'celery-task-meta-initial'),
            call(b'celery-task-meta-again'),
        ]
        fresh.unsubscribe.assert_not_called()
        assert b'celery-task-meta-again' in fresh._subscribed_to
        assert consumer.subscribed_to == {
            b'celery-task-meta-initial', b'celery-task-meta-again'}

    @patch('celery.backends.redis.logger')
    def test_locked_error_is_not_replaced_by_failing_unsubscribe(self, logger):
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer.consume_from('inner')
        consumer._pubsub.unsubscribe.side_effect = RuntimeError('dead')

        with pytest.raises(ValueError, match='outer'):
            with consumer._locked():
                consumer.cancel_for('inner')
                raise ValueError('outer')
        logger.exception.assert_called_once_with(
            'Failed to unsubscribe pending results')
        assert consumer._lock_depth.value == 0

    def test_locked_failing_unsubscribe_propagates_on_success(self):
        # e.g. the retry limit was exceeded and Celery must be restarted.
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer.consume_from('inner')
        consumer._pubsub.unsubscribe.side_effect = RuntimeError('dead')

        with pytest.raises(RuntimeError, match='dead'):
            with consumer._locked():
                consumer.cancel_for('inner')
        assert consumer._lock_depth.value == 0

    def test_lock_depth_is_reset_when_subscribe_fails(self):
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer.consume_from('inner')
        self._reenter_on(consumer._pubsub, 'subscribe', consumer, 'inner',
                         error=ValueError('boom'))

        with pytest.raises(ValueError, match='boom'):
            consumer.consume_from('outer')
        assert consumer._lock_depth.value == 0
        # the cancel deferred during the failed SUBSCRIBE is not lost.
        consumer._pubsub.unsubscribe.assert_called_once_with(
            b'celery-task-meta-inner')
        assert not consumer._pending_unsubscribe

    def test_cancel_for_from_other_thread_is_not_deferred(self):
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer.consume_from('other')
        # this thread holding the lock must not make other threads defer:
        # they only defer when the lock is busy.
        consumer._lock_depth.value = 1
        try:
            thread = threading.Thread(
                target=consumer.cancel_for, args=('other',))
            thread.start()
            thread.join()
        finally:
            consumer._lock_depth.value = 0
        consumer._pubsub.unsubscribe.assert_called_once_with(
            b'celery-task-meta-other')
        assert not consumer._pending_unsubscribe

    @patch('celery.backends.asynchronous.BaseResultConsumer.on_after_fork')
    def test_on_after_fork_resets_lock_depth(self, parent_method):
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer._lock_depth.value = 1
        consumer.on_after_fork()
        assert consumer._lock_depth.value == 0

    def test_cancel_for_never_subscribed_is_noop(self):
        consumer = self.get_consumer()
        consumer.start('initial')
        task_id = uuid()
        consumer.cancel_for(task_id)
        consumer._pubsub.unsubscribe.assert_not_called()

    def test_cancel_for_second_call_after_already_cancelled_is_noop(self):
        consumer = self.get_consumer()
        consumer.start('initial')
        task_id = uuid()
        consumer.consume_from(task_id)
        consumer.cancel_for(task_id)
        consumer._pubsub.unsubscribe.reset_mock()
        # simulates AsyncResult.__del__ firing again after get() already
        # drove cleanup once — this is the literal deadlock trigger in #10477
        consumer.cancel_for(task_id)
        consumer._pubsub.unsubscribe.assert_not_called()

    @patch('celery.backends.redis.ResultConsumer.cancel_for')
    @patch('celery.backends.asynchronous.BaseResultConsumer.on_state_change')
    def test_drain_events_connection_error(self, parent_on_state_change, cancel_for):
        meta = {'task_id': 'initial', 'status': states.SUCCESS}
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer.backend._set_with_state(b'celery-task-meta-initial', json.dumps(meta), states.SUCCESS)
        consumer._pubsub.get_message.side_effect = ConnectionError()
        consumer.drain_events()
        parent_on_state_change.assert_called_with(meta, None)
        assert consumer._pubsub._subscribed_to == {b'celery-task-meta-initial'}

    def test_drain_events_connection_error_no_patch(self):
        meta = {'task_id': 'initial', 'status': states.SUCCESS}
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer.backend._set_with_state(b'celery-task-meta-initial', json.dumps(meta), states.SUCCESS)
        consumer._pubsub.get_message.side_effect = ConnectionError()
        consumer.drain_events()
        consumer._pubsub.subscribe.assert_not_called()

    def test__reconnect_pubsub_no_subscribed(self):
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer.subscribed_to = set()
        consumer._reconnect_pubsub()
        consumer.backend.client.mget.assert_not_called()
        consumer._pubsub.subscribe.assert_not_called()
        consumer._pubsub.connection.register_connect_callback.assert_called_once()

    def test__reconnect_pubsub_with_state_change(self):
        meta = {'task_id': 'initial', 'status': states.SUCCESS}
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer.backend._set_with_state(b'celery-task-meta-initial', json.dumps(meta), states.SUCCESS)
        consumer._reconnect_pubsub()
        consumer.backend.client.mget.assert_called_once()
        consumer._pubsub.subscribe.assert_not_called()
        consumer._pubsub.connection.register_connect_callback.assert_called_once()

    def test__reconnect_pubsub_without_state_change(self):
        meta = {'task_id': 'initial', 'status': states.STARTED}
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer.backend._set_with_state(b'celery-task-meta-initial', json.dumps(meta), states.SUCCESS)
        consumer._reconnect_pubsub()
        # read once before subscribing and once more after (#11089)
        assert consumer.backend.client.mget.call_count == 2
        consumer._pubsub.subscribe.assert_called_once()
        consumer._pubsub.connection.register_connect_callback.assert_not_called()

    def test__reconnect_pubsub_reads_meta_stored_during_subscribe(self):
        # A result stored after the pre-subscribe meta read but before
        # the subscription is live is never published to this consumer;
        # the reconnect must read the metas once more after subscribing
        # or the waiter times out on a stored SUCCESS (#11089).
        meta = {'task_id': 'initial', 'status': states.SUCCESS}
        consumer = self.get_consumer()
        consumer.start('initial')
        fresh = consumer.backend.client.pubsub()
        consumer.backend.client.pubsub = Mock(return_value=fresh)

        def subscribe(*args):
            consumer.backend._set_with_state(
                b'celery-task-meta-initial', json.dumps(meta),
                states.SUCCESS)

        fresh.subscribe = subscribe
        consumer._reconnect_pubsub()
        assert consumer.backend.client.mget.call_count == 2
        # the stored SUCCESS was delivered, so the task left the wait set
        assert consumer.subscribed_to == set()
        fresh.unsubscribe.assert_called_once_with(
            b'celery-task-meta-initial')

    def test__reconnect_pubsub_redis_py_below_5_3_compat(self):
        """Regression test for celery#10294.

        On redis-py < 5.3.0, ConnectionPool.get_connection requires
        ``command_name`` as a positional argument. _reconnect_pubsub must
        remain compatible with that older signature when no tasks are
        subscribed.
        """
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer.subscribed_to = set()

        def legacy_get_connection(command_name, *args, **kwargs):
            return Mock(name='legacy-connection')

        # Replace the auto-mocked get_connection with one that mirrors the
        # redis-py < 5.3.0 signature: command_name is required.
        consumer._pubsub = Mock(name='pubsub')
        consumer._pubsub.connection_pool = Mock(name='connection_pool')
        consumer._pubsub.connection_pool.get_connection.side_effect = (
            legacy_get_connection
        )
        consumer.backend.client = Mock(name='client')
        consumer.backend.client.pubsub.return_value = consumer._pubsub

        # Must not raise TypeError about a missing 'command_name' argument.
        consumer._reconnect_pubsub()

    def test_on_wait_for_pending_cleans_up_leaked_success_messages(self):
        """Regression test for #8166.

        When on_state_change processes a SUCCESS meta for a result that has
        already been resolved and removed from _pending_results, it buffers
        the meta in _pending_messages. on_wait_for_pending should then
        clean up this leaked entry after canceling the subscription.
        """
        from celery.utils.collections import BufferMap

        consumer = self.get_consumer()
        consumer.backend._pending_results = {}, {}
        consumer.backend._pending_messages = BufferMap(10)

        task_id = 'test-task-1'
        meta = {
            'task_id': task_id,
            'status': states.SUCCESS,
            'result': 42,
        }

        # Manually put the meta into _pending_messages to simulate the leak
        consumer.backend._pending_messages.put(task_id, meta)
        assert task_id in consumer.backend._pending_messages

        # Create a mock result object with _iter_meta
        class MockResult:
            def _iter_meta(self, **kwargs):
                return [meta]

        # Call on_wait_for_pending - should trigger cleanup for SUCCESS
        consumer.on_wait_for_pending(MockResult())

        # The leaked entry should be removed
        assert task_id not in consumer.backend._pending_messages

    def test_on_wait_for_pending_does_not_cleanup_revoked_messages(self):
        """REVOKED state should not be cleaned up - it may still be needed by waiters."""
        from celery.utils.collections import BufferMap

        consumer = self.get_consumer()
        consumer.backend._pending_results = {}, {}
        consumer.backend._pending_messages = BufferMap(10)

        task_id = 'test-task-2'
        meta = {
            'task_id': task_id,
            'status': states.REVOKED,
            'result': None,
        }

        # Manually put the meta into _pending_messages
        consumer.backend._pending_messages.put(task_id, meta)
        assert task_id in consumer.backend._pending_messages

        # Create a mock result object with _iter_meta
        class MockResult:
            def _iter_meta(self, **kwargs):
                return [meta]

        # Call on_wait_for_pending - should NOT clean up REVOKED
        consumer.on_wait_for_pending(MockResult())

        # REVOKED meta should still be in buffer
        assert task_id in consumer.backend._pending_messages

    def test_on_wait_for_pending_cleans_up_leaked_failure_messages(self):
        """FAILURE state should be cleaned up like SUCCESS."""
        from celery.utils.collections import BufferMap

        consumer = self.get_consumer()
        consumer.backend._pending_results = {}, {}
        consumer.backend._pending_messages = BufferMap(10)

        task_id = 'test-task-3'
        meta = {
            'task_id': task_id,
            'status': states.FAILURE,
            'result': Exception('test'),
        }

        # Manually put the meta into _pending_messages to simulate the leak
        consumer.backend._pending_messages.put(task_id, meta)
        assert task_id in consumer.backend._pending_messages

        # Create a mock result object with _iter_meta
        class MockResult:
            def _iter_meta(self, **kwargs):
                return [meta]

        # Call on_wait_for_pending - should trigger cleanup for FAILURE
        consumer.on_wait_for_pending(MockResult())

        # The leaked entry should be removed
        assert task_id not in consumer.backend._pending_messages

    def test_on_wait_for_pending_skips_cleanup_when_not_in_pending_messages(self):
        """When the task is not in _pending_messages, cleanup should be a no-op."""
        from celery.utils.collections import BufferMap

        consumer = self.get_consumer()
        consumer.backend._pending_results = {}, {}
        consumer.backend._pending_messages = BufferMap(10)

        task_id = 'test-task-4'
        meta = {
            'task_id': task_id,
            'status': states.SUCCESS,
            'result': 42,
        }

        # Do NOT put the meta into _pending_messages
        assert task_id not in consumer.backend._pending_messages

        # Create a mock result object with _iter_meta
        class MockResult:
            def _iter_meta(self, **kwargs):
                return [meta]

        # Call on_wait_for_pending - should not raise even though entry is missing
        consumer.on_wait_for_pending(MockResult())

        # Should still be absent (no crash)
        assert task_id not in consumer.backend._pending_messages

    def test_on_wait_for_pending_handles_keyerror_race(self):
        """If BufferMap.pop raises KeyError, the exception should be swallowed."""
        from celery.utils.collections import BufferMap

        consumer = self.get_consumer()
        consumer.backend._pending_results = {}, {}
        consumer.backend._pending_messages = BufferMap(10)

        task_id = 'test-task-5'
        meta = {
            'task_id': task_id,
            'status': states.SUCCESS,
            'result': 42,
        }

        # Put the meta into _pending_messages
        consumer.backend._pending_messages.put(task_id, meta)
        assert task_id in consumer.backend._pending_messages

        # Simulate a race where the entry is removed between the `in` check and pop
        # by replacing pop with a side effect that raises KeyError
        original_pop = consumer.backend._pending_messages.pop

        def race_pop(key):
            raise KeyError(key)
        consumer.backend._pending_messages.pop = race_pop

        # Create a mock result object with _iter_meta
        class MockResult:
            def _iter_meta(self, **kwargs):
                return [meta]

        try:
            # Call on_wait_for_pending - should not raise despite the race
            consumer.on_wait_for_pending(MockResult())
        finally:
            consumer.backend._pending_messages.pop = original_pop

        # The race_pop raised KeyError, so the entry was never actually removed.
        # The important thing is that on_wait_for_pending did not crash.
        assert task_id in consumer.backend._pending_messages

    def test_on_wait_for_pending_skips_none_meta(self):
        """_iter_meta may yield None; those entries must not be treated as results."""
        from celery.utils.collections import BufferMap

        consumer = self.get_consumer()
        consumer.backend._pending_results = {}, {}
        consumer.backend._pending_messages = BufferMap(10)

        task_id = 'test-task-none-meta'
        meta = {
            'task_id': task_id,
            'status': states.SUCCESS,
            'result': 42,
        }
        consumer.backend._pending_messages.put(task_id, meta)

        class MockResult:
            def _iter_meta(self, **kwargs):
                return [None, meta]

        with patch.object(consumer, 'on_state_change',
                          wraps=consumer.on_state_change) as on_state_change:
            consumer.on_wait_for_pending(MockResult())

        on_state_change.assert_called_once_with(meta, None)
        assert task_id not in consumer.backend._pending_messages

    def _lock_is_held(self, lock):
        # probe from another thread: a non-blocking acquire fails
        # iff some thread currently holds the lock.
        held = []

        def probe():
            acquired = lock.acquire(blocking=False)
            held.append(not acquired)
            if acquired:
                lock.release()

        t = threading.Thread(target=probe)
        t.start()
        t.join()
        return held[0]

    def test_pubsub_operations_hold_pubsub_lock(self):
        """All operations on the shared pubsub object must hold _pubsub_lock."""
        consumer = self.get_consumer()
        consumer.start('initial')
        calls = []

        def assert_locked(name):
            def _call(*args, **kwargs):
                calls.append((name, self._lock_is_held(consumer._pubsub_lock)))
                return None
            return _call

        consumer._pubsub.subscribe.side_effect = assert_locked('subscribe')
        consumer._pubsub.unsubscribe.side_effect = assert_locked('unsubscribe')
        consumer._pubsub.get_message.side_effect = assert_locked('get_message')

        consumer.consume_from('some-task')
        consumer.drain_events(timeout=0)
        consumer.cancel_for('some-task')

        # consume_from() first reads the replies that already arrived
        # (the fake connection always has one).
        assert calls == [
            *[('get_message', True)] * consumer.max_drain_received,
            ('subscribe', True),
            ('get_message', True),
            ('unsubscribe', True),
        ]

    def test_concurrent_pubsub_access_is_serialized(self):
        """Race test for #4670.

        subscribe/unsubscribe are issued from arbitrary threads (apply_async,
        AsyncResult.__del__) while the drainer thread polls get_message on
        the same pubsub object.  Without serialization the fake pubsub below
        observes overlapping calls.
        """
        consumer = self.get_consumer()
        consumer.start('initial')

        active = 0
        violations = []
        guard = threading.Lock()

        def racey(name):
            def _call(*args, **kwargs):
                nonlocal active
                with guard:
                    if active:
                        violations.append(name)
                    active += 1
                try:
                    time.sleep(0.002)  # widen the race window
                finally:
                    with guard:
                        active -= 1
                return None
            return _call

        consumer._pubsub.subscribe.side_effect = racey('subscribe')
        consumer._pubsub.unsubscribe.side_effect = racey('unsubscribe')
        consumer._pubsub.get_message.side_effect = racey('get_message')

        stop = threading.Event()

        def drain():
            while not stop.is_set():
                consumer.drain_events(timeout=0)

        def hammer(n):
            for i in range(50):
                task_id = f'task-{n}-{i}'
                consumer.consume_from(task_id)
                consumer.cancel_for(task_id)

        drainer = threading.Thread(target=drain)
        workers = [threading.Thread(target=hammer, args=(n,))
                   for n in range(4)]
        drainer.start()
        for t in workers:
            t.start()
        for t in workers:
            t.join()
        stop.set()
        drainer.join()

        assert not violations

    def test_on_after_fork_replaces_pubsub_lock(self):
        # the inherited lock may be held by a thread that did not survive
        # the fork, so the child must not reuse it.
        consumer = self.get_consumer()
        consumer.start('initial')
        inherited_lock = consumer._pubsub_lock
        consumer.on_after_fork()
        assert consumer._pubsub_lock is not inherited_lock

    def test_drain_events_without_pubsub_sleeps_outside_lock(self):
        consumer = self.get_consumer()
        consumer._pubsub = None

        def check_unlocked(_):
            assert not self._lock_is_held(consumer._pubsub_lock)

        with patch('celery.backends.redis.time.sleep') as sleep:
            sleep.side_effect = check_unlocked
            consumer.drain_events(timeout=1)
        sleep.assert_called_once_with(1)

    def test_drain_events_without_pubsub_or_timeout_is_noop(self):
        consumer = self.get_consumer()
        consumer._pubsub = None
        with patch('celery.backends.redis.time.sleep') as sleep:
            consumer.drain_events(timeout=None)
            consumer.drain_events(timeout=0)
        sleep.assert_not_called()

    def test_flush_pending_unsubscribe_without_pubsub(self):
        # Pubsub may already be gone (reconnect cleared it); still drop the
        # subscription bookkeeping without calling unsubscribe.
        consumer = self.get_consumer()
        consumer.start('initial')
        pubsub = consumer._pubsub
        key = consumer.backend.get_key_for_task('initial')
        assert key in consumer.subscribed_to
        consumer._pubsub = None

        consumer.cancel_for('initial')

        assert key not in consumer.subscribed_to
        assert not consumer._pending_unsubscribe
        pubsub.unsubscribe.assert_not_called()

    def test_stop_closes_pubsub(self):
        consumer = self.get_consumer()
        consumer.start('initial')
        pubsub = consumer._pubsub
        consumer.stop()
        pubsub.close.assert_called_once()

    def test_stop_without_pubsub_is_noop(self):
        consumer = self.get_consumer()
        consumer._pubsub = None
        consumer.stop()

    def test_consume_from_starts_when_pubsub_missing(self):
        consumer = self.get_consumer()
        consumer._pubsub = None
        consumer.consume_from('some-task')
        assert consumer._pubsub is not None
        assert b'celery-task-meta-some-task' in consumer._pubsub._subscribed_to

    def test_consume_from_reads_received_replies_first(self):
        # Issue #6963: replies to subscribe/unsubscribe were only read while
        # waiting for a result, so a process that never waits kept them all.
        consumer = self.get_consumer()
        consumer.start('initial')
        pubsub = consumer._pubsub
        calls = []
        pubsub.connection.can_read.side_effect = [True, True, False]
        pubsub.get_message.side_effect = \
            lambda timeout=None: calls.append(('get_message', timeout))
        pubsub.subscribe.side_effect = \
            lambda *keys: calls.append(('subscribe', keys))
        consumer.consume_from('some-task')
        assert calls == [
            ('get_message', 0),
            ('get_message', 0),
            ('subscribe', (b'celery-task-meta-some-task',)),
        ]

    def test_consume_from_leaves_reads_to_socket_waiter(self):
        # A thread in drain_events() waits on the socket without the lock;
        # reading here could take its result and leave it waiting.
        consumer = self.get_consumer()
        consumer.start('initial')
        pubsub = consumer._pubsub
        pubsub.connection.can_read.side_effect = None
        pubsub.connection.can_read.return_value = True
        consumer._socket_waiter = True
        consumer.consume_from('some-task')
        pubsub.get_message.assert_not_called()
        pubsub.subscribe.assert_called_with(b'celery-task-meta-some-task')

    def test_consume_from_handles_result_read_before_subscribing(self):
        meta = {'task_id': 'initial', 'status': states.SUCCESS}
        message = {'type': 'message', 'data': b'encoded-meta'}
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer._pubsub.connection.can_read.side_effect = [True, False]
        consumer._pubsub.get_message.side_effect = None
        consumer._pubsub.get_message.return_value = message
        with patch.object(consumer, '_decode_result', return_value=meta), \
                patch.object(
                    consumer, 'on_state_change') as on_state_change:
            consumer.consume_from('some-task')
        on_state_change.assert_called_once_with(meta, message)

    def test_consume_from_reads_at_most_max_drain_received(self):
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer.max_drain_received = 3
        consumer._pubsub.connection.can_read.return_value = True
        consumer.consume_from('some-task')
        assert consumer._pubsub.get_message.call_count == 3
        assert b'celery-task-meta-some-task' in consumer._pubsub._subscribed_to

    def test_consume_from_subscribes_after_read_timeout(self):
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer._pubsub.get_message.side_effect = socket.timeout()
        consumer.consume_from('some-task')
        assert consumer._pubsub.get_message.call_count == 1
        assert b'celery-task-meta-some-task' in consumer._pubsub._subscribed_to

    def test_consume_from_subscribes_after_read_connection_error(self):
        consumer = self.get_consumer()
        consumer.start('initial')
        old = consumer._pubsub
        old.get_message.side_effect = ConnectionError()
        with patch.object(consumer, '_reconnect',
                          wraps=consumer._reconnect) as reconnect:
            consumer.consume_from('some-task')
        reconnect.assert_called_once_with()
        assert old.get_message.call_count == 1
        assert consumer._pubsub is not old
        assert consumer._pubsub._subscribed_to == {
            b'celery-task-meta-initial', b'celery-task-meta-some-task'}

    def test_drain_events_processes_message(self):
        meta = {'task_id': 'initial', 'status': states.SUCCESS}
        message = {'type': 'message', 'data': b'encoded-meta'}
        consumer = self.get_consumer()
        consumer.start('initial')
        consumer._pubsub.get_message.side_effect = None
        consumer._pubsub.get_message.return_value = message
        with patch.object(consumer, '_decode_result', return_value=meta), \
                patch.object(
                    consumer, 'on_state_change') as on_state_change:
            consumer.drain_events(timeout=0)
        on_state_change.assert_called_once_with(meta, message)

        # non-message types (e.g. subscribe confirmations) are ignored
        consumer._pubsub.get_message.return_value = {
            'type': 'subscribe', 'data': 1}
        with patch.object(
                consumer, 'on_state_change') as on_state_change:
            consumer.drain_events(timeout=0)
        on_state_change.assert_not_called()

    def test_drain_events_waits_for_socket_outside_lock(self):
        consumer = self.get_consumer()
        consumer.start('initial')
        pubsub = consumer._pubsub
        pubsub.connection.can_read.return_value = False
        waiting = threading.Event()
        release = threading.Event()

        def wait_for_data(*args, **kwargs):
            waiting.set()
            release.wait(10)
            return False

        pubsub.get_message.side_effect = wait_for_data
        drainer = threading.Thread(
            target=consumer.drain_events, kwargs={'timeout': 30})
        subscriber = threading.Thread(
            target=consumer.consume_from, args=('other',))
        with patch('celery.backends.redis._socket_readable',
                   side_effect=wait_for_data):
            drainer.start()
            try:
                assert waiting.wait(5)
                # the drainer stays blocked until the subscribe is done
                subscriber.start()
                subscriber.join(5)
                subscribed = not subscriber.is_alive()
            finally:
                release.set()
                subscriber.join(5)
                drainer.join(5)
        assert not drainer.is_alive()
        assert subscribed
        assert b'celery-task-meta-other' in pubsub._subscribed_to

    def test_drain_events_caps_socket_wait(self):
        # poll() is not woken when a reconnect closes the socket, so the
        # wait is bounded whatever timeout the caller passes.
        consumer = self.get_consumer()
        consumer.start('initial')
        pubsub = consumer._pubsub
        pubsub.connection.can_read.return_value = False
        with patch('celery.backends.redis._socket_readable',
                   return_value=False) as readable:
            consumer.drain_events(timeout=30)
            consumer.drain_events(timeout=0.2)
            consumer.drain_events(timeout=None)
        sock = pubsub.connection._sock
        assert readable.call_args_list == [
            call(sock, 1.0), call(sock, 0.2), call(sock, 1.0)]
        pubsub.subscribed = False
        pubsub.subscribed_event.wait.return_value = False
        consumer.drain_events(timeout=30)
        pubsub.subscribed_event.wait.assert_called_once_with(1.0)

    def test_drain_events_wakes_threads_waiting_behind_socket_waiter(self):
        # the message the socket waiter reads may be the one another
        # waiting thread is after, and the socket then stays quiet for it.
        consumer = self.get_consumer()
        consumer.start('initial')
        pubsub = consumer._pubsub
        data = threading.Event()
        pubsub.connection.can_read.side_effect = \
            lambda timeout=0: data.is_set()
        socket_waiting = threading.Event()
        following = threading.Event()
        read = consumer._pubsub_read
        real_wait = read.wait

        def follower_wait(timeout=None):
            following.set()
            return real_wait(timeout)

        read.wait = follower_wait

        def socket_readable(sock, timeout):
            socket_waiting.set()
            return data.wait(5)

        done = []

        def drain(name):
            consumer.drain_events(timeout=30)
            done.append(name)

        with patch('celery.backends.redis._socket_readable',
                   side_effect=socket_readable):
            reader = threading.Thread(target=drain, args=('reader',))
            other = threading.Thread(target=drain, args=('other',))
            reader.start()
            try:
                assert socket_waiting.wait(5)
                other.start()
                assert following.wait(5)
                data.set()
                other.join(5)
                other_woke = not other.is_alive()
            finally:
                data.set()
                reader.join(5)
                other.join(35)
        assert other_woke
        assert sorted(done) == ['other', 'reader']
        assert not consumer._socket_waiter

    def test_consume_from_is_not_starved_by_gevent_drainers(self):
        gevent = pytest.importorskip('gevent')
        from gevent.event import Event
        from gevent.lock import RLock
        from gevent.thread import allocate_lock

        consumer = self.get_consumer()
        consumer.start('initial')
        pubsub = consumer._pubsub
        pubsub.connection.can_read.return_value = False
        pubsub.get_message.side_effect = \
            lambda timeout=None: gevent.sleep(timeout)
        stop = Event()
        followers = []

        def drain():
            while not stop.is_set():
                consumer.drain_events(timeout=0.05)

        # gevent's RLock starves waiters the same way a monkey-patched
        # threading.RLock does, and the condition's waiter lock has to be
        # green too.
        with patch('threading._allocate_lock', allocate_lock):
            with patch('threading.RLock', RLock):
                consumer._reset_sync()
            real_wait = consumer._pubsub_read.wait

            def follower_wait(timeout=None):
                followers.append(gevent.getcurrent())
                return real_wait(timeout)

            consumer._pubsub_read.wait = follower_wait
            with patch('celery.backends.redis._socket_readable',
                       side_effect=lambda sock, timeout: gevent.sleep(timeout)):
                drainers = [gevent.spawn(drain), gevent.spawn(drain)]
                gevent.sleep(0)
                consume = gevent.spawn(consumer.consume_from, 'other')
                try:
                    consume.join(5)
                    subscribed = consume.successful()
                    gevent.sleep(0.2)
                finally:
                    stop.set()
                    consume.kill()
                    gevent.joinall(drainers, timeout=5)
                    gevent.killall(drainers)
        assert isinstance(consumer._pubsub_lock, RLock)
        assert all(g.successful() for g in drainers), \
            [g.exception for g in drainers]
        assert followers
        assert subscribed
        assert b'celery-task-meta-other' in pubsub._subscribed_to

    def test_cancel_for_does_not_block_on_busy_lock(self):
        # AsyncResult.__del__ ends up in cancel_for, and a gevent greenlet
        # being finalized cannot block on a lock.
        consumer = self.get_consumer()
        consumer.start('initial')
        pubsub = consumer._pubsub
        consumer.consume_from('some-task')
        in_subscribe = threading.Event()
        release = threading.Event()

        def slow_subscribe(*keys):
            in_subscribe.set()
            release.wait(5)
            pubsub._subscribed_to.update(keys)

        pubsub.subscribe.side_effect = slow_subscribe
        holder = threading.Thread(
            target=consumer.consume_from, args=('other',))
        holder.start()
        canceller = None
        try:
            assert in_subscribe.wait(5)
            canceller = threading.Thread(
                target=consumer.cancel_for, args=('some-task',))
            canceller.start()
            canceller.join(1)
            cancel_blocked = canceller.is_alive()
        finally:
            release.set()
            holder.join(5)
            if canceller is not None:
                canceller.join(5)
        assert not cancel_blocked
        # the lock holder unsubscribed on its way out
        assert b'celery-task-meta-some-task' not in consumer.subscribed_to
        assert b'celery-task-meta-some-task' not in pubsub._subscribed_to
        assert not consumer._pending_unsubscribe

    def test_consume_from_keeps_key_with_deferred_cancel(self):
        consumer = self.get_consumer()
        consumer.start('initial')
        key = b'celery-task-meta-some-task'
        consumer.consume_from('some-task')
        with consumer._pubsub_lock:
            other = threading.Thread(
                target=consumer.cancel_for, args=('some-task',))
            other.start()
            other.join(5)
            assert key in consumer._pending_unsubscribe
            consumer.consume_from('some-task')
        assert key in consumer.subscribed_to
        assert key in consumer._pubsub._subscribed_to
        assert not consumer._pending_unsubscribe

    def test_drain_events_skips_pubsub_replaced_while_waiting(self):
        consumer = self.get_consumer()
        consumer.start('initial')
        old = consumer._pubsub
        old.connection.can_read.return_value = False

        def reconnect(sock, timeout):
            consumer._pubsub = Mock()
            return True

        with patch('celery.backends.redis._socket_readable',
                   side_effect=reconnect):
            consumer.drain_events(timeout=1)
        old.get_message.assert_not_called()
        consumer._pubsub.get_message.assert_not_called()

    def test_drain_events_not_subscribed_waits_for_subscription(self):
        consumer = self.get_consumer()
        consumer.start('initial')
        pubsub = consumer._pubsub
        pubsub.subscribed = False
        pubsub.subscribed_event.wait.return_value = False
        with patch('celery.backends.redis._socket_readable') as readable:
            consumer.drain_events(timeout=1)
        pubsub.subscribed_event.wait.assert_called_once_with(1)
        readable.assert_not_called()
        pubsub.get_message.assert_not_called()

    def test_drain_events_without_socket_returns(self):
        consumer = self.get_consumer()
        consumer.start('initial')
        pubsub = consumer._pubsub
        pubsub.connection.can_read.side_effect = [False, True]
        pubsub.connection._sock = None
        with patch('celery.backends.redis._socket_readable') as readable:
            consumer.drain_events(timeout=None)
        readable.assert_not_called()
        pubsub.get_message.assert_called_once_with(timeout=None)

    def test_drain_events_without_sock_attribute_polls(self):
        consumer = self.get_consumer()
        consumer.start('initial')
        pubsub = consumer._pubsub
        pubsub.connection = Mock(spec=['can_read'])
        pubsub.connection.can_read.return_value = False
        with patch('celery.backends.redis._socket_readable') as readable, \
                patch('celery.backends.redis.time.sleep') as sleep:
            consumer.drain_events(timeout=30)
        sleep.assert_called_once_with(1.0)
        readable.assert_not_called()
        pubsub.get_message.assert_not_called()


class test_socket_readable:

    def test_readable_and_timeout(self):
        from celery.backends.redis import _socket_readable
        rsock, wsock = socket.socketpair()
        try:
            assert not _socket_readable(rsock, 0)
            wsock.send(b'x')
            assert _socket_readable(rsock, 1)
            assert _socket_readable(rsock, None)
        finally:
            rsock.close()
            wsock.close()

    def test_without_poll_uses_selectors(self):
        from celery.backends.redis import _socket_readable
        rsock, wsock = socket.socketpair()
        try:
            with patch('celery.backends.redis.select', spec=[]):
                assert not _socket_readable(rsock, 0)
                wsock.send(b'x')
                assert _socket_readable(rsock, 1)
        finally:
            rsock.close()
            wsock.close()

    def test_closed_socket_counts_as_readable(self):
        from celery.backends.redis import _socket_readable
        rsock, wsock = socket.socketpair()
        rsock.close()
        wsock.close()
        assert _socket_readable(rsock, 1)


class basetest_RedisBackend:
    def get_backend(self):
        from celery.backends.redis import RedisBackend

        class _RedisBackend(RedisBackend):
            redis = redis

        return _RedisBackend

    def get_E_LOST(self):
        from celery.backends.redis import E_LOST
        return E_LOST

    def create_task(self, i, group_id="group_id"):
        tid = uuid()
        task = Mock(name=f'task-{tid}')
        task.name = 'foobarbaz'
        self.app.tasks['foobarbaz'] = task
        task.request.chord = signature(task)
        task.request.id = tid
        self.b.set_chord_size(group_id, 10)
        task.request.group = group_id
        task.request.group_index = i
        return task

    @contextmanager
    def chord_context(self, size=1):
        with patch('celery.backends.redis.maybe_signature') as ms:
            request = Mock(name='request')
            request.id = 'id1'
            group_id = 'gid1'
            request.group = group_id
            request.group_index = None
            tasks = [
                self.create_task(i, group_id=request.group)
                for i in range(size)
            ]
            callback = ms.return_value = Signature('add')
            callback.id = 'id1'
            self.b.set_chord_size(group_id, size)
            callback.delay = Mock(name='callback.delay')
            yield tasks, request, callback

    def setup_method(self):
        self.Backend = self.get_backend()
        self.E_LOST = self.get_E_LOST()
        self.b = self.Backend(app=self.app)


class MyCredentialProvider(CredentialProvider):
    pass


class NonCredentialProvider:
    pass


class test_RedisBackend(basetest_RedisBackend):
    @pytest.mark.usefixtures('depends_on_current_app')
    def test_reduce(self):
        pytest.importorskip('redis')

        from celery.backends.redis import RedisBackend
        x = RedisBackend(app=self.app)
        assert loads(dumps(x))

    def test_no_redis(self):
        self.Backend.redis = None
        with pytest.raises(ImproperlyConfigured):
            self.Backend(app=self.app)

    def test_username_password_from_redis_conf(self):
        self.app.conf.redis_password = 'password'
        x = self.Backend(app=self.app)

        assert x.connparams
        assert 'username' not in x.connparams
        assert x.connparams['password'] == 'password'
        self.app.conf.redis_username = 'username'
        x = self.Backend(app=self.app)

        assert x.connparams
        assert x.connparams['username'] == 'username'
        assert x.connparams['password'] == 'password'

    def test_credential_provider_from_redis_conf(self):
        self.app.conf.redis_backend_credential_provider = "redis.CredentialProvider"
        x = self.Backend(app=self.app)

        assert x.connparams
        assert 'credential_provider' in x.connparams
        assert 'username' not in x.connparams
        assert 'password' not in x.connparams

        # with local credential provider
        self.app.conf.redis_backend_credential_provider = MyCredentialProvider()
        x = self.Backend(app=self.app)
        assert x.connparams
        assert 'credential_provider' in x.connparams
        assert 'username' not in x.connparams
        assert 'password' not in x.connparams

        # raise ImportError
        self.app.conf.redis_backend_credential_provider = "not_exist.CredentialProvider"
        with pytest.raises(ImportError):
            self.Backend(app=self.app)

        # raise value Error
        self.app.conf.redis_backend_credential_provider = NonCredentialProvider()
        with pytest.raises(ValueError):
            self.Backend(app=self.app)

    def test_url(self):
        self.app.conf.redis_socket_timeout = 30.0
        self.app.conf.redis_socket_connect_timeout = 100.0
        x = self.Backend(
            'redis://:bosco@vandelay.com:123//1', app=self.app,
        )
        assert x.connparams
        assert x.connparams['host'] == 'vandelay.com'
        assert x.connparams['db'] == 1
        assert x.connparams['port'] == 123
        assert x.connparams['password'] == 'bosco'
        assert x.connparams['socket_timeout'] == 30.0
        assert x.connparams['socket_connect_timeout'] == 100.0
        assert 'username' not in x.connparams

        x = self.Backend(
            'redis://username:bosco@vandelay.com:123//1', app=self.app,
        )
        assert x.connparams
        assert x.connparams['host'] == 'vandelay.com'
        assert x.connparams['db'] == 1
        assert x.connparams['port'] == 123
        assert x.connparams['username'] == 'username'
        assert x.connparams['password'] == 'bosco'
        assert x.connparams['socket_timeout'] == 30.0
        assert x.connparams['socket_connect_timeout'] == 100.0

    def test_url_with_decode_responses_disables_compression(self):
        self.app.conf.result_compression = 'gzip'
        backend = self.Backend(
            app=self.app, url='redis://localhost/0?decode_responses=true',
        )

        assert backend.compression is None
        assert backend.connparams['decode_responses']
        assert self.app.conf.result_compression == 'gzip'
        assert self.Backend(app=self.app).compression == 'gzip'

    def test_url_with_credential_provider(self):
        self.app.conf.redis_socket_timeout = 30.0
        self.app.conf.redis_socket_connect_timeout = 100.0
        x = self.Backend(
            'redis://:bosco@vandelay.com:123/1?credential_provider=redis.CredentialProvider', app=self.app,
        )

        assert x.connparams
        assert x.connparams['host'] == 'vandelay.com'
        assert x.connparams['db'] == 1
        assert x.connparams['port'] == 123
        assert x.connparams['socket_timeout'] == 30.0
        assert x.connparams['socket_connect_timeout'] == 100.0
        assert isinstance(x.connparams['credential_provider'], CredentialProvider)
        assert "username" not in x.connparams
        assert "password" not in x.connparams

        # without username and password
        x = self.Backend(
            'redis://@vandelay.com:123/1?credential_provider=redis.UsernamePasswordCredentialProvider', app=self.app,
        )
        assert x.connparams
        assert x.connparams['host'] == 'vandelay.com'
        assert x.connparams['db'] == 1
        assert x.connparams['port'] == 123
        assert isinstance(x.connparams['credential_provider'], CredentialProvider)

        # raise importError
        with pytest.raises(ImportError):
            self.Backend(
                'redis://@vandelay.com:123/1?credential_provider=not_exist.CredentialProvider', app=self.app,
            )

        # raise valueError
        with pytest.raises(ValueError):
            # some non-credential provider class
            # not ideal but serve purpose
            self.Backend(
                'redis://@vandelay.com:123/1?credential_provider=abc.ABC', app=self.app,
            )

    def test_timeouts_in_url_coerced(self):
        pytest.importorskip('redis')

        x = self.Backend(
            ('redis://:bosco@vandelay.com:123//1?'
             'socket_timeout=30&socket_connect_timeout=100'),
            app=self.app,
        )
        assert x.connparams
        assert x.connparams['host'] == 'vandelay.com'
        assert x.connparams['db'] == 1
        assert x.connparams['port'] == 123
        assert x.connparams['password'] == 'bosco'
        assert x.connparams['socket_timeout'] == 30
        assert x.connparams['socket_connect_timeout'] == 100

    def test_socket_url(self):
        pytest.importorskip('redis')

        self.app.conf.redis_socket_timeout = 30.0
        self.app.conf.redis_socket_connect_timeout = 100.0
        x = self.Backend(
            'socket:///tmp/redis.sock?virtual_host=/3', app=self.app,
        )
        assert x.connparams
        assert x.connparams['path'] == '/tmp/redis.sock'
        assert (x.connparams['connection_class'] is
                redis.UnixDomainSocketConnection)
        assert 'host' not in x.connparams
        assert 'port' not in x.connparams
        assert x.connparams['socket_timeout'] == 30.0
        assert 'socket_connect_timeout' not in x.connparams
        assert 'socket_keepalive' not in x.connparams
        assert x.connparams['db'] == 3

    def test_socket_keepalive(self):
        pytest.importorskip('redis')

        self.app.conf.redis_socket_keepalive = True
        x = self.Backend('redis://localhost:6379/0', app=self.app)
        assert x.connparams['socket_keepalive'] is True

    def test_backend_ssl(self):
        pytest.importorskip('redis')

        self.app.conf.redis_backend_use_ssl = {
            'ssl_cert_reqs': ssl.CERT_REQUIRED,
            'ssl_ca_certs': '/path/to/ca.crt',
            'ssl_certfile': '/path/to/client.crt',
            'ssl_keyfile': '/path/to/client.key',
        }
        self.app.conf.redis_socket_timeout = 30.0
        self.app.conf.redis_socket_connect_timeout = 100.0
        x = self.Backend(
            'rediss://:bosco@vandelay.com:123//1', app=self.app,
        )
        assert x.connparams
        assert x.connparams['host'] == 'vandelay.com'
        assert x.connparams['db'] == 1
        assert x.connparams['port'] == 123
        assert x.connparams['password'] == 'bosco'
        assert x.connparams['socket_timeout'] == 30.0
        assert x.connparams['socket_connect_timeout'] == 100.0
        assert x.connparams['ssl_cert_reqs'] == ssl.CERT_REQUIRED
        assert x.connparams['ssl_ca_certs'] == '/path/to/ca.crt'
        assert x.connparams['ssl_certfile'] == '/path/to/client.crt'
        assert x.connparams['ssl_keyfile'] == '/path/to/client.key'

        from redis.connection import SSLConnection
        assert x.connparams['connection_class'] is SSLConnection

    def test_backend_ssl_with_redis_scheme(self):
        pytest.importorskip('redis')

        self.app.conf.redis_backend_use_ssl = {
            'ssl_cert_reqs': ssl.CERT_REQUIRED,
            'ssl_ca_certs': '/path/to/ca.crt',
            'ssl_certfile': '/path/to/client.crt',
            'ssl_keyfile': '/path/to/client.key',
        }
        x = self.Backend(
            'redis://:bosco@vandelay.com:123//1', app=self.app,
        )
        assert x.connparams
        assert x.connparams['host'] == 'vandelay.com'
        assert x.connparams['db'] == 1
        assert x.connparams['port'] == 123
        assert x.connparams['password'] == 'bosco'
        assert x.connparams['ssl_cert_reqs'] == ssl.CERT_REQUIRED
        assert x.connparams['ssl_ca_certs'] == '/path/to/ca.crt'
        assert x.connparams['ssl_certfile'] == '/path/to/client.crt'
        assert x.connparams['ssl_keyfile'] == '/path/to/client.key'

        from redis.connection import SSLConnection
        assert x.connparams['connection_class'] is SSLConnection

    def test_backend_health_check_interval_ssl(self):
        pytest.importorskip('redis')

        self.app.conf.redis_backend_use_ssl = {
            'ssl_cert_reqs': ssl.CERT_REQUIRED,
            'ssl_ca_certs': '/path/to/ca.crt',
            'ssl_certfile': '/path/to/client.crt',
            'ssl_keyfile': '/path/to/client.key',
        }
        self.app.conf.redis_backend_health_check_interval = 10
        x = self.Backend(
            'rediss://:bosco@vandelay.com:123//1', app=self.app,
        )
        assert x.connparams
        assert x.connparams['host'] == 'vandelay.com'
        assert x.connparams['db'] == 1
        assert x.connparams['port'] == 123
        assert x.connparams['password'] == 'bosco'
        assert x.connparams['health_check_interval'] == 10

        from redis.connection import SSLConnection
        assert x.connparams['connection_class'] is SSLConnection

    def test_backend_health_check_interval(self):
        pytest.importorskip('redis')

        self.app.conf.redis_backend_health_check_interval = 10
        x = self.Backend(
            'redis://vandelay.com:123//1', app=self.app,
        )
        assert x.connparams
        assert x.connparams['host'] == 'vandelay.com'
        assert x.connparams['db'] == 1
        assert x.connparams['port'] == 123
        assert x.connparams['health_check_interval'] == 10

    def test_backend_health_check_interval_not_set(self):
        pytest.importorskip('redis')

        x = self.Backend(
            'redis://vandelay.com:123//1', app=self.app,
        )
        assert x.connparams
        assert x.connparams['host'] == 'vandelay.com'
        assert x.connparams['db'] == 1
        assert x.connparams['port'] == 123
        assert "health_check_interval" not in x.connparams

    def test_backend_redis_client_name(self):
        pytest.importorskip('redis')

        self.app.conf.redis_client_name = 'celery-worker'
        x = self.Backend(
            'redis://vandelay.com:123//1', app=self.app,
        )
        assert x.connparams
        assert x.connparams['host'] == 'vandelay.com'
        assert x.connparams['db'] == 1
        assert x.connparams['port'] == 123
        assert x.connparams['client_name'] == 'celery-worker'

    def test_backend_redis_client_name_not_set(self):
        pytest.importorskip('redis')

        x = self.Backend(
            'redis://vandelay.com:123//1', app=self.app,
        )
        assert x.connparams
        assert x.connparams['host'] == 'vandelay.com'
        assert x.connparams['db'] == 1
        assert x.connparams['port'] == 123
        assert x.connparams['client_name'] is None

    @pytest.mark.parametrize('cert_str', [
        "required",
        "CERT_REQUIRED",
    ])
    def test_backend_ssl_certreq_str(self, cert_str):
        pytest.importorskip('redis')

        self.app.conf.redis_backend_use_ssl = {
            'ssl_cert_reqs': cert_str,
            'ssl_ca_certs': '/path/to/ca.crt',
            'ssl_certfile': '/path/to/client.crt',
            'ssl_keyfile': '/path/to/client.key',
        }
        self.app.conf.redis_socket_timeout = 30.0
        self.app.conf.redis_socket_connect_timeout = 100.0
        x = self.Backend(
            'rediss://:bosco@vandelay.com:123//1', app=self.app,
        )
        assert x.connparams
        assert x.connparams['host'] == 'vandelay.com'
        assert x.connparams['db'] == 1
        assert x.connparams['port'] == 123
        assert x.connparams['password'] == 'bosco'
        assert x.connparams['socket_timeout'] == 30.0
        assert x.connparams['socket_connect_timeout'] == 100.0
        assert x.connparams['ssl_cert_reqs'] == ssl.CERT_REQUIRED
        assert x.connparams['ssl_ca_certs'] == '/path/to/ca.crt'
        assert x.connparams['ssl_certfile'] == '/path/to/client.crt'
        assert x.connparams['ssl_keyfile'] == '/path/to/client.key'

        from redis.connection import SSLConnection
        assert x.connparams['connection_class'] is SSLConnection

    @pytest.mark.parametrize('cert_str', [
        "required",
        "CERT_REQUIRED",
    ])
    def test_backend_ssl_url(self, cert_str):
        pytest.importorskip('redis')

        self.app.conf.redis_socket_timeout = 30.0
        self.app.conf.redis_socket_connect_timeout = 100.0
        x = self.Backend(
            'rediss://:bosco@vandelay.com:123//1?ssl_cert_reqs=%s' % cert_str,
            app=self.app,
        )
        assert x.connparams
        assert x.connparams['host'] == 'vandelay.com'
        assert x.connparams['db'] == 1
        assert x.connparams['port'] == 123
        assert x.connparams['password'] == 'bosco'
        assert x.connparams['socket_timeout'] == 30.0
        assert x.connparams['socket_connect_timeout'] == 100.0
        assert x.connparams['ssl_cert_reqs'] == ssl.CERT_REQUIRED

        from redis.connection import SSLConnection
        assert x.connparams['connection_class'] is SSLConnection

    @pytest.mark.parametrize('cert_str', [
        "none",
        "CERT_NONE",
    ])
    def test_backend_ssl_url_options(self, cert_str):
        pytest.importorskip('redis')

        x = self.Backend(
            (
                'rediss://:bosco@vandelay.com:123//1'
                '?ssl_cert_reqs={cert_str}'
                '&ssl_ca_certs=%2Fvar%2Fssl%2Fmyca.pem'
                '&ssl_certfile=%2Fvar%2Fssl%2Fredis-server-cert.pem'
                '&ssl_keyfile=%2Fvar%2Fssl%2Fprivate%2Fworker-key.pem'
            ).format(cert_str=cert_str),
            app=self.app,
        )
        assert x.connparams
        assert x.connparams['host'] == 'vandelay.com'
        assert x.connparams['db'] == 1
        assert x.connparams['port'] == 123
        assert x.connparams['password'] == 'bosco'
        assert x.connparams['ssl_cert_reqs'] == ssl.CERT_NONE
        assert x.connparams['ssl_ca_certs'] == '/var/ssl/myca.pem'
        assert x.connparams['ssl_certfile'] == '/var/ssl/redis-server-cert.pem'
        assert x.connparams['ssl_keyfile'] == '/var/ssl/private/worker-key.pem'

    @pytest.mark.parametrize('cert_str', [
        "optional",
        "CERT_OPTIONAL",
    ])
    def test_backend_ssl_url_cert_none(self, cert_str):
        pytest.importorskip('redis')

        x = self.Backend(
            'rediss://:bosco@vandelay.com:123//1?ssl_cert_reqs=%s' % cert_str,
            app=self.app,
        )
        assert x.connparams
        assert x.connparams['host'] == 'vandelay.com'
        assert x.connparams['db'] == 1
        assert x.connparams['port'] == 123
        assert x.connparams['ssl_cert_reqs'] == ssl.CERT_OPTIONAL

        from redis.connection import SSLConnection
        assert x.connparams['connection_class'] is SSLConnection

    @pytest.mark.parametrize("uri", [
        'rediss://:bosco@vandelay.com:123//1?ssl_cert_reqs=CERT_KITTY_CATS',
        'rediss://:bosco@vandelay.com:123//1'
    ])
    def test_backend_ssl_url_invalid(self, uri):
        pytest.importorskip('redis')

        with pytest.raises(ValueError):
            self.Backend(
                uri,
                app=self.app,
            )

    def test_backend_ssl_url_redis_scheme_invalid(self):
        pytest.importorskip('redis')

        with pytest.raises(ValueError):
            self.Backend(
                'redis://:bosco@vandelay.com:123//1?ssl_cert_reqs=required',
                app=self.app,
            )

    def test_conf_raises_KeyError(self):
        self.app.conf = AttributeDict({
            'result_serializer': 'json',
            'result_cache_max': 1,
            'result_expires': None,
            'accept_content': ['json'],
            'result_accept_content': ['json'],
        })
        self.Backend(app=self.app)

    @patch('celery.backends.redis.logger')
    def test_on_connection_error(self, logger):
        intervals = iter([10, 20, 30])
        exc = KeyError()
        assert self.b.on_connection_error(None, exc, intervals, 1) == 10
        logger.error.assert_called_with(
            self.E_LOST, 1, 'Inf', 'in 10.00 seconds')
        assert self.b.on_connection_error(10, exc, intervals, 2) == 20
        logger.error.assert_called_with(self.E_LOST, 2, 10, 'in 20.00 seconds')
        assert self.b.on_connection_error(10, exc, intervals, 3) == 30
        logger.error.assert_called_with(self.E_LOST, 3, 10, 'in 30.00 seconds')

    @patch('celery.backends.redis.retry_over_time')
    def test_retry_policy_conf(self, retry_over_time):
        self.app.conf.result_backend_transport_options = dict(
            retry_policy=dict(
                max_retries=2,
                interval_start=0,
                interval_step=0.01,
            ),
        )
        b = self.Backend(app=self.app)

        def fn():
            return 1

        # We don't want to re-test retry_over_time, just check we called it
        # with the expected args
        b.ensure(fn, (),)

        retry_over_time.assert_called_with(
            fn, b.connection_errors, (), {}, ANY,
            max_retries=2, interval_start=0, interval_step=0.01, interval_max=1
        )

    def test_exception_safe_to_retry(self):
        b = self.Backend(app=self.app)
        assert not b.exception_safe_to_retry(Exception("failed"))
        assert not b.exception_safe_to_retry(BaseException("failed"))
        assert not b.exception_safe_to_retry(exceptions.RedisError("redis error"))
        assert b.exception_safe_to_retry(exceptions.ConnectionError("service unavailable"))
        assert b.exception_safe_to_retry(exceptions.TimeoutError("timeout"))

    def test_additional_connection_errors(self):
        self.app.conf.result_backend_transport_options = dict(
            additional_connection_errors=(ConnectionError,),
        )
        b = self.Backend(app=self.app)
        assert ConnectionError in b.connection_errors
        assert b.exception_safe_to_retry(ConnectionError("custom"))

    def test_additional_connection_errors_string(self):
        self.app.conf.result_backend_transport_options = dict(
            additional_connection_errors=(
                't.unit.backends.test_redis.ConnectionError',
            ),
        )
        b = self.Backend(app=self.app)
        assert ConnectionError in b.connection_errors
        assert b.exception_safe_to_retry(ConnectionError("custom"))

    def test_additional_connection_errors_passed_to_result_consumer(self):
        self.app.conf.result_backend_transport_options = dict(
            additional_connection_errors=(ConnectionError,),
        )
        b = self.Backend(app=self.app)
        assert ConnectionError in b.result_consumer._connection_errors

    def test_additional_connection_errors_empty(self):
        self.app.conf.result_backend_transport_options = dict(
            additional_connection_errors=(),
        )
        b = self.Backend(app=self.app)
        assert ConnectionError not in b.connection_errors

    def test_additional_connection_errors_not_set(self):
        self.app.conf.result_backend_transport_options = {}
        b = self.Backend(app=self.app)
        assert ConnectionError not in b.connection_errors

    def test_additional_connection_errors_none(self):
        self.app.conf.result_backend_transport_options = dict(
            additional_connection_errors=None,
        )
        b = self.Backend(app=self.app)
        assert ConnectionError not in b.connection_errors

    def test_additional_connection_errors_non_iterable(self):
        # A bare non-iterable value is wrapped as a one-element sequence, then
        # ignored when it is not an exception class.
        self.app.conf.result_backend_transport_options = dict(
            additional_connection_errors=42,
        )
        b = self.Backend(app=self.app)
        assert 42 not in b.connection_errors
        assert ConnectionError not in b.connection_errors

    def test_on_task_call_consumes_when_join_will_not_block(self):
        with patch('celery.backends.redis.task_join_will_block',
                   return_value=False), \
                patch.object(self.b.result_consumer, 'consume_from') as consume:
            self.b.on_task_call(Mock(name='producer'), 'tid-1')
        consume.assert_called_once_with('tid-1')

    def test_on_task_call_skips_when_join_will_block(self):
        with patch('celery.backends.redis.task_join_will_block',
                   return_value=True), \
                patch.object(self.b.result_consumer, 'consume_from') as consume:
            self.b.on_task_call(Mock(name='producer'), 'tid-1')
        consume.assert_not_called()

    def test_additional_connection_errors_scalar_class(self):
        self.app.conf.result_backend_transport_options = dict(
            additional_connection_errors=ConnectionError,
        )
        b = self.Backend(app=self.app)
        assert ConnectionError in b.connection_errors

    def test_additional_connection_errors_scalar_string(self):
        self.app.conf.result_backend_transport_options = dict(
            additional_connection_errors=(
                't.unit.backends.test_redis.ConnectionError'
            ),
        )
        b = self.Backend(app=self.app)
        assert ConnectionError in b.connection_errors

    def test_additional_connection_errors_non_exception_ignored(self):
        self.app.conf.result_backend_transport_options = dict(
            additional_connection_errors=(ConnectionError, int),
        )
        b = self.Backend(app=self.app)
        assert ConnectionError in b.connection_errors
        assert int not in b.connection_errors

    def test_additional_connection_errors_non_type_ignored(self):
        self.app.conf.result_backend_transport_options = dict(
            additional_connection_errors=(ConnectionError, 42),
        )
        b = self.Backend(app=self.app)
        assert ConnectionError in b.connection_errors

    def test_additional_connection_errors_bad_import_ignored(self):
        self.app.conf.result_backend_transport_options = dict(
            additional_connection_errors=(
                ConnectionError, 'no.such.module.Error',
            ),
        )
        b = self.Backend(app=self.app)
        assert ConnectionError in b.connection_errors

    def test_incr(self):
        self.b.client = Mock(name='client')
        self.b.incr('foo')
        self.b.client.incr.assert_called_with('foo')

    def test_expire(self):
        self.b.client = Mock(name='client')
        self.b.expire('foo', 300)
        self.b.client.expire.assert_called_with('foo', 300)

    def test_apply_chord(self, unlock='celery.chord_unlock'):
        self.app.tasks[unlock] = Mock()
        header_result_args = (
            uuid(),
            [self.app.AsyncResult(x) for x in range(3)],
        )
        self.b.apply_chord(header_result_args, None)
        assert self.app.tasks[unlock].apply_async.call_count == 0

    def test_unpack_chord_result(self):
        self.b.exception_to_python = Mock(name='etp')
        decode = Mock(name='decode')
        exc = KeyError()
        tup = decode.return_value = (1, 'id1', states.FAILURE, exc)
        with pytest.raises(ChordError):
            self.b._unpack_chord_result(tup, decode)
        decode.assert_called_with(tup)
        self.b.exception_to_python.assert_called_with(exc)

        exc = ValueError()
        tup = decode.return_value = (2, 'id2', states.RETRY, exc)
        ret = self.b._unpack_chord_result(tup, decode)
        self.b.exception_to_python.assert_called_with(exc)
        assert ret is self.b.exception_to_python()

    def test_on_chord_part_return_no_gid_or_tid(self):
        request = Mock(name='request')
        request.id = request.group = request.group_index = None
        assert self.b.on_chord_part_return(request, 'SUCCESS', 10) is None

    def test_ConnectionPool(self):
        self.b.redis = Mock(name='redis')
        assert self.b._ConnectionPool is None
        assert self.b.ConnectionPool is self.b.redis.ConnectionPool
        assert self.b.ConnectionPool is self.b.redis.ConnectionPool

    def test_expires_defaults_to_config(self):
        self.app.conf.result_expires = 10
        b = self.Backend(expires=None, app=self.app)
        assert b.expires == 10

    def test_expires_is_int(self):
        b = self.Backend(expires=48, app=self.app)
        assert b.expires == 48

    def test_add_to_chord(self):
        b = self.Backend('redis://', app=self.app)
        gid = uuid()
        b.add_to_chord(gid, 'sig')
        b.client.incr.assert_called_with(b.get_key_for_group(gid, '.t'), 1)

    def test_set_chord_size(self):
        b = self.Backend('redis://', app=self.app)
        gid = uuid()
        b.set_chord_size(gid, 10)
        b.client.delete.assert_called_once_with(
            b.get_key_for_group(gid, '.c'),
        )
        b.client.set.assert_called_with(
            b.get_key_for_group(gid, '.s'), 10, ex=86400)

    @pytest.mark.parametrize('chord_expires,ex', [
        (600, 600),
        (timedelta(hours=1), 3600),
        (0, None),
    ])
    def test_set_chord_size_uses_chord_expires(self, chord_expires, ex):
        self.app.conf.result_chord_expires = chord_expires
        b = self.Backend('redis://', app=self.app)
        gid = uuid()
        b.set_chord_size(gid, 10)
        b.client.set.assert_called_with(
            b.get_key_for_group(gid, '.s'), 10, ex=ex)

    def test_expires_is_None(self):
        b = self.Backend(expires=None, app=self.app)
        assert b.expires == self.app.conf.result_expires.total_seconds()

    def test_expires_is_timedelta(self):
        b = self.Backend(expires=timedelta(minutes=1), app=self.app)
        assert b.expires == 60

    def test_mget(self):
        assert self.b.mget(['a', 'b', 'c'])
        self.b.client.mget.assert_called_with(['a', 'b', 'c'])

    def test_set_no_expire(self):
        self.b.expires = None
        self.b._set_with_state('foo', 'bar', states.SUCCESS)

    def test_process_cleanup(self):
        self.b.process_cleanup()

    def test_get_set_forget(self):
        tid = uuid()
        self.b.store_result(tid, 42, states.SUCCESS)
        assert self.b.get_state(tid) == states.SUCCESS
        assert self.b.get_result(tid) == 42
        self.b.forget(tid)
        assert self.b.get_state(tid) == states.PENDING

    def test_set_expires(self):
        self.b = self.Backend(expires=512, app=self.app)
        tid = uuid()
        key = self.b.get_key_for_task(tid)
        self.b.store_result(tid, 42, states.SUCCESS)
        self.b.client.expire.assert_called_with(
            key, 512,
        )

    @pytest.mark.parametrize('state,expires', [
        (states.FAILURE, 1024),
        (states.SUCCESS, 512),
    ])
    def test_failure_expires(self, state, expires):
        self.app.conf.result_failure_expires = 1024
        self.b = self.Backend(expires=512, app=self.app)
        tid = uuid()
        self.b.store_result(tid, 42, state)
        self.b.client.expire.assert_called_with(
            self.b.get_key_for_task(tid), expires)

    def test_failure_expires_defaults_to_result_expires(self):
        self.b = self.Backend(expires=512, app=self.app)
        assert self.b.failure_expires == 512

    def test_failure_expires_zero_never_expires(self):
        self.app.conf.result_failure_expires = 0
        self.b = self.Backend(expires=512, app=self.app)
        self.b.store_result(uuid(), 42, states.FAILURE)
        self.b.client.expire.assert_not_called()

    def test_failure_expires_does_not_warn(self, recwarn):
        self.app.conf.result_failure_expires = 1024
        self.Backend(app=self.app)
        assert not [w for w in recwarn if 'result_failure_expires' in str(w.message)]

    def test_set_raises_error_on_large_value(self):
        with pytest.raises(BackendStoreError):
            self.b.set('key', 'x' * (self.b._MAX_STR_VALUE_SIZE + 1))

    def test_driver_info_with_driverinfo_class(self):
        """Test that DriverInfo is used when available."""
        from celery import __version__

        # Mock DriverInfo class and instance
        mock_driver_info_instance = Mock()
        mock_add_upstream_result = Mock()
        mock_driver_info_instance.add_upstream_driver.return_value = mock_add_upstream_result

        mock_driver_info_class = Mock(return_value=mock_driver_info_instance)

        with patch('redis.DriverInfo', mock_driver_info_class, create=True):
            x = self.Backend(app=self.app)

            # Should have driver_info in connparams
            assert 'driver_info' in x.connparams
            assert x.connparams['driver_info'] == mock_add_upstream_result

            # Verify DriverInfo() was called and add_upstream_driver was called
            mock_driver_info_class.assert_called_once_with()
            mock_driver_info_instance.add_upstream_driver.assert_called_once_with(
                'celery',
                __version__
            )

    def test_driver_info_fallback_to_lib_name(self):
        """Test fallback to lib_name/lib_version when DriverInfo not available."""
        from celery import __version__

        # Ensure DriverInfo import fails
        with patch('redis.DriverInfo', side_effect=ImportError, create=True):
            # Mock redis.__version__ to test lib_version
            with patch('redis.__version__', '5.0.8'):
                x = self.Backend(app=self.app)

                # Should have lib_name/lib_version in connparams
                assert 'lib_name' in x.connparams
                assert 'lib_version' in x.connparams
                # lib_name should follow redis-py convention
                assert x.connparams['lib_name'] == f'redis-py(celery_v{__version__})'
                # lib_version should be redis-py version
                assert x.connparams['lib_version'] == '5.0.8'
                # Should NOT have driver_info
                assert 'driver_info' not in x.connparams

    def test_driver_info_fallback_with_attribute_error(self):
        """Test fallback when DriverInfo raises AttributeError."""
        from celery import __version__

        # Ensure DriverInfo raises AttributeError
        with patch('redis.DriverInfo', side_effect=AttributeError, create=True):
            # Mock redis.__version__ to test lib_version
            with patch('redis.__version__', '5.0.8'):
                x = self.Backend(app=self.app)

                # Should have lib_name/lib_version in connparams
                assert 'lib_name' in x.connparams
                assert 'lib_version' in x.connparams
                assert x.connparams['lib_name'] == f'redis-py(celery_v{__version__})'
                assert x.connparams['lib_version'] == '5.0.8'
                # Should NOT have driver_info
                assert 'driver_info' not in x.connparams

    def test_driver_info_fallback_redis_version_unknown(self):
        """Test fallback when redis.__version__ is not available."""
        import redis

        from celery import __version__

        # Ensure DriverInfo import fails
        with patch('redis.DriverInfo', side_effect=ImportError, create=True):
            # Save original __version__ and delete it temporarily
            original_version = getattr(redis, '__version__', None)
            try:
                if hasattr(redis, '__version__'):
                    delattr(redis, '__version__')

                x = self.Backend(app=self.app)

                # Should have lib_name/lib_version in connparams
                assert 'lib_name' in x.connparams
                assert 'lib_version' in x.connparams
                assert x.connparams['lib_name'] == f'redis-py(celery_v{__version__})'
                # lib_version should be 'unknown' when redis.__version__ not available
                assert x.connparams['lib_version'] == 'unknown'
                # Should NOT have driver_info
                assert 'driver_info' not in x.connparams
            finally:
                # Restore original __version__
                if original_version is not None:
                    redis.__version__ = original_version


class test_RedisBackend_result_compression(basetest_RedisBackend):
    """Round trips across the backend boundary, not through encode() alone.

    ``store_result`` and ``get_result`` go through the backend's own set and
    get, so a payload that the backend altered on the way in or out would
    show up here even though the encoding tests in ``test_base`` pass.
    """

    def stored(self, tid):
        return self.b.client.keyspace[self.b.get_key_for_task(tid)]

    def backend(self, compression='gzip', serializer='json'):
        self.app.conf.result_serializer = serializer
        self.app.conf.accept_content = [serializer]
        self.app.conf.result_compression = compression
        self.b = self.Backend(app=self.app)
        return self.b

    def test_store_and_get_compressed_result(self):
        b = self.backend()
        assert b.compression == 'gzip'
        tid = uuid()
        result = {'value': 'a repetitive value ' * 40}
        b.store_result(tid, result, states.SUCCESS)

        assert self.stored(tid).startswith(COMPRESSED_PAYLOAD_MAGIC)
        assert b.get_state(tid) == states.SUCCESS
        assert b.get_result(tid) == result

    def test_compressed_result_is_smaller_on_the_wire(self):
        result = {'value': 'a repetitive value ' * 40}
        tid = uuid()
        self.backend(compression=None).store_result(tid, result, states.SUCCESS)
        plain = len(self.stored(tid))
        self.backend().store_result(tid, result, states.SUCCESS)
        assert len(self.stored(tid)) < plain

    def test_store_and_get_compressed_binary_serializer_result(self):
        # kombu's dumps returns bytes for pickle, so the payload is bytes
        # before compression as well as after it. That is the combination
        # that a write path assuming str breaks on.
        b = self.backend(serializer='pickle')
        tid = uuid()
        result = {'value': b'\x00\x01\x02\xff', 'text': 'a value ' * 40}
        b.store_result(tid, result, states.SUCCESS)

        assert self.stored(tid).startswith(COMPRESSED_PAYLOAD_MAGIC)
        assert b.get_result(tid) == result

    def test_get_result_written_before_compression(self):
        tid = uuid()
        self.backend(compression=None).store_result(tid, {'foo': 'bar'},
                                                    states.SUCCESS)
        key = self.b.get_key_for_task(tid)
        # A real Redis hands the payload back as bytes whatever went in.
        written = ensure_bytes(self.stored(tid))
        assert not written.startswith(COMPRESSED_PAYLOAD_MAGIC)

        b = self.backend()
        b.client.keyspace[key] = written
        assert b.get_result(tid) == {'foo': 'bar'}


class test_RedisBackend_chords_simple(basetest_RedisBackend):
    @pytest.fixture(scope="class", autouse=True)
    def simple_header_result(self):
        with patch(
            "celery.result.GroupResult.restore", return_value=None,
        ) as p:
            yield p

    def test_on_chord_part_return(self):
        tasks = [self.create_task(i) for i in range(10)]
        random.shuffle(tasks)

        for i in range(10):
            self.b.on_chord_part_return(tasks[i].request, states.SUCCESS, i)
            assert self.b.client.zadd.call_count
            self.b.client.zadd.reset_mock()
        assert self.b.client.zrangebyscore.call_count
        jkey = self.b.get_key_for_group('group_id', '.j')
        tkey = self.b.get_key_for_group('group_id', '.t')
        skey = self.b.get_key_for_group('group_id', '.s')
        dkey = self.b.get_key_for_group('group_id', '.d')
        self.b.client.delete.assert_has_calls([call(jkey), call(tkey), call(skey), call(dkey)])
        self.b.client.expire.assert_has_calls([
            call(jkey, 86400), call(tkey, 86400), call(skey, 86400), call(dkey, 86400),
        ])

    @pytest.mark.parametrize('result_expires,group_expires', [
        (100, 600),
        (86400, 86400),
        (None, None),
    ])
    def test_on_chord_part_return_uses_chord_expires(
            self, result_expires, group_expires):
        self.app.conf.result_expires = result_expires
        self.app.conf.result_chord_expires = 600
        self.b = self.Backend(app=self.app)
        task = self.create_task(0)
        self.b.client.expire.reset_mock()
        self.b.on_chord_part_return(task.request, states.SUCCESS, 0)
        jkey = self.b.get_key_for_group('group_id', '.j')
        tkey = self.b.get_key_for_group('group_id', '.t')
        skey = self.b.get_key_for_group('group_id', '.s')
        dkey = self.b.get_key_for_group('group_id', '.d')
        gkey = self.b.get_key_for_group('group_id')
        expected = [call(jkey, 600), call(tkey, 600), call(skey, 600), call(dkey, 600)]
        if group_expires:
            expected.append(call(gkey, group_expires))
        assert self.b.client.expire.call_args_list == expected

    def test_set_chord_key_raises_error_on_large_value(self):
        with pytest.raises(BackendStoreError):
            self.b._set_chord_key(
                'key', 'x' * (self.b._MAX_STR_VALUE_SIZE + 1))

    def test_on_chord_part_return__unordered(self):
        self.app.conf.result_backend_transport_options = dict(
            result_chord_ordered=False,
        )

        tasks = [self.create_task(i) for i in range(10)]
        random.shuffle(tasks)

        for i in range(10):
            self.b.on_chord_part_return(tasks[i].request, states.SUCCESS, i)
            assert self.b.client.rpush.call_count
            self.b.client.rpush.reset_mock()
        assert self.b.client.lrange.call_count
        jkey = self.b.get_key_for_group('group_id', '.j')
        tkey = self.b.get_key_for_group('group_id', '.t')
        self.b.client.delete.assert_has_calls([call(jkey), call(tkey)])
        self.b.client.expire.assert_has_calls([
            call(jkey, 86400), call(tkey, 86400),
        ])

    def test_on_chord_part_return__ordered(self):
        self.app.conf.result_backend_transport_options = dict(
            result_chord_ordered=True,
        )

        tasks = [self.create_task(i) for i in range(10)]
        random.shuffle(tasks)

        for i in range(10):
            self.b.on_chord_part_return(tasks[i].request, states.SUCCESS, i)
            assert self.b.client.zadd.call_count
            self.b.client.zadd.reset_mock()
        assert self.b.client.zrangebyscore.call_count
        jkey = self.b.get_key_for_group('group_id', '.j')
        tkey = self.b.get_key_for_group('group_id', '.t')
        self.b.client.delete.assert_has_calls([call(jkey), call(tkey)])
        self.b.client.expire.assert_has_calls([
            call(jkey, 86400), call(tkey, 86400),
        ])

    def test_on_chord_part_return_no_expiry(self):
        old_chord_expires = self.app.conf.result_chord_expires
        old_expires = self.b.expires
        self.app.conf.result_chord_expires = 0
        self.b.expires = 0
        # Reinitialize backend to pick up new config
        self.b = self.Backend(app=self.app)
        tasks = [self.create_task(i) for i in range(10)]
        self.b.set_chord_size('group_id', 10)

        for i in range(10):
            self.b.on_chord_part_return(tasks[i].request, states.SUCCESS, i)
            assert self.b.client.zadd.call_count
            self.b.client.zadd.reset_mock()
        assert self.b.client.zrangebyscore.call_count
        jkey = self.b.get_key_for_group('group_id', '.j')
        tkey = self.b.get_key_for_group('group_id', '.t')
        skey = self.b.get_key_for_group('group_id', '.s')
        dkey = self.b.get_key_for_group('group_id', '.d')
        self.b.client.delete.assert_has_calls([call(jkey), call(tkey), call(skey), call(dkey)], any_order=True)
        # When chord_expires is 0, chord keys (.j, .t, .s, .d) don't expire
        # but the claim key (.c) gets a default timeout for crash recovery
        # Verify chord keys were not expired
        for key in [jkey, tkey, skey, dkey]:
            for call_args in self.b.client.expire.call_args_list:
                assert call_args[0][0] != key

        self.app.conf.result_chord_expires = old_chord_expires
        self.b.expires = old_expires

    def test_on_chord_part_return_expire_set_to_zero(self):
        old_chord_expires = self.app.conf.result_chord_expires
        old_expires = self.b.expires
        self.app.conf.result_chord_expires = 0
        self.b.expires = 0
        # Reinitialize backend to pick up new config
        self.b = self.Backend(app=self.app)
        tasks = [self.create_task(i) for i in range(10)]

        for i in range(10):
            self.b.on_chord_part_return(tasks[i].request, states.SUCCESS, i)
            assert self.b.client.zadd.call_count
            self.b.client.zadd.reset_mock()
        assert self.b.client.zrangebyscore.call_count
        jkey = self.b.get_key_for_group('group_id', '.j')
        tkey = self.b.get_key_for_group('group_id', '.t')
        skey = self.b.get_key_for_group('group_id', '.s')
        dkey = self.b.get_key_for_group('group_id', '.d')
        ckey = self.b.get_key_for_group('group_id', '.c')
        self.b.client.delete.assert_has_calls(
            [call(jkey), call(tkey), call(skey), call(dkey)],
            any_order=True
        )
        # With the new implementation, cleanup leaves a 'done' marker in ckey
        # instead of deleting it
        self.b.client.set.assert_any_call(ckey, b'done', ex=ANY)
        # When chord_expires is 0, chord keys (.j, .t, .s, .d) don't expire
        # but the claim key (.c) gets a default timeout for crash recovery
        # Verify chord keys were not expired, but claim key was
        for key in [jkey, tkey, skey, dkey]:
            for call_args in self.b.client.expire.call_args_list:
                assert call_args[0][0] != key
        # The claim key should have been expired with the default timeout
        claim_expired = any(call_args[0][0] == ckey for call_args in self.b.client.expire.call_args_list)
        assert claim_expired

        self.app.conf.result_chord_expires = old_chord_expires
        self.b.expires = old_expires

    def test_on_chord_part_return_no_expiry__unordered(self):
        self.app.conf.result_backend_transport_options = dict(
            result_chord_ordered=False,
        )

        old_chord_expires = self.app.conf.result_chord_expires
        old_expires = self.b.expires
        self.app.conf.result_chord_expires = 0
        self.b.expires = 0
        # Reinitialize backend to pick up new config
        self.b = self.Backend(app=self.app)
        tasks = [self.create_task(i) for i in range(10)]

        for i in range(10):
            self.b.on_chord_part_return(tasks[i].request, states.SUCCESS, i)
            assert self.b.client.rpush.call_count
            self.b.client.rpush.reset_mock()
        assert self.b.client.lrange.call_count
        jkey = self.b.get_key_for_group('group_id', '.j')
        tkey = self.b.get_key_for_group('group_id', '.t')
        skey = self.b.get_key_for_group('group_id', '.s')
        dkey = self.b.get_key_for_group('group_id', '.d')
        ckey = self.b.get_key_for_group('group_id', '.c')
        self.b.client.delete.assert_has_calls(
            [call(jkey), call(tkey), call(skey), call(dkey)],
            any_order=True
        )
        # With the new implementation, cleanup leaves a 'done' marker in ckey
        # instead of deleting it
        self.b.client.set.assert_any_call(ckey, b'done', ex=ANY)
        # When chord_expires is 0, chord keys don't expire but claim gets default timeout
        for key in [jkey, tkey, skey, dkey]:
            for call_args in self.b.client.expire.call_args_list:
                assert call_args[0][0] != key
        claim_expired = any(call_args[0][0] == ckey for call_args in self.b.client.expire.call_args_list)
        assert claim_expired

        self.app.conf.result_chord_expires = old_chord_expires
        self.b.expires = old_expires

    def test_on_chord_part_return_no_expiry__ordered(self):
        self.app.conf.result_backend_transport_options = dict(
            result_chord_ordered=True,
        )

        old_chord_expires = self.app.conf.result_chord_expires
        old_expires = self.b.expires
        self.app.conf.result_chord_expires = 0
        self.b.expires = 0
        # Reinitialize backend to pick up new config
        self.b = self.Backend(app=self.app)
        tasks = [self.create_task(i) for i in range(10)]

        for i in range(10):
            self.b.on_chord_part_return(tasks[i].request, states.SUCCESS, i)
            assert self.b.client.zadd.call_count
            self.b.client.zadd.reset_mock()
        assert self.b.client.zrangebyscore.call_count
        jkey = self.b.get_key_for_group('group_id', '.j')
        tkey = self.b.get_key_for_group('group_id', '.t')
        skey = self.b.get_key_for_group('group_id', '.s')
        dkey = self.b.get_key_for_group('group_id', '.d')
        ckey = self.b.get_key_for_group('group_id', '.c')
        self.b.client.delete.assert_has_calls(
            [call(jkey), call(tkey), call(skey), call(dkey)],
            any_order=True
        )
        # With the new implementation, cleanup leaves a 'done' marker in ckey
        # instead of deleting it
        self.b.client.set.assert_any_call(ckey, b'done', ex=ANY)
        # When chord_expires is 0, chord keys don't expire but claim gets default timeout
        for key in [jkey, tkey, skey, dkey]:
            for call_args in self.b.client.expire.call_args_list:
                assert call_args[0][0] != key
        claim_expired = any(call_args[0][0] == ckey for call_args in self.b.client.expire.call_args_list)
        assert claim_expired

        self.app.conf.result_chord_expires = old_chord_expires
        self.b.expires = old_expires

    def test_on_chord_part_return__success(self):
        with self.chord_context(2) as (tasks, _, callback):
            self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 10)
            callback.delay.assert_not_called()
            self.b.on_chord_part_return(tasks[1].request, states.SUCCESS, 20)
            callback.delay.assert_called_with([10, 20])

    def test_on_chord_part_return__success__unordered(self):
        self.app.conf.result_backend_transport_options = dict(
            result_chord_ordered=False,
        )

        with self.chord_context(2) as (tasks, _, callback):
            self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 10)
            callback.delay.assert_not_called()
            self.b.on_chord_part_return(tasks[1].request, states.SUCCESS, 20)
            callback.delay.assert_called_with([10, 20])

    def test_on_chord_part_return__success__ordered(self):
        self.app.conf.result_backend_transport_options = dict(
            result_chord_ordered=True,
        )

        with self.chord_context(2) as (tasks, _, callback):
            self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 10)
            callback.delay.assert_not_called()
            self.b.on_chord_part_return(tasks[1].request, states.SUCCESS, 20)
            callback.delay.assert_called_with([10, 20])

    @pytest.mark.parametrize('ordered', [False, True])
    def test_on_chord_part_return_retries_only_the_body_publish(self, ordered):
        self.app.conf.result_backend_transport_options = {'result_chord_ordered': ordered}
        self.app.conf.task_publish_retry_policy = {
            'max_retries': 2, 'interval_start': 0, 'interval_step': 0, 'interval_max': 0,
        }
        with self.chord_context(1) as (_, request, callback):
            callback.task = 'foobarbaz'
            message = self.app.amqp.as_task_v2(uuid(), 'foobarbaz', create_sent_event=False)
            producer = Mock(name='producer')
            producer.connection.recoverable_connection_errors = ()
            producer.publish.side_effect = [OperationalError('refused'), None]

            def delay(ret):
                assert _callback_publish_retry.get() is True
                self.app.amqp.send_task_message(producer, 'foobarbaz', message)

            callback.delay = Mock(side_effect=delay)
            self.b.on_chord_part_return(request, states.SUCCESS, 10)
            assert producer.publish.call_count == 2
            assert self.b.get_key_for_group(request.group, '.s') not in self.b.client.keyspace

    def test_on_chord_part_return__callback_raises(self):
        with self.chord_context(1) as (_, request, callback):
            callback.delay.side_effect = KeyError(10)
            task = self.app._tasks['add'] = Mock(name='add_task')
            self.b.on_chord_part_return(request, states.SUCCESS, 10)
            task.backend.fail_from_current_stack.assert_called_with(
                callback.id, exc=ANY,
            )

    def test_on_chord_part_return__callback_raises__unordered(self):
        self.app.conf.result_backend_transport_options = dict(
            result_chord_ordered=False,
        )

        with self.chord_context(1) as (_, request, callback):
            callback.delay.side_effect = KeyError(10)
            task = self.app._tasks['add'] = Mock(name='add_task')
            self.b.on_chord_part_return(request, states.SUCCESS, 10)
            task.backend.fail_from_current_stack.assert_called_with(
                callback.id, exc=ANY,
            )

    def test_on_chord_part_return__callback_raises__ordered(self):
        self.app.conf.result_backend_transport_options = dict(
            result_chord_ordered=True,
        )

        with self.chord_context(1) as (_, request, callback):
            callback.delay.side_effect = KeyError(10)
            task = self.app._tasks['add'] = Mock(name='add_task')
            self.b.on_chord_part_return(request, states.SUCCESS, 10)
            task.backend.fail_from_current_stack.assert_called_with(
                callback.id, exc=ANY,
            )

    def test_on_chord_part_return__ChordError(self):
        with self.chord_context(1) as (_, request, callback):
            self.b.client.pipeline = ContextMock()
            self.b.client.pipeline.side_effect = ChordError()
            task = self.app._tasks['add'] = Mock(name='add_task')
            self.b.on_chord_part_return(request, states.SUCCESS, 10)
            task.backend.fail_from_current_stack.assert_called_with(
                callback.id, exc=ANY,
            )

    def test_on_chord_part_return__ChordError__unordered(self):
        self.app.conf.result_backend_transport_options = dict(
            result_chord_ordered=False,
        )

        with self.chord_context(1) as (_, request, callback):
            self.b.client.pipeline = ContextMock()
            self.b.client.pipeline.side_effect = ChordError()
            task = self.app._tasks['add'] = Mock(name='add_task')
            self.b.on_chord_part_return(request, states.SUCCESS, 10)
            task.backend.fail_from_current_stack.assert_called_with(
                callback.id, exc=ANY,
            )

    def test_on_chord_part_return__ChordError__ordered(self):
        self.app.conf.result_backend_transport_options = dict(
            result_chord_ordered=True,
        )

        with self.chord_context(1) as (_, request, callback):
            self.b.client.pipeline = ContextMock()
            self.b.client.pipeline.side_effect = ChordError()
            task = self.app._tasks['add'] = Mock(name='add_task')
            self.b.on_chord_part_return(request, states.SUCCESS, 10)
            task.backend.fail_from_current_stack.assert_called_with(
                callback.id, exc=ANY,
            )

    def test_on_chord_part_return__other_error(self):
        with self.chord_context(1) as (_, request, callback):
            self.b.client.pipeline = ContextMock()
            self.b.client.pipeline.side_effect = RuntimeError()
            task = self.app._tasks['add'] = Mock(name='add_task')
            self.b.on_chord_part_return(request, states.SUCCESS, 10)
            task.backend.fail_from_current_stack.assert_called_with(
                callback.id, exc=ANY,
            )

    def test_on_chord_part_return__other_error__unordered(self):
        self.app.conf.result_backend_transport_options = dict(
            result_chord_ordered=False,
        )

        with self.chord_context(1) as (_, request, callback):
            self.b.client.pipeline = ContextMock()
            self.b.client.pipeline.side_effect = RuntimeError()
            task = self.app._tasks['add'] = Mock(name='add_task')
            self.b.on_chord_part_return(request, states.SUCCESS, 10)
            task.backend.fail_from_current_stack.assert_called_with(
                callback.id, exc=ANY,
            )

    def test_on_chord_part_return__other_error__ordered(self):
        self.app.conf.result_backend_transport_options = dict(
            result_chord_ordered=True,
        )

        with self.chord_context(1) as (_, request, callback):
            self.b.client.pipeline = ContextMock()
            self.b.client.pipeline.side_effect = RuntimeError()
            task = self.app._tasks['add'] = Mock(name='add_task')
            self.b.on_chord_part_return(request, states.SUCCESS, 10)
            task.backend.fail_from_current_stack.assert_called_with(
                callback.id, exc=ANY,
            )

    @pytest.mark.parametrize('ordered', (True, False))
    @pytest.mark.parametrize(['dup_state', 'dup_result'], [
        # The header task was executed again and returned another value
        (states.SUCCESS, 99),
        # An "already done" idempotency guard returned early
        (states.SUCCESS, None),
        # The worker was lost after the part was recorded (#10724)
        (states.FAILURE, WorkerLostError()),
    ])
    def test_on_chord_part_return__duplicate_part(
        self, ordered, dup_state, dup_result,
    ):
        self.app.conf.result_backend_transport_options = dict(
            result_chord_ordered=ordered,
        )

        with self.chord_context(3) as (tasks, _, callback):
            jkey = self.b.get_key_for_group(tasks[0].request.group, '.j')
            self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 10)
            self.b.on_chord_part_return(tasks[0].request, dup_state, dup_result)
            assert len(self.b.client.keyspace[jkey]) == 1
            self.b.on_chord_part_return(tasks[1].request, states.SUCCESS, 20)
            callback.delay.assert_not_called()
            self.b.on_chord_part_return(tasks[2].request, states.SUCCESS, 30)
            callback.delay.assert_called_once_with([10, 20, 30])
            # A duplicate arriving after the chord completed is ignored
            self.b.on_chord_part_return(tasks[2].request, states.SUCCESS, 99)
            callback.delay.assert_called_once_with([10, 20, 30])

    @pytest.mark.parametrize('join_error', (False, True))
    def test_on_chord_part_return__duplicate_after_chord_failed(self, join_error):
        if join_error:
            # Reading the results fails with an error other than ChordError
            self.b._unpack_chord_result = Mock(side_effect=RuntimeError())
        with self.chord_context(2) as (tasks, _, callback):
            jkey = self.b.get_key_for_group(tasks[0].request.group, '.j')
            with patch.object(self.b, 'chord_error_from_stack') as chord_error:
                self.b.on_chord_part_return(tasks[0].request, states.FAILURE, KeyError('x'))
                self.b.on_chord_part_return(tasks[1].request, states.SUCCESS, 20)
                assert chord_error.call_count == 1
                # The results are kept, so the user can look at them
                assert len(self.b.client.keyspace[jkey]) == 2
                # A copy of a header part arrives after the chord failed
                self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 10)
                assert chord_error.call_count == 1
                callback.delay.assert_not_called()

    def test_on_chord_part_return__last_part_runs_again(self):
        with self.chord_context(2) as (tasks, _, callback):
            self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 10)
            # The last part is saved, but its worker is lost before the body
            # is sent, so the redelivered part must still send it.
            request = tasks[1].request
            keys = [self.b.get_key_for_group(request.group, suffix)
                    for suffix in ('.j', '.t', '.s', '.d', '', '.c')]
            encoded = self.b.encode([1, request.id, states.SUCCESS,
                                     self.b.encode_result(20, states.SUCCESS)])
            # This call simulates the worker recording the part but crashing before cleanup
            readycount, totaldiff, chord_size_bytes, claimed = self.b._chord_part_return_script(
                keys=keys, args=[request.id, encoded, 1, request.group_index, 0, 0, 0, None])
            callback.delay.assert_not_called()
            self.b.on_chord_part_return(request, states.SUCCESS, 20)
            callback.delay.assert_called_once_with([10, 20])

    @pytest.mark.parametrize('ordered', (True, False))
    def test_on_chord_part_return__same_task_id_at_two_indexes(self, ordered):
        # A header that reuses one frozen signature has its task id twice
        # (with different results; equal ones merge in the ordered zset)
        self.app.conf.result_backend_transport_options = dict(
            result_chord_ordered=ordered,
        )

        with self.chord_context(2) as (tasks, _, callback):
            tasks[1].request.id = tasks[0].request.id
            self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 10)
            self.b.on_chord_part_return(tasks[1].request, states.SUCCESS, 20)
            callback.delay.assert_called_once_with([10, 20])

    @pytest.mark.parametrize(['ordered', 'expected'], [
        (True, [10, 20, 30]),
        (False, [20, 10, 30]),
    ])
    def test_on_chord_part_return__part_recorded_by_older_worker(
        self, ordered, expected,
    ):
        self.app.conf.result_backend_transport_options = dict(
            result_chord_ordered=ordered,
        )

        with self.chord_context(3) as (tasks, _, callback):
            # Workers running an older version record their part without
            # marking the task id as done, which must not stall the chord.
            request = tasks[1].request
            jkey = self.b.get_key_for_group(request.group, '.j')
            encoded = self.b.encode([1, request.id, states.SUCCESS, 20])
            if ordered:
                self.b.client.zadd(jkey, {encoded: request.group_index})
            else:
                self.b.client.rpush(jkey, encoded)
            self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 10)
            callback.delay.assert_not_called()
            self.b.on_chord_part_return(tasks[2].request, states.SUCCESS, 30)
            callback.delay.assert_called_once_with(expected)

    def test_on_chord_part_return__concurrent_duplicate_during_dispatch(self):
        """Test that a concurrent duplicate completion during active dispatch
        cannot steal the claim or cause a second callback dispatch."""
        with self.chord_context(3) as (tasks, _, callback):
            duplicate_invoked = []

            def inject_duplicate(*args, **kwargs):
                if callback.delay.call_count == 1:
                    # Inject a duplicate completion while dispatch is in progress
                    # This simulates a concurrent duplicate from another worker
                    self.b.on_chord_part_return(
                        tasks[0].request, states.SUCCESS, 10
                    )
                    duplicate_invoked.append(True)

            callback.delay.side_effect = inject_duplicate

            self.b.on_chord_part_return(
                tasks[0].request, states.SUCCESS, 10
            )
            self.b.on_chord_part_return(
                tasks[1].request, states.SUCCESS, 20
            )
            self.b.on_chord_part_return(
                tasks[2].request, states.SUCCESS, 30
            )

            # Verify the duplicate was invoked during dispatch
            assert duplicate_invoked
            # But callback was still only called once
            callback.delay.assert_called_once_with([10, 20, 30])

    def test_on_chord_part_return__cleanup_leaves_done_marker(self):
        """Cleanup removes chord data and leaves a done marker."""
        self.app.conf.result_chord_expires = 600
        self.b = self.Backend(app=self.app)
        tasks = [self.create_task(i) for i in range(3)]
        self.b.set_chord_size('group_id', 3)

        # Complete all tasks
        for i, task in enumerate(tasks):
            self.b.on_chord_part_return(task.request, states.SUCCESS, (i + 1) * 10)

        # Verify the claim key gets a 'done' marker instead of being deleted
        ckey = self.b.get_key_for_group('group_id', '.c')
        jkey = self.b.get_key_for_group('group_id', '.j')
        tkey = self.b.get_key_for_group('group_id', '.t')
        skey = self.b.get_key_for_group('group_id', '.s')
        dkey = self.b.get_key_for_group('group_id', '.d')
        self.b.client.delete.assert_has_calls([
            call(jkey), call(tkey), call(skey), call(dkey)
        ], any_order=True)
        self.b.client.set.assert_any_call(ckey, b'done', ex=ANY)

    def test_on_chord_part_return__default_claim_timeout(self):
        """Test that the default claim timeout is used when chord_expires is not set."""
        old_chord_expires = self.app.conf.result_chord_expires
        self.app.conf.result_chord_expires = None
        self.b = self.Backend(app=self.app)

        with self.chord_context(3) as (tasks, _, callback):
            self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 10)
            self.b.on_chord_part_return(tasks[1].request, states.SUCCESS, 20)
            callback.delay.assert_not_called()

            self.b.on_chord_part_return(tasks[2].request, states.SUCCESS, 30)
            callback.delay.assert_called_once_with([10, 20, 30])

            # With the new implementation, cleanup leaves a 'done' marker instead of deleting ckey
            ckey = self.b.get_key_for_group(tasks[0].request.group, '.c')
            self.b.client.set.assert_any_call(ckey, b'done', ex=ANY)

        self.app.conf.result_chord_expires = old_chord_expires

    def test_on_chord_part_return__restore_error_preserves_claim(self):
        """Test that a GroupResult.restore() error after claim acquisition preserves the claim.

        When GroupResult.restore() or join() fails after claim acquisition, the outer
        exception handler does not run the ownership-checked cleanup. The claim remains
        until its TTL expires, which is an acceptable recovery strategy.
        """
        old_chord_expires = self.app.conf.result_chord_expires
        self.app.conf.result_chord_expires = 600
        self.b = self.Backend(app=self.app)

        with self.chord_context(3) as (tasks, _, callback):
            self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 10)
            self.b.on_chord_part_return(tasks[1].request, states.SUCCESS, 20)
            callback.delay.assert_not_called()

            ckey = self.b.get_key_for_group(tasks[0].request.group, '.c')

            def restore_with_error(*args, **kwargs):
                raise RuntimeError("Restore failed")
            with patch.object(GroupResult, 'restore', restore_with_error), \
                    patch.object(self.b, 'chord_error_from_stack'):
                self.b.on_chord_part_return(tasks[2].request, states.SUCCESS, 30)

            assert ckey in self.b.client.keyspace
            assert self.b.client.keyspace[ckey] != 'done'

        self.app.conf.result_chord_expires = old_chord_expires

    def test_on_chord_part_return__duplicate_with_existing_claim(self):
        """Test that a duplicate completion is suppressed when a claim still exists."""
        old_chord_expires = self.app.conf.result_chord_expires
        self.app.conf.result_chord_expires = 600
        self.b = self.Backend(app=self.app)

        with self.chord_context(3) as (tasks, _, callback):
            self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 10)
            self.b.on_chord_part_return(tasks[1].request, states.SUCCESS, 20)
            callback.delay.assert_not_called()

            def prevent_cleanup(keys, args, client=None):
                return 0
            with patch.object(self.b, '_chord_cleanup_script', prevent_cleanup):
                self.b.on_chord_part_return(
                    tasks[2].request, states.SUCCESS, 30,
                )
            callback.delay.assert_called_once_with([10, 20, 30])

            callback.delay.reset_mock()
            self.b.on_chord_part_return(tasks[2].request, states.SUCCESS, 30)
            callback.delay.assert_not_called()

        self.app.conf.result_chord_expires = old_chord_expires

    def test_extended_claim_survives_publishing_past_initial_ttl(self):
        self.app.conf.result_chord_join_timeout = 3.0
        self.b = self.Backend(app=self.app)
        with self.chord_context(2) as (tasks, _, callback):
            self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 10)
            ckey = self.b.get_key_for_group(tasks[0].request.group, '.c')
            injected = []

            def publish_slowly(*args, **kwargs):
                if injected:
                    return
                # Pass the original six-second lease while the callback send
                # is still in progress, then deliver the final part again.
                self.b.client.advance_time(7)
                assert self.b.client.get(ckey) is not None
                self.b.on_chord_part_return(
                    tasks[1].request, states.SUCCESS, 20,
                )
                injected.append(True)

            callback.delay.side_effect = publish_slowly
            self.b.on_chord_part_return(tasks[1].request, states.SUCCESS, 20)
            callback.delay.assert_called_once_with([10, 20])
            assert injected

    def test_publish_claim_budget_uses_callback_retry_overrides(self):
        self.app.conf.broker_connection_timeout = 4
        self.app.conf.task_publish_retry = True
        self.app.conf.task_publish_retry_policy = {
            'max_retries': 3,
            'interval_start': 0,
            'interval_step': 0.2,
            'interval_max': 1,
        }
        callback = Mock(options={})
        assert self.b._chord_publish_claim_expires(6, callback) == 21
        callback = Mock(options={'retry_policy': {'max_retries': 0}})
        assert self.b._chord_publish_claim_expires(6, callback) == 8
        self.app.conf.task_publish_retry_policy['max_retries'] = None
        callback = Mock(options={})
        assert self.b._chord_publish_claim_expires(6, callback) == 21
        self.app.conf.task_publish_retry_policy['max_retries'] = 3
        self.app.conf.broker_connection_timeout = None
        assert self.b._chord_publish_claim_expires(6, callback) == 12

    def test_publish_claim_budget_follows_effective_retry_settings(self):
        self.app.conf.broker_connection_timeout = 4
        self.app.conf.task_publish_retry = True
        self.app.conf.task_publish_retry_policy = {
            'max_retries': 3,
            'interval_start': 0,
            'interval_step': 0.2,
            'interval_max': 1,
        }
        callback = Mock(options={})
        assert self.b._chord_publish_claim_expires(6, callback) == 21

        self.app.conf.task_publish_retry = False
        assert self.b._chord_publish_claim_expires(6, callback) == 8
        callback.options = {'retry': False}
        self.app.conf.task_publish_retry = True
        assert self.b._chord_publish_claim_expires(6, callback) == 8
        callback.options = {'retry': True}
        self.app.conf.task_publish_retry = False
        assert self.b._chord_publish_claim_expires(6, callback) == 21

    def test_publish_claim_budget_includes_long_retry_intervals(self):
        self.app.conf.broker_connection_timeout = 4
        self.app.conf.task_publish_retry = True
        self.app.conf.task_publish_retry_policy = {
            'max_retries': 3,
            'interval_start': 5,
            'interval_step': 5,
            'interval_max': 10,
        }
        callback = Mock(options={})
        assert self.b._chord_publish_claim_expires(6, callback) == 45

    def test_publish_claim_budget_uses_callback_retry_policy_overrides(self):
        self.app.conf.broker_connection_timeout = 4
        self.app.conf.task_publish_retry = True
        self.app.conf.task_publish_retry_policy = {
            'max_retries': 3,
            'interval_start': 0,
            'interval_step': 0,
            'interval_max': 1,
        }
        callback = Mock(options={'retry_policy': {
            'interval_start': 5,
            'interval_step': 5,
            'interval_max': 10,
        }})
        assert self.b._chord_publish_claim_expires(6, callback) == 45

    def test_publish_claim_budget_rounds_fractional_duration_up(self):
        self.app.conf.broker_connection_timeout = 1.1
        self.app.conf.task_publish_retry = True
        self.app.conf.task_publish_retry_policy = {
            'max_retries': 1,
            'interval_start': 0.25,
            'interval_step': 0,
            'interval_max': 1,
        }
        callback = Mock(options={})
        assert self.b._chord_publish_claim_expires(1, callback) == 4

    def test_publish_claim_budget_with_zero_retries_includes_one_attempt(self):
        self.app.conf.broker_connection_timeout = 4
        self.app.conf.task_publish_retry = True
        self.app.conf.task_publish_retry_policy = {'max_retries': 0}
        callback = Mock(options={})
        assert self.b._chord_publish_claim_expires(6, callback) == 8

    def test_publish_claim_budget_with_none_connection_timeout_uses_fallback(self):
        self.app.conf.broker_connection_timeout = None
        callback = Mock(options={})
        assert self.b._chord_publish_claim_expires(6, callback) == 12

    def test_publish_claim_budget_explicit_none_uses_global_retry_enabled(self):
        self.app.conf.broker_connection_timeout = 4
        self.app.conf.task_publish_retry = True
        self.app.conf.task_publish_retry_policy = {
            'max_retries': 3,
            'interval_start': 0,
            'interval_step': 0.2,
            'interval_max': 1,
        }
        callback = Mock(options={'retry': None})
        assert self.b._chord_publish_claim_expires(6, callback) == 21

    def test_publish_claim_budget_explicit_none_uses_global_retry_disabled(self):
        self.app.conf.broker_connection_timeout = 4
        self.app.conf.task_publish_retry = False
        self.app.conf.task_publish_retry_policy = {
            'max_retries': 3,
            'interval_start': 0,
            'interval_step': 0.2,
            'interval_max': 1,
        }
        callback = Mock(options={'retry': None})
        assert self.b._chord_publish_claim_expires(6, callback) == 8


class test_RedisBackend_chord_part_script(basetest_RedisBackend):
    # The other chord tests run a Python copy of the chord part script.
    # These run the Lua script itself, with fakeredis.

    @pytest.fixture(autouse=True)
    def fake_redis(self):
        self.FakeRedis = pytest.importorskip('fakeredis').FakeRedis
        pytest.importorskip('lupa')
        self.b.client = self.FakeRedis()
        with patch('celery.result.GroupResult.restore', return_value=None):
            yield

    @pytest.mark.parametrize(['ordered', 'indexed', 'expected'], [
        (True, True, [10, 20, 30]),
        (False, True, [10, 20, 30]),
        # Without an index, the parts have the same score and sort by task id
        (True, False, [30, 20, 10]),
        (False, False, [10, 20, 30]),
    ])
    def test_on_chord_part_return__duplicate_part(self, ordered, indexed, expected):
        self.app.conf.result_backend_transport_options = dict(
            result_chord_ordered=ordered,
        )

        with self.chord_context(3) as (tasks, _, callback):
            for i, task in enumerate(tasks):
                # Task ids that sort in the reverse order of the header
                task.request.id = f'task-{2 - i}'
                if not indexed:
                    task.request.group_index = None
            self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 10)
            self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 99)
            self.b.on_chord_part_return(tasks[1].request, states.SUCCESS, 20)
            callback.delay.assert_not_called()
            self.b.on_chord_part_return(tasks[2].request, states.SUCCESS, 30)
            callback.delay.assert_called_once_with(expected)
            # A copy of the last part, after the chord completed
            self.b.on_chord_part_return(tasks[2].request, states.SUCCESS, 30)
            callback.delay.assert_called_once()
            ckey = self.b.get_key_for_group(tasks[0].request.group, '.c')
            assert self.b.client.get(ckey) == b'done'
            assert self.b.client.ttl(ckey) >= 300
            for suffix in ('.j', '.t', '.s', '.d'):
                assert self.b.client.exists(
                    self.b.get_key_for_group(tasks[0].request.group, suffix),
                ) == 0

    def test_on_chord_part_return__same_task_id_at_two_indexes(self):
        with self.chord_context(2) as (tasks, _, callback):
            tasks[1].request.id = tasks[0].request.id
            self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 10)
            self.b.on_chord_part_return(tasks[1].request, states.SUCCESS, 20)
            callback.delay.assert_called_once_with([10, 20])

    def test_on_chord_part_return__concurrent_duplicate_during_dispatch(self):
        """Test that a concurrent duplicate completion during active dispatch
        cannot steal the claim or cause a second callback dispatch."""
        with self.chord_context(3) as (tasks, _, callback):
            duplicate_invoked = []

            def inject_duplicate(*args, **kwargs):
                if callback.delay.call_count == 1:
                    # Inject a duplicate completion while dispatch is in progress
                    # This simulates a concurrent duplicate from another worker
                    self.b.on_chord_part_return(
                        tasks[0].request, states.SUCCESS, 10
                    )
                    duplicate_invoked.append(True)

            callback.delay.side_effect = inject_duplicate

            self.b.on_chord_part_return(
                tasks[0].request, states.SUCCESS, 10
            )
            self.b.on_chord_part_return(
                tasks[1].request, states.SUCCESS, 20
            )
            self.b.on_chord_part_return(
                tasks[2].request, states.SUCCESS, 30
            )

            # Verify the duplicate was invoked during dispatch
            assert duplicate_invoked
            # But callback was still only called once
            callback.delay.assert_called_once_with([10, 20, 30])

    def test_on_chord_part_return__claim_ownership_safe_cleanup(self):
        """Test that a worker cannot delete another worker's claim or chord data.

        Verifies that ownership validation prevents stale cleanup from deleting
        active chord state, and that cleanup leaves a done marker.
        """
        old_chord_expires = self.app.conf.result_chord_expires
        self.app.conf.result_chord_expires = 600
        self.b = self.Backend(app=self.app)
        self.b.client = self.FakeRedis()

        with self.chord_context(3) as (tasks, _, callback):
            self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 10)
            self.b.on_chord_part_return(tasks[1].request, states.SUCCESS, 20)
            callback.delay.assert_not_called()

            ckey = self.b.get_key_for_group(tasks[0].request.group, '.c')
            jkey = self.b.get_key_for_group(tasks[0].request.group, '.j')
            tkey = self.b.get_key_for_group(tasks[0].request.group, '.t')
            skey = self.b.get_key_for_group(tasks[0].request.group, '.s')
            dkey = self.b.get_key_for_group(tasks[0].request.group, '.d')

            original_cleanup_script = self.b._chord_cleanup_script
            token_a = None

            def simulate_worker_a_crash(keys, args, client=None):
                nonlocal token_a
                token_a = args[0]
                return 0
            with patch.object(
                self.b, '_chord_cleanup_script', simulate_worker_a_crash,
            ):
                self.b.on_chord_part_return(
                    tasks[2].request, states.SUCCESS, 30,
                )
            callback.delay.assert_called_once_with([10, 20, 30])

            assert self.b.client.get(ckey) is not None
            token_a = self.b.client.get(ckey)

            self.b.client.delete(ckey)

            def prevent_worker_b_cleanup(keys, args, client=None):
                return 0
            callback.delay.reset_mock()
            with patch.object(
                self.b, '_chord_cleanup_script', prevent_worker_b_cleanup,
            ):
                self.b.on_chord_part_return(
                    tasks[2].request, states.SUCCESS, 30,
                )
            callback.delay.assert_called_once_with([10, 20, 30])

            token_b = self.b.client.get(ckey)
            assert token_b is not None
            assert token_a != token_b

            keys = [ckey, jkey, tkey, skey, dkey]
            existing_before_stale_cleanup = {
                key: self.b.client.exists(key) for key in keys
            }

            cleanup_result = original_cleanup_script(
                keys=[ckey, jkey, tkey, skey, dkey],
                args=[token_a, int(600)],
                client=self.b.client,
            )
            assert cleanup_result == 0

            for key, existed in existing_before_stale_cleanup.items():
                assert self.b.client.exists(key) == existed, f"Key {key} was modified by stale cleanup"

            assert self.b.client.get(ckey) == token_b

            # With the new implementation, cleanup deletes 4 keys (jkey, tkey, skey, dkey)
            # and sets ckey to 'done', returning 1 instead of the count of deleted keys
            cleanup_result = original_cleanup_script(
                keys=[ckey, jkey, tkey, skey, dkey],
                args=[token_b, int(600)],
                client=self.b.client,
            )
            assert cleanup_result == 1

            assert self.b.client.get(ckey) == b'done'
            assert 0 < self.b.client.ttl(ckey) <= 600
            assert self.b.client.get(jkey) is None
            assert self.b.client.get(tkey) is None
            assert self.b.client.get(skey) is None
            assert self.b.client.exists(dkey) == 0

        self.app.conf.result_chord_expires = old_chord_expires

    def test_claim_extension_requires_live_token_owner(self):
        client = self.FakeRedis()
        ckey = 'claim'
        skey = 'size'
        client.set(ckey, 'owner', ex=3)
        script = self.b._chord_claim_extend_script
        assert script(keys=[ckey, skey], args=['owner', 12], client=client) == 1
        assert client.ttl(ckey) == 12
        assert script(keys=[ckey, skey], args=['stale', 30], client=client) == 0
        assert client.ttl(ckey) == 12
        client.delete(ckey)
        assert script(keys=[ckey, skey], args=['owner', 30], client=client) == 0
        assert client.exists(ckey) == 0

    def test_claim_extension_does_not_reacquire_done_marker(self):
        client = self.FakeRedis()
        ckey = 'claim'
        skey = 'size'
        client.set(ckey, 'done', ex=30)
        client.set(skey, 2)
        script = self.b._chord_claim_extend_script
        assert script(keys=[ckey, skey], args=['owner', 30], client=client) == 0
        assert client.get(ckey) == b'done'

    def test_claim_lost_before_publish_is_taken_again(self):
        with self.chord_context(2) as (tasks, _, callback):
            self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 10)
            ckey = self.b.get_key_for_group(tasks[0].request.group, '.c')
            real_extend = self.b._chord_claim_extend_script

            def expire_then_extend(keys, args, client=None):
                self.b.client.delete(ckey)
                return real_extend(keys=keys, args=args, client=client)

            with patch.object(
                self.b, '_chord_claim_extend_script', expire_then_extend,
            ):
                self.b.on_chord_part_return(tasks[1].request, states.SUCCESS, 20)
            callback.delay.assert_called_once_with([10, 20])
            assert self.b.client.get(ckey) == b'done'

    def test_claim_lost_to_a_copy_before_publish(self):
        with self.chord_context(2) as (tasks, _, callback):
            self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 10)
            ckey = self.b.get_key_for_group(tasks[0].request.group, '.c')
            real_extend = self.b._chord_claim_extend_script
            stalled = []

            def copy_during_stall(keys, args, client=None):
                if not stalled:
                    stalled.append(True)
                    self.b.client.delete(ckey)
                    self.b.on_chord_part_return(
                        tasks[1].request, states.SUCCESS, 20,
                    )
                return real_extend(keys=keys, args=args, client=client)

            with patch.object(
                self.b, '_chord_claim_extend_script', copy_during_stall,
            ):
                self.b.on_chord_part_return(tasks[1].request, states.SUCCESS, 20)
            callback.delay.assert_called_once_with([10, 20])

    def test_callback_is_not_published_after_claim_extension_fails(self):
        with self.chord_context(2) as (tasks, _, callback):
            self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 10)
            with patch.object(self.b, '_chord_claim_extend_script', return_value=0):
                self.b.on_chord_part_return(tasks[1].request, states.SUCCESS, 20)
            callback.delay.assert_not_called()

    def test_extended_claim_remains_owned_during_callback_publish(self):
        self.app.conf.result_chord_join_timeout = 0.1
        self.b = self.Backend(app=self.app)
        self.b.client = self.FakeRedis()
        with self.chord_context(2) as (tasks, _, callback):
            self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 10)
            ckey = self.b.get_key_for_group(tasks[0].request.group, '.c')
            ownership = []

            def publish_with_duplicate(*args, **kwargs):
                token = self.b.client.get(ckey)
                assert self.b.client.ttl(ckey) > 5
                self.b.on_chord_part_return(
                    tasks[1].request, states.SUCCESS, 20,
                )
                assert self.b.client.get(ckey) == token
                ownership.append(token)

            callback.delay.side_effect = publish_with_duplicate
            self.b.on_chord_part_return(tasks[1].request, states.SUCCESS, 20)
            callback.delay.assert_called_once_with([10, 20])
            assert ownership

    def test_initial_claim_uses_twice_join_timeout(self):
        self.app.conf.result_chord_join_timeout = 3.0
        self.b = self.Backend(app=self.app)
        self.b.client = self.FakeRedis()
        with self.chord_context(2) as (tasks, _, callback):
            self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 10)
            original_extend = self.b._chord_claim_extend_script
            initial_ttls = []

            def capture_initial_ttl(keys, args, client=None):
                initial_ttls.append(client.ttl(keys[0]))
                return original_extend(keys=keys, args=args, client=client)

            with patch.object(
                self.b, '_chord_claim_extend_script', capture_initial_ttl,
            ):
                self.b.on_chord_part_return(
                    tasks[1].request, states.SUCCESS, 20,
                )
            callback.delay.assert_called_once_with([10, 20])
            assert initial_ttls == [6]

    def test_on_chord_part_return__copy_counted_before_cleanup(self):
        """Test the race condition: two concurrent copies of the final task
        cannot both dispatch the callback.

        This reproduces the original race by injecting a duplicate execution
        during the first copy's chord_part_return script invocation. With atomic
        claim acquisition, only one copy can acquire the claim and dispatch.
        """
        from redis.commands.core import Script

        old_chord_expires = self.app.conf.result_chord_expires
        self.app.conf.result_chord_expires = 600
        self.b = self.Backend(app=self.app)
        self.b.client = self.FakeRedis()

        with self.chord_context(2) as (tasks, _, callback):
            self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 10)

            real_call = Script.__call__
            calls = []

            def call(script, *args, **kwargs):
                result = real_call(script, *args, **kwargs)
                calls.append(script)
                if len(calls) == 1:
                    with patch.object(Script, '__call__', real_call):
                        self.b.on_chord_part_return(
                            tasks[1].request, states.SUCCESS, 20
                        )
                return result

            with patch.object(Script, '__call__', call):
                self.b.on_chord_part_return(
                    tasks[1].request, states.SUCCESS, 20
                )

            callback.delay.assert_called_once_with([10, 20])

        self.app.conf.result_chord_expires = old_chord_expires

    def test_on_chord_part_return__expires(self):
        self.app.conf.result_chord_expires = 600
        self.b = self.Backend(app=self.app)
        self.b.client = self.FakeRedis()

        with self.chord_context(2) as (tasks, request, _):
            gkey = self.b.get_key_for_group(request.group)
            self.b.client.set(gkey, 'a saved GroupResult')
            self.b.on_chord_part_return(tasks[0].request, states.SUCCESS, 10)
            for suffix in ('.j', '.s', '.d'):
                key = self.b.get_key_for_group(request.group, suffix)
                assert self.b.client.ttl(key) == 600
            # The group key is kept for at least result_expires (one day)
            assert self.b.client.ttl(gkey) == 86400


class test_RedisBackend_chord_reapply(basetest_RedisBackend):
    """Reapplying a frozen chord is a new run with its own bookkeeping.

    The chord body carries a run id in ``chord_run``; these tests run the
    Lua script itself, with fakeredis.
    """

    @pytest.fixture(autouse=True)
    def fake_redis(self):
        self.FakeRedis = pytest.importorskip('fakeredis').FakeRedis
        pytest.importorskip('lupa')
        self.b.client = self.FakeRedis()
        with patch('celery.result.GroupResult.restore', return_value=None):
            yield

    @contextmanager
    def chord_run(self, size=2):
        group_id = uuid()
        with patch('celery.backends.redis.maybe_signature') as ms:
            callback = ms.return_value = Signature('add')
            callback.delay = Mock(name='callback.delay')
            requests = []
            for i in range(size):
                request = Mock(name=f'request-{i}')
                request.id = f'task-{i}'
                request.group = group_id
                request.group_index = i
                requests.append(request)
            yield group_id, requests, callback

    @staticmethod
    def _use_run(requests, run_id):
        # As the chord embed of a header task published by chord.run().
        for request in requests:
            request.chord = {'chord_run': run_id}

    def _keys(self, group_id, run_id):
        return {
            suffix: self.b._chord_key(group_id, suffix, run_id)
            for suffix in ('.j', '.t', '.s', '.d', '.c')
        }

    def test_reapplication_gets_only_the_new_runs_results(self):
        with self.chord_run(2) as (gid, requests, callback):
            self._use_run(requests, 'run-1')
            self.b.set_chord_size(gid, 2, run_id='run-1')
            self.b.on_chord_part_return(requests[0], states.SUCCESS, 'old1')
            self.b.on_chord_part_return(requests[1], states.SUCCESS, 'old2')
            callback.delay.assert_called_once_with(['old1', 'old2'])

            callback.delay.reset_mock()
            self._use_run(requests, 'run-2')
            self.b.set_chord_size(gid, 2, run_id='run-2')
            self.b.on_chord_part_return(requests[0], states.SUCCESS, 'new1')
            self.b.on_chord_part_return(requests[1], states.SUCCESS, 'new2')
            callback.delay.assert_called_once_with(['new1', 'new2'])

            # The bookkeeping of each run used its own keys.
            for suffix in ('.j', '.t', '.s', '.d'):
                assert self.b.client.exists(
                    self._keys(gid, 'run-1')[suffix]) == 0
                assert self.b.client.exists(
                    self._keys(gid, 'run-2')[suffix]) == 0
            assert self.b.client.get(self._keys(gid, 'run-1')['.c']) == b'done'
            assert self.b.client.get(self._keys(gid, 'run-2')['.c']) == b'done'
            assert self.b.client.exists(
                self.b.get_key_for_group(gid, '.j')) == 0

    def test_dedup_state_does_not_suppress_the_new_run(self):
        # The first run recorded a result but never completed (e.g. its
        # other header task was lost).  Reapplying the frozen chord reuses
        # the same task ids, and deduplication must not drop the new result.
        with self.chord_run(2) as (gid, requests, callback):
            self._use_run(requests, 'run-1')
            self.b.set_chord_size(gid, 2, run_id='run-1')
            self.b.on_chord_part_return(requests[0], states.SUCCESS, 'old1')
            callback.delay.assert_not_called()

            self._use_run(requests, 'run-2')
            self.b.set_chord_size(gid, 2, run_id='run-2')
            self.b.on_chord_part_return(requests[0], states.SUCCESS, 'new1')
            self.b.on_chord_part_return(requests[1], states.SUCCESS, 'new2')
            callback.delay.assert_called_once_with(['new1', 'new2'])

    def test_failed_run_does_not_fail_the_reapplied_chord(self):
        with self.chord_run(2) as (gid, requests, callback):
            self._use_run(requests, 'run-1')
            self.b.set_chord_size(gid, 2, run_id='run-1')
            with patch.object(self.b, 'chord_error_from_stack') as chord_error:
                self.b.on_chord_part_return(
                    requests[0], states.FAILURE, ValueError('boom'))
                self.b.on_chord_part_return(requests[1], states.SUCCESS, 'old2')
                assert chord_error.call_count == 1
                # The saved results of the failed run stay, scoped to it.
                assert self.b.client.exists(
                    self._keys(gid, 'run-1')['.j']) == 1
                assert self.b.client.exists(
                    self._keys(gid, 'run-1')['.s']) == 0
                callback.delay.assert_not_called()

            self._use_run(requests, 'run-2')
            self.b.set_chord_size(gid, 2, run_id='run-2')
            self.b.on_chord_part_return(requests[0], states.SUCCESS, 'new1')
            self.b.on_chord_part_return(requests[1], states.SUCCESS, 'new2')
            callback.delay.assert_called_once_with(['new1', 'new2'])

    def test_early_header_result_survives_set_chord_size(self):
        # An earlier header task can finish and be recorded before the last
        # one triggers set_chord_size(); initialization must not lose it.
        with self.chord_run(2) as (gid, requests, callback):
            self._use_run(requests, 'run-1')
            self.b.on_chord_part_return(requests[0], states.SUCCESS, 'early')
            callback.delay.assert_not_called()
            self.b.set_chord_size(gid, 2, run_id='run-1')
            self.b.on_chord_part_return(requests[1], states.SUCCESS, 'last')
            callback.delay.assert_called_once_with(['early', 'last'])

    def test_late_result_from_the_previous_run_is_ignored(self):
        with self.chord_run(2) as (gid, requests, callback):
            self._use_run(requests, 'run-1')
            self.b.set_chord_size(gid, 2, run_id='run-1')
            self.b.on_chord_part_return(requests[0], states.SUCCESS, 'old1')
            self.b.on_chord_part_return(requests[1], states.SUCCESS, 'old2')
            callback.delay.assert_called_once_with(['old1', 'old2'])
            callback.delay.reset_mock()

            self._use_run(requests, 'run-2')
            self.b.set_chord_size(gid, 2, run_id='run-2')
            # A copy of the first run's header task is redelivered while the
            # second run is in flight: it still carries the first run id.
            self._use_run(requests[:1], 'run-1')
            self.b.on_chord_part_return(requests[0], states.SUCCESS, 'old1')
            self._use_run(requests, 'run-2')
            self.b.on_chord_part_return(requests[0], states.SUCCESS, 'new1')
            self.b.on_chord_part_return(requests[1], states.SUCCESS, 'new2')
            callback.delay.assert_called_once_with(['new1', 'new2'])
            # The late copy did not recreate the first run's bookkeeping.
            assert self.b.client.exists(
                self._keys(gid, 'run-1')['.j']) == 0

    def test_stale_total_diff_does_not_block_the_new_run(self):
        # add_to_chord() counts dynamically added header tasks in .t; a
        # stale value from a previous run must not inflate the new run's
        # expected size.
        with self.chord_run(2) as (gid, requests, callback):
            self._use_run(requests, 'run-1')
            self.b.set_chord_size(gid, 2, run_id='run-1')
            self.b.on_chord_part_return(requests[0], states.SUCCESS, 'a')
            self.b.add_to_chord(gid, 'added', run_id='run-1')
            added = Mock(name='added-request')
            added.id = 'added-task'
            added.group = gid
            added.group_index = 0
            added.chord = {'chord_run': 'run-1'}
            self.b.on_chord_part_return(requests[1], states.SUCCESS, 'b')
            self.b.on_chord_part_return(added, states.SUCCESS, 'x')
            callback.delay.assert_called_once()
            assert sorted(callback.delay.call_args[0][0]) == ['a', 'b', 'x']
            callback.delay.reset_mock()

            # The second run adds nothing: it must complete on its own.
            self._use_run(requests, 'run-2')
            self.b.set_chord_size(gid, 2, run_id='run-2')
            self.b.on_chord_part_return(requests[0], states.SUCCESS, 'c')
            self.b.on_chord_part_return(requests[1], states.SUCCESS, 'd')
            callback.delay.assert_called_once_with(['c', 'd'])

    def test_legacy_chord_without_run_id_uses_unscoped_keys(self):
        # A chord published by an older version has no chord_run in its
        # chord embed: the worker must fall back to the legacy keys that
        # set_chord_size() wrote without a run id.
        with self.chord_run(2) as (gid, requests, callback):
            # requests carry no chord embed at all here.
            self.b.set_chord_size(gid, 2)
            self.b.on_chord_part_return(requests[0], states.SUCCESS, 'old1')
            self.b.on_chord_part_return(requests[1], states.SUCCESS, 'old2')
            callback.delay.assert_called_once_with(['old1', 'old2'])
            for suffix in ('.j', '.t', '.s', '.d'):
                assert self.b.client.exists(
                    self.b.get_key_for_group(gid, suffix)) == 0
            assert self.b.client.get(
                self.b.get_key_for_group(gid, '.c')) == b'done'
            # Nothing was written under run-scoped keys.
            for suffix in ('.j', '.t', '.s', '.d', '.c'):
                assert self.b.client.exists(
                    self.b._chord_key(gid, suffix, 'run-x')) == 0


class test_RedisBackend_chords_complex(basetest_RedisBackend):
    @pytest.fixture(scope="function", autouse=True)
    def complex_header_result(self):
        with patch("celery.result.GroupResult.restore") as p:
            yield p

    @pytest.mark.parametrize(['results', 'assert_save_called'], [
        # No results in the header at all - won't call `save()`
        (tuple(), False),
        # Simple results in the header - won't call `save()`
        ((AsyncResult("foo"), ), False),
        # Many simple results in the header - won't call `save()`
        ((AsyncResult("foo"), ) * 42, False),
        # A single complex result in the header - will call `save()`
        ((GroupResult("foo", []),), True),
        # Many complex results in the header - will call `save()`
        ((GroupResult("foo"), ) * 42, True),
        # Mixed simple and complex results in the header - will call `save()`
        (itertools.islice(
            itertools.cycle((
                AsyncResult("foo"), GroupResult("foo"),
            )), 42,
        ), True),
    ])
    def test_apply_chord_complex_header(self, results, assert_save_called):
        mock_group_result = Mock()
        mock_group_result.return_value.id = "gid11"
        mock_group_result.return_value.results = results
        mock_group_result.return_value.as_tuple.return_value = (("gid11", None), [])
        self.app.GroupResult = mock_group_result
        header_result_args = ("gid11", results)
        self.b.apply_chord(header_result_args, None)
        if assert_save_called:
            self.b.client.set.assert_called_once_with(
                self.b.get_key_for_group("gid11"),
                self.b.encode({"result": (("gid11", None), [])}),
                ex=86400,
            )
        else:
            self.b.client.set.assert_not_called()

    def test_apply_chord_complex_header_uses_chord_expires(self):
        self.app.conf.result_chord_expires = 600
        self.b = self.Backend(app=self.app)
        self.b.apply_chord(("gid11", (GroupResult("foo", []),)), None)
        _, kwargs = self.b.client.set.call_args
        assert kwargs == {"ex": 600}

    def test_on_chord_part_return_timeout(self, complex_header_result):
        tasks = [self.create_task(i) for i in range(10)]
        random.shuffle(tasks)
        try:
            self.app.conf.result_chord_join_timeout += 1.0
            for task, result_val in zip(tasks, itertools.cycle((42, ))):
                self.b.on_chord_part_return(
                    task.request, states.SUCCESS, result_val,
                )
        finally:
            self.app.conf.result_chord_join_timeout -= 1.0

        join_func = complex_header_result.return_value.join_native
        join_func.assert_called_once_with(timeout=4.0, propagate=True)

    @pytest.mark.parametrize("supports_native_join", (True, False))
    def test_on_chord_part_return(
        self, complex_header_result, supports_native_join,
    ):
        mock_result_obj = complex_header_result.return_value
        mock_result_obj.supports_native_join = supports_native_join

        tasks = [self.create_task(i) for i in range(10)]
        random.shuffle(tasks)

        with self.chord_context(10) as (tasks, request, callback):
            for task, result_val in zip(tasks, itertools.cycle((42, ))):
                self.b.on_chord_part_return(
                    task.request, states.SUCCESS, result_val,
                )
                # Confirm that `zadd` was called even though we won't end up
                # using the data pushed into the sorted set
                assert self.b.client.zadd.call_count == 1
                self.b.client.zadd.reset_mock()
        # Confirm that neither `zrange` not `lrange` were called
        self.b.client.zrange.assert_not_called()
        self.b.client.lrange.assert_not_called()
        # Confirm that the `GroupResult.restore` mock was called
        complex_header_result.assert_called_once_with(request.group, app=self.b.app)
        # Confirm that the callback was called with the `join()`ed group result
        if supports_native_join:
            expected_join = mock_result_obj.join_native
        else:
            expected_join = mock_result_obj.join
        callback.delay.assert_called_once_with(expected_join())


class test_SentinelBackend:
    def get_backend(self):
        from celery.backends.redis import SentinelBackend

        class _SentinelBackend(SentinelBackend):
            redis = redis
            sentinel = sentinel

        return _SentinelBackend

    def get_E_LOST(self):
        from celery.backends.redis import E_LOST
        return E_LOST

    def setup_method(self):
        self.Backend = self.get_backend()
        self.E_LOST = self.get_E_LOST()
        self.b = self.Backend(app=self.app)

    @pytest.mark.usefixtures('depends_on_current_app')
    def test_reduce(self):
        pytest.importorskip('redis')

        from celery.backends.redis import SentinelBackend
        x = SentinelBackend(app=self.app)
        assert loads(dumps(x))

    def test_no_redis(self):
        self.Backend.redis = None
        with pytest.raises(ImproperlyConfigured):
            self.Backend(app=self.app)

    def test_no_sentinel(self):
        self.Backend.sentinel = None
        with pytest.raises(ImproperlyConfigured, match='sentinel'):
            self.Backend(app=self.app)

    def test_url(self):
        self.app.conf.redis_socket_timeout = 30.0
        self.app.conf.redis_socket_connect_timeout = 100.0
        x = self.Backend(
            'sentinel://:test@github.com:123/1;'
            'sentinel://:test@github.com:124/1',
            app=self.app,
        )
        assert x.connparams
        assert "host" not in x.connparams
        assert x.connparams['db'] == 1
        assert "port" not in x.connparams
        assert x.connparams['password'] == "test"
        assert len(x.connparams['hosts']) == 2
        expected_hosts = ["github.com", "github.com"]
        found_hosts = [cp['host'] for cp in x.connparams['hosts']]
        assert found_hosts == expected_hosts

        expected_ports = [123, 124]
        found_ports = [cp['port'] for cp in x.connparams['hosts']]
        assert found_ports == expected_ports

        expected_passwords = ["test", "test"]
        found_passwords = [cp['password'] for cp in x.connparams['hosts']]
        assert found_passwords == expected_passwords

        expected_dbs = [1, 1]
        found_dbs = [cp['db'] for cp in x.connparams['hosts']]
        assert found_dbs == expected_dbs

        # By default passwords should be sanitized
        display_url = x.as_uri()
        assert "test" not in display_url
        # We can choose not to sanitize with the `include_password` argument
        unsanitized_display_url = x.as_uri(include_password=True)
        assert unsanitized_display_url == x.url
        # or to explicitly sanitize
        forcibly_sanitized_display_url = x.as_uri(include_password=False)
        assert forcibly_sanitized_display_url == display_url

    def test_get_sentinel_instance(self):
        x = self.Backend(
            'sentinel://:test@github.com:123/1;'
            'sentinel://:test@github.com:124/1',
            app=self.app,
        )
        sentinel_instance = x._get_sentinel_instance(**x.connparams)
        assert sentinel_instance.sentinel_kwargs == {}
        assert sentinel_instance.connection_kwargs['db'] == 1
        assert sentinel_instance.connection_kwargs['password'] == "test"
        assert len(sentinel_instance.sentinels) == 2

    def test_get_pool(self):
        x = self.Backend(
            'sentinel://:test@github.com:123/1;'
            'sentinel://:test@github.com:124/1',
            app=self.app,
        )
        pool = x._get_pool(**x.connparams)
        assert pool

    def test_backend_ssl(self):
        pytest.importorskip('redis')

        from celery.backends.redis import SentinelBackend
        self.app.conf.redis_backend_use_ssl = {
            'ssl_cert_reqs': "CERT_REQUIRED",
            'ssl_ca_certs': '/path/to/ca.crt',
            'ssl_certfile': '/path/to/client.crt',
            'ssl_keyfile': '/path/to/client.key',
        }
        self.app.conf.redis_socket_timeout = 30.0
        self.app.conf.redis_socket_connect_timeout = 100.0
        x = SentinelBackend(
            'sentinel://:bosco@vandelay.com:123//1', app=self.app,
        )
        assert x.connparams
        assert len(x.connparams['hosts']) == 1
        assert x.connparams['hosts'][0]['host'] == 'vandelay.com'
        assert x.connparams['hosts'][0]['db'] == 1
        assert x.connparams['hosts'][0]['port'] == 123
        assert x.connparams['hosts'][0]['password'] == 'bosco'
        assert x.connparams['socket_timeout'] == 30.0
        assert x.connparams['socket_connect_timeout'] == 100.0
        assert x.connparams['ssl_cert_reqs'] == ssl.CERT_REQUIRED
        assert x.connparams['ssl_ca_certs'] == '/path/to/ca.crt'
        assert x.connparams['ssl_certfile'] == '/path/to/client.crt'
        assert x.connparams['ssl_keyfile'] == '/path/to/client.key'

        from celery.backends.redis import SentinelManagedSSLConnection
        assert x.connparams['connection_class'] is SentinelManagedSSLConnection

    def test_url_with_acl_credentials(self):
        x = self.Backend(
            'sentinel://myuser:mypass@github.com:123/1;'
            'sentinel://myuser:mypass@github.com:124/1',
            app=self.app,
        )
        assert x.connparams
        assert "host" not in x.connparams
        assert x.connparams['db'] == 1
        assert "port" not in x.connparams
        assert x.connparams['password'] == "mypass"
        assert x.connparams['username'] == "myuser"
        assert len(x.connparams['hosts']) == 2

        expected_usernames = ["myuser", "myuser"]
        found_usernames = [cp['username'] for cp in x.connparams['hosts']]
        assert found_usernames == expected_usernames

    def test_get_pool_with_acl_credentials(self):
        x = self.Backend(
            'sentinel://myuser:mypass@github.com:123/1;'
            'sentinel://myuser:mypass@github.com:124/1',
            app=self.app,
        )
        with patch.object(x, '_get_sentinel_instance') as mock_get_sentinel:
            mock_sentinel = Mock()
            mock_sentinel.master_for.return_value = Mock(connection_pool=Mock())
            mock_get_sentinel.return_value = mock_sentinel

            x._get_pool(**x.connparams)

            mock_sentinel.master_for.assert_called_once()
            call_kwargs = mock_sentinel.master_for.call_args[1]
            assert call_kwargs.get('username') == 'myuser'
            assert call_kwargs.get('password') == 'mypass'

    def test_get_pool_with_password_only(self):
        x = self.Backend(
            'sentinel://:mypass@github.com:123/1',
            app=self.app,
        )
        with patch.object(x, '_get_sentinel_instance') as mock_get_sentinel:
            mock_sentinel = Mock()
            mock_sentinel.master_for.return_value = Mock(connection_pool=Mock())
            mock_get_sentinel.return_value = mock_sentinel

            x._get_pool(**x.connparams)

            mock_sentinel.master_for.assert_called_once()
            call_kwargs = mock_sentinel.master_for.call_args[1]
            assert 'username' not in call_kwargs
            assert call_kwargs.get('password') == 'mypass'
