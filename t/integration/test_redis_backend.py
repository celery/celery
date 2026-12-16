import gc
import socket
import threading
import time
from types import SimpleNamespace

import pytest

from celery import states, uuid
from celery.app.task import Context
from celery.result import AsyncResult, GroupResult
from t.integration.conftest import get_active_redis_channels
from t.integration.tasks import identity


@pytest.mark.celery(
    result_serializer='json',
    accept_content=['json'],
    result_compression='gzip',
)
def test_decode_responses_disables_compression(app):
    url = app.conf.result_backend
    if not url.startswith('redis'):
        pytest.skip('Requires redis result backend.')

    separator = '&' if '?' in url else '?'
    app.conf.result_backend = f'{url}{separator}decode_responses=true'
    backend = app.backend
    task_id = uuid()
    result = {'answer': 42, 'text': 'hello world'}

    try:
        backend.store_result(task_id, result, states.SUCCESS)

        assert app.AsyncResult(task_id).get(timeout=5) == result
        assert isinstance(backend.client.get(backend.get_key_for_task(task_id)), str)
        # With decode_responses enabled, the backend ignores the configured
        # compression without changing the app configuration.
        assert backend.compression is None
        assert app.conf.result_compression == 'gzip'
    finally:
        backend.forget(task_id)


@pytest.mark.celery(result_expires=60, result_failure_expires=600)
def test_failure_expires(app):
    if not app.conf.result_backend.startswith('redis'):
        pytest.skip('Requires redis result backend.')

    backend = app.backend
    success_id, failure_id = uuid(), uuid()
    try:
        backend.store_result(success_id, 42, states.SUCCESS)
        backend.store_result(failure_id, KeyError('x'), states.FAILURE)

        assert 0 < backend.client.ttl(backend.get_key_for_task(success_id)) <= 60
        assert 60 < backend.client.ttl(backend.get_key_for_task(failure_id)) <= 600
    finally:
        backend.forget(success_id)
        backend.forget(failure_id)


@pytest.mark.celery(
    result_serializer='json',
    accept_content=['json'],
)
def test_concurrent_result_gets_on_shared_pubsub(app, celery_session_worker):
    # Smoke test for the ResultConsumer pubsub lock (#4670 follow-up).
    # Every AsyncResult.get() subscribes, polls and unsubscribes on the
    # same shared redis-py pubsub object from its own thread.  Before the
    # consumer serialized these calls, concurrent gets could wedge the
    # connection (ConcurrentObjectUseError under gevent, protocol desync
    # with plain threads).
    url = app.conf.result_backend
    if not url.startswith('redis'):
        pytest.skip('Requires redis result backend.')

    results = [identity.delay(i) for i in range(12)]
    gathered = {}
    failures = []

    def collect(res):
        try:
            gathered[res.id] = res.get(timeout=30)
        except Exception as exc:
            failures.append(exc)

    threads = [threading.Thread(target=collect, args=(res,))
               for res in results]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert not failures
    assert gathered == {res.id: i for i, res in enumerate(results)}


@pytest.mark.celery(
    result_serializer='json',
    accept_content=['json'],
)
def test_pubsub_replies_are_read_without_waiting_for_results(app):
    # Issue #6963: a process that sends tasks but never waits for their
    # results subscribes and unsubscribes once per task.  redis-py keeps
    # every unsubscribed channel until it reads the reply, so they must be
    # read without anyone draining the connection.
    url = app.conf.result_backend
    if not url.startswith('redis'):
        pytest.skip('Requires redis result backend.')

    consumer = app.backend.result_consumer

    def send_and_forget(n, pause=0):
        for _ in range(n):
            task_id = uuid()
            consumer.consume_from(task_id)
            consumer.cancel_for(task_id)
            time.sleep(pause)

    try:
        send_and_forget(200)
        # Sending in a burst outruns the replies: let them arrive, then
        # each task sent reads the ones already received.  The burst leaves
        # at most 400 replies, and each task sent reads up to
        # max_drain_received (10) and adds 2, so 100 tasks read them all.
        # The pause lets each task's replies arrive before the next one is
        # sent, so only the last task's are still on the way.
        time.sleep(0.5)
        send_and_forget(100, pause=0.01)
        pubsub = consumer._pubsub
        assert not consumer.subscribed_to
        assert len(pubsub.pending_unsubscribe_channels) < 10
        assert len(pubsub.channels) < 10
    finally:
        consumer.stop()


@pytest.mark.celery(
    result_serializer='json',
    accept_content=['json'],
)
def test_sending_tasks_without_waiting_keeps_no_channels(
    app, celery_session_worker,
):
    # Issue #6963, end to end: delay() subscribes for the result and the
    # dropped AsyncResult unsubscribes, with nobody waiting for a result.
    if not app.conf.result_backend.startswith('redis'):
        pytest.skip('Requires redis result backend.')

    for _ in range(100):
        identity.delay(1)
    gc.collect()
    # The replies arrive after the burst; the next task sent reads them.
    # The burst leaves at most 300 messages (subscribe, unsubscribe and
    # result for each task), and each task sent reads up to
    # max_drain_received (10) and adds 3, so 100 tasks read them all.
    # The pause lets each task's replies arrive before the next one is
    # sent, so only the last task's are still on the way.
    time.sleep(0.5)
    for _ in range(100):
        identity.delay(1)
        time.sleep(0.01)
    gc.collect()

    pubsub = app.backend.result_consumer._pubsub
    assert len(pubsub.channels) < 10
    assert len(pubsub.pending_unsubscribe_channels) < 10


@pytest.mark.celery(
    result_serializer='json',
    accept_content=['json'],
)
def test_pubsub_subscribe_churn_while_draining(app):
    # Hammer subscribe/unsubscribe from several threads while a drainer
    # thread polls, driving the ResultConsumer directly against the real
    # server.  This exercises the socket-level interleaving that the unit
    # tests' fake pubsub cannot reproduce.
    url = app.conf.result_backend
    if not url.startswith('redis'):
        pytest.skip('Requires redis result backend.')

    consumer = app.backend.result_consumer
    initial = uuid()
    consumer.start(initial)

    errors = []
    stop = threading.Event()

    def drain():
        while not stop.is_set():
            try:
                consumer.drain_events(timeout=0.05)
            except Exception as exc:
                errors.append(exc)
                stop.set()

    def churn(n):
        for _ in range(25):
            task_id = uuid()
            consumer.consume_from(task_id)
            consumer.cancel_for(task_id)

    drainer = threading.Thread(target=drain)
    drainer.start()
    workers = [threading.Thread(target=churn, args=(n,)) for n in range(4)]
    for thread in workers:
        thread.start()
    for thread in workers:
        thread.join()
    stop.set()
    drainer.join()

    try:
        assert not errors
        # only the initial subscription survives the churn
        assert consumer.subscribed_to == {
            consumer._get_key_for_task(initial)}
    finally:
        consumer.cancel_for(initial)
        consumer.stop()

    # the server forgets every channel we subscribed to
    meta_channels = [
        channel for channel in get_active_redis_channels()
        if channel.startswith(b'celery-task-meta-')]
    assert meta_channels == []


@pytest.mark.celery(
    result_serializer='json',
    accept_content=['json'],
)
def test_pubsub_reentrant_cancel_from_finalizer(app):
    # The garbage collector can run AsyncResult.__del__ -> cancel_for while
    # this thread is still inside a SUBSCRIBE or UNSUBSCRIBE on the shared
    # pubsub connection.  The nested command must wait until the outer one
    # has returned, and every channel must still be released on the server.
    url = app.conf.result_backend
    if not url.startswith('redis'):
        pytest.skip('Requires redis result backend.')

    consumer = app.backend.result_consumer
    initial = uuid()
    consumer.start(initial)
    pubsub = consumer._pubsub
    finalized = [uuid() for _ in range(6)]
    for task_id in finalized:
        consumer.consume_from(task_id)

    in_flight = []
    nested = []
    pending = list(finalized)

    def reentrant(command):
        def wrapper(*args):
            if in_flight:
                nested.append((command, args))
            in_flight.append(command)
            try:
                result = command(*args)
                # "finalize" another result while the command is in flight
                if pending:
                    consumer.cancel_for(pending.pop())
                return result
            finally:
                in_flight.pop()
        return wrapper

    pubsub.subscribe = reentrant(pubsub.subscribe)
    pubsub.unsubscribe = reentrant(pubsub.unsubscribe)

    errors = []

    def run():
        try:
            outer = uuid()
            consumer.consume_from(outer)
            consumer.cancel_for(outer)
        except Exception as exc:
            errors.append(exc)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    thread.join(timeout=30)

    try:
        assert not thread.is_alive(), 'pub/sub connection deadlocked'
        assert not errors
        assert not nested
        assert not pending
        assert consumer.subscribed_to == {
            consumer._get_key_for_task(initial)}
    finally:
        del pubsub.subscribe, pubsub.unsubscribe
        consumer.cancel_for(initial)
        consumer.stop()

    meta_channels = [
        channel for channel in get_active_redis_channels()
        if channel.startswith(b'celery-task-meta-')]
    assert meta_channels == []


@pytest.mark.celery(result_expires=60, result_chord_expires=600)
def test_chord_expires(app):
    if not app.conf.result_backend.startswith('redis'):
        pytest.skip('Requires redis result backend.')

    backend = app.backend
    group_id = uuid()
    header = GroupResult(group_id, [GroupResult(uuid(), [AsyncResult(uuid())])])
    request = SimpleNamespace(id=uuid(), group=group_id, group_index=0, chord=None)
    keys = [backend.get_key_for_group(group_id, suffix)
            for suffix in ('', '.j', '.s', '.d')]
    try:
        backend.apply_chord((group_id, header.results), None)
        backend.set_chord_size(group_id, 2)
        assert 60 < backend.client.ttl(keys[2]) <= 600
        backend.on_chord_part_return(request, states.SUCCESS, 1)

        for key in keys:
            assert 60 < backend.client.ttl(key) <= 600
        assert GroupResult.restore(group_id, backend=backend) == header
    finally:
        backend.client.delete(*keys)


@pytest.mark.parametrize('ordered', (True, False))
def test_chord_part_return_records_each_header_task_once(
    app, celery_session_worker, ordered,
):
    # A chord header task that is executed twice (e.g. redelivered after its
    # worker was lost with acks_late) must only be recorded once, even when
    # it returned a different value: the chord body must neither run before
    # the other header tasks finished nor receive a result twice.
    url = app.conf.result_backend
    if not url.startswith('redis'):
        pytest.skip('Requires redis result backend.')

    app.conf.result_backend_transport_options = dict(
        result_chord_ordered=ordered,
    )
    backend = app.backend
    client = backend.client
    gid = uuid()
    body = identity.s()
    body_id = body.freeze().id
    keys = [backend.get_key_for_group(gid, suffix)
            for suffix in ('.j', '.t', '.s', '.d')]
    jkey = keys[0]
    count = client.zcard if ordered else client.llen
    header_ids = [uuid() for _ in range(3)]

    def part_return(index, result):
        request = Context(id=header_ids[index], group=gid,
                          group_index=index, chord=body)
        backend.on_chord_part_return(request, states.SUCCESS, result)

    backend.set_chord_size(gid, 3)
    try:
        part_return(0, 1)
        part_return(0, 42)
        assert count(jkey) == 1

        # A worker running an older version records its part without the
        # dedupe set, which must not stall the chord.
        encoded = backend.encode([1, header_ids[1], states.SUCCESS, 2])
        if ordered:
            client.zadd(jkey, {encoded: 1})
        else:
            client.rpush(jkey, encoded)
        assert count(jkey) == 2

        part_return(2, 3)
        assert app.AsyncResult(body_id).get(timeout=10) == [1, 2, 3]
        assert client.exists(*keys) == 0
    finally:
        client.delete(*keys)
        backend.forget(body_id)


def test_result_stored_during_pubsub_reconnect_is_received(app):
    # Regression test for #11089: a result stored after the last read and
    # before the new subscribe must still be received after the pub/sub
    # connection is lost and re-established.
    if not app.conf.result_backend.startswith('redis'):
        pytest.skip('Requires redis result backend.')

    backend = app.backend
    task_id = uuid()
    result = app.AsyncResult(task_id)
    backend.add_pending_result(result)
    mget = backend.client.mget
    stored = []

    def mget_then_store(keys):
        metas = mget(keys)
        if not stored:
            # The task ends after this read and before the new subscribe.
            backend.store_result(task_id, 42, states.SUCCESS)
            stored.append(task_id)
        return metas

    backend.client.mget = mget_then_store
    try:
        # The pub/sub connection is lost.
        pubsub = backend.result_consumer._pubsub
        pubsub.connection._sock.shutdown(socket.SHUT_RDWR)

        assert result.get(timeout=5) == 42
    finally:
        backend.client.mget = mget
        backend.forget(task_id)
