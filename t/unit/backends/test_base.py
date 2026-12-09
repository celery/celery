import asyncio
import copy
import json
import re
import time
from contextlib import contextmanager
from unittest.mock import ANY, MagicMock, Mock, call, patch, sentinel
from uuid import UUID

import pytest
from kombu.serialization import prepare_accept_content
from kombu.utils.encoding import bytes_to_str, ensure_bytes

import celery
from celery import chain, chord, group, signature, states, uuid
from celery.app.task import Context, Task
from celery.backends.base import (COMPRESSED_PAYLOAD_MAGIC, BaseBackend, DisabledBackend, KeyValueStoreBackend,
                                  _create_chord_error_with_cause, _create_fake_task_request, _nulldict,
                                  _return_failed_chord_part, compress_payload, decompress_payload)
from celery.exceptions import (BackendGetMetaError, BackendStoreError, ChordError, ImproperlyConfigured,
                               SecurityError, TimeoutError)
from celery.result import GroupResult, result_from_tuple
from celery.utils import serialization
from celery.utils.functional import pass1
from celery.utils.serialization import UnpickleableExceptionWrapper
from celery.utils.serialization import find_pickleable_exception as fnpe
from celery.utils.serialization import get_pickleable_exception as gpe
from celery.utils.serialization import subclass_exception


class wrapobject:

    def __init__(self, *args, **kwargs):
        self.args = args


class paramexception(Exception):

    def __init__(self, param):
        self.param = param


class objectexception:
    class Nested(Exception):
        pass


Oldstyle = None

Unpickleable = subclass_exception(
    'Unpickleable', KeyError, 'foo.module',
)
Impossible = subclass_exception(
    'Impossible', object, 'foo.module',
)
Lookalike = subclass_exception(
    'Lookalike', wrapobject, 'foo.module',
)


class test_nulldict:

    def test_nulldict(self):
        x = _nulldict()
        x['foo'] = 1
        x.update(foo=1, bar=2)
        x.setdefault('foo', 3)


class test_serialization:

    def test_create_exception_cls(self):
        assert serialization.create_exception_cls('FooError', 'm')
        assert serialization.create_exception_cls('FooError', 'm', KeyError)


class test_Backend_interface:

    def setup_method(self):
        self.app.conf.accept_content = ['json']

    def test_accept_precedence(self):

        # default is app.conf.accept_content
        accept_content = self.app.conf.accept_content
        b1 = BaseBackend(self.app)
        assert prepare_accept_content(accept_content) == b1.accept

        # accept parameter
        b2 = BaseBackend(self.app, accept=['yaml'])
        assert len(b2.accept) == 1
        assert list(b2.accept)[0] == 'application/x-yaml'
        assert prepare_accept_content(['yaml']) == b2.accept

        # accept parameter over result_accept_content
        self.app.conf.result_accept_content = ['json']
        b3 = BaseBackend(self.app, accept=['yaml'])
        assert len(b3.accept) == 1
        assert list(b3.accept)[0] == 'application/x-yaml'
        assert prepare_accept_content(['yaml']) == b3.accept

        # conf.result_accept_content if specified
        self.app.conf.result_accept_content = ['yaml']
        b4 = BaseBackend(self.app)
        assert len(b4.accept) == 1
        assert list(b4.accept)[0] == 'application/x-yaml'
        assert prepare_accept_content(['yaml']) == b4.accept

    def test_get_result_meta(self):
        b1 = BaseBackend(self.app)
        meta = b1._get_result_meta(result={'fizz': 'buzz'},
                                   state=states.SUCCESS, traceback=None,
                                   request=None)
        assert meta['status'] == states.SUCCESS
        assert meta['result'] == {'fizz': 'buzz'}
        assert meta['traceback'] is None

        self.app.conf.result_extended = True
        args = ['a', 'b']
        kwargs = {'foo': 'bar'}
        task_name = 'mytask'

        b2 = BaseBackend(self.app)
        request = Context(args=args, kwargs=kwargs,
                          task=task_name,
                          delivery_info={'routing_key': 'celery'})
        meta = b2._get_result_meta(result={'fizz': 'buzz'},
                                   state=states.SUCCESS, traceback=None,
                                   request=request, encode=False)
        assert meta['name'] == task_name
        assert meta['args'] == args
        assert meta['kwargs'] == kwargs
        assert meta['queue'] == 'celery'

    def test_get_result_meta_ignores_undeclared_stamps(self):
        self.app.conf.result_extended = True
        backend = BaseBackend(self.app)
        request = Context(
            stamped_headers=['team', 'trace_id'],
            stamps={
                'team': 'payments',
                'trace_id': ['trace-1', 'trace-2'],
                'extra': 'unexpected',
            },
        )

        meta = backend._get_result_meta(
            result=42, state=states.SUCCESS, traceback=None, request=request,
        )

        assert meta['stamped_headers'] == ['team', 'trace_id']
        assert meta['team'] == 'payments'
        assert meta['trace_id'] == ['trace-1', 'trace-2']
        assert 'extra' not in meta

    @pytest.mark.parametrize('stamped_headers', [[], None])
    def test_get_result_meta_without_declared_stamps(self, stamped_headers):
        self.app.conf.result_extended = True
        backend = BaseBackend(self.app)
        request = Context(
            stamped_headers=stamped_headers,
            stamps={'extra': 'unexpected', 'status': 'BOGUS', 'result': 'wrong'},
        )

        meta = backend._get_result_meta(
            result=42, state=states.SUCCESS, traceback=None, request=request,
        )

        assert meta['status'] == states.SUCCESS
        assert meta['result'] == 42
        assert 'extra' not in meta

    def test_get_result_meta_stamps_attribute_error(self):
        class Request:
            pass
        self.app.conf.result_extended = True
        b1 = BaseBackend(self.app)
        meta = b1._get_result_meta(result={'fizz': 'buzz'},
                                   state=states.SUCCESS, traceback=None,
                                   request=Request())
        assert meta['status'] == states.SUCCESS
        assert meta['result'] == {'fizz': 'buzz'}
        assert meta['traceback'] is None

    def test_get_result_meta_encoded(self):
        self.app.conf.result_extended = True
        b1 = BaseBackend(self.app)
        args = ['a', 'b']
        kwargs = {'foo': 'bar'}

        request = Context(args=args, kwargs=kwargs)
        meta = b1._get_result_meta(result={'fizz': 'buzz'},
                                   state=states.SUCCESS, traceback=None,
                                   request=request, encode=True)
        assert meta['args'] == ensure_bytes(b1.encode(args))
        assert meta['kwargs'] == ensure_bytes(b1.encode(kwargs))

    def test_get_result_meta_with_none(self):
        b1 = BaseBackend(self.app)
        meta = b1._get_result_meta(result=None,
                                   state=states.SUCCESS, traceback=None,
                                   request=None)
        assert meta['status'] == states.SUCCESS
        assert meta['result'] is None
        assert meta['traceback'] is None

        self.app.conf.result_extended = True
        args = ['a', 'b']
        kwargs = {'foo': 'bar'}
        task_name = 'mytask'

        b2 = BaseBackend(self.app)
        request = Context(args=args, kwargs=kwargs,
                          task=task_name,
                          delivery_info={'routing_key': 'celery'})
        meta = b2._get_result_meta(result=None,
                                   state=states.SUCCESS, traceback=None,
                                   request=request, encode=False)
        assert meta['name'] == task_name
        assert meta['args'] == args
        assert meta['kwargs'] == kwargs
        assert meta['queue'] == 'celery'

    def test_get_result_meta_format_date(self):
        import datetime
        self.app.conf.result_extended = True
        b1 = BaseBackend(self.app)
        args = ['a', 'b']
        kwargs = {'foo': 'bar'}

        request = Context(args=args, kwargs=kwargs)
        meta = b1._get_result_meta(result={'fizz': 'buzz'},
                                   state=states.SUCCESS, traceback=None,
                                   request=request, format_date=True)
        assert isinstance(meta['date_done'], str)

        self.app.conf.result_extended = True
        b2 = BaseBackend(self.app)
        args = ['a', 'b']
        kwargs = {'foo': 'bar'}

        request = Context(args=args, kwargs=kwargs)
        meta = b2._get_result_meta(result={'fizz': 'buzz'},
                                   state=states.SUCCESS, traceback=None,
                                   request=request, format_date=False)
        assert isinstance(meta['date_done'], datetime.datetime)


class FakeClock:
    """Deterministic clock for timeout tests (#11111).

    ``sleep()`` advances ``monotonic()`` instead of waiting, so slow
    backend polls and callbacks are simulated without real sleeps or
    wall-clock assertions. Patch it in with::

        clock = FakeClock()
        with patch('celery.backends.base.monotonic', clock.monotonic), \
             patch('celery.backends.base.time.sleep', clock.sleep):
            ...

    Patching ``celery.backends.base.time.sleep`` also covers the
    ``time.sleep`` calls inside the test's own slow fakes, since they
    share the ``time`` module object.
    """

    def __init__(self):
        self.now = 0.0

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


class test_BaseBackend_interface:

    def setup_method(self):
        self.b = BaseBackend(self.app)

        @self.app.task(shared=False)
        def callback(result):
            pass

        self.callback = callback

    def test__forget(self):
        with pytest.raises(NotImplementedError):
            self.b._forget('SOMExx-N0Nex1stant-IDxx-')

    def test_forget(self):
        with pytest.raises(NotImplementedError):
            self.b.forget('SOMExx-N0nex1stant-IDxx-')

    def test_on_chord_part_return(self):
        self.b.on_chord_part_return(None, None, None)

    def test_apply_chord(self, unlock='celery.chord_unlock'):
        self.app.tasks[unlock] = Mock()
        header_result_args = (
            uuid(),
            [self.app.AsyncResult(x) for x in range(3)],
        )
        self.b.apply_chord(header_result_args, self.callback.s())
        assert self.app.tasks[unlock].apply_async.call_count

    def test_chord_unlock_queue(self, unlock='celery.chord_unlock'):
        self.app.tasks[unlock] = Mock()
        header_result_args = (
            uuid(),
            [self.app.AsyncResult(x) for x in range(3)],
        )
        body = self.callback.s()

        self.b.apply_chord(header_result_args, body)
        called_kwargs = self.app.tasks[unlock].apply_async.call_args[1]
        assert called_kwargs['queue'] == 'testcelery'

        routing_queue = Mock()
        routing_queue.name = "routing_queue"
        self.app.amqp.router.route = Mock(return_value={
            "queue": routing_queue
        })
        self.b.apply_chord(header_result_args, body)
        assert self.app.amqp.router.route.call_args[0][1] == body.name
        called_kwargs = self.app.tasks[unlock].apply_async.call_args[1]
        assert called_kwargs["queue"] == "routing_queue"

        self.b.apply_chord(header_result_args, body.set(queue='test_queue'))
        called_kwargs = self.app.tasks[unlock].apply_async.call_args[1]
        assert called_kwargs['queue'] == 'test_queue'

        @self.app.task(shared=False, queue='test_queue_two')
        def callback_queue(result):
            pass

        self.b.apply_chord(header_result_args, callback_queue.s())
        called_kwargs = self.app.tasks[unlock].apply_async.call_args[1]
        assert called_kwargs['queue'] == 'test_queue_two'

        with self.Celery() as app2:
            @app2.task(name='callback_different_app', shared=False)
            def callback_different_app(result):
                pass

            callback_different_app_signature = self.app.signature('callback_different_app')
            self.b.apply_chord(header_result_args, callback_different_app_signature)
            called_kwargs = self.app.tasks[unlock].apply_async.call_args[1]
            assert called_kwargs['queue'] == 'routing_queue'

            callback_different_app_signature.set(queue='test_queue_three')
            self.b.apply_chord(header_result_args, callback_different_app_signature)
            called_kwargs = self.app.tasks[unlock].apply_async.call_args[1]
            assert called_kwargs['queue'] == 'test_queue_three'

    def test_chord_unlock_routing_options(self, unlock='celery.chord_unlock'):
        self.app.tasks[unlock] = Mock()
        header_result_args = (
            uuid(),
            [self.app.AsyncResult(x) for x in range(3)],
        )
        body = self.callback.s().set(
            queue='my_queue',
            exchange='my_exchange',
            exchange_type='headers',
            routing_key='my_routing_key',
            headers={'my_header': 'my_value'},
        )

        self.b.apply_chord(header_result_args, body)
        called_args, called_kwargs = self.app.tasks[unlock].apply_async.call_args
        assert called_args[1]['_chord_unlock_exchange_type'] == 'headers'
        assert called_kwargs['queue'] == 'my_queue'
        assert called_kwargs['exchange'] == 'my_exchange'
        assert called_kwargs['exchange_type'] == 'headers'
        assert called_kwargs['routing_key'] == 'my_routing_key'
        assert called_kwargs['headers'] == {'my_header': 'my_value'}

    def test_chord_unlock_with_unknown_queue(self, unlock='celery.chord_unlock'):
        self.app.tasks[unlock] = Mock()
        self.app.amqp.queues.create_missing = False
        header_result_args = (
            uuid(),
            [self.app.AsyncResult(x) for x in range(3)],
        )
        body = self.callback.s().set(queue='missing_queue')

        self.b.apply_chord(header_result_args, body)
        called_args, called_kwargs = self.app.tasks[unlock].apply_async.call_args
        assert '_chord_unlock_exchange_type' not in called_args[1]
        assert 'exchange_type' not in called_kwargs

    def test_chord_unlock_with_queue_without_exchange(self, unlock='celery.chord_unlock'):
        self.app.tasks[unlock] = Mock()
        header_result_args = (
            uuid(),
            [self.app.AsyncResult(x) for x in range(3)],
        )
        queue = Mock(spec=[])
        body = self.callback.s().set(queue=queue)

        self.b.apply_chord(header_result_args, body)
        called_args, called_kwargs = self.app.tasks[unlock].apply_async.call_args
        assert called_kwargs['queue'] is queue
        assert '_chord_unlock_exchange_type' not in called_args[1]
        assert 'exchange_type' not in called_kwargs

    def test_chord_unlock_stamped_routing_options(self, unlock='celery.chord_unlock'):
        self.app.tasks[unlock] = Mock()
        header_result_args = (
            uuid(),
            [self.app.AsyncResult(x) for x in range(3)],
        )
        body = self.callback.s().set(queue='my_queue')
        body.stamp(headers='my_stamp')

        self.b.apply_chord(header_result_args, body)
        called_kwargs = self.app.tasks[unlock].apply_async.call_args[1]
        assert called_kwargs['queue'] == 'my_queue'
        assert 'headers' not in called_kwargs


class test_chord_unlock_claim:

    def setup_method(self):
        self.b = self.app.backend

        @self.app.task(shared=False)
        def callback(result):
            pass

        self.callback = callback

    def test_first_claim_wins_and_blocks_second(self):
        gid = uuid()
        status, token = self.b.try_claim_chord_unlock(gid)
        assert status == 'claimed'
        assert token
        # A second run while the lease is fresh must not finish the
        # chord itself.
        status, token = self.b.try_claim_chord_unlock(gid)
        assert status == 'in_progress'
        assert token is None

    def test_claim_lost_to_a_copy_that_wrote_after_ours(self):
        # Another copy stores its claim between our write and our
        # re-read: we must not finish the chord as well.
        gid = uuid()
        store_result = self.b.store_result

        def store_then_be_overwritten(task_id, result, state, **kwargs):
            store_result(task_id, result, state, **kwargs)
            store_result(task_id, dict(result, token='other-copy'), state)

        with patch.object(self.b, 'store_result', store_then_be_overwritten):
            status, token = self.b.try_claim_chord_unlock(gid)
        assert status == 'in_progress'
        assert token is None

    def test_dispatched_blocks_later_claims(self):
        gid = uuid()
        status, token = self.b.try_claim_chord_unlock(gid)
        assert status == 'claimed'
        self.b.mark_chord_unlock_dispatched(gid, token)
        status, token = self.b.try_claim_chord_unlock(gid)
        assert status == 'dispatched'
        assert token is None

    def test_abandoned_claim_can_be_taken_over(self):
        import time

        from celery import states as _states
        gid = uuid()
        self.b.store_result(
            self.b._chord_unlock_claim_id(gid),
            {'token': 'lost-worker', 'claimed_at': time.time() - 3600},
            _states.STARTED,
        )
        status, token = self.b.try_claim_chord_unlock(gid)
        assert status == 'claimed'
        assert token != 'lost-worker'

    def test_reset_clears_dispatched_claim(self):
        gid = uuid()
        status, token = self.b.try_claim_chord_unlock(gid)
        assert status == 'claimed'
        self.b.mark_chord_unlock_dispatched(gid, token)
        self.b.reset_chord_unlock_claim(gid)
        status, token = self.b.try_claim_chord_unlock(gid)
        assert status == 'claimed'

    def test_fallback_chord_unlock_resets_claim(self, unlock='celery.chord_unlock'):
        gid = uuid()
        status, token = self.b.try_claim_chord_unlock(gid)
        assert status == 'claimed'
        self.b.mark_chord_unlock_dispatched(gid, token)
        assert self.b.try_claim_chord_unlock(gid)[0] == 'dispatched'

        self.app.tasks[unlock] = Mock()
        header_result = self.app.GroupResult(
            gid, [self.app.AsyncResult(x) for x in range(3)])
        self.b.fallback_chord_unlock(header_result, self.callback.s())
        assert self.app.tasks[unlock].apply_async.call_count
        # The new run launched by fallback_chord_unlock starts with
        # a clean claim, so its chord_unlock can finish the chord.
        assert self.b.try_claim_chord_unlock(gid)[0] == 'claimed'

    def test_claim_fails_open_without_result_storage(self):
        # BaseBackend cannot store results: the claim must not lose
        # the chord body, so the caller is told it owns the claim.
        b = BaseBackend(self.app)
        status, token = b.try_claim_chord_unlock(uuid())
        assert status == 'claimed'
        assert token

    def test_malformed_lease_claimed_at_is_treated_as_abandoned(self):
        # A stored lease whose claimed_at cannot be parsed must not
        # block the chord forever: it is treated as abandoned.
        gid = uuid()
        self.b.store_result(
            self.b._chord_unlock_claim_id(gid),
            {'token': 'other-copy', 'claimed_at': 'not-a-time'},
            states.STARTED,
        )
        status, token = self.b.try_claim_chord_unlock(gid)
        assert status == 'claimed'
        assert token != 'other-copy'

    def test_non_dict_lease_payload_is_treated_as_abandoned(self):
        # Same for a stored lease that is not a dict at all.
        gid = uuid()
        self.b.store_result(
            self.b._chord_unlock_claim_id(gid),
            'not-a-dict',
            states.STARTED,
        )
        status, token = self.b.try_claim_chord_unlock(gid)
        assert status == 'claimed'
        assert token

    def test_claim_store_failure_fails_open(self):
        # If the lease cannot be stored, the chord must still be
        # finished rather than lost.
        with patch.object(
                self.b, 'store_result',
                side_effect=RuntimeError('backend down')):
            status, token = self.b.try_claim_chord_unlock(uuid())
        assert status == 'claimed'
        assert token

    def test_claim_sees_dispatched_on_second_read(self):
        # Another copy finishes the chord between our lease write and
        # our re-read: we must not finish it as well.
        calls = []

        def get_meta(task_id, cache=True):
            calls.append(task_id)
            if len(calls) == 1:
                return {'status': states.PENDING, 'result': None}
            return {'status': states.SUCCESS,
                    'result': {'token': 'other-copy'}}

        with patch.object(self.b, 'get_task_meta', side_effect=get_meta):
            status, token = self.b.try_claim_chord_unlock(uuid())
        assert status == 'dispatched'
        assert token is None
        assert len(calls) == 2

    def test_mark_dispatched_store_failure_is_silent(self):
        # A failed marker write must not raise: the lease is left
        # behind and expires, as documented.
        with patch.object(
                self.b, 'store_result',
                side_effect=RuntimeError('backend down')):
            assert self.b.mark_chord_unlock_dispatched(uuid()) is None


class test_exception_pickle:
    def test_BaseException(self):
        assert fnpe(Exception()) is None

    def test_get_pickleable_exception(self):
        exc = Exception('foo')
        assert gpe(exc) == exc

    def test_unpickleable(self):
        assert isinstance(fnpe(Unpickleable()), KeyError)
        assert fnpe(Impossible()) is None


class test_prepare_exception:

    def setup_method(self):
        self.b = BaseBackend(self.app)

    def test_unpickleable(self):
        self.b.serializer = 'pickle'
        x = self.b.prepare_exception(Unpickleable(1, 2, 'foo'))
        assert isinstance(x, KeyError)
        y = self.b.exception_to_python(x)
        assert isinstance(y, KeyError)

    def test_json_exception_arguments(self):
        self.b.serializer = 'json'
        x = self.b.prepare_exception(Exception(object))
        assert x == {
            'exc_message': serialization.ensure_serializable(
                (object,), self.b.encode),
            'exc_type': Exception.__name__,
            'exc_module': Exception.__module__}
        y = self.b.exception_to_python(x)
        assert isinstance(y, Exception)

    def test_json_exception_nested(self):
        self.b.serializer = 'json'
        x = self.b.prepare_exception(objectexception.Nested('msg'))
        assert x == {
            'exc_message': ('msg',),
            'exc_type': 'objectexception.Nested',
            'exc_module': objectexception.Nested.__module__}
        y = self.b.exception_to_python(x)
        assert isinstance(y, objectexception.Nested)

    def test_impossible(self):
        self.b.serializer = 'pickle'
        x = self.b.prepare_exception(Impossible())
        assert isinstance(x, UnpickleableExceptionWrapper)
        assert str(x)
        y = self.b.exception_to_python(x)
        assert y.__class__.__name__ == 'Impossible'
        assert y.__class__.__module__ == 'foo.module'

    def test_regular(self):
        self.b.serializer = 'pickle'
        x = self.b.prepare_exception(KeyError('baz'))
        assert isinstance(x, KeyError)
        y = self.b.exception_to_python(x)
        assert isinstance(y, KeyError)

    @pytest.mark.parametrize('exc', [BaseException('boom'), asyncio.CancelledError()])
    def test_encode_result_json_base_exception(self, exc):
        self.b.serializer = 'json'
        x = self.b.encode_result(exc, states.FAILURE)
        assert x == {
            'exc_message': exc.args,
            'exc_type': type(exc).__name__,
            'exc_module': type(exc).__module__}
        self.b.encode({'result': x})
        y = self.b.exception_to_python(x)
        assert isinstance(y, type(exc))
        assert y.args == exc.args

    def test_unicode_message(self):
        message = '\u03ac'
        x = self.b.prepare_exception(Exception(message))
        assert x == {'exc_message': (message,),
                     'exc_type': Exception.__name__,
                     'exc_module': Exception.__module__}


class KVBackend(KeyValueStoreBackend):
    mget_returns_dict = False

    def __init__(self, app, *args, **kwargs):
        self.db = {}
        super().__init__(app, *args, **kwargs)

    def get(self, key):
        return self.db.get(key)

    def _set_with_state(self, key, value, state):
        self.db[key] = value

    def mget(self, keys):
        if self.mget_returns_dict:
            return {key: self.get(key) for key in keys}
        else:
            return [self.get(k) for k in keys]

    def delete(self, key):
        self.db.pop(key, None)


class CompressingKVBackend(KVBackend):
    supports_result_compression = True


class DictBackend(BaseBackend):

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._data = {'can-delete': {'result': 'foo'}}

    def _restore_group(self, group_id):
        if group_id == 'exists':
            return {'result': 'group'}

    def _get_task_meta_for(self, task_id):
        if task_id == 'task-exists':
            return {'result': 'task'}
        return {'status': states.PENDING, 'result': None}

    def _delete_group(self, group_id):
        self._data.pop(group_id, None)


class test_BaseBackend_dict:

    def setup_method(self):
        self.b = DictBackend(app=self.app)

        @self.app.task(shared=False, bind=True)
        def bound_errback(self, result):
            pass

        @self.app.task(shared=False)
        def errback(arg1, arg2):
            errback.last_result = arg1 + arg2

        self.bound_errback = bound_errback
        self.errback = errback

    def test_delete_group(self):
        self.b.delete_group('can-delete')
        assert 'can-delete' not in self.b._data

    def test_prepare_exception_json(self):
        x = DictBackend(self.app, serializer='json')
        e = x.prepare_exception(KeyError('foo'))
        assert 'exc_type' in e
        e = x.exception_to_python(e)
        assert e.__class__.__name__ == 'KeyError'
        assert str(e).strip('u') == "'foo'"

    def test_save_group(self):
        b = BaseBackend(self.app)
        b._save_group = Mock()
        b.save_group('foofoo', 'xxx')
        b._save_group.assert_called_with('foofoo', 'xxx')

    def test_backend_hooks_get_positional_arguments(self):
        # Backends outside Celery (e.g. django-celery-results) give these
        # hooks other parameter names, so the values must go by position.
        stored, groups = {}, {}

        class RenamedBackend(BaseBackend):
            def _store_result(self, tid, value, status, tb=None, request=None, using=None):
                stored[tid] = {'status': status, 'result': value, 'traceback': tb, 'using': using}

            def _get_task_meta_for(self, tid):
                return stored.get(tid, {'status': states.PENDING, 'result': None})

            def _forget(self, tid):
                stored.pop(tid)

            def _save_group(self, gid, group_result):
                groups[gid] = group_result

            def _restore_group(self, gid):
                return {'result': groups[gid]} if gid in groups else None

            def _delete_group(self, gid):
                groups.pop(gid)

        b = RenamedBackend(self.app)
        b.store_result('t1', 42, states.SUCCESS, traceback='tb', using='replica')
        assert stored['t1']['status'] == states.SUCCESS
        assert stored['t1']['traceback'] == 'tb'
        assert stored['t1']['using'] == 'replica'
        assert b.get_task_meta('t1', cache=False)['result'] == 42
        b.forget('t1')
        assert 't1' not in stored
        b.save_group('g1', 'xxx')
        assert b.restore_group('g1', cache=False) == 'xxx'
        b.delete_group('g1')
        assert 'g1' not in groups

    def test_add_to_chord_interface(self):
        b = BaseBackend(self.app)
        with pytest.raises(NotImplementedError):
            b.add_to_chord('group_id', 'sig')

    def test_forget_interface(self):
        b = BaseBackend(self.app)
        with pytest.raises(NotImplementedError):
            b.forget('foo')

    def test_restore_group(self):
        assert self.b.restore_group('missing') is None
        assert self.b.restore_group('missing') is None
        assert self.b.restore_group('exists') == 'group'
        assert self.b.restore_group('exists') == 'group'
        assert self.b.restore_group('exists', cache=False) == 'group'

    def test_reload_group_result(self):
        self.b._cache = {}
        self.b.reload_group_result('exists')
        self.b._cache['exists'] = {'result': 'group'}

    def test_reload_task_result(self):
        self.b._cache = {}
        self.b.reload_task_result('task-exists')
        self.b._cache['task-exists'] = {'result': 'task'}

    def test_fail_from_current_stack(self):
        import inspect
        self.b.mark_as_failure = Mock()
        frame_list = []

        def raise_dummy():
            frame_str_temp = str(inspect.currentframe().__repr__)
            frame_list.append(frame_str_temp)
            raise KeyError('foo')
        try:
            raise_dummy()
        except KeyError as exc:
            self.b.fail_from_current_stack('task_id')
            self.b.mark_as_failure.assert_called()
            args = self.b.mark_as_failure.call_args[0]
            assert args[0] == 'task_id'
            assert args[1] is exc
            assert args[2]

            tb_ = exc.__traceback__
            while tb_ is not None:
                if str(tb_.tb_frame.__repr__) == frame_list[0]:
                    assert len(tb_.tb_frame.f_locals) == 0
                tb_ = tb_.tb_next

    def test_prepare_value_serializes_group_result(self):
        self.b.serializer = 'json'
        g = self.app.GroupResult('group_id', [self.app.AsyncResult('foo')])
        v = self.b.prepare_value(g)
        assert isinstance(v, (list, tuple))
        assert result_from_tuple(v, app=self.app) == g

        v2 = self.b.prepare_value(g[0])
        assert isinstance(v2, (list, tuple))
        assert result_from_tuple(v2, app=self.app) == g[0]

        self.b.serializer = 'pickle'
        assert isinstance(self.b.prepare_value(g), self.app.GroupResult)

    def test_task_result_exists_true(self):
        b = DictBackend(app=self.app)
        b._get_task_meta_for = Mock(return_value={
            'status': states.SUCCESS, 'result': 42,
        })
        assert b.task_result_exists('task-exists') is True

    def test_task_result_exists_false(self):
        b = DictBackend(app=self.app)
        b._get_task_meta_for = Mock(return_value={
            'status': states.PENDING, 'result': None,
        })
        assert b.task_result_exists('task-missing') is False

    def test_task_result_exists_failure_state(self):
        b = DictBackend(app=self.app)
        b._get_task_meta_for = Mock(return_value={
            'status': states.FAILURE, 'result': None,
        })
        assert b.task_result_exists('task-failed') is True

    def test_is_cached(self):
        b = BaseBackend(app=self.app, max_cached_results=1)
        b._cache['foo'] = 1
        assert b.is_cached('foo')
        assert not b.is_cached('false')

    def test_mark_as_done__chord(self):
        b = BaseBackend(app=self.app)
        b._store_result = Mock()
        request = Mock(name='request')
        b.on_chord_part_return = Mock()
        b.mark_as_done('id', 10, request=request)
        b.on_chord_part_return.assert_called_with(request, states.SUCCESS, 10)

    def test_mark_as_failure__bound_errback_eager(self):
        b = BaseBackend(app=self.app)
        b._store_result = Mock()
        request = Mock(name='request')
        request.delivery_info = {
            'is_eager': True
        }
        request.errbacks = [
            self.bound_errback.subtask(args=[1], immutable=True)]
        exc = KeyError()
        group = self.patching('celery.backends.base.group')
        b.mark_as_failure('id', exc, request=request)
        group.assert_called_with(request.errbacks, app=self.app)
        group.return_value.apply.assert_called_with(
            (request.id, ), parent_id=request.id, root_id=request.root_id)

    def test_mark_as_failure__bound_errback(self):
        b = BaseBackend(app=self.app)
        b._store_result = Mock()
        request = Mock(name='request')
        request.delivery_info = {}
        request.errbacks = [
            self.bound_errback.subtask(args=[1], immutable=True)]
        exc = KeyError()
        group = self.patching('celery.backends.base.group')
        b.mark_as_failure('id', exc, request=request)
        group.assert_called_with(request.errbacks, app=self.app)
        group.return_value.apply_async.assert_called_with(
            (request.id, ), parent_id=request.id, root_id=request.root_id)

    def test_mark_as_failure__errback(self):
        b = BaseBackend(app=self.app)
        b._store_result = Mock()
        request = Mock(name='request')
        request.errbacks = [self.errback.subtask(args=[2, 3], immutable=True)]
        exc = KeyError()
        b.mark_as_failure('id', exc, request=request)
        assert self.errback.last_result == 5

    @pytest.mark.parametrize('use_kwargs', [False, True])
    @pytest.mark.parametrize('eager', [False, True])
    def test_old_style_errback_with_partial_arguments(self, use_kwargs, eager):
        calls = []

        @self.app.task(shared=False)
        def old_errback(task_id, foo, bar, baz):
            calls.append((task_id, foo, bar, baz))

        self.app.conf.task_always_eager = eager
        errback = (old_errback.s(foo=1, bar=2, baz=3) if use_kwargs
                   else old_errback.s(1, 2, 3))
        request = Context(id='failed-id', root_id='root-id',
                          errbacks=[errback], delivery_info={})
        if eager:
            self.b._call_task_errbacks(request, ValueError(), None)
            assert calls == [('failed-id', 1, 2, 3)]
        else:
            with patch('celery.backends.base.group') as mock_group:
                self.b._call_task_errbacks(request, ValueError(), None)
            mock_group.assert_called_once_with([errback], app=self.app)
            mock_group.return_value.apply_async.assert_called_once_with(
                ('failed-id',), parent_id='failed-id', root_id='root-id')
            assert calls == []

    @pytest.mark.parametrize('args,kwargs', [
        ((1, 2, 3), {}),
        ((), {'nope': 1}),
        ((1,), {'task_id': 2}),
    ])
    def test_invalid_partial_errback_does_not_halt_other_errbacks(self, args, kwargs):
        calls = []

        @self.app.task(shared=False)
        def bad_errback(task_id, foo):
            raise AssertionError('invalid errback must not execute')

        @self.app.task(shared=False)
        def other_errback(task_id):
            calls.append(task_id)

        self.b._store_result = Mock()
        bad = bad_errback.s(*args, **kwargs)
        other = other_errback.s()
        request = Context(id='failed-id', root_id='root-id',
                          errbacks=[bad, other], delivery_info={})
        with patch('celery.backends.base.group') as mock_group:
            self.b.mark_as_failure('failed-id', ValueError(), request=request)
        # The original header is new-style: a bad call is logged in isolation.
        mock_group.assert_called_once_with([other], app=self.app)
        mock_group.return_value.apply_async.assert_called_once_with(
            ('failed-id',), parent_id='failed-id', root_id='root-id')

    def test_new_style_errback_with_partial_arguments(self):
        calls = []

        @self.app.task(shared=False)
        def new_errback(request, exc, traceback, label):
            calls.append((request, exc, traceback, label))

        request = Context(id='failed-id', errbacks=[new_errback.s('label')],
                          delivery_info={})
        exc = ValueError('failed')
        self.b._call_task_errbacks(request, exc, 'traceback')
        assert calls == [(request, exc, 'traceback', 'label')]

    @patch('celery.backends.base.group')
    def test_class_based_task_can_be_used_as_error_callback(self, mock_group):
        b = BaseBackend(app=self.app)
        b._store_result = Mock()

        class TaskBasedClass(Task):
            def run(self):
                pass

        TaskBasedClass = self.app.register_task(TaskBasedClass())

        request = Mock(name='request')
        request.errbacks = [TaskBasedClass.subtask(args=[], immutable=True)]
        exc = KeyError()
        b.mark_as_failure('id', exc, request=request)
        mock_group.assert_called_once_with(request.errbacks, app=self.app)

    @patch('celery.backends.base.group')
    def test_unregistered_task_can_be_used_as_error_callback(self, mock_group):
        b = BaseBackend(app=self.app)
        b._store_result = Mock()

        request = Mock(name='request')
        request.errbacks = [signature('doesnotexist',
                                      immutable=True)]
        exc = KeyError()
        b.mark_as_failure('id', exc, request=request)
        mock_group.assert_called_once_with(request.errbacks, app=self.app)

    def test_new_style_errback_exception_does_not_halt_chain(self):
        """Test that a new-style errback raising an exception is caught
        and does not prevent subsequent errbacks from being called."""
        b = BaseBackend(app=self.app)
        b._store_result = Mock()

        errback_calls = []

        @self.app.task(shared=False)
        def failing_errback(request, exc, traceback):
            errback_calls.append('failing')
            raise RuntimeError('errback failed')

        @self.app.task(shared=False)
        def ok_errback(request, exc, traceback):
            errback_calls.append('ok')

        request = Mock(name='request')
        request.errbacks = [
            failing_errback.subtask(),
            ok_errback.subtask(),
        ]
        exc = KeyError()
        # Should not raise — the RuntimeError from failing_errback is
        # caught and logged, and the next new-style errback still runs.
        b.mark_as_failure('id', exc, request=request)
        assert errback_calls == ['failing', 'ok']

    def test_mark_as_failure__chord(self):
        b = BaseBackend(app=self.app)
        b._store_result = Mock()
        request = Mock(name='request')
        request.errbacks = []
        b.on_chord_part_return = Mock()
        exc = KeyError()
        b.mark_as_failure('id', exc, request=request)
        b.on_chord_part_return.assert_called_with(request, states.FAILURE, exc)

    def test_mark_as_failure__chained_chord_propagates_to_body(self):
        b = BaseBackend(app=self.app)
        b.store_result = Mock()
        b.get_state = Mock(return_value=states.PENDING)
        b.on_chord_part_return = Mock()

        inner_chord = chord(
            group([signature('test.h1'), signature('test.h2')]),
            signature('test.body', immutable=True),
            app=self.app,
        )
        inner_chord.options['task_id'] = 'inner-chord-id'
        inner_chord.body.options['task_id'] = 'chord-body-id'

        request = Context()
        request.chain = [dict(inner_chord)]
        request.errbacks = []
        b.mark_as_failure('fail-id', ValueError('boom'), request=request)

        marked = [c.args[0] for c in b.store_result.call_args_list]
        assert 'chord-body-id' in marked

    def test_mark_as_revoked__chord(self):
        b = BaseBackend(app=self.app)
        b._store_result = Mock()
        request = Mock(name='request')
        request.errbacks = []
        b.on_chord_part_return = Mock()
        b.mark_as_revoked('id', 'revoked', request=request)
        b.on_chord_part_return.assert_called_with(request, states.REVOKED, ANY)

    def test_chord_error_from_stack_raises(self):
        class ExpectedException(Exception):
            pass

        b = BaseBackend(app=self.app)
        callback = MagicMock(name='callback')
        callback.options = {'link_error': []}
        callback.keys.return_value = []
        task = self.app.tasks[callback.task] = Mock()
        b.fail_from_current_stack = Mock()
        self.patching('celery.group')
        with patch.object(
            b, "_call_task_errbacks", side_effect=ExpectedException()
        ) as mock_call_errbacks:
            b.chord_error_from_stack(callback, exc=ValueError())
        task.backend.fail_from_current_stack.assert_called_with(
            callback.id, exc=mock_call_errbacks.side_effect,
        )

    @pytest.fixture
    def chord_error_recorder(self):
        calls = []

        @self.app.task(shared=False)
        def record_error(request, exc, traceback, label):
            calls.append((request.id, label))

        return record_error.s, calls

    def _fail_chord_callback(self, callback):
        try:
            raise ChordError('outer header failed')
        except ChordError as exc:
            self.app.backend.chord_error_from_stack(callback, exc)
            return exc

    @pytest.mark.parametrize('links', [
        ('workflow',), ('inner',), ('leaf',), ('workflow', 'inner', 'leaf'),
    ], ids=['workflow', 'inner-chord', 'body', 'all'])
    def test_chord_error_from_stack_nested_chord_body(self, links, chord_error_recorder):
        errback, calls = chord_error_recorder
        header = group(self.add.s(1, 1), self.add.s(2, 2))
        workflow = header | header.clone() | self.add.s(3)
        callback = workflow.body
        for label in links:
            target = {'workflow': workflow, 'inner': callback, 'leaf': callback.body}[label]
            target.on_error(errback(label=label))
        result = workflow.freeze()

        try:
            raise ChordError('outer header failed')
        except ChordError:
            self.app.backend.chord_error_from_stack(callback)

        assert result.state == states.FAILURE
        assert self.app.backend.get_state(callback.id) == states.PENDING
        assert calls == [(result.id, label) for label in links]

    @pytest.mark.parametrize('serialized', [False, True], ids=['signature', 'serialized'])
    def test_chord_error_from_stack_three_level_chord(self, serialized, chord_error_recorder):
        errback, calls = chord_error_recorder
        header = group(self.add.s(1, 1), self.add.s(2, 2))
        body = self.add.s(3).on_error(errback(label='shared')).on_error(errback(label='body'))
        inner = chord(header.clone(), body).set(link_error=errback(label='inner'))
        callback = chord(header.clone(), inner).set(link_error=[errback(label='shared'), errback(label='middle')])
        result = chord(header, callback).freeze()
        if serialized:
            callback = json.loads(json.dumps(callback))

        self._fail_chord_callback(callback)

        assert result.state == states.FAILURE
        assert sorted(calls) == [(result.id, label) for label in ('body', 'inner', 'middle', 'shared')]

    @pytest.mark.parametrize('wrapper', [chord, chain], ids=['chord', 'chain'])
    @pytest.mark.parametrize('routing', ['members', 'wrapper'])
    def test_chord_error_from_stack_nested_group_body(self, wrapper, routing, chord_error_recorder):
        errback, calls = chord_error_recorder
        header = group(self.add.s(1, 1), self.add.s(2, 2))
        shared = errback(label='shared')
        first = self.add.s(3).on_error(shared).on_error(errback(label='first'))
        body = group(first, group(self.add.s(4)))
        previous = header.clone() if wrapper is chord else self.add.s(5)
        callback = wrapper(previous, body).set(link_error=shared)
        workflow = chord(header, callback)
        workflow.on_error(errback(label='workflow'))
        enclosing = self.add.s(6)
        group_id = 'enclosing-header'
        if routing == 'members':
            result = workflow.freeze(chord=enclosing, group_id=group_id)
        else:
            result = workflow.freeze()
        callback.set(chord=enclosing, group_id=group_id, group_index=2)
        after_wrapper = self.add.s(7)
        after_body = self.add.s(8)
        after_wrapper_result, after_body_result = after_wrapper.freeze(), after_body.freeze()
        callback.set(chain=[after_wrapper])
        body.set(chain=[after_body])

        backend = self.app.backend
        with patch.object(backend, 'on_chord_part_return') as return_part, patch.object(GroupResult, 'revoke'):
            self._fail_chord_callback(callback)

        first_result, second_result = result.results
        assert result.failed() and result.ready()
        assert backend.get_state(result.id) == states.FAILURE
        assert all(member.state == states.FAILURE for member in result.results)
        assert sorted(calls) == sorted([
            (first_result.id, 'first'), (first_result.id, 'shared'), (first_result.id, 'workflow'),
            (second_result.id, 'shared'), (second_result.id, 'workflow'),
        ])
        assert after_wrapper_result.state == after_body_result.state == states.FAILURE
        parts = [c.args[0] for c in return_part.call_args_list]
        expected_parts = [(first_result.id, 0), (second_result.id, 1)] if routing == 'members' else [(result.id, 2)]
        assert [(part.id, part.group_index) for part in parts] == expected_parts
        assert all((part.chord, part.group) == (enclosing, group_id) for part in parts)
        assert all(c.args[1] == states.FAILURE for c in return_part.call_args_list)

    @pytest.mark.parametrize('nested', [False, True], ids=['chain', 'chord-with-chain'])
    @pytest.mark.parametrize('empty_tail', [False, True], ids=['task-tail', 'empty-group-tail'])
    def test_chord_error_from_stack_nested_chain_body(self, nested, empty_tail, chord_error_recorder):
        errback, calls = chord_error_recorder
        header = group(self.add.s(1, 1), self.add.s(2, 2))
        shared = errback(label='shared')
        body = self.add.s(3).on_error(shared).on_error(errback(label='last'))
        if empty_tail:
            sequence = chain(self.add.s(4), body, group(app=self.app), app=self.app)
        else:
            sequence = chain(self.add.s(4), body)
        sequence.set(link_error=[shared, errback(label='chain')])
        callback = chord(header.clone(), sequence) if nested else sequence
        result = chord(header, callback).freeze()
        layers = [callback, sequence, body] if nested else [sequence, body]
        following = []
        for layer in layers:
            after = self.add.s(5)
            following.append(after.freeze())
            layer.set(chain=[after])

        self._fail_chord_callback(callback)

        assert result.state == states.FAILURE
        assert sorted(calls) == [(result.id, label) for label in ('chain', 'last', 'shared')]
        assert all(after.state == states.FAILURE for after in following)

    @pytest.mark.parametrize('routing', ['body', 'replacement'])
    def test_chord_error_from_stack_nested_chord_returns_failed_body(self, routing):
        header = group(self.add.s(1, 1), self.add.s(2, 2))
        enclosing = self.add.s(3)
        callback = chord(header.clone(), self.add.s(4))
        workflow = chord(header, callback)
        group_id = 'enclosing-header'
        if routing == 'replacement':
            self.add.push_request(id=uuid(), chord=enclosing, group=group_id, group_index=2)
            try:
                with patch.object(self.add, 'on_replace', side_effect=lambda sig: sig):
                    self.add.replace(callback)
            finally:
                self.add.pop_request()
            assert callback.options['chord'] == enclosing
            assert 'chord' not in callback.body.options
            result = workflow.freeze()
        else:
            result = workflow.freeze(chord=enclosing, group_id=group_id, group_index=2)
            assert callback.body.options['chord'] == enclosing
            assert 'chord' not in callback.options

        backend = self.app.backend
        states_at_return = []
        with patch.object(backend, 'on_chord_part_return',
                          side_effect=lambda *args: states_at_return.append(result.state)) as return_part:
            exc = self._fail_chord_callback(callback)

        return_part.assert_called_once_with(ANY, states.FAILURE, exc)
        request = return_part.call_args.args[0]
        assert (request.id, request.task, request.chord, request.group, request.group_index) == (
            result.id, callback.body.task, enclosing, group_id, 2,
        )
        assert states_at_return == [states.FAILURE]
        assert backend.get_state(callback.id) == states.PENDING

    def test_chord_error_from_stack_fails_the_chain_after_the_body(self):
        header = [signature('h', options={'task_id': 'h-id'})]
        after = chord(header, signature('after', options={'task_id': 'after-id'}))
        callback = signature('body', options={'task_id': 'body-id', 'chain': [after]})

        with patch.object(self.b, 'store_result') as store_result:
            try:
                raise ValueError('header failed')
            except ValueError as exc:
                self.b.chord_error_from_stack(callback, exc=exc)

        failed = {call_[0][0]: call_[0][2] for call_ in store_result.call_args_list}
        assert failed == {'body-id': states.FAILURE, 'after-id': states.FAILURE}

    def test_chord_error_from_stack_returns_the_failed_part_to_the_outer_chord(self):
        outer = signature('outer', options={'task_id': 'outer-id'})
        callback = signature('body', options={
            'task_id': 'body-id', 'chord': outer, 'group_id': 'outer-header-id', 'group_index': 2,
        })

        with patch.object(self.b, 'store_result') as store_result, \
                patch.object(self.b, 'on_chord_part_return') as return_part:
            return_part.side_effect = lambda *args: store_result.assert_called_once()
            try:
                raise ValueError('inner header failed')
            except ValueError as exc:
                self.b.chord_error_from_stack(callback, exc=exc)
                assert store_result.call_args.args[:3] == ('body-id', exc, states.FAILURE)
                return_part.assert_called_once_with(ANY, states.FAILURE, exc)

        request = return_part.call_args.args[0]
        assert request.id == 'body-id'
        assert request.task == 'body'
        assert request.chord == outer
        assert request.group == 'outer-header-id'
        assert request.group_index == 2

    def test_chord_error_from_stack_fails_the_chain_after_a_group_body(self):
        after = signature('after', options={'task_id': 'after-id'})
        callback = group([signature('x1', options={'task_id': 'x1-id'})], options={'chain': [after]})

        with patch.object(self.b, 'store_result') as store_result, \
                patch.object(self.b, '_handle_group_chord_error') as handle_group:
            try:
                raise ValueError('header failed')
            except ValueError as exc:
                self.b.chord_error_from_stack(callback, exc=exc)

        handle_group.assert_called_once()
        failed = {call_[0][0]: call_[0][2] for call_ in store_result.call_args_list}
        assert failed == {'after-id': states.FAILURE}

    def test_fail_chain_returns_the_chord_part_of_a_chained_member(self):
        options = {'task_id': 'member-id', 'chord': signature('outer'), 'group_id': 'gid'}
        member = signature('member', options=options)

        with patch.object(self.b, 'store_result') as store_result, \
                patch.object(self.b, 'on_chord_part_return') as part_return:
            self.b._fail_chain([member], ValueError('header failed'))

        part_return.assert_called_once()
        assert part_return.call_args[0][0].id == 'member-id'
        assert [call_[0][0] for call_ in store_result.call_args_list] == ['member-id']

    def test_fail_chain_returns_a_chord_part_once_per_member(self):
        options = {'task_id': 'member-id', 'chord': signature('outer'), 'group_id': 'gid'}
        member = signature('member', options=options)

        with patch.object(self.b, 'store_result'), \
                patch.object(self.b, 'get_state', side_effect=[states.PENDING, states.FAILURE]), \
                patch.object(self.b, 'on_chord_part_return') as part_return:
            self.b._fail_chain([member], ValueError('header failed'))
            self.b._fail_chain([member], ValueError('header failed'))

        part_return.assert_called_once()

    def test_fail_chain_skips_a_chord_without_a_body(self):
        with patch.object(self.b, 'store_result') as store_result:
            self.b._fail_chain([chord([signature('h')], None)], ValueError('header failed'))

        store_result.assert_not_called()

    def test_fail_chain_does_not_call_get_state_for_plain_chain(self):
        """Regression test for issue where _fail_chain called get_state()
        for ordinary chain elements, causing NotImplementedError with DisabledBackend."""
        # Plain chain element without chord option
        after = signature('after', options={'task_id': 'after-id'})

        with patch.object(self.b, 'store_result'), \
                patch.object(self.b, 'get_state') as get_state:
            self.b._fail_chain([after], ValueError('boom failed'))

        # get_state should not be called for plain chain elements
        get_state.assert_not_called()

    def test_fail_chain_calls_get_state_for_chord_member(self):
        """Ensure chord members still perform state lookup for duplicate failure protection."""
        # Chord member has 'chord' in options
        options = {'task_id': 'member-id', 'chord': signature('outer'), 'group_id': 'gid'}
        member = signature('member', options=options)

        with patch.object(self.b, 'store_result'), \
                patch.object(self.b, 'get_state', return_value=states.PENDING) as get_state, \
                patch.object(self.b, 'on_chord_part_return'):
            self.b._fail_chain([member], ValueError('header failed'))

        # get_state should be called for chord members
        get_state.assert_called_once_with('member-id')

    def test_chord_error_from_stack_resolves_the_current_exception_for_the_chain(self):
        after = signature('after', options={'task_id': 'after-id'})
        callback = signature('body', options={'task_id': 'body-id', 'chain': [after]})

        with patch.object(self.b, 'store_result') as store_result:
            try:
                raise ValueError('header failed')
            except ValueError:
                self.b.chord_error_from_stack(callback)

        stored = {call_[0][0]: call_[0][1] for call_ in store_result.call_args_list}
        assert isinstance(stored['after-id'], ValueError)

    def test_chord_error_from_stack_fails_the_chain_with_the_errback_error(self):
        after = signature('after', options={'task_id': 'after-id'})
        callback = signature('body', options={'task_id': 'body-id', 'chain': [after]})

        with patch.object(self.b, 'store_result') as store_result, \
                patch.object(self.b, '_call_task_errbacks', side_effect=KeyError('errback crashed')):
            try:
                raise ValueError('header failed')
            except ValueError as exc:
                self.b.chord_error_from_stack(callback, exc=exc)

        stored = {call_[0][0]: type(call_[0][1]) for call_ in store_result.call_args_list}
        assert stored == {'body-id': KeyError, 'after-id': KeyError}

    def test_chord_error_from_stack_calls_a_single_signature_errback(self):
        # link_error given as ONE signature (.set(link_error=eb.s())):
        # the errback must run once -- iterating the signature dict
        # would publish one bogus task per key instead (#10906).
        errback = {'task': 'errb', 'args': [], 'kwargs': {}, 'options': {},
                   'subtask_type': None, 'chord_size': None,
                   'immutable': False}
        callback = signature({'task': 'body', 'args': [], 'kwargs': {},
                              'options': {'task_id': 'body-id',
                                          'link_error': errback},
                              'subtask_type': None, 'chord_size': None,
                              'immutable': False})

        class RecordingGroup:
            instances = []

            def __init__(self, sigs, app=None):
                self.sigs = sigs
                RecordingGroup.instances.append(self)

            def apply_async(self, *args, **kwargs):
                pass

        with patch.object(self.b, 'store_result'), \
                patch('celery.backends.base.group', RecordingGroup):
            try:
                raise ValueError('header failed')
            except ValueError as exc:
                self.b.chord_error_from_stack(callback, exc=exc)

        assert len(RecordingGroup.instances) == 1
        sigs = RecordingGroup.instances[0].sigs
        assert [s.task for s in sigs] == ['errb']

    @pytest.mark.parametrize('link_error,called', [
        ('single', ['errb']),
        ('list', ['errb']),
        ('two', ['errb', 'errb2']),
        ('none', []),
    ])
    def test_chord_error_from_stack_errback_forms(self, link_error, called):
        # link_error as one signature, a list, a list of two, or not set.
        errb, errb2 = signature('errb'), signature('errb2')
        options = {'task_id': 'body-id'}
        if link_error != 'none':
            options['link_error'] = {
                'single': errb, 'list': [errb], 'two': [errb, errb2],
            }[link_error]
        callback = signature('body', options=options)
        sent = []

        class RecordingGroup:

            def __init__(self, sigs, app=None):
                sent.extend(sig.task for sig in sigs)

            def apply_async(self, *args, **kwargs):
                pass

        with patch.object(self.b, 'store_result'), \
                patch('celery.backends.base.group', RecordingGroup):
            try:
                raise ValueError('header failed')
            except ValueError as exc:
                self.b.chord_error_from_stack(callback, exc=exc)

        assert sent == called

    def test_exception_to_python_when_None(self):
        b = BaseBackend(app=self.app)
        assert b.exception_to_python(None) is None

    def test_not_an_actual_exc_info(self):
        pass

    def test_not_an_exception_but_a_callable(self):
        x = {
            'exc_message': ('echo 1',),
            'exc_type': 'system',
            'exc_module': 'os'
        }

        with pytest.raises(SecurityError,
                           match=re.escape(r"Expected an exception class, got os.system with payload ('echo 1',)")):
            self.b.exception_to_python(x)

    def test_not_an_exception_but_another_object(self):
        x = {
            'exc_message': (),
            'exc_type': 'object',
            'exc_module': 'builtins'
        }

        with pytest.raises(SecurityError,
                           match=re.escape(r"Expected an exception class, got builtins.object with payload ()")):
            self.b.exception_to_python(x)

    def test_exception_to_python_when_attribute_exception(self):
        b = BaseBackend(app=self.app)
        test_exception = {'exc_type': 'AttributeDoesNotExist',
                          'exc_module': 'celery',
                          'exc_message': ['Raise Custom Message']}

        result_exc = b.exception_to_python(test_exception)
        assert str(result_exc) == 'Raise Custom Message'

    def test_exception_to_python_when_type_error(self):
        b = BaseBackend(app=self.app)
        celery.TestParamException = paramexception
        test_exception = {'exc_type': 'TestParamException',
                          'exc_module': 'celery',
                          'exc_message': []}

        result_exc = b.exception_to_python(test_exception)
        del celery.TestParamException
        assert str(result_exc) == "<class 't.unit.backends.test_base.paramexception'>([])"

    def test_wait_for__on_interval(self):
        self.patching('time.sleep')
        b = BaseBackend(app=self.app)
        b._get_task_meta_for = Mock()
        b._get_task_meta_for.return_value = {'status': states.PENDING}
        callback = Mock(name='callback')
        with pytest.raises(TimeoutError):
            b.wait_for(task_id='1', on_interval=callback, timeout=1)
        callback.assert_called_with()

        b._get_task_meta_for.return_value = {'status': states.SUCCESS}
        b.wait_for(task_id='1', timeout=None)

    def test_wait_for__timeout_zero_does_not_wait_forever(self):
        """A timeout of 0 must time out, not fall back to waiting forever."""
        self.patching('time.sleep')
        b = BaseBackend(app=self.app)
        b._get_task_meta_for = Mock()
        b._get_task_meta_for.return_value = {'status': states.PENDING}
        with pytest.raises(TimeoutError):
            b.wait_for(task_id='1', timeout=0)

    def test_wait_for__timeout_zero_does_not_sleep(self):
        """timeout=0 means do not block, so it must not sleep before giving up."""
        sleep = self.patching('time.sleep')
        b = BaseBackend(app=self.app)
        b._get_task_meta_for = Mock()
        b._get_task_meta_for.return_value = {'status': states.PENDING}
        with pytest.raises(TimeoutError):
            b.wait_for(task_id='1', timeout=0)
        sleep.assert_not_called()

    def test_wait_for__does_not_sleep_past_the_timeout(self):
        """A timeout below the poll interval must not be overshot."""
        sleep = self.patching('time.sleep')
        b = BaseBackend(app=self.app)
        b._get_task_meta_for = Mock()
        b._get_task_meta_for.return_value = {'status': states.PENDING}
        with pytest.raises(TimeoutError):
            b.wait_for(task_id='1', timeout=0.1, interval=0.5)
        # The sleep is the remaining budget less the (tiny, real) time the
        # poll itself took, so it lands just under the timeout.
        assert sum(c.args[0] for c in sleep.call_args_list) == pytest.approx(
            0.1, abs=0.01)

    def test_wait_for__slow_backend_counts_towards_timeout(self):
        """A slow get_task_meta must count against the timeout, not just sleeps.

        Each poll takes 0.5s with timeout=1 and interval=0.2: the second
        poll pushes the elapsed time past the deadline, so the wait must
        raise after exactly 2 polls, not after ~4s of polls plus sleeps
        (#11111). The fake clock makes the poll count exact.
        """
        b = BaseBackend(app=self.app)

        def slow_meta(*args, **kwargs):
            time.sleep(0.5)
            return {'status': states.PENDING}

        b._get_task_meta_for = Mock(side_effect=slow_meta)
        clock = FakeClock()
        with patch('celery.backends.base.monotonic', clock.monotonic), \
             patch('celery.backends.base.time.sleep', clock.sleep):
            with pytest.raises(TimeoutError):
                b.wait_for(task_id='1', timeout=1, interval=0.2)
        assert b._get_task_meta_for.call_count == 2
        assert clock.now == pytest.approx(1.2)

    def test_wait_for__slow_on_interval_counts_towards_timeout(self):
        """A slow on_interval callback must count against the timeout.

        Each iteration's callback takes 0.5s with timeout=1 and
        interval=0.2: the second callback pushes the elapsed time past
        the deadline, so the wait must raise after exactly 2 callbacks,
        not after ~4s of callbacks plus sleeps (#11111).
        """
        b = BaseBackend(app=self.app)
        b._get_task_meta_for = Mock(return_value={'status': states.PENDING})

        def slow_interval():
            time.sleep(0.5)

        callback = Mock(side_effect=slow_interval)
        clock = FakeClock()
        with patch('celery.backends.base.monotonic', clock.monotonic), \
             patch('celery.backends.base.time.sleep', clock.sleep):
            with pytest.raises(TimeoutError):
                b.wait_for(task_id='1', timeout=1, interval=0.2,
                           on_interval=callback)
        assert callback.call_count == 2
        assert clock.now == pytest.approx(1.2)

    def test_wait_for__ready_on_final_poll_beats_deadline(self):
        """A result that is ready on the poll crossing the deadline wins.

        The single poll takes 0.6s with timeout=0.5, but it returns
        SUCCESS, so wait_for returns the result instead of raising
        TimeoutError: completed results take precedence over an expired
        deadline.
        """
        b = BaseBackend(app=self.app)

        def slow_ready_meta(*args, **kwargs):
            time.sleep(0.6)
            return {'status': states.SUCCESS, 'result': 42}

        b._get_task_meta_for = Mock(side_effect=slow_ready_meta)
        clock = FakeClock()
        with patch('celery.backends.base.monotonic', clock.monotonic), \
             patch('celery.backends.base.time.sleep', clock.sleep):
            assert b.wait_for(task_id='1', timeout=0.5,
                              interval=0.2)['result'] == 42
        assert clock.now == pytest.approx(0.6)

    def test_get_children(self):
        b = BaseBackend(app=self.app)
        b._get_task_meta_for = Mock()
        b._get_task_meta_for.return_value = {}
        assert b.get_children('id') is None
        b._get_task_meta_for.return_value = {'children': 3}
        assert b.get_children('id') == 3

    @pytest.mark.parametrize(
        "message,original_exc,expected_cause_behavior",
        [
            # With exception - should preserve original exception
            (
                "Dependency failed",
                ValueError("original error"),
                "has_cause",
            ),
            # Without exception (None) - should not have __cause__
            (
                "Dependency failed",
                None,
                "no_cause",
            ),
            # With non-exception - should not have __cause__
            (
                "Dependency failed",
                "not an exception",
                "no_cause",
            ),
        ],
        ids=(
            "with_exception",
            "without_exception",
            "with_non_exception",
        )
    )
    def test_create_chord_error_with_cause(
        self, message, original_exc, expected_cause_behavior
    ):
        """Test _create_chord_error_with_cause with various parameter combinations."""
        chord_error = _create_chord_error_with_cause(message, original_exc)

        # Verify basic ChordError properties
        assert isinstance(chord_error, ChordError)
        assert str(chord_error) == message

        # Verify __cause__ behavior based on test case
        if expected_cause_behavior == "has_cause":
            assert chord_error.__cause__ is original_exc
        elif expected_cause_behavior == "no_cause":
            assert not hasattr(chord_error, '__cause__') or chord_error.__cause__ is None

    @pytest.mark.parametrize(
        "task_id,errbacks,task_name,extra_kwargs,expected_attrs",
        [
            # Basic parameters test
            (
                "test-task-id",
                ["errback1", "errback2"],
                "test.task",
                {},
                {
                    "id": "test-task-id",
                    "errbacks": ["errback1", "errback2"],
                    "task": "test.task",
                    "delivery_info": {},
                },
            ),
            # Default parameters test
            (
                "test-task-id",
                None,
                None,
                {},
                {
                    "id": "test-task-id",
                    "errbacks": [],
                    "task": "unknown",
                    "delivery_info": {},
                },
            ),
            # Extra parameters test
            (
                "test-task-id",
                None,
                None,
                {"extra_param": "extra_value"},
                {
                    "id": "test-task-id",
                    "errbacks": [],
                    "task": "unknown",
                    "delivery_info": {},
                    "extra_param": "extra_value",
                },
            ),
        ],
        ids=(
            "basic_parameters",
            "default_parameters",
            "extra_parameters",
        )
    )
    def test_create_fake_task_request(
        self, task_id, errbacks, task_name, extra_kwargs, expected_attrs
    ):
        """Test _create_fake_task_request with various parameter combinations."""
        # Build call arguments
        args = [task_id]
        if errbacks is not None:
            args.append(errbacks)
        if task_name is not None:
            args.append(task_name)

        fake_request = _create_fake_task_request(*args, **extra_kwargs)

        # Verify all expected attributes
        for attr_name, expected_value in expected_attrs.items():
            assert getattr(fake_request, attr_name) == expected_value

    def _create_mock_callback(self, task_name="test.task", spec=None, **options):
        """Helper to create mock callbacks with common setup."""
        from collections.abc import Mapping

        # Create a mock that properly implements the
        # mapping protocol for PyPy env compatibility
        class MockCallback(Mock, Mapping):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self._mapping_data = {}

            def __getitem__(self, key):
                return self._mapping_data[key]

            def __iter__(self):
                return iter(self._mapping_data)

            def __len__(self):
                return len(self._mapping_data)

            def keys(self):
                return self._mapping_data.keys()

            def items(self):
                return self._mapping_data.items()

        callback = MockCallback(spec=spec)
        callback.task = task_name
        callback.options = {"link_error": [], **options}

        return callback

    def _setup_task_backend(self, task_name, backend=None):
        """Helper to set up task with backend in app registry."""
        if backend is None:
            backend = Mock()
            backend.fail_from_current_stack = Mock(return_value="backend_result")

        self.app.tasks[task_name] = Mock()
        self.app.tasks[task_name].backend = backend
        return backend

    @pytest.mark.parametrize(
        "callback_type,task_name,expected_group_handler_called",
        [
            ("group", "test.group.task", True),
            ("regular", "test.task", False),
        ],
        ids=["group_callback", "regular_callback"]
    )
    def test_chord_error_from_stack_callback_dispatch(self, callback_type, task_name, expected_group_handler_called):
        """Test chord_error_from_stack dispatches to correct handler based on callback type."""
        backend = self.b

        # Create callback based on type
        spec = group if callback_type == "group" else None
        callback = self._create_mock_callback(task_name, spec=spec)

        # Setup backend resolution
        mock_backend = self._setup_task_backend(task_name)

        # Mock handlers
        backend._handle_group_chord_error = Mock(return_value="group_result")
        backend._call_task_errbacks = Mock()

        exc = ValueError("test exception")
        result = backend.chord_error_from_stack(callback, exc)

        if expected_group_handler_called:
            backend._handle_group_chord_error.assert_called_once_with(
                group_callback=callback, backend=mock_backend, exc=exc
            )
            assert result == "group_result"
        else:
            mock_backend.fail_from_current_stack.assert_called_once()

    def test_chord_error_from_stack_backend_fallback(self):
        """Test chord_error_from_stack falls back to self when task not found."""
        backend = self.b

        callback = self._create_mock_callback("nonexistent.task")

        # Ensure task doesn't exist
        if "nonexistent.task" in self.app.tasks:
            del self.app.tasks["nonexistent.task"]

        backend._call_task_errbacks = Mock()
        backend.fail_from_current_stack = Mock(return_value="self_result")

        _ = backend.chord_error_from_stack(callback, ValueError("test"))

        # Verify self was used as fallback backend
        backend.fail_from_current_stack.assert_called_once()

    def test_chord_error_from_stack_generates_id_when_callback_id_is_none(self):
        """chord_error_from_stack must not crash when callback.id is None.

        Regression test for https://github.com/celery/celery/issues/4834
        When a chord body is a chain without an explicit task_id, the
        error handler must generate an ID so the error result can be
        stored and errback handlers can fire.
        """
        backend = self.b

        callback = MagicMock(name='callback')
        callback.id = None
        callback.options = {'task_id': None, 'link_error': []}
        callback.keys.return_value = []
        callback.task = 'nonexistent.task'

        backend._call_task_errbacks = Mock()
        backend.fail_from_current_stack = Mock()

        backend.chord_error_from_stack(callback, exc=ValueError('test'))

        # fail_from_current_stack must be called with a non-None ID
        call_args = backend.fail_from_current_stack.call_args
        actual_id = call_args[0][0]
        assert actual_id is not None, (
            "chord_error_from_stack must generate an ID when callback.id is None"
        )
        # The generated ID must also be stored on the callback
        assert callback.options['task_id'] is not None

    def _create_mock_frozen_group(self, group_id="group-id", task_ids=None, task_names=None):
        """Helper to create mock frozen group with results."""
        if task_ids is None:
            task_ids = ["task-id-1"]
        if task_names is None:
            task_names = ["test.task"] * len(task_ids)

        results = []
        for task_id, task_name in zip(task_ids, task_names):
            result = Mock()
            result.id = task_id
            result.task = task_name
            results.append(result)

        frozen_group = Mock(spec=GroupResult)
        frozen_group.results = results
        frozen_group.id = group_id
        frozen_group.revoke = Mock()
        return frozen_group

    def _setup_group_chord_error_test(self, exc=None, errbacks=None, task_ids=None, task_errbacks=None):
        """Common setup for group chord error tests."""
        if exc is None:
            exc = ValueError("test error")
        if errbacks is None:
            errbacks = []
        if task_ids is None:
            task_ids = ["task-id-1"]
        if task_errbacks is None:
            task_errbacks = [[] for _ in task_ids]

        backend = Mock()
        backend._call_task_errbacks = Mock()
        backend.fail_from_current_stack = Mock()
        backend.mark_as_failure = Mock()

        group_callback = Mock(spec=group)
        group_callback.options = {"link_error": errbacks}
        # The tasks of a frozen group carry the ids of their results
        group_callback.tasks = [
            signature("test.task", options={"task_id": task_id, "link_error": task_eb})
            for task_id, task_eb in zip(task_ids, task_errbacks)
        ]

        frozen_group = self._create_mock_frozen_group(task_ids=task_ids)
        group_callback.freeze.return_value = frozen_group

        return self.b, backend, group_callback, frozen_group, exc

    @pytest.mark.parametrize(
        "exception_setup,expected_exc_used",
        [
            ("with_cause", "original"),
            ("without_cause", "direct"),
        ],
        ids=["extracts_cause", "without_cause"]
    )
    def test_handle_group_chord_error_exception_handling(self, exception_setup, expected_exc_used):
        """Test _handle_group_chord_error handles exceptions with and without __cause__."""
        # Setup exceptions based on test case
        if exception_setup == "with_cause":
            original_exc = ValueError("original error")
            exc = ChordError("wrapped error")
            exc.__cause__ = original_exc
            expected_exc = original_exc
        else:
            exc = ValueError("direct error")
            expected_exc = exc

        b, backend, group_callback, frozen_group, _ = self._setup_group_chord_error_test(exc=exc)

        # Call the method
        _ = b._handle_group_chord_error(group_callback, backend, exc)

        # Verify correct exception was used
        backend.fail_from_current_stack.assert_called_with("task-id-1", exc=expected_exc)
        backend.mark_as_failure.assert_called_with("group-id", expected_exc)
        frozen_group.revoke.assert_called_once()

    def test_handle_group_chord_error_multiple_tasks(self):
        """Test _handle_group_chord_error handles multiple tasks in group."""
        task_ids = ["task-id-1", "task-id-2"]
        b, backend, group_callback, frozen_group, exc = self._setup_group_chord_error_test(task_ids=task_ids)

        # Call the method
        b._handle_group_chord_error(group_callback, backend, exc)

        # Verify group revocation and all tasks handled
        frozen_group.revoke.assert_called_once()
        assert backend.fail_from_current_stack.call_count == 2
        backend.fail_from_current_stack.assert_any_call("task-id-1", exc=exc)
        backend.fail_from_current_stack.assert_any_call("task-id-2", exc=exc)

    def test_handle_group_chord_error_returns_each_failed_part_to_the_outer_chord(self):
        task_ids = ['first-id', 'second-id']
        b, backend, group_callback, _, exc = self._setup_group_chord_error_test(task_ids=task_ids)
        outer = signature('outer', options={'task_id': 'outer-id'})
        for index, task in enumerate(group_callback.tasks):
            task.set(chord=outer, group_id='outer-header-id', group_index=index)
        backend.on_chord_part_return.side_effect = lambda *args: backend.mark_as_failure.assert_called_once()

        b._handle_group_chord_error(group_callback, backend, exc)

        assert backend.on_chord_part_return.call_args_list == [
            call(ANY, states.FAILURE, exc), call(ANY, states.FAILURE, exc),
        ]
        for index, call_ in enumerate(backend.on_chord_part_return.call_args_list):
            request = call_.args[0]
            assert request.id == task_ids[index]
            assert request.chord == outer
            assert request.group == 'outer-header-id'
            assert request.group_index == index

    def test_handle_group_chord_error_returns_the_last_task_of_a_chain_to_the_outer_chord(self):
        # Freezing gives the chord option of a chain to its last task, which
        # returns the result of the chain.
        original = ValueError('inner header failed')
        b, backend, group_callback, _, exc = self._setup_group_chord_error_test(
            exc=_create_chord_error_with_cause('Dependency raised', original), task_ids=['last-id', 'task-id'])
        outer = signature('outer', options={'task_id': 'outer-id'})
        routing = {'chord': outer, 'group_id': 'outer-header-id'}
        group_callback.tasks = [
            chain(
                signature('first', options={'task_id': 'first-id'}),
                signature('last', options={'task_id': 'last-id', 'group_index': 0, **routing}),
            ).set(task_id='last-id'),
            signature('task', options={'task_id': 'task-id', 'group_index': 1, **routing}),
        ]

        b._handle_group_chord_error(group_callback, backend, exc)

        parts = [c.args[0] for c in backend.on_chord_part_return.call_args_list]
        assert [(part.id, part.task, part.chord, part.group, part.group_index) for part in parts] == [
            ('last-id', 'last', outer, 'outer-header-id', 0),
            ('task-id', 'task', outer, 'outer-header-id', 1),
        ]
        # The parts fail with the exception of the header, not the ChordError
        assert all(c.args[1:] == (states.FAILURE, original) for c in backend.on_chord_part_return.call_args_list)
        # The failures were stored under these ids already
        assert [c.args[0] for c in backend.fail_from_current_stack.call_args_list] == ['last-id', 'task-id']

    @pytest.mark.parametrize('make_callback, expected', [
        (lambda routing: chain(
            signature('first', options={'task_id': 'first-id'}),
            group(
                signature('b', options={'task_id': 'b-id', 'group_index': 0, **routing}),
                signature('c', options={'task_id': 'c-id', 'group_index': 1, **routing}),
            ),
        ).set(task_id='group-id', **routing),
         ['store b-id', 'return b-id 0', 'store c-id', 'return c-id 1']),
        (lambda routing: chord(
            [signature('header', options={'task_id': 'header-task-id'})],
            signature('body', options={'task_id': 'body-id', 'group_index': 2, **routing}),
        ).set(task_id='header-id', **routing),
         ['store body-id', 'return body-id 2']),
        # A chord replacing a task with Task.replace() has its tasks frozen
        # without the chord option: the body returns its own part.
        (lambda routing: chain(
            signature('first', options={'task_id': 'first-id'}),
            signature('last', options={'task_id': 'chain-id'}),
        ).set(task_id='chain-id', group_index=0, **routing),
         ['return chain-id 0']),
    ], ids=['chain_ending_in_a_group', 'chord', 'replaced_with_a_chord'])
    def test_return_failed_chord_part_returns_the_tasks_in_the_callback(self, make_callback, expected):
        # Each task that returns a part to the outer chord stores its failure
        # first, as the outer chord joins the results of its parts. The
        # caller has stored the failure of the callback itself.
        outer = signature('outer', options={'task_id': 'outer-id'})
        backend = Mock(app=self.app)
        calls = []
        backend.fail_from_current_stack.side_effect = lambda task_id, exc=None: calls.append(f'store {task_id}')

        def return_part(request, state, exc):
            assert (request.chord, request.group, state) == (outer, 'outer-header-id', states.FAILURE)
            calls.append(f'return {request.id} {request.group_index}')
        backend.on_chord_part_return.side_effect = return_part

        callback = make_callback({'chord': outer, 'group_id': 'outer-header-id'})
        _return_failed_chord_part(backend, callback, ValueError('inner header failed'))

        assert calls == expected

    def test_handle_group_chord_error_stores_failures_before_revoke(self):
        # The revoke handler keeps a result that is already ready, so every
        # failure has to be in the backend before the revoke goes out.
        task_ids = ["task-id-1", "task-id-2"]
        b, backend, group_callback, frozen_group, exc = self._setup_group_chord_error_test(task_ids=task_ids)
        calls = []
        backend.fail_from_current_stack.side_effect = lambda task_id, exc=None: calls.append(task_id)
        backend.mark_as_failure.side_effect = lambda task_id, exc: calls.append(task_id)
        frozen_group.revoke.side_effect = lambda: calls.append("revoke")

        b._handle_group_chord_error(group_callback, backend, exc)

        assert calls == ["task-id-1", "task-id-2", "group-id", "revoke"]

    def test_handle_group_chord_error_with_errbacks(self):
        """Test _handle_group_chord_error calls error callbacks for each task."""
        errbacks = ["errback1", "errback2"]
        b, backend, group_callback, frozen_group, exc = self._setup_group_chord_error_test(errbacks=errbacks)

        # Call the method
        b._handle_group_chord_error(group_callback, backend, exc)

        # Verify error callbacks were called
        backend._call_task_errbacks.assert_called_once()
        call_args = backend._call_task_errbacks.call_args
        fake_request = call_args[0][0]

        # Verify fake request was created correctly
        assert fake_request.id == "task-id-1"
        assert fake_request.errbacks == errbacks
        assert fake_request.task == "test.task"

    def test_handle_group_chord_error_calls_errbacks_of_each_task(self):
        """Each task calls its own errbacks, as chord.link_error() links them, then the group's."""
        b, backend, group_callback, frozen_group, exc = self._setup_group_chord_error_test(
            errbacks=["group-eb", "shared-eb"],
            task_ids=["task-id-1", "task-id-2"],
            task_errbacks=[["own-eb", "shared-eb"], []],
        )

        b._handle_group_chord_error(group_callback, backend, exc)

        errbacks = {
            c[0][0].id: c[0][0].errbacks
            for c in backend._call_task_errbacks.call_args_list
        }
        assert errbacks == {
            "task-id-1": ["own-eb", "shared-eb", "group-eb"],
            "task-id-2": ["group-eb", "shared-eb"],
        }

    def test_handle_group_chord_error_errbacks_given_as_a_signature(self):
        """A link_error option can be one signature rather than a list."""
        b, backend, group_callback, frozen_group, exc = self._setup_group_chord_error_test(
            errbacks=signature("group.eb"),
            task_ids=["task-id-1", "task-id-2"],
            task_errbacks=[signature("own.eb"), []],
        )

        b._handle_group_chord_error(group_callback, backend, exc)

        errbacks = {
            c[0][0].id: c[0][0].errbacks
            for c in backend._call_task_errbacks.call_args_list
        }
        assert errbacks == {
            "task-id-1": [signature("own.eb"), signature("group.eb")],
            "task-id-2": [signature("group.eb")],
        }

    def test_handle_group_chord_error_calls_errbacks_of_chord_in_group(self):
        """The result of a chord in the group is that of its body, which has its errbacks."""
        eb, own = signature("eb"), signature("own")
        group_callback = group(
            chord([signature("header")], signature("body", link_error=[eb])),
            chord([signature("header")], group(
                signature("body", link_error=[own, eb]),
                signature("body", link_error=[eb]),
            )).set(link_error=[signature("chord.eb")]),
            chord([signature("header")], chord(
                [signature("header")], signature("body", link_error=[eb]))),
            signature("task", link_error=[eb]),
            app=self.app,
        )
        backend = Mock()

        with patch.object(GroupResult, "revoke"):
            self.b._handle_group_chord_error(group_callback, backend, ValueError())

        calls = [c[0][0] for c in backend._call_task_errbacks.call_args_list]
        member, group_member, chord_member, task = group_callback.tasks
        assert [request.id for request in calls] == [
            member.body.id, group_member.body.id, chord_member.body.body.id, task.id]
        # Each errback once for each result
        assert [request.errbacks for request in calls] == [
            [eb], [signature("chord.eb"), own, eb], [eb], [eb]]

    def test_handle_group_chord_error_chord_without_body_in_group(self):
        """A chord without a body in the group doesn't stop the other tasks' errbacks."""
        b, backend, group_callback, frozen_group, exc = self._setup_group_chord_error_test(
            task_ids=["task-id-1", "task-id-2"],
        )
        group_callback.tasks = [
            chord([signature("header")]),
            signature("task", task_id="task-id-2", link_error=["own-eb"]),
        ]

        b._handle_group_chord_error(group_callback, backend, exc)

        errbacks = {
            c[0][0].id: c[0][0].errbacks
            for c in backend._call_task_errbacks.call_args_list
        }
        assert errbacks == {"task-id-1": [], "task-id-2": ["own-eb"]}

    def test_handle_group_chord_error_cleanup_exception_handling(self):
        """Test _handle_group_chord_error handles cleanup exceptions gracefully."""
        b = self.b
        backend = Mock()

        exc = ValueError("test error")

        # Mock group callback that raises exception during freeze
        group_callback = Mock(spec=group)
        group_callback.freeze.side_effect = RuntimeError("freeze failed")

        # Mock fallback behavior
        backend.fail_from_current_stack = Mock(return_value="fallback_result")

        # Should not raise exception, but return fallback result
        result = b._handle_group_chord_error(group_callback, backend, exc)

        # Verify fallback was called - the method returns an ExceptionInfo when cleanup fails
        # and falls back to single task handling
        assert result is not None  # Method returns ExceptionInfo from fail_from_current_stack

    def test_handle_group_chord__exceptions_paths(self, caplog):
        """Test _handle_group_chord handles exceptions in various paths."""
        backend = Mock()

        # Mock group callback
        group_callback = Mock(spec=group)
        group_callback.options = {"link_error": []}
        group_callback.tasks = [
            signature("test.task", options={"task_id": task_id})
            for task_id in ("task-id-1", "task-id-2")
        ]

        # Mock frozen group with multiple results
        mock_result1 = Mock()
        mock_result1.id = "task-id-1"
        mock_result2 = Mock()
        mock_result2.id = "task-id-2"

        frozen_group = Mock(spec=GroupResult)
        frozen_group.results = [mock_result1, mock_result2]
        frozen_group.revoke = Mock()

        group_callback.freeze.return_value = frozen_group

        # Test exception during fail_from_current_stack
        backend._call_task_errbacks.side_effect = RuntimeError("fail on _call_task_errbacks")

        backend.fail_from_current_stack.side_effect = RuntimeError("fail on fail_from_current_stack")

        _ = self.b._handle_group_chord_error(group_callback, backend, ValueError("test error"))

        assert "Failed to handle chord error for task" in caplog.text


class test_KeyValueStoreBackend:

    def setup_method(self):
        self.b = KVBackend(app=self.app)

    def test_on_chord_part_return(self):
        assert not self.b.implements_incr
        self.b.on_chord_part_return(None, None, None)

    def test_get_store_delete_result(self):
        tid = uuid()
        self.b.mark_as_done(tid, 'Hello world')
        assert self.b.get_result(tid) == 'Hello world'
        assert self.b.get_state(tid) == states.SUCCESS
        self.b.forget(tid)
        assert self.b.get_state(tid) == states.PENDING

    @pytest.mark.parametrize('serializer',
                             ['json', 'pickle', 'yaml', 'msgpack'])
    def test_store_result_parent_id(self, serializer):
        self.app.conf.accept_content = ('json', serializer)
        self.b = KVBackend(app=self.app, serializer=serializer)
        tid = uuid()
        pid = uuid()
        state = 'SUCCESS'
        result = 10
        request = Context(parent_id=pid)
        self.b.store_result(
            tid, state=state, result=result, request=request,
        )
        stored_meta = self.b.decode(self.b.get(self.b.get_key_for_task(tid)))
        assert stored_meta['parent_id'] == request.parent_id

    def test_store_result_group_id(self):
        tid = uuid()
        state = 'SUCCESS'
        result = 10
        request = Context(group='gid', children=[])
        self.b.store_result(
            tid, state=state, result=result, request=request,
        )
        stored_meta = self.b.decode(self.b.get(self.b.get_key_for_task(tid)))
        assert stored_meta['group_id'] == request.group

    def test_store_result_ignores_undeclared_stamps(self):
        self.app.conf.result_extended = True
        tid = uuid()
        request = Context(
            stamped_headers=['team'],
            stamps={'team': 'payments', 'status': 'BOGUS'},
        )

        self.b.store_result(tid, 42, states.SUCCESS, request=request)
        result = self.app.AsyncResult(tid, backend=self.b)

        assert result.get(timeout=0) == 42
        assert result.state == states.SUCCESS
        assert self.b.get_task_meta(tid)['team'] == 'payments'

    def test_store_result_race_second_write_should_ignore_if_previous_success(self):
        tid = uuid()
        state = 'SUCCESS'
        result = 10
        request = Context(group='gid', children=[])
        self.b.store_result(
            tid, state=state, result=result, request=request,
        )
        self.b.store_result(
            tid, state=states.FAILURE, result=result, request=request,
        )
        stored_meta = self.b.decode(self.b.get(self.b.get_key_for_task(tid)))
        assert stored_meta['status'] == states.SUCCESS

    def test_get_key_for_task_none_task_id(self):
        with pytest.raises(ValueError):
            self.b.get_key_for_task(None)

    def test_get_key_for_group_none_group_id(self):
        with pytest.raises(ValueError):
            self.b.get_key_for_task(None)

    def test_get_key_for_chord_none_group_id(self):
        with pytest.raises(ValueError):
            self.b.get_key_for_group(None)

    def test_get_key_for_task_uuid_task_id(self):
        tid = UUID(uuid())
        assert self.b.get_key_for_task(tid) == self.b.get_key_for_task(str(tid))

    def test_get_key_for_group_uuid_group_id(self):
        gid = UUID(uuid())
        assert self.b.get_key_for_group(gid) == self.b.get_key_for_group(str(gid))

    def test_get_key_for_chord_uuid_group_id(self):
        gid = UUID(uuid())
        assert self.b.get_key_for_chord(gid) == self.b.get_key_for_chord(str(gid))

    def test_strip_prefix(self):
        x = self.b.get_key_for_task('x1b34')
        assert self.b._strip_prefix(x) == 'x1b34'
        assert self.b._strip_prefix('x1b34') == 'x1b34'

    def test_global_keyprefix(self):
        global_keyprefix = "test_global_keyprefix"
        app = copy.deepcopy(self.app)
        app.conf.get('result_backend_transport_options', {}).update({"global_keyprefix": global_keyprefix})
        b = KVBackend(app=app)
        tid = uuid()
        assert bytes_to_str(b.get_key_for_task(tid)) == f"{global_keyprefix}_celery-task-meta-{tid}"
        assert bytes_to_str(b.get_key_for_group(tid)) == f"{global_keyprefix}_celery-taskset-meta-{tid}"
        assert bytes_to_str(b.get_key_for_chord(tid)) == f"{global_keyprefix}_chord-unlock-{tid}"

        global_keyprefix = "test_global_keyprefix_"
        app = copy.deepcopy(self.app)
        app.conf.get('result_backend_transport_options', {}).update({"global_keyprefix": global_keyprefix})
        b = KVBackend(app=app)
        tid = uuid()
        assert bytes_to_str(b.get_key_for_task(tid)) == f"{global_keyprefix}celery-task-meta-{tid}"
        assert bytes_to_str(b.get_key_for_group(tid)) == f"{global_keyprefix}celery-taskset-meta-{tid}"
        assert bytes_to_str(b.get_key_for_chord(tid)) == f"{global_keyprefix}chord-unlock-{tid}"

        global_keyprefix = "test_global_keyprefix:"
        app = copy.deepcopy(self.app)
        app.conf.get('result_backend_transport_options', {}).update({"global_keyprefix": global_keyprefix})
        b = KVBackend(app=app)
        tid = uuid()
        assert bytes_to_str(b.get_key_for_task(tid)) == f"{global_keyprefix}celery-task-meta-{tid}"
        assert bytes_to_str(b.get_key_for_group(tid)) == f"{global_keyprefix}celery-taskset-meta-{tid}"
        assert bytes_to_str(b.get_key_for_chord(tid)) == f"{global_keyprefix}chord-unlock-{tid}"

    def test_global_keyprefix_missing(self):
        tid = uuid()
        assert bytes_to_str(self.b.get_key_for_task(tid)) == f"celery-task-meta-{tid}"
        assert bytes_to_str(self.b.get_key_for_group(tid)) == f"celery-taskset-meta-{tid}"
        assert bytes_to_str(self.b.get_key_for_chord(tid)) == f"chord-unlock-{tid}"

    def test_get_many(self):
        for is_dict in True, False:
            self.b.mget_returns_dict = is_dict
            ids = {uuid(): i for i in range(10)}
            for id, i in ids.items():
                self.b.mark_as_done(id, i)
            it = self.b.get_many(list(ids), interval=0.01)
            for i, (got_id, got_state) in enumerate(it):
                assert got_state['result'] == ids[got_id]
            assert i == 9
            assert list(self.b.get_many(list(ids), interval=0.01))

            self.b._cache.clear()
            callback = Mock(name='callback')
            it = self.b.get_many(
                list(ids),
                on_message=callback,
                interval=0.05
            )
            for i, (got_id, got_state) in enumerate(it):
                assert got_state['result'] == ids[got_id]
            assert i == 9
            assert list(
                self.b.get_many(list(ids), interval=0.01)
            )
            callback.assert_has_calls([
                call(ANY) for id in ids
            ])

    def test_get_many_times_out(self):
        tasks = [uuid() for _ in range(4)]
        self.b._cache[tasks[1]] = {'status': 'PENDING'}
        with pytest.raises(self.b.TimeoutError):
            list(self.b.get_many(tasks, timeout=0.01, interval=0.01))

    def test_get_many__timeout_zero_does_not_wait_forever(self):
        """A timeout of 0 must time out, not fall back to waiting forever."""
        # max_iterations keeps this test terminating if the deadline is
        # skipped again, so the regression shows up as a failure not a hang.
        sleep = self.patching('time.sleep')
        tasks = [uuid() for _ in range(4)]
        self.b._cache[tasks[1]] = {'status': 'PENDING'}
        with pytest.raises(self.b.TimeoutError):
            list(self.b.get_many(
                tasks, timeout=0, interval=0.01, max_iterations=3))
        # timeout=0 means do not block, so it must not sleep either.
        sleep.assert_not_called()

    def test_get_many__does_not_sleep_past_the_timeout(self):
        """A timeout below the poll interval must not be overshot."""
        sleep = self.patching('time.sleep')
        tasks = [uuid() for _ in range(4)]
        self.b._cache[tasks[1]] = {'status': 'PENDING'}
        with pytest.raises(self.b.TimeoutError):
            list(self.b.get_many(tasks, timeout=0.1, interval=0.5))
        # The sleep is the remaining budget less the (tiny, real) time the
        # poll itself took, so it lands just under the timeout.
        assert sum(c.args[0] for c in sleep.call_args_list) == pytest.approx(
            0.1, abs=0.01)

    def test_get_many__timeout_zero_returns_results_that_are_ready(self):
        """A timeout of 0 still gets to return work that is already done."""
        sleep = self.patching('time.sleep')
        self.b._cache.clear()
        ids = {uuid(): i for i in range(4)}
        for id, i in ids.items():
            self.b.mark_as_done(id, i)
        # the ids are served by the first mget, not out of the cache, so the
        # poll loop is entered and the deadline check is reached.
        self.b._cache.clear()

        got = dict(self.b.get_many(list(ids), timeout=0, interval=0.5))

        assert {id: state['result'] for id, state in got.items()} == ids
        sleep.assert_not_called()

    def test_get_many__max_iterations_skips_final_sleep(self):
        """A poll capped by max_iterations must not sleep after its last check.

        ResultSet._iter_meta polls with max_iterations=1, so the sleep at
        the end of that single iteration delayed every join by one
        interval without any further check to justify it (#11042).
        """
        sleep = self.patching('time.sleep')
        tasks = [uuid() for _ in range(4)]
        for task in tasks:
            self.b._cache[task] = {'status': 'PENDING'}
        assert not list(self.b.get_many(tasks, interval=0.5, max_iterations=1))
        sleep.assert_not_called()

    def test_get_many__max_iterations_2_sleeps_once(self):
        """N checks sleep N-1 times: no nap after the last one.

        Pins the general rule so an off-by-one cannot sneak back in if the
        iteration counter moves again (#11042).
        """
        sleep = self.patching('time.sleep')
        tasks = [uuid() for _ in range(4)]
        for task in tasks:
            self.b._cache[task] = {'status': 'PENDING'}
        assert not list(self.b.get_many(tasks, interval=0.5, max_iterations=2))
        assert sleep.call_count == 1

    def test_get_many__ids_completing_on_the_deadline_is_not_a_timeout(self):
        """Satisfying the last id as the budget runs out is a success."""
        sleep = self.patching('time.sleep')
        self.b._cache.clear()
        ids = {uuid(): i for i in range(4)}
        polls = []

        def mget(keys):
            # nothing is stored until the second poll, which lands exactly
            # when the one interval of budget has been spent.
            polls.append(keys)
            if len(polls) > 1:
                for id, i in ids.items():
                    self.b.mark_as_done(id, i)
            return [self.b.get(k) for k in keys]

        self.b.mget = mget

        got = dict(self.b.get_many(list(ids), timeout=0.5, interval=0.5))

        assert {id: state['result'] for id, state in got.items()} == ids
        # One sleep of (almost) the full interval: the poll itself took a
        # tiny amount of real time, which now counts against the budget.
        assert len(sleep.call_args_list) == 1
        assert sleep.call_args_list[0].args[0] == pytest.approx(0.5, abs=0.01)

    def test_get_many__slow_backend_counts_towards_timeout(self):
        """A slow mget must count against the timeout, not just sleeps.

        Each poll takes 0.5s with timeout=1 and interval=0.2: the second
        poll pushes the elapsed time past the deadline, so the wait must
        raise after exactly 2 polls, not after ~4s of polls plus sleeps
        (#11111). The fake clock makes the poll count exact.
        """
        self.b._cache.clear()
        tasks = [uuid() for _ in range(4)]
        polls = []

        def slow_mget(keys):
            polls.append(1)
            time.sleep(0.5)
            return [None for _ in keys]

        self.b.mget = slow_mget
        clock = FakeClock()
        with patch('celery.backends.base.monotonic', clock.monotonic), \
             patch('celery.backends.base.time.sleep', clock.sleep):
            with pytest.raises(self.b.TimeoutError):
                list(self.b.get_many(tasks, timeout=1, interval=0.2))
        assert len(polls) == 2
        assert clock.now == pytest.approx(1.2)

    def test_get_many__slow_on_interval_counts_towards_timeout(self):
        """A slow on_interval callback must count against the timeout.

        Each iteration's callback takes 0.5s with timeout=1 and
        interval=0.2: the second callback pushes the elapsed time past
        the deadline, so the wait must raise after exactly 2 callbacks,
        not after ~4s of callbacks plus sleeps (#11111).
        """
        self.b._cache.clear()
        tasks = [uuid() for _ in range(4)]

        def slow_mget(keys):
            return [None for _ in keys]

        def slow_interval():
            time.sleep(0.5)

        callback = Mock(side_effect=slow_interval)
        self.b.mget = slow_mget
        clock = FakeClock()
        with patch('celery.backends.base.monotonic', clock.monotonic), \
             patch('celery.backends.base.time.sleep', clock.sleep):
            with pytest.raises(self.b.TimeoutError):
                list(self.b.get_many(tasks, timeout=1, interval=0.2,
                                     on_interval=callback))
        assert callback.call_count == 2
        assert clock.now == pytest.approx(1.2)

    def test_get_many__slow_final_poll_returns_results_instead_of_timing_out(self):
        """A final poll that returns everything wins over the deadline (#11111).

        The single poll takes 0.6s with timeout=0.5 but returns all four
        results, so get_many must hand them back instead of raising
        TimeoutError: with no ids left there is nothing left to time out
        on, and list(get_many(...)) would otherwise lose the completed
        results to the raise.
        """
        self.b._cache.clear()
        ids = {uuid(): i for i in range(4)}
        polls = []
        orig_mget = self.b.mget

        def slow_mget(keys):
            polls.append(1)
            time.sleep(0.6)
            for task_id, i in ids.items():
                self.b.mark_as_done(task_id, i)
            return orig_mget(keys)

        self.b.mget = slow_mget
        clock = FakeClock()
        with patch('celery.backends.base.monotonic', clock.monotonic), \
             patch('celery.backends.base.time.sleep', clock.sleep):
            got = dict(self.b.get_many(list(ids), timeout=0.5, interval=0.2))
        assert {id: state['result'] for id, state in got.items()} == ids
        assert len(polls) == 1
        assert clock.now == pytest.approx(0.6)

    def test_get_many__timeout_none_does_not_raise(self):
        """A timeout of None must not raise at the deadline checks (#11111).

        With no deadline, both timeout checks must short-circuit instead
        of raising: the ids stay pending so the loop reaches the checks
        instead of breaking early on `if not ids`, and max_iterations=1
        ends the loop without sleeping.
        """
        self.b._cache.clear()
        ids = [uuid() for _ in range(4)]

        # Keep ids pending so the loop doesn't break early on `if not ids`.
        self.b.mget = Mock(return_value=[None for _ in ids])

        # max_iterations=1 closes the loop without hitting the sleep.
        got = list(self.b.get_many(ids, timeout=None, interval=0.2,
                                   max_iterations=1))

        assert got == []

    def test_get_many_passes_ready_states(self):
        tasks_length = 10
        ready_states = frozenset({states.SUCCESS})

        self.b._cache.clear()
        ids = {uuid(): i for i in range(tasks_length)}
        for id, i in ids.items():
            if i % 2 == 0:
                self.b.mark_as_done(id, i)
            else:
                self.b.mark_as_failure(id, Exception())

        it = self.b.get_many(list(ids), interval=0.01, max_iterations=1, READY_STATES=ready_states)
        it_list = list(it)

        assert all([got_state['status'] in ready_states for (got_id, got_state) in it_list])
        assert len(it_list) == tasks_length / 2

    def test_chord_part_return_no_gid(self):
        self.b.implements_incr = True
        task = Mock()
        state = 'SUCCESS'
        result = 10
        task.request.group = None
        self.b.get_key_for_chord = Mock()
        self.b.get_key_for_chord.side_effect = AssertionError(
            'should not get here',
        )
        assert self.b.on_chord_part_return(
            task.request, state, result) is None

    @patch('celery.backends.base.GroupResult')
    @patch('celery.backends.base.maybe_signature')
    def test_chord_part_return_restore_raises(self, maybe_signature,
                                              GroupResult):
        self.b.implements_incr = True
        self.b.incr = Mock(return_value=1)
        GroupResult.restore.side_effect = KeyError()
        self.b.chord_error_from_stack = Mock()
        callback = Mock(name='callback')
        request = Mock(name='request')
        request.group = 'gid'
        request.chord = {}
        maybe_signature.return_value = callback
        self.b.on_chord_part_return(request, states.SUCCESS, 10)
        self.b.chord_error_from_stack.assert_called_with(
            callback, ANY,
        )

    @patch('celery.backends.base.GroupResult')
    @patch('celery.backends.base.maybe_signature')
    def test_chord_part_return_restore_empty(self, maybe_signature,
                                             GroupResult):
        self.b.implements_incr = True
        self.b.incr = Mock(return_value=1)
        GroupResult.restore.return_value = None
        self.b.chord_error_from_stack = Mock()
        callback = Mock(name='callback')
        request = Mock(name='request')
        request.group = 'gid'
        request.chord = {}
        maybe_signature.return_value = callback
        self.b.on_chord_part_return(request, states.SUCCESS, 10)
        self.b.chord_error_from_stack.assert_called_with(
            callback, ANY,
        )

    @patch('celery.backends.base.GroupResult')
    def test_chord_part_return_sized_skips_restore_until_last(self, GroupResult):
        # #11045: with the size in the request, only the part completing
        # the chord restores the group, not every part.
        self.b.implements_incr = self.b.implements_add = True
        self.b._chord_keys_exist = Mock(return_value=[False])
        self.b._chord_part_returns = Mock(return_value=True)
        self.b.incr = Mock(side_effect=[1, 2])
        self.b.expire = Mock()
        self.b.chord_error_from_stack = Mock()
        request = Mock(name='request')
        request.group = 'gid'
        request.id = 'tid'
        request.chord = {'chord_size': 3}

        self.b.on_chord_part_return(request, states.SUCCESS, 10)
        self.b.on_chord_part_return(request, states.SUCCESS, 10)

        GroupResult.restore.assert_not_called()
        self.b.chord_error_from_stack.assert_not_called()
        self.b.expire.assert_has_calls([
            call(self.b.get_key_for_chord('gid'), self.b.chord_expires),
            call(self.b.get_key_for_group('gid'),
                 self.b._chord_result_expires),
            call(self.b.get_key_for_task('tid'),
                 self.b._chord_result_expires),
        ] * 2)

    @patch('celery.backends.base.GroupResult')
    @patch('celery.backends.base.maybe_signature')
    def test_chord_part_return_sized_last_part_restores(self, maybe_signature,
                                                        GroupResult):
        self.b.implements_incr = self.b.implements_add = True
        self.b._chord_keys_exist = Mock(return_value=[False])
        self.b._chord_part_returns = Mock(return_value=True)
        self.b._claim_chord = Mock(return_value=True)
        self.b.incr = Mock(return_value=3)
        GroupResult.restore.return_value = None
        self.b.chord_error_from_stack = Mock()
        callback = maybe_signature.return_value = Mock(name='callback')
        request = Mock(name='request')
        request.group = 'gid'
        request.chord = {'chord_size': 3}

        self.b.on_chord_part_return(request, states.SUCCESS, 10)

        GroupResult.restore.assert_called_once_with('gid', backend=self.b)
        self.b.chord_error_from_stack.assert_called_once_with(callback, ANY)

    @patch('celery.backends.base.GroupResult')
    @patch('celery.backends.base.maybe_signature')
    def test_chord_part_return_sized_without_add_restores_first(
            self, maybe_signature, GroupResult):
        # Without implements_add there's no done key: as before, the group
        # restored before counting stops a copy after the chord completed.
        self.b.implements_incr = True
        self.b.incr = Mock()
        GroupResult.restore.return_value = None
        self.b.chord_error_from_stack = Mock()
        request = Mock(name='request')
        request.group = 'gid'
        request.chord = {'chord_size': 3}

        self.b.on_chord_part_return(request, states.SUCCESS, 10)

        GroupResult.restore.assert_called_once_with('gid', backend=self.b)
        self.b.incr.assert_not_called()

    @patch('celery.backends.base.GroupResult')
    def test_chord_part_return_sized_copy_after_completion(self, GroupResult):
        # The counter is gone once the chord completed: its done key stops
        # a later copy of a header task before it counts.
        self.b.implements_incr = self.b.implements_add = True
        self.b._chord_keys_exist = Mock(return_value=[True])
        self.b._chord_part_returns = Mock()
        self.b.incr = Mock()
        request = Mock(name='request')
        request.group = 'gid'
        request.chord = {'chord_size': 3}

        self.b.on_chord_part_return(request, states.SUCCESS, 10)

        self.b._chord_keys_exist.assert_called_once_with(
            [self.b._get_key_for_chord_done('gid')])
        self.b._chord_part_returns.assert_not_called()
        self.b.incr.assert_not_called()
        GroupResult.restore.assert_not_called()

    def test_filter_ready(self):
        self.b.decode_result = Mock()
        self.b.decode_result.side_effect = pass1
        assert len(list(self.b._filter_ready([
            (1, {'status': states.RETRY}),
            (2, {'status': states.FAILURE}),
            (3, {'status': states.SUCCESS}),
        ]))) == 2

    @contextmanager
    def _chord_part_context(self, b):

        @self.app.task(shared=False)
        def callback(result):
            pass

        b.implements_incr = True
        b.client = Mock()
        with patch('celery.backends.base.GroupResult') as GR:
            deps = GR.restore.return_value = Mock(name='DEPS')
            deps.__len__ = Mock()
            deps.__len__.return_value = 10
            deps.results = []
            b.incr = Mock()
            b.incr.return_value = 10
            b.expire = Mock()
            task = Mock()
            task.request.group = 'grid'
            cb = task.request.chord = callback.s()
            task.request.chord.freeze()
            callback.backend = b
            callback.backend.fail_from_current_stack = Mock()
            yield task, deps, cb

    def test_chord_part_return_timeout(self):
        with self._chord_part_context(self.b) as (task, deps, _):
            try:
                self.app.conf.result_chord_join_timeout += 1.0
                self.b.on_chord_part_return(task.request, 'SUCCESS', 10)
            finally:
                self.app.conf.result_chord_join_timeout -= 1.0

            self.b.expire.assert_not_called()
            deps.delete.assert_called_with()
            deps.join_native.assert_called_with(propagate=True, timeout=4.0)

    def test_chord_part_return_propagate_set(self):
        with self._chord_part_context(self.b) as (task, deps, _):
            self.b.on_chord_part_return(task.request, 'SUCCESS', 10)
            self.b.expire.assert_not_called()
            deps.delete.assert_called_with()
            deps.join_native.assert_called_with(propagate=True, timeout=3.0)

    def test_chord_part_return_counted_too_many_times(self):
        # Backends that can't record parts complete the chord only when the
        # counter reaches its size.
        with self._chord_part_context(self.b) as (task, deps, _):
            self.b.incr.return_value = 11
            task.request.id = 'task-id'
            self.b.on_chord_part_return(task.request, 'SUCCESS', 10)
            deps.join_native.assert_not_called()

    def test_chord_part_return_propagate_default(self):
        with self._chord_part_context(self.b) as (task, deps, _):
            self.b.on_chord_part_return(task.request, 'SUCCESS', 10)
            self.b.expire.assert_not_called()
            deps.delete.assert_called_with()
            deps.join_native.assert_called_with(propagate=True, timeout=3.0)

    def test_chord_part_return_join_raises_internal(self):
        with self._chord_part_context(self.b) as (task, deps, callback):
            deps._failed_join_report = lambda: iter([])
            deps.join_native.side_effect = KeyError('foo')
            self.b.on_chord_part_return(task.request, 'SUCCESS', 10)
            self.b.fail_from_current_stack.assert_called()
            args = self.b.fail_from_current_stack.call_args
            exc = args[1]['exc']
            assert isinstance(exc, ChordError)
            assert 'foo' in str(exc)

    def test_chord_part_return_join_raises_task(self):
        b = KVBackend(serializer='pickle', app=self.app)
        with self._chord_part_context(b) as (task, deps, callback):
            deps._failed_join_report = lambda: iter([
                self.app.AsyncResult('culprit'),
            ])
            deps.join_native.side_effect = KeyError('foo')
            b.on_chord_part_return(task.request, 'SUCCESS', 10)
            b.fail_from_current_stack.assert_called()
            args = b.fail_from_current_stack.call_args
            exc = args[1]['exc']
            assert isinstance(exc, ChordError)
            assert 'Dependency culprit raised' in str(exc)

    def test_restore_group_from_json(self):
        b = KVBackend(serializer='json', app=self.app)
        g = self.app.GroupResult(
            'group_id',
            [self.app.AsyncResult('a'), self.app.AsyncResult('b')],
        )
        b._save_group(g.id, g)
        g2 = b._restore_group(g.id)['result']
        assert g2 == g

    def test_restore_group_from_pickle(self):
        b = KVBackend(serializer='pickle', app=self.app)
        g = self.app.GroupResult(
            'group_id',
            [self.app.AsyncResult('a'), self.app.AsyncResult('b')],
        )
        b._save_group(g.id, g)
        g2 = b._restore_group(g.id)['result']
        assert g2 == g

    def test_chord_apply_fallback(self):
        self.b.implements_incr = False
        self.b.fallback_chord_unlock = Mock()
        header_result_args = (
            'group_id',
            [self.app.AsyncResult(x) for x in range(3)],
        )
        self.b.apply_chord(
            header_result_args, 'body', foo=1,
        )
        self.b.fallback_chord_unlock.assert_called_with(
            self.app.GroupResult(*header_result_args), 'body', foo=1,
        )

    def test_get_missing_meta(self):
        assert self.b.get_result('xxx-missing') is None
        assert self.b.get_state('xxx-missing') == states.PENDING

    def test_save_restore_delete_group(self):
        tid = uuid()
        tsr = self.app.GroupResult(
            tid, [self.app.AsyncResult(uuid()) for _ in range(10)],
        )
        self.b.save_group(tid, tsr)
        self.b.restore_group(tid)
        assert self.b.restore_group(tid) == tsr
        self.b.delete_group(tid)
        assert self.b.restore_group(tid) is None

    def test_restore_missing_group(self):
        assert self.b.restore_group('xxx-nonexistant') is None

    def test_task_result_exists_after_store(self):
        tid = uuid()
        self.b.mark_as_done(tid, 'result')
        assert self.b.task_result_exists(tid) is True

    def test_task_result_exists_missing(self):
        assert self.b.task_result_exists('xxx-nonexistant') is False

    def test_task_result_exists_after_failure(self):
        tid = uuid()
        self.b.mark_as_failure(tid, RuntimeError('failed'), traceback='tb')
        assert self.b.task_result_exists(tid) is True

    def test_task_result_exists_after_retry(self):
        tid = uuid()
        self.b.mark_as_retry(tid, RuntimeError('retry'), traceback='tb')
        assert self.b.task_result_exists(tid) is True

    def test_task_result_exists_after_forget(self):
        tid = uuid()
        self.b.mark_as_done(tid, 'result')
        assert self.b.task_result_exists(tid) is True
        self.b.forget(tid)
        assert self.b.task_result_exists(tid) is False


class test_result_compression:

    def setup_method(self):
        self.app.conf.result_serializer = 'json'
        self.app.conf.accept_content = ['json']

    def backend(self, compression=None, cls=CompressingKVBackend):
        self.app.conf.result_compression = compression
        return cls(app=self.app)

    def test_compression_is_off_by_default(self):
        b = self.backend()
        assert b.compression is None
        payload = b.encode({'foo': 'bar'})
        assert payload == '{"foo": "bar"}'
        assert b.decode(payload) == {'foo': 'bar'}

    @pytest.mark.parametrize('compression', ['gzip', 'zlib', 'bzip2'])
    def test_encode_compresses_and_decode_round_trips(self, compression):
        b = self.backend(compression)
        assert b.compression == compression
        payload = b.encode({'foo': 'bar'})
        assert isinstance(payload, bytes)
        assert payload.startswith(COMPRESSED_PAYLOAD_MAGIC)
        assert b.decode(payload) == {'foo': 'bar'}

    def test_compressed_payload_is_smaller(self):
        data = {'result': ['a repetitive value'] * 200}
        assert len(self.backend('gzip').encode(data)) < len(
            self.backend().encode(data))

    def test_decode_reads_an_uncompressed_payload(self):
        payload = self.backend().encode({'foo': 'bar'})
        b = self.backend('gzip')
        assert b.decode(payload) == {'foo': 'bar'}
        assert b.decode(ensure_bytes(payload)) == {'foo': 'bar'}

    def test_decode_reads_a_compressed_payload_with_compression_off(self):
        payload = self.backend('gzip').encode({'foo': 'bar'})
        assert self.backend().decode(payload) == {'foo': 'bar'}

    def test_stores_compressed_and_reads_back_older_results(self):
        old = self.backend()
        old.store_result('legacy', {'foo': 'bar'}, states.SUCCESS)
        # a real backend hands the stored payload back as bytes
        stored = {key: ensure_bytes(value) for key, value in old.db.items()}

        b = self.backend('gzip')
        b.db = stored
        b.store_result('current', {'foo': 'baz'}, states.SUCCESS)

        assert stored[b.get_key_for_task('legacy')].startswith(b'{')
        assert stored[b.get_key_for_task('current')].startswith(
            COMPRESSED_PAYLOAD_MAGIC)
        assert b.get_result('legacy') == {'foo': 'bar'}
        assert b.get_result('current') == {'foo': 'baz'}

    def test_exception_result_round_trips(self):
        b = self.backend('gzip')
        b.store_result('errored', KeyError('boom'), states.FAILURE)
        assert isinstance(b.get_result('errored'), KeyError)

    def test_ignored_when_the_backend_cannot_store_bytes(self):
        with pytest.warns(UserWarning,
                          match='cannot store compressed payloads'):
            b = self.backend('gzip', cls=KVBackend)
        assert b.compression is None
        assert b.encode({'foo': 'bar'}) == '{"foo": "bar"}'

    def test_unknown_compression_method_is_rejected(self):
        with pytest.raises(ImproperlyConfigured,
                           match='Unknown compression method'):
            self.backend('no-such-compression')

    def test_decompress_payload_leaves_other_types_alone(self):
        assert decompress_payload('{"foo": "bar"}') == '{"foo": "bar"}'
        assert decompress_payload(42) == 42

    def test_decompress_payload_accepts_a_memoryview(self):
        payload = compress_payload(b'{"foo": "bar"}', 'gzip')
        assert decompress_payload(memoryview(payload)) == b'{"foo": "bar"}'


class test_result_compression_binary_serializer:
    """Compression on top of a serializer that already produces bytes.

    Kombu's ``dumps`` returns bytes for pickle and msgpack, so ``encode``
    compresses bytes rather than str, and the value stored has no valid text
    encoding at all. This is the boundary the Cassandra write path broke on.
    """

    def backend(self, serializer, compression='gzip'):
        self.app.conf.result_serializer = serializer
        self.app.conf.accept_content = [serializer]
        self.app.conf.result_compression = compression
        return CompressingKVBackend(app=self.app)

    @pytest.mark.parametrize('serializer', ['pickle', 'msgpack'])
    def test_store_and_get_binary_result(self, serializer):
        pytest.importorskip(serializer)
        b = self.backend(serializer)
        # The premise of this class: the payload is bytes before compression
        # touches it, not only after.
        assert isinstance(b._encode({'foo': 'bar'})[2], bytes)

        # The value has no valid text encoding, so anything decoding the
        # payload to str on the way through raises rather than quietly
        # changing it.
        result = {'value': b'\x00\x01\x02\xff', 'text': 'a value ' * 40}
        b.store_result('binary', result, states.SUCCESS)

        stored = ensure_bytes(b.db[b.get_key_for_task('binary')])
        assert stored.startswith(COMPRESSED_PAYLOAD_MAGIC)
        assert b.get_result('binary') == result

    @pytest.mark.parametrize('serializer', ['pickle', 'msgpack'])
    def test_uncompressed_binary_payload_is_not_read_as_compressed(
            self, serializer):
        # The marker starts with NUL, which neither serializer can start its
        # own output with, so a payload written before compression was turned
        # on is not mistaken for a compressed one.
        pytest.importorskip(serializer)
        plain = self.backend(serializer, compression=None)
        payload = plain.encode({'value': b'\x00\x01\x02\xff'})
        assert isinstance(payload, bytes)
        assert not payload.startswith(COMPRESSED_PAYLOAD_MAGIC)
        assert self.backend(serializer).decode(payload) == {
            'value': b'\x00\x01\x02\xff'}


class test_KeyValueStoreBackend_interface:

    def test_get(self):
        with pytest.raises(NotImplementedError):
            KeyValueStoreBackend(self.app).get('a')

    def test_set(self):
        with pytest.raises(NotImplementedError):
            KeyValueStoreBackend(self.app)._set_with_state('a', 1, states.SUCCESS)

    def test_incr(self):
        with pytest.raises(NotImplementedError):
            KeyValueStoreBackend(self.app).incr('a')

    def test_cleanup(self):
        assert not KeyValueStoreBackend(self.app).cleanup()

    def test_delete(self):
        with pytest.raises(NotImplementedError):
            KeyValueStoreBackend(self.app).delete('a')

    def test_mget(self):
        with pytest.raises(NotImplementedError):
            KeyValueStoreBackend(self.app).mget(['a'])

    def test_forget(self):
        with pytest.raises(NotImplementedError):
            KeyValueStoreBackend(self.app).forget('a')


class test_DisabledBackend:

    def test_store_result(self):
        DisabledBackend(self.app).store_result()

    def test_is_disabled(self):
        with pytest.raises(NotImplementedError):
            DisabledBackend(self.app).get_state('foo')

    def test_as_uri(self):
        assert DisabledBackend(self.app).as_uri() == 'disabled://'

    @pytest.mark.celery(result_backend='disabled')
    def test_chord_raises_error(self):
        with pytest.raises(NotImplementedError):
            chord(self.add.s(i, i) for i in range(10))(self.add.s([2]))

    @pytest.mark.celery(result_backend='disabled')
    def test_chain_with_chord_raises_error(self):
        with pytest.raises(NotImplementedError):
            (self.add.s(2, 2) |
             group(self.add.s(2, 2),
                   self.add.s(5, 6)) | self.add.s()).delay()

    def test_fail_chain_with_plain_chain(self):
        """Regression test: _fail_chain should work with DisabledBackend for plain chains."""
        backend = DisabledBackend(self.app)
        # Plain chain element without chord option
        after = signature('after', options={'task_id': 'after-id'})

        # Should not raise NotImplementedError
        backend._fail_chain([after], ValueError('boom failed'))

    def test_fail_chain_with_chord_member_raises(self):
        """Chord members still require a result backend."""
        backend = DisabledBackend(self.app)
        # Chord member has 'chord' in options
        options = {'task_id': 'member-id', 'chord': signature('outer'), 'group_id': 'gid'}
        member = signature('member', options=options)

        # Should raise NotImplementedError for chord members
        with pytest.raises(NotImplementedError):
            backend._fail_chain([member], ValueError('header failed'))


class test_as_uri:

    def setup_method(self):
        self.b = BaseBackend(
            app=self.app,
            url='sch://uuuu:pwpw@hostname.dom'
        )

    def test_as_uri_include_password(self):
        assert self.b.as_uri(True) == self.b.url

    def test_as_uri_exclude_password(self):
        assert self.b.as_uri() == 'sch://uuuu:**@hostname.dom/'


class test_backend_retries:

    def test_should_retry_exception(self):
        assert not BaseBackend(app=self.app).exception_safe_to_retry(Exception("test"))

    def test_get_failed_never_retries(self):
        self.app.conf.result_backend_always_retry, prev = False, self.app.conf.result_backend_always_retry

        expected_exc = Exception("failed")
        try:
            b = BaseBackend(app=self.app)
            b.exception_safe_to_retry = lambda exc: True
            b._sleep = Mock()
            b._get_task_meta_for = Mock()
            b._get_task_meta_for.side_effect = [
                expected_exc,
                {'status': states.SUCCESS, 'result': 42}
            ]
            try:
                b.get_task_meta(sentinel.task_id)
                assert False
            except Exception as exc:
                assert b._sleep.call_count == 0
                assert exc == expected_exc
        finally:
            self.app.conf.result_backend_always_retry = prev

    def test_get_with_retries(self):
        self.app.conf.result_backend_always_retry, prev = True, self.app.conf.result_backend_always_retry

        try:
            b = BaseBackend(app=self.app)
            b.exception_safe_to_retry = lambda exc: True
            b._sleep = Mock()
            b.on_backend_retryable_error = Mock()
            b._get_task_meta_for = Mock()
            b._get_task_meta_for.side_effect = [
                Exception("failed"),
                {'status': states.SUCCESS, 'result': 42}
            ]
            res = b.get_task_meta(sentinel.task_id)
            assert res == {'status': states.SUCCESS, 'result': 42}
            assert b._sleep.call_count == 1
            b.on_backend_retryable_error.assert_called_once()
        finally:
            self.app.conf.result_backend_always_retry = prev

    def test_get_reaching_max_retries(self):
        self.app.conf.result_backend_always_retry, prev = True, self.app.conf.result_backend_always_retry
        self.app.conf.result_backend_max_retries, prev_max_retries = 0, self.app.conf.result_backend_max_retries

        try:
            b = BaseBackend(app=self.app)
            b.exception_safe_to_retry = lambda exc: True
            b._sleep = Mock()
            b._get_task_meta_for = Mock()
            b._get_task_meta_for.side_effect = [
                Exception("failed"),
                {'status': states.SUCCESS, 'result': 42}
            ]
            try:
                b.get_task_meta(sentinel.task_id)
                assert False
            except BackendGetMetaError as exc:
                assert b._sleep.call_count == 0
                assert exc.task_id is sentinel.task_id
        finally:
            self.app.conf.result_backend_always_retry = prev
            self.app.conf.result_backend_max_retries = prev_max_retries

    def test_get_unsafe_exception(self):
        self.app.conf.result_backend_always_retry, prev = True, self.app.conf.result_backend_always_retry

        expected_exc = Exception("failed")
        try:
            b = BaseBackend(app=self.app)
            b._sleep = Mock()
            b._get_task_meta_for = Mock()
            b._get_task_meta_for.side_effect = [
                expected_exc,
                {'status': states.SUCCESS, 'result': 42}
            ]
            try:
                b.get_task_meta(sentinel.task_id)
                assert False
            except Exception as exc:
                assert b._sleep.call_count == 0
                assert exc == expected_exc
        finally:
            self.app.conf.result_backend_always_retry = prev

    def test_store_result_never_retries(self):
        self.app.conf.result_backend_always_retry, prev = False, self.app.conf.result_backend_always_retry

        expected_exc = Exception("failed")
        try:
            b = BaseBackend(app=self.app)
            b.exception_safe_to_retry = lambda exc: True
            b._sleep = Mock()
            b.on_backend_retryable_error = Mock()
            b._get_task_meta_for = Mock()
            b._get_task_meta_for.return_value = {
                'status': states.RETRY,
                'result': {
                    "exc_type": "Exception",
                    "exc_message": ["failed"],
                    "exc_module": "builtins",
                },
            }
            b._store_result = Mock()
            b._store_result.side_effect = [
                expected_exc,
                42
            ]
            try:
                b.store_result(sentinel.task_id, 42, states.SUCCESS)
            except Exception as exc:
                assert b._sleep.call_count == 0
                assert exc == expected_exc
        finally:
            self.app.conf.result_backend_always_retry = prev

    def test_store_result_with_retries(self):
        self.app.conf.result_backend_always_retry, prev = True, self.app.conf.result_backend_always_retry

        try:
            b = BaseBackend(app=self.app)
            b.exception_safe_to_retry = lambda exc: True
            b._sleep = Mock()
            b.on_backend_retryable_error = Mock()
            b._get_task_meta_for = Mock()
            b._get_task_meta_for.return_value = {
                'status': states.RETRY,
                'result': {
                    "exc_type": "Exception",
                    "exc_message": ["failed"],
                    "exc_module": "builtins",
                },
            }
            b._store_result = Mock()
            b._store_result.side_effect = [
                Exception("failed"),
                42
            ]
            res = b.store_result(sentinel.task_id, 42, states.SUCCESS)
            assert res == 42
            assert b._sleep.call_count == 1
            b.on_backend_retryable_error.assert_called_once()
        finally:
            self.app.conf.result_backend_always_retry = prev

    def test_get_with_retries_hook_failure_continues(self):
        self.app.conf.result_backend_always_retry, prev = True, self.app.conf.result_backend_always_retry

        try:
            b = BaseBackend(app=self.app)
            b.exception_safe_to_retry = lambda exc: True
            b._sleep = Mock()
            b.on_backend_retryable_error = Mock(side_effect=RuntimeError("hook failed"))
            b._get_task_meta_for = Mock()
            b._get_task_meta_for.side_effect = [
                Exception("failed"),
                {'status': states.SUCCESS, 'result': 42}
            ]
            res = b.get_task_meta(sentinel.task_id)
            assert res == {'status': states.SUCCESS, 'result': 42}
            assert b._sleep.call_count == 1
            b.on_backend_retryable_error.assert_called_once()
        finally:
            self.app.conf.result_backend_always_retry = prev

    def test_store_result_with_retries_hook_failure_continues(self):
        self.app.conf.result_backend_always_retry, prev = True, self.app.conf.result_backend_always_retry

        try:
            b = BaseBackend(app=self.app)
            b.exception_safe_to_retry = lambda exc: True
            b._sleep = Mock()
            b.on_backend_retryable_error = Mock(side_effect=RuntimeError("hook failed"))
            b._get_task_meta_for = Mock()
            b._get_task_meta_for.return_value = {
                'status': states.RETRY,
                'result': {
                    "exc_type": "Exception",
                    "exc_message": ["failed"],
                    "exc_module": "builtins",
                },
            }
            b._store_result = Mock()
            b._store_result.side_effect = [
                Exception("failed"),
                42
            ]
            res = b.store_result(sentinel.task_id, 42, states.SUCCESS)
            assert res == 42
            assert b._sleep.call_count == 1
            b.on_backend_retryable_error.assert_called_once()
        finally:
            self.app.conf.result_backend_always_retry = prev

    def test_store_result_reaching_max_retries(self):
        self.app.conf.result_backend_always_retry, prev = True, self.app.conf.result_backend_always_retry
        self.app.conf.result_backend_max_retries, prev_max_retries = 0, self.app.conf.result_backend_max_retries

        try:
            b = BaseBackend(app=self.app)
            b.exception_safe_to_retry = lambda exc: True
            b._sleep = Mock()
            b._get_task_meta_for = Mock()
            b._get_task_meta_for.return_value = {
                'status': states.RETRY,
                'result': {
                    "exc_type": "Exception",
                    "exc_message": ["failed"],
                    "exc_module": "builtins",
                },
            }
            b._store_result = Mock()
            b._store_result.side_effect = [
                Exception("failed"),
                42
            ]
            try:
                b.store_result(sentinel.task_id, 42, states.SUCCESS)
                assert False
            except BackendStoreError as exc:
                assert exc.task_id is sentinel.task_id
                assert exc.state == states.SUCCESS
                assert b._sleep.call_count == 0
        finally:
            self.app.conf.result_backend_always_retry = prev
            self.app.conf.result_backend_max_retries = prev_max_retries

    def test_result_backend_thread_safe(self):
        # Should identify the backend as thread safe
        self.app.conf.result_backend_thread_safe = True
        b = BaseBackend(app=self.app)
        assert b.thread_safe is True

    def test_result_backend_not_thread_safe(self):
        # Should identify the backend as not being thread safe
        self.app.conf.result_backend_thread_safe = False
        b = BaseBackend(app=self.app)
        assert b.thread_safe is False


class test_failure_expires_support:

    def test_warns_when_the_backend_does_not_support_it(self):
        self.app.conf.result_failure_expires = 600
        with pytest.warns(UserWarning,
                          match='does not support result_failure_expires'):
            KVBackend(app=self.app)

    def test_no_warning_when_unset(self, recwarn):
        KVBackend(app=self.app)
        assert not [w for w in recwarn if 'result_failure_expires' in str(w.message)]
