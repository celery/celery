from datetime import timedelta
from unittest.mock import Mock, patch

import pytest
from kombu.compression import decompress
from kombu.exceptions import ContentDisallowed
from kombu.serialization import dumps, loads

from celery import states
from celery.app.payload import (PAYLOAD_REF_HEADER, BackendPayloadStore, PayloadStore, get_payload_store,
                                maybe_delete_payload, maybe_offload_payload, resolve_payload)
from celery.app.task import Context
from celery.app.trace import TraceInfo, build_tracer, fast_trace_task, trace_task_ret
from celery.exceptions import ImproperlyConfigured, PayloadNotFoundError, Retry

BIG = 'x' * 5000


class DictStore(PayloadStore):
    """In-memory store recording what was done to it."""

    def __init__(self, app):
        super().__init__(app)
        self.data = {}
        self.expires = {}

    def put(self, task_id, data, expires=None):
        key = f'payload-{task_id}'
        self.data[key] = data
        self.expires[key] = expires
        return key

    def get(self, key):
        return self.data.get(key)

    def delete(self, key):
        self.data.pop(key, None)


class PayloadCase:

    def setup_method(self):
        self.app.conf.task_payload_offload_threshold = 100

        @self.app.task(shared=False)
        def measure(data, k=None):
            return len(data), k
        self.measure = measure

        @self.app.task(shared=False)
        def fails(data):
            raise KeyError('fails')
        self.fails = fails

        @self.app.task(shared=False, bind=True)
        def retries(self, data):
            raise Retry('retry', None)
        self.retries = retries

    def send(self, name, args=(), kwargs=None, task_id='id1', **options):
        producer = Mock(name='producer')
        message = self.app.amqp.as_task_v2(task_id, name, args, kwargs)
        self.app.amqp.send_task_message(
            producer, name, message, retry=False, **options)
        publish = producer.publish.call_args
        return publish[0][0], publish[1]

    def store(self):
        return get_payload_store(self.app)


class test_offload(PayloadCase):

    def test_offloads_args_above_threshold(self):
        body, kw = self.send(self.measure.name, (BIG,), {'k': 1})
        args, kwargs, embed = body
        assert (args, kwargs) == ((), {})
        assert embed['callbacks'] is None
        ref = kw['headers'][PAYLOAD_REF_HEADER]
        assert ref['content_type'] == 'application/json'
        assert ref['compression'] is None
        assert ref['size'] > 5000
        data = self.store().get(ref['key'])
        assert loads(data, ref['content_type'], ref['content_encoding']) == [
            [BIG], {'k': 1}]

    def test_keeps_reprs_of_offloaded_args(self):
        _, kw = self.send(self.measure.name, (BIG,))
        assert kw['headers']['argsrepr'].startswith("('xxxx")

    def test_keeps_args_below_threshold(self):
        body, kw = self.send(self.measure.name, ('small',))
        assert body[0] == ('small',)
        assert PAYLOAD_REF_HEADER not in kw['headers']

    def test_disabled_by_default(self):
        self.app.conf.task_payload_offload_threshold = None
        with patch('celery.app.amqp.maybe_offload_payload') as offload:
            body, kw = self.send(self.measure.name, (BIG,))
        offload.assert_not_called()
        assert body[0] == (BIG,)
        assert PAYLOAD_REF_HEADER not in kw['headers']

    def test_threshold_option_overrides_setting(self):
        self.app.conf.task_payload_offload_threshold = None
        body, kw = self.send(
            self.measure.name, (BIG,), payload_offload_threshold=100)
        assert body[0] == ()
        assert PAYLOAD_REF_HEADER in kw['headers']
        assert 'payload_offload_threshold' not in kw

    def test_threshold_option_can_raise_threshold(self):
        body, _ = self.send(
            self.measure.name, (BIG,), payload_offload_threshold=10 ** 6)
        assert body[0] == (BIG,)

    def test_compresses_payload(self):
        body, kw = self.send(self.measure.name, (BIG,), compression='gzip')
        ref = kw['headers'][PAYLOAD_REF_HEADER]
        assert ref['compression'] == 'application/x-gzip'
        data = self.store().get(ref['key'])
        assert len(data) < 1000
        assert loads(
            decompress(data, ref['compression']),
            ref['content_type'], ref['content_encoding'],
        ) == [[BIG], {}]

    def test_uses_message_serializer(self):
        _, kw = self.send(self.measure.name, (BIG,), serializer='pickle')
        ref = kw['headers'][PAYLOAD_REF_HEADER]
        assert ref['content_type'] == 'application/x-python-serialize'

    def test_keeps_payload_ref_of_resent_request(self):
        ref = {'key': 'k', 'content_type': 'application/json',
               'content_encoding': 'utf-8', 'compression': None, 'size': 1}
        store = Mock(name='store')
        self.app._payload_store = store
        body, kw = self.send(self.measure.name, (), payload_ref=ref)
        assert kw['headers'][PAYLOAD_REF_HEADER] == ref
        assert body[0] == ()
        store.put.assert_not_called()
        assert 'payload_ref' not in kw

    def test_offloads_again_when_resent_with_args(self):
        old_ref = {'key': 'old'}
        _, kw = self.send(self.measure.name, (BIG,), payload_ref=old_ref)
        assert kw['headers'][PAYLOAD_REF_HEADER]['key'] != 'old'

    def test_protocol_1_is_not_offloaded(self):
        producer = Mock(name='producer')
        message = self.app.amqp.as_task_v1('id1', self.measure.name, (BIG,))
        self.app.amqp.send_task_message(
            producer, self.measure.name, message, retry=False)
        assert PAYLOAD_REF_HEADER not in producer.publish.call_args[1].get(
            'headers', {})

    def test_task_attribute_is_an_exec_option(self):
        self.app.conf.task_payload_offload_threshold = None

        @self.app.task(shared=False, payload_offload_threshold=10)
        def big(data):
            pass

        with patch.object(self.app.amqp, 'send_task_message') as send:
            big.apply_async((BIG,))
        assert send.call_args[1]['payload_offload_threshold'] == 10

    def test_store_expires_setting(self):
        store = self.app._payload_store = DictStore(self.app)
        self.app.conf.task_payload_store_expires = timedelta(minutes=2)
        _, kw = self.send(self.measure.name, (BIG,))
        assert store.expires[kw['headers'][PAYLOAD_REF_HEADER]['key']] == 120

    def test_store_expires_setting_in_seconds(self):
        store = self.app._payload_store = DictStore(self.app)
        self.app.conf.task_payload_store_expires = 90.5
        _, kw = self.send(self.measure.name, (BIG,))
        assert store.expires[kw['headers'][PAYLOAD_REF_HEADER]['key']] == 90

    def test_store_expires_default(self):
        store = self.app._payload_store = DictStore(self.app)
        _, kw = self.send(self.measure.name, (BIG,))
        assert store.expires[kw['headers'][PAYLOAD_REF_HEADER]['key']] is None

    def test_maybe_offload_payload_binary_serializer(self):
        self.app.conf.accept_content = ['application/x-python-serialize']
        headers = {}
        body = maybe_offload_payload(
            self.app, 'id1', ((b'\x00' * 500,), {}, {}), headers,
            'pickle', None, 10)
        assert body[0] == ()
        assert isinstance(self.store().get(headers[PAYLOAD_REF_HEADER]['key']), bytes)


class test_resolve(PayloadCase):

    def offloaded_request(self, task, args, **options):
        body, kw = self.send(task.name, args, task_id='id1', **options)
        request = dict(kw['headers'], delivery_info={})
        return request, body

    def trace(self, task, request, body, fast):
        if not fast:
            return trace_task_ret(
                task.name, 'id1', request, body, None, None, app=self.app)
        self.app.tasks[task.name].__trace__ = build_tracer(
            task.name, task, app=self.app)
        return fast_trace_task(
            task.name, 'id1', request, body, None, None,
            _loc=[self.app.tasks, {'application/json'}, 'hostname'])

    def test_trace_task_ret_runs_with_offloaded_args(self):
        request, body = self.offloaded_request(self.measure, (BIG,))
        key = request[PAYLOAD_REF_HEADER]['key']
        ok, retval, _ = trace_task_ret(
            self.measure.name, 'id1', request, body, None, None, app=self.app)
        assert ok == 0
        assert retval == '(5000, None)'
        assert request['args'] == [BIG]
        assert self.store().get(key) is not None  # may be delivered again

    def test_trace_task_ret_decodes_serialized_body(self):
        request, body = self.offloaded_request(
            self.measure, (BIG,), compression='gzip')
        content_type, encoding, data = dumps(body, serializer='json')
        ok, retval, _ = trace_task_ret(
            self.measure.name, 'id1', request, data, content_type, encoding,
            app=self.app)
        assert retval == '(5000, None)'

    def test_fast_trace_task_runs_with_offloaded_args(self):
        self.app.tasks[self.measure.name].__trace__ = build_tracer(
            self.measure.name, self.measure, app=self.app)
        request, body = self.offloaded_request(self.measure, (BIG,))
        key = request[PAYLOAD_REF_HEADER]['key']
        ok, retval, _ = fast_trace_task(
            self.measure.name, 'id1', request, body, None, None,
            _loc=[self.app.tasks, {'application/json'}, 'hostname'])
        assert retval == '(5000, None)'
        assert self.store().get(key) is not None

    def test_message_delivered_twice_runs_twice(self):
        request, body = self.offloaded_request(self.measure, (BIG,))
        for _ in range(2):
            ok, retval, _ = trace_task_ret(
                self.measure.name, 'id1', dict(request), body, None, None,
                app=self.app)
            assert (ok, retval) == (0, '(5000, None)')

    @pytest.mark.parametrize('fast', [False, True])
    def test_payload_deleted_on_completion_if_enabled(self, fast):
        self.app.conf.task_payload_delete_on_completion = True
        request, body = self.offloaded_request(self.measure, (BIG,))
        key = request[PAYLOAD_REF_HEADER]['key']
        ok, _, _ = self.trace(self.measure, request, body, fast)
        assert ok == 0
        assert self.store().get(key) is None

    def test_payload_deleted_after_failure_if_enabled(self):
        self.app.conf.task_payload_delete_on_completion = True
        request, body = self.offloaded_request(self.fails, (BIG,))
        key = request[PAYLOAD_REF_HEADER]['key']
        ok, _, _ = trace_task_ret(
            self.fails.name, 'id1', request, body, None, None, app=self.app)
        assert ok == 1
        assert self.store().get(key) is None

    def test_payload_kept_after_retry(self):
        self.app.conf.task_payload_delete_on_completion = True
        request, body = self.offloaded_request(self.retries, (BIG,))
        key = request[PAYLOAD_REF_HEADER]['key']
        trace_task_ret(
            self.retries.name, 'id1', request, body, None, None, app=self.app)
        assert self.store().get(key) is not None

    @pytest.mark.parametrize('fast', [False, True])
    def test_missing_payload_fails_the_task(self, fast):
        ran = Mock(name='ran')
        on_failure = Mock(name='on_failure')

        @self.app.task(shared=False, on_failure=on_failure)
        def task(data=None):
            ran()

        self.app.backend.forget('id1')  # the cache is shared between tests
        request, body = self.offloaded_request(task, (BIG,))
        self.store().delete(request[PAYLOAD_REF_HEADER]['key'])
        ok, _, _ = self.trace(task, request, body, fast)
        assert ok == 1
        ran.assert_not_called()
        on_failure.assert_called_once()
        result = self.app.AsyncResult('id1')
        assert result.state == states.FAILURE
        assert isinstance(result.result, PayloadNotFoundError)

    def test_payload_kept_when_it_could_not_be_fetched(self):
        self.app.conf.task_payload_delete_on_completion = True
        request, body = self.offloaded_request(self.measure, (BIG,))
        store = self.app._payload_store = Mock(name='store')
        store.get.side_effect = OSError('down')
        ok, _, _ = self.trace(self.measure, request, body, False)
        assert ok == 1
        store.delete.assert_not_called()

    @pytest.mark.parametrize('new_args', [(), ('small',), ('y' * 900,)])
    def test_retry_sends_its_own_args(self, new_args):
        @self.app.task(shared=False, bind=True)
        def task(self, *args):
            raise self.retry(args=new_args, kwargs={}, countdown=0)

        request, body = self.offloaded_request(task, (BIG,))
        sent = []
        with patch.object(self.app.amqp, 'send_task_message',
                          side_effect=lambda *a, **kw: sent.append((a, kw))):
            trace_task_ret(
                task.name, 'id1', request, body, None, None, app=self.app)
        (_, name, message), options = sent[0]
        for key in ('exchange', 'routing_key', 'queue'):
            options.pop(key, None)
        producer = Mock(name='producer')
        self.app.amqp.send_task_message(producer, name, message, **options)
        publish = producer.publish.call_args
        args, kwargs = resolve_payload(
            self.app, publish[1]['headers'], *publish[0][0][:2])
        assert (tuple(args), kwargs) == (new_args, {})

    def test_payload_content_type_must_be_accepted(self):
        request, body = self.offloaded_request(
            self.measure, (BIG,), serializer='pickle')
        self.app.conf.accept_content = ['json']
        ok, retval, _ = trace_task_ret(
            self.measure.name, 'id1', request, body, None, None, app=self.app)
        assert ok == 1
        assert isinstance(retval.exception, ContentDisallowed)

    def test_resolve_payload_without_ref(self):
        assert resolve_payload(self.app, {}, (1,), {'a': 1}) == ((1,), {'a': 1})
        assert resolve_payload(self.app, None, (1,), {}) == ((1,), {})

    def test_maybe_delete_payload_without_ref(self):
        store = self.app._payload_store = Mock(name='store')
        self.app.conf.task_payload_delete_on_completion = True
        maybe_delete_payload(self.app, None, None)
        store.delete.assert_not_called()

    @pytest.mark.parametrize('state', [
        states.RETRY, states.REJECTED, states.IGNORED,
    ])
    def test_maybe_delete_payload_keeps_payload_that_may_run_again(self, state):
        self.app.conf.task_payload_delete_on_completion = True
        store = self.app._payload_store = Mock(name='store')
        maybe_delete_payload(self.app, {'key': 'k'}, TraceInfo(state))
        store.delete.assert_not_called()

    def test_maybe_delete_payload_logs_errors(self):
        self.app.conf.task_payload_delete_on_completion = True
        store = self.app._payload_store = Mock(name='store')
        store.delete.side_effect = OSError('down')
        with patch('celery.app.payload.logger') as logger:
            maybe_delete_payload(self.app, {'key': 'k'}, None)
        logger.warning.assert_called_once()


class test_worker_request(PayloadCase):

    def test_main_process_does_not_fetch_payload(self):
        from celery.worker.request import Request
        store = self.app._payload_store = DictStore(self.app)
        body, kw = self.send(self.measure.name, (BIG,))
        message = Mock(name='message')
        message.headers = kw['headers']
        message.body, message.content_type, message.content_encoding = (
            dumps(body, serializer='json')[2], 'application/json', 'utf-8')
        message.payload = body
        message.delivery_info = {}
        message.properties = {}
        with patch.object(store, 'get') as get:
            req = Request(message, app=self.app)
        get.assert_not_called()
        assert req.args == ()
        assert req.argsrepr.startswith("('xxxx")

    def test_signature_from_request_keeps_payload_ref(self):
        ref = {'key': 'k'}
        request = Context(id='id1', args=(), kwargs={}, payload_ref=ref,
                          delivery_info={})
        sig = self.measure.signature_from_request(request)
        assert sig.options['payload_ref'] == ref
        assert not sig.options['headers']  # not a custom header

    def test_signature_from_request_without_payload_ref(self):
        request = Context(id='id1', args=(1,), kwargs={}, delivery_info={})
        sig = self.measure.signature_from_request(request)
        assert 'payload_ref' not in sig.options


class test_stores:

    def test_backend_store_needs_key_value_backend(self):
        app = Mock(name='app')
        app.backend = object()
        with pytest.raises(ImproperlyConfigured):
            BackendPayloadStore(app).put('id1', b'data')

    def test_backend_store_uses_global_keyprefix(self):
        self.app.conf.result_backend_transport_options = {
            'global_keyprefix': 'pre'}
        self.app.conf.task_payload_offload_threshold = 1
        key = get_payload_store(self.app).put('id1', b'data')
        assert key == 'pre_celery-task-payload-id1'
        assert self.app.backend.get(self.app.backend.key_t(key)) == b'data'

    def test_backend_store_expires(self):
        backend = self.app.backend
        with patch.object(backend, 'expire') as expire:
            BackendPayloadStore(self.app).put('id1', b'data', 30)
        expire.assert_called_once_with(
            backend.get_key_for_payload('id1'), 30)

    def test_get_key_for_payload_needs_task_id(self):
        with pytest.raises(ValueError):
            self.app.backend.get_key_for_payload('')

    def test_custom_store_by_name(self):
        self.app.conf.task_payload_store = f'{__name__}:DictStore'
        assert isinstance(get_payload_store(self.app), DictStore)
        assert get_payload_store(self.app) is get_payload_store(self.app)

    @pytest.mark.parametrize('method,args', [
        ('put', ('id1', b'data')), ('get', ('k',)), ('delete', ('k',)),
    ])
    def test_base_store_is_abstract(self, method, args):
        with pytest.raises(NotImplementedError):
            getattr(PayloadStore(self.app), method)(*args)
