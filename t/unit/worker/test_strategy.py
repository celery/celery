import gc
import logging
import sys
import weakref
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import ANY, Mock, patch

import pytest
from kombu.asynchronous.timer import Entry
from kombu.utils.limits import TokenBucket

from celery import Task, signals
from celery.app.trace import LOG_RECEIVED
from celery.exceptions import InvalidTaskError
from celery.utils.time import rate
from celery.worker import state
from celery.worker.request import Request
from celery.worker.strategy import default as default_strategy
from celery.worker.strategy import hybrid_to_proto2, proto1_to_proto2


class test_proto1_to_proto2:

    def setup_method(self):
        self.message = Mock(name='message')
        self.body = {
            'args': (1,),
            'kwargs': {'foo': 'baz'},
            'utc': False,
            'taskset': '123',
        }

    def test_message_without_args(self):
        self.body.pop('args')
        body, _, _, _ = proto1_to_proto2(self.message, self.body)
        assert body[:2] == ((), {'foo': 'baz'})

    def test_message_without_kwargs(self):
        self.body.pop('kwargs')
        body, _, _, _ = proto1_to_proto2(self.message, self.body)
        assert body[:2] == ((1,), {})

    def test_message_kwargs_not_mapping(self):
        self.body['kwargs'] = (2,)
        with pytest.raises(InvalidTaskError):
            proto1_to_proto2(self.message, self.body)

    def test_message_no_taskset_id(self):
        self.body.pop('taskset')
        assert proto1_to_proto2(self.message, self.body)

    def test_message(self):
        body, headers, decoded, utc = proto1_to_proto2(self.message, self.body)
        assert body == ((1,), {'foo': 'baz'}, {
            'callbacks': None, 'errbacks': None, 'chord': None, 'chain': None,
        })
        assert headers == dict(self.body, group='123')
        assert decoded
        assert not utc


IS_PYPY = hasattr(sys, 'pypy_version_info')


class test_default_strategy_proto2:

    def setup_method(self):
        @self.app.task(shared=False)
        def add(x, y):
            return x + y

        self.add = add

    def teardown_method(self):
        # ETA/countdown strategies register requests in the real global
        # `state.requests`/`state.scheduled_requests`, so clear them here to
        # avoid leaking strongly-referenced requests into later tests.
        state.reset_state()

    def get_message_class(self):
        return self.TaskMessage

    def prepare_message(self, message):
        return message

    class Context:

        def __init__(self, sig, s, reserved, consumer, message):
            self.sig = sig
            self.s = s
            self.reserved = reserved
            self.consumer = consumer
            self.message = message

        def __call__(self, callbacks=[], **kwargs):
            return self.s(
                self.message,
                (self.message.payload
                    if not self.message.headers.get('id') else None),
                self.message.ack, self.message.reject, callbacks, **kwargs
            )

        def was_reserved(self):
            return self.reserved.called

        def was_rate_limited(self):
            assert not self.was_reserved()
            return self.consumer._limit_task.called

        def was_limited_with_eta(self):
            assert not self.was_reserved()
            called = self.consumer.timer.call_at.called
            if called:
                callback = self.consumer.timer.call_at.call_args[0][1]
                assert callback == self.consumer._limit_post_eta
            return called

        def was_scheduled(self):
            assert not self.was_reserved()
            assert not self.was_rate_limited()
            return self.consumer.timer.call_at.called

        def event_sent(self):
            return self.consumer.event_dispatcher.send.call_args

        def get_request(self):
            if self.was_reserved():
                return self.reserved.call_args[0][0]
            if self.was_rate_limited():
                return self.consumer._limit_task.call_args[0][0]
            if self.was_scheduled():
                return self.consumer.timer.call_at.call_args[0][2][0]
            raise ValueError('request not handled')

    @contextmanager
    def _context(self, sig,
                 rate_limits=True, events=True, utc=True, limit=None):
        assert sig.type.Strategy
        assert sig.type.Request

        reserved = Mock()
        consumer = Mock()
        # Create a proper mock for task_buckets that supports __getitem__
        task_buckets_mock = Mock()
        task_buckets_mock.__getitem__ = Mock(side_effect=lambda key: None)
        consumer.task_buckets = task_buckets_mock
        if limit:
            bucket = TokenBucket(rate(limit), capacity=1)
            task_buckets_mock.__getitem__.side_effect = (
                lambda key: bucket if key == sig.task else None
            )
        consumer.controller.state.revoked = set()
        consumer.disable_rate_limits = not rate_limits
        consumer.event_dispatcher.enabled = events
        s = sig.type.start_strategy(self.app, consumer, task_reserved=reserved)
        assert s

        message = self.task_message_from_sig(
            self.app, sig, utc=utc, TaskMessage=self.get_message_class(),
        )
        message = self.prepare_message(message)
        yield self.Context(sig, s, reserved, consumer, message)

    def test_when_logging_disabled(self, caplog):
        # Capture logs at any level above `NOTSET`
        caplog.set_level(logging.NOTSET + 1, logger="celery.worker.strategy")
        with patch('celery.worker.strategy.logger') as logger:
            logger.isEnabledFor.return_value = False
            with self._context(self.add.s(2, 2)) as C:
                C()
        assert not caplog.records

    def test_task_strategy(self):
        with self._context(self.add.s(2, 2)) as C:
            C()
            assert C.was_reserved()
            req = C.get_request()
            C.consumer.on_task_request.assert_called_with(req)
            assert C.event_sent()

    def test_callbacks(self):
        with self._context(self.add.s(2, 2)) as C:
            callbacks = [Mock(name='cb1'), Mock(name='cb2')]
            C(callbacks=callbacks)
            req = C.get_request()
            for callback in callbacks:
                callback.assert_called_with(req)

    def test_log_task_received(self, caplog):
        caplog.set_level(logging.INFO, logger="celery.worker.strategy")
        with self._context(self.add.s(2, 2)) as C:
            C()
        for record in caplog.records:
            if record.msg == LOG_RECEIVED:
                assert record.levelno == logging.INFO
                assert record.args['eta'] is None
                break
        else:
            raise ValueError("Expected message not in captured log records")

    @pytest.mark.parametrize('method', ['map', 'starmap'])
    def test_received_log_shows_mapped_task_without_renaming_request(self, method, caplog):
        caplog.set_level(logging.INFO, logger="celery.worker.strategy")
        sig = getattr(self.add, method)([(1, 2)])
        with self._context(sig) as C:
            C()
            req = C.get_request()
            assert f'Task {self.add.name}.{method}[{req.id}] received' in caplog.messages
            assert C.event_sent().kwargs['name'] == sig.task
            assert req.info()['name'] == req.info()['type'] == sig.task

    def test_log_eta_task_received(self, caplog):
        caplog.set_level(logging.INFO, logger="celery.worker.strategy")
        with self._context(self.add.s(2, 2).set(countdown=10)) as C:
            C()
            req = C.get_request()
            for record in caplog.records:
                if record.msg == LOG_RECEIVED:
                    assert record.args['eta'] == req.eta
                    break
            else:
                raise ValueError("Expected message not in captured log records")

    def test_log_task_received_custom(self, caplog):
        caplog.set_level(logging.INFO, logger="celery.worker.strategy")
        custom_fmt = "CUSTOM MESSAGE"
        with self._context(
            self.add.s(2, 2)
        ) as C, patch(
            "celery.app.trace.LOG_RECEIVED", new=custom_fmt,
        ):
            C()
        for record in caplog.records:
            if record.msg == custom_fmt:
                assert set(record.args) == {"id", "name", "kwargs", "args", "eta"}
                break
        else:
            raise ValueError("Expected message not in captured log records")

    def test_log_task_arguments(self, caplog):
        caplog.set_level(logging.INFO, logger="celery.worker.strategy")
        args = "CUSTOM ARGS"
        kwargs = "CUSTOM KWARGS"
        with self._context(
            self.add.s(2, 2).set(argsrepr=args, kwargsrepr=kwargs)
        ) as C:
            C()
        for record in caplog.records:
            if record.msg == LOG_RECEIVED:
                assert record.args["args"] == args
                assert record.args["kwargs"] == kwargs
                break
        else:
            raise ValueError("Expected message not in captured log records")

    def test_signal_task_received(self):
        callback = Mock()
        with self._context(self.add.s(2, 2)) as C:
            signals.task_received.connect(callback)
            C()
            callback.assert_called_once_with(sender=C.consumer,
                                             request=ANY,
                                             signal=signals.task_received)

    def test_when_events_disabled(self):
        with self._context(self.add.s(2, 2), events=False) as C:
            C()
            assert C.was_reserved()
            assert not C.event_sent()

    def test_eta_task(self):
        with self._context(self.add.s(2, 2).set(countdown=10)) as C:
            C()
            assert C.was_scheduled()
            C.consumer.qos.increment_eventually.assert_called_with()

    def test_eta_task_registers_request_in_state(self):
        # Regression test for #5321: a task with an ETA/countdown must be
        # discoverable via `state.requests` (e.g. by the `query_task` remote
        # control command) before its ETA elapses, not only afterwards.
        with self._context(self.add.s(2, 2).set(countdown=10)) as C:
            C()
            req = C.get_request()
            assert state.requests[req.id] is req
            assert req not in state.reserved_requests

    def test_eta_task_timer_entry_attached_before_scheduled_visible(self):
        # Regression test: task_scheduled() must run *after* the timer
        # entry is attached to the request, not before. Otherwise a
        # concurrent on_close() (the timer runs on its own thread for
        # non-eventloop pools) could observe the request in
        # scheduled_requests with no entry to cancel yet.
        seen_entry_when_scheduled = []

        def fake_task_scheduled(request):
            seen_entry_when_scheduled.append(
                getattr(request, '_eta_timer_entry', None))

        with patch('celery.worker.strategy.task_scheduled',
                   side_effect=fake_task_scheduled):
            with self._context(self.add.s(2, 2).set(countdown=10)) as C:
                C()

        assert seen_entry_when_scheduled
        assert seen_entry_when_scheduled[0] is not None

    @pytest.mark.skipif(IS_PYPY, reason='PyPy has no reference counting')
    @pytest.mark.parametrize('limit', [None, '1/m'])
    def test_eta_request_freed_without_gc_after_timer_fires(self, limit):
        # Regression test for #11139: the request must not be part of a
        # reference cycle (request -> timer entry -> args -> request), or it
        # stays alive with its message body until a full GC run.
        pending = []

        def call_at(eta, fun, args=(), kwargs=None, priority=0):
            entry = Entry(fun, args, kwargs)
            pending.append(entry)  # the timer's queue owns the entry
            return entry

        gc.collect()
        gc.disable()
        try:
            # Receivers left connected by other tests may hold the request,
            # and a Mock would record it, so use a recording-free stand-in.
            with patch('celery.worker.strategy.signals.task_received',
                       new=SimpleNamespace(send=lambda **kwargs: None)), \
                    self._context(self.add.s(2, 2).set(countdown=10),
                                  limit=limit) as C:
                C.consumer.timer.call_at.side_effect = call_at
                C()
                req = pending[0].args[0]
                assert req._eta_timer_entry() is pending[0]
                ref = weakref.ref(req)
                # The timer fires and drops the entry, the task finishes.
                pending.clear()
                state.task_ready(req)
                # The mock consumer records the call args, which hold req.
                C.consumer.reset_mock()
                del req
                assert ref() is None
        finally:
            gc.enable()

    def test_eta_task_utc_disabled(self):
        with self._context(self.add.s(2, 2).set(countdown=10), utc=False) as C:
            C()
            assert C.was_scheduled()
            C.consumer.qos.increment_eventually.assert_called_with()

    def test_when_rate_limited(self):
        task = self.add.s(2, 2)
        with self._context(task, rate_limits=True, limit='1/m') as C:
            C()
            assert C.was_rate_limited()

    def test_when_rate_limited_with_eta(self):
        task = self.add.s(2, 2).set(countdown=10)
        with self._context(task, rate_limits=True, limit='1/m') as C:
            C()
            assert C.was_limited_with_eta()
            C.consumer.qos.increment_eventually.assert_called_with()

    def test_when_rate_limited__limits_disabled(self):
        task = self.add.s(2, 2)
        with self._context(task, rate_limits=False, limit='1/m') as C:
            C()
            assert C.was_reserved()

    def test_when_revoked(self):
        task = self.add.s(2, 2)
        task.freeze()
        try:
            with self._context(task) as C:
                C.consumer.controller.state.revoked.add(task.id)
                state.revoked.add(task.id)
                C()
                with pytest.raises(ValueError):
                    C.get_request()
        finally:
            state.revoked.discard(task.id)

    @pytest.mark.parametrize("exception_type", [OverflowError, ValueError])
    def test_eta_conversion_error_rejects_without_executing(self, exception_type):
        # Regression test: when ETA timestamp conversion raises OverflowError
        # or ValueError, the worker must reject the message and NOT execute
        # the task.
        with patch('celery.worker.strategy.to_timestamp') as mock_to_timestamp:
            mock_to_timestamp.side_effect = exception_type(
                "timestamp conversion failed"
            )

            with self._context(self.add.s(2, 2).set(countdown=10)) as C:
                C()

            mock_to_timestamp.assert_called_once()

            C.message.reject.assert_called_once()
            assert C.message.reject.call_args[0][2] is False

            assert not C.was_reserved()
            C.consumer.on_task_request.assert_not_called()

    @pytest.mark.parametrize("exception_type", [OverflowError, ValueError])
    def test_eta_conversion_error_records_failure_in_backend(self, exception_type):
        # Regression test: when ETA timestamp conversion raises OverflowError
        # or ValueError, the worker must record a terminal FAILURE result in
        # the backend so the task doesn't remain PENDING forever.
        with patch('celery.worker.strategy.to_timestamp') as mock_to_timestamp:
            mock_to_timestamp.side_effect = exception_type(
                "timestamp conversion failed"
            )

            # Get task_id before context manager (signature is frozen in _context)
            task = self.add.s(2, 2).set(countdown=10)
            task.freeze()
            task_id = task.id

            with self._context(task) as C:
                C()

            # Verify the observable result state is FAILURE
            from celery import states
            assert self.add.backend.get_state(task_id) == states.FAILURE
            # Verify the exception is stored as the result
            result = self.add.backend.get_result(task_id)
            assert isinstance(result, exception_type)

    @pytest.mark.parametrize("exception_type", [OverflowError, ValueError])
    def test_eta_conversion_error_with_disabled_backend(self, exception_type):
        # Regression test: when ETA timestamp conversion fails with a
        # DisabledBackend, the worker must still reject and return without
        # crashing (DisabledBackend.store_result is a no-op).
        from celery.backends.base import DisabledBackend

        # Temporarily replace the task's backend with DisabledBackend
        original_backend = self.add.backend
        self.add.backend = DisabledBackend(app=self.app)

        try:
            with patch('celery.worker.strategy.to_timestamp') as mock_to_timestamp:
                mock_to_timestamp.side_effect = exception_type(
                    "timestamp conversion failed"
                )

                with self._context(self.add.s(2, 2).set(countdown=10)) as C:
                    # Should not raise even with DisabledBackend
                    C()

                # Verify the message was still rejected
                C.message.reject.assert_called_once()
                assert C.message.reject.call_args[0][2] is False
                assert not C.was_reserved()
        finally:
            # Restore original backend
            self.add.backend = original_backend


class test_default_strategy_proto1(test_default_strategy_proto2):

    def get_message_class(self):
        return self.TaskMessage1


class test_default_strategy_proto1__no_utc(test_default_strategy_proto2):

    def get_message_class(self):
        return self.TaskMessage1

    def prepare_message(self, message):
        message.payload['utc'] = False
        return message


class test_custom_request_for_default_strategy(test_default_strategy_proto2):
    def test_custom_request_gets_instantiated(self):
        _MyRequest = Mock(name='MyRequest')

        class MyRequest(Request):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                _MyRequest()

        class MyTask(Task):
            Request = MyRequest

        @self.app.task(base=MyTask)
        def failed():
            raise AssertionError

        sig = failed.s()
        with self._context(sig) as C:
            task_message_handler = default_strategy(
                failed,
                self.app,
                C.consumer
            )
            task_message_handler(C.message, None, None, None, None)
            _MyRequest.assert_called()


class test_hybrid_to_proto2:

    def setup_method(self):
        self.message = Mock(name='message', headers={"custom": "header"})
        self.body = {
            'args': (1,),
            'kwargs': {'foo': 'baz'},
            'utc': False,
            'taskset': '123',
        }

    def test_retries_default_value(self):
        _, headers, _, _ = hybrid_to_proto2(self.message, self.body)
        assert headers.get('retries') == 0

    def test_retries_custom_value(self):
        _custom_value = 3
        self.body['retries'] = _custom_value
        _, headers, _, _ = hybrid_to_proto2(self.message, self.body)
        assert headers.get('retries') == _custom_value

    def test_custom_headers(self):
        _, headers, _, _ = hybrid_to_proto2(self.message, self.body)
        assert headers.get("custom") == "header"
