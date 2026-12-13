import numbers
import os
import signal
import socket
from datetime import datetime, timedelta, timezone
from time import monotonic, time
from types import SimpleNamespace
from unittest.mock import ANY, Mock, patch

import pytest
from billiard.einfo import ExceptionInfo
from freezegun import freeze_time
from kombu.utils.encoding import from_utf8, safe_repr, safe_str
from kombu.utils.uuid import uuid

from celery import states
from celery.app.task import Context
from celery.app.trace import (TraceInfo, _set_callbacks_marker_dir, _write_callbacks_marker, build_tracer,
                              fast_trace_task, mro_lookup, reset_worker_optimizations, setup_worker_optimizations,
                              trace_task, trace_task_ret)
from celery.backends.base import BaseDictBackend
from celery.exceptions import (Ignore, InvalidTaskError, Reject, Replaced, Retry, TaskRevokedError, Terminated,
                               TimeLimitExceeded, WorkerLostError)
from celery.signals import after_task_publish, task_failure, task_retry, task_revoked
from celery.utils.time import maybe_make_aware
from celery.worker import request as module
from celery.worker import strategy
from celery.worker.request import Request, create_request_cls
from celery.worker.request import logger as req_logger
from celery.worker.state import revoked, revoked_stamps


class RequestCase:

    def setup_method(self):
        self.app.conf.result_serializer = 'pickle'

        @self.app.task(shared=False)
        def add(x, y, **kw_):
            return x + y

        self.add = add

        @self.app.task(shared=False)
        def mytask(i, **kwargs):
            return i ** i

        self.mytask = mytask

        @self.app.task(shared=False)
        def mytask_raising(i):
            raise KeyError(i)

        self.mytask_raising = mytask_raising

    def xRequest(self, name=None, id=None, args=None, kwargs=None,
                 on_ack=None, on_reject=None, Request=Request, **head):
        args = [1] if args is None else args
        kwargs = {'f': 'x'} if kwargs is None else kwargs
        on_ack = on_ack or Mock(name='on_ack')
        on_reject = on_reject or Mock(name='on_reject')
        message = self.TaskMessage(
            name or self.mytask.name, id, args=args, kwargs=kwargs, **head
        )
        return Request(message, app=self.app,
                       on_ack=on_ack, on_reject=on_reject)


class test_mro_lookup:

    def test_order(self):
        class A:
            pass

        class B(A):
            pass

        class C(B):
            pass

        class D(C):

            @classmethod
            def mro(cls):
                return ()

        A.x = 10
        assert mro_lookup(C, 'x') == A
        assert mro_lookup(C, 'x', stop={A}) is None
        B.x = 10
        assert mro_lookup(C, 'x') == B
        C.x = 10
        assert mro_lookup(C, 'x') == C
        assert mro_lookup(D, 'x') is None


def jail(app, task_id, name, request_opts, args, kwargs):
    request = {'id': task_id}
    request.update(request_opts)
    task = app.tasks[name]
    task.__trace__ = None  # rebuild
    return trace_task(
        task, task_id, args, kwargs, request=request, eager=False, app=app,
    ).retval


class test_Retry:

    def test_retry_semipredicate(self):
        try:
            raise Exception('foo')
        except Exception as exc:
            ret = Retry('Retrying task', exc)
            assert ret.exc == exc


class test_trace_task(RequestCase):

    def test_process_cleanup_fails(self, patching):
        _logger = patching('celery.app.trace.logger')
        self.mytask.backend = Mock()
        self.mytask.backend.process_cleanup = Mock(side_effect=KeyError())
        tid = uuid()
        ret = jail(self.app, tid, self.mytask.name, {}, [2], {})
        assert ret == 4
        self.mytask.backend.mark_as_done.assert_called()
        assert 'Process cleanup failed' in _logger.error.call_args[0][0]

    def test_process_cleanup_BaseException(self):
        self.mytask.backend = Mock()
        self.mytask.backend.process_cleanup = Mock(side_effect=SystemExit())
        with pytest.raises(SystemExit):
            jail(self.app, uuid(), self.mytask.name, {}, [2], {})

    def test_execute_jail_success(self):
        ret = jail(self.app, uuid(), self.mytask.name, {}, [2], {})
        assert ret == 4

    def test_marked_as_started(self):
        _started = []

        def store_result(tid, meta, state, **kwargs):
            if state == states.STARTED:
                _started.append(tid)

        self.mytask.backend.store_result = Mock(name='store_result')
        self.mytask.backend.store_result.side_effect = store_result
        self.mytask.track_started = True

        tid = uuid()
        jail(self.app, tid, self.mytask.name, {}, [2], {})
        assert tid in _started

        self.mytask.ignore_result = True
        tid = uuid()
        jail(self.app, tid, self.mytask.name, {}, [2], {})
        assert tid not in _started

    def test_execute_jail_failure(self):
        ret = jail(
            self.app, uuid(), self.mytask_raising.name, {}, [4], {},
        )
        assert isinstance(ret, ExceptionInfo)
        assert ret.exception.args == (4,)

    def test_execute_task_ignore_result(self):
        @self.app.task(shared=False, ignore_result=True)
        def ignores_result(i):
            return i ** i

        task_id = uuid()
        ret = jail(self.app, task_id, ignores_result.name, {}, [4], {})
        assert ret == 256
        assert not self.app.AsyncResult(task_id).ready()

    def test_execute_request_ignore_result(self):
        @self.app.task(shared=False)
        def ignores_result(i):
            return i ** i

        task_id = uuid()
        ret = jail(
            self.app, task_id, ignores_result.name,
            {'ignore_result': True}, [4], {}
        )
        assert ret == 256
        assert not self.app.AsyncResult(task_id).ready()


class test_Request(RequestCase):

    def get_request(self,
                    sig,
                    Request=Request,
                    exclude_headers=None,
                    headers=None,
                    **kwargs):
        msg = self.task_message_from_sig(self.app, sig)
        if headers is None:
            headers = msg.headers.copy()
            if exclude_headers:
                for header in exclude_headers:
                    headers.pop(header, None)
        return Request(
            msg,
            on_ack=Mock(name='on_ack'),
            on_reject=Mock(name='on_reject'),
            eventer=Mock(name='eventer'),
            app=self.app,
            connection_errors=(socket.error,),
            task=sig.type,
            headers=headers,
            **kwargs
        )

    def test_shadow(self):
        assert self.get_request(
            self.add.s(2, 2).set(shadow='fooxyz')).name == 'fooxyz'

    def test_args(self):
        args = (2, 2)
        assert self.get_request(
            self.add.s(*args)).args == args

    def test_kwargs(self):
        kwargs = {'1': '2', '3': '4'}
        assert self.get_request(
            self.add.s(**kwargs)).kwargs == kwargs

    def test_info_function(self):
        import random
        import string
        kwargs = {}
        for i in range(0, 2):
            kwargs[str(i)] = ''.join(
                random.choice(string.ascii_lowercase) for i in range(1000))
        assert self.get_request(
            self.add.s(**kwargs)).info(safe=True).get(
            'kwargs') == ''  # mock message doesn't populate kwargsrepr
        assert self.get_request(
            self.add.s(**kwargs)).info(safe=False).get('kwargs') == kwargs
        args = []
        for i in range(0, 2):
            args.append(''.join(
                random.choice(string.ascii_lowercase) for i in range(1000)))
        assert list(self.get_request(
            self.add.s(*args)).info(safe=True).get(
            'args')) == []  # mock message doesn't populate argsrepr
        assert list(self.get_request(
            self.add.s(*args)).info(safe=False).get('args')) == args

    def test_no_shadow_header(self):
        request = self.get_request(self.add.s(2, 2),
                                   exclude_headers=['shadow'])
        assert request.name == 't.unit.worker.test_request.add'

    def test_invalid_eta_raises_InvalidTaskError(self):
        with pytest.raises(InvalidTaskError):
            self.get_request(self.add.s(2, 2).set(eta='12345'))

    def test_invalid_expires_raises_InvalidTaskError(self):
        with pytest.raises(InvalidTaskError):
            self.get_request(self.add.s(2, 2).set(expires='12345'))

    def test_valid_expires_with_utc_makes_aware(self):
        with patch('celery.worker.request.maybe_make_aware') as mma:
            self.get_request(self.add.s(2, 2).set(expires=10),
                             maybe_make_aware=mma)
            mma.assert_called()

    def test_maybe_expire_when_expires_is_None(self):
        req = self.get_request(self.add.s(2, 2))
        assert not req.maybe_expire()

    def test_maybe_expire_with_naive_expires(self):
        job = self.xRequest()
        job.expires = datetime(2026, 11, 1, 6, 30)

        with freeze_time('2026-11-01 06:31:00'):
            assert job.maybe_expire()
            assert job.id in revoked

    @pytest.mark.parametrize('now,expires,should_expire', [
        pytest.param(
            datetime(2026, 11, 1, 5, 45, tzinfo=timezone.utc),
            datetime(2026, 11, 1, 6, 30, tzinfo=timezone.utc),
            False,
            id='valid-until-second-occurrence',
        ),
        pytest.param(
            datetime(2026, 11, 1, 6, 15, tzinfo=timezone.utc),
            datetime(2026, 11, 1, 5, 45, tzinfo=timezone.utc),
            True,
            id='expired-in-first-occurrence',
        ),
        pytest.param(
            datetime(2026, 11, 1, 6, 30, tzinfo=timezone.utc),
            datetime(2026, 11, 1, 6, 30, tzinfo=timezone.utc),
            False,
            id='exact-expiration',
        ),
        pytest.param(
            datetime(2026, 11, 1, 6, 30, microsecond=1, tzinfo=timezone.utc),
            datetime(2026, 11, 1, 6, 30, tzinfo=timezone.utc),
            True,
            id='just-after-expiration',
        ),
    ])
    def test_maybe_expire_across_dst(self, now, expires, should_expire):
        self.app.conf.timezone = 'America/New_York'
        expires = maybe_make_aware(expires.replace(tzinfo=None), 'America/New_York')
        job = self.xRequest(expires=expires)

        with freeze_time(now):
            assert bool(job.maybe_expire()) is should_expire
            assert (job.id in revoked) is should_expire

    def test_on_retry_acks_if_late(self):
        self.add.acks_late = True
        req = self.get_request(self.add.s(2, 2))
        req.on_retry(Mock())
        req.on_ack.assert_called_with(req_logger, req.connection_errors)

    def test_on_failure_Terminated(self):
        einfo = None
        try:
            raise Terminated('9')
        except Terminated:
            einfo = ExceptionInfo()
        assert einfo is not None
        req = self.get_request(self.add.s(2, 2))
        req.on_failure(einfo)
        req.eventer.send.assert_called_with(
            'task-revoked',
            uuid=req.id, terminated=True, signum='9', expired=False,
        )

    def test_on_failure_propagates_MemoryError(self):
        einfo = None
        try:
            raise MemoryError()
        except MemoryError:
            einfo = ExceptionInfo(internal=True)
        assert einfo is not None
        req = self.get_request(self.add.s(2, 2))
        with pytest.raises(MemoryError):
            req.on_failure(einfo)

    def test_on_failure_Ignore_acknowledges(self):
        einfo = None
        try:
            raise Ignore()
        except Ignore:
            einfo = ExceptionInfo(internal=True)
        assert einfo is not None
        req = self.get_request(self.add.s(2, 2))
        req.on_failure(einfo)
        req.on_ack.assert_called_with(req_logger, req.connection_errors)

    def test_on_failure_Ignore_sends_task_ignored_event(self):
        # Issue #11093: an ignored task must emit a terminal event so
        # event monitors do not leave it in STARTED forever.
        einfo = None
        try:
            raise Ignore()
        except Ignore:
            einfo = ExceptionInfo(internal=True)
        assert einfo is not None
        req = self.get_request(self.add.s(2, 2))
        req.on_failure(einfo)
        req.eventer.send.assert_called_with('task-ignored', uuid=req.id)
        req.on_ack.assert_called_with(req_logger, req.connection_errors)

    def test_on_failure_Replaced_sends_no_task_ignored_event(self):
        # A replaced task continues under the same id, so a monitor must
        # not see it as ignored while the replacement runs.
        einfo = None
        try:
            raise Replaced()
        except Replaced:
            einfo = ExceptionInfo(internal=True)
        assert einfo is not None
        req = self.get_request(self.add.s(2, 2))
        req.on_failure(einfo)
        req.eventer.send.assert_not_called()
        req.on_ack.assert_called_with(req_logger, req.connection_errors)

    def test_on_failure_Reject_rejects(self):
        einfo = None
        try:
            raise Reject()
        except Reject:
            einfo = ExceptionInfo(internal=True)
        assert einfo is not None
        req = self.get_request(self.add.s(2, 2))
        req.task.backend = Mock()
        req.on_failure(einfo)
        req.on_reject.assert_called_with(
            req_logger, req.connection_errors, False,
        )

    def test_on_failure_Reject_marks_as_failure(self):
        # Issue #4222: Reject(requeue=False) must store a terminal FAILURE
        # result (and fire task_failure) instead of leaving the task PENDING.
        einfo = None
        try:
            raise Reject('rejected')
        except Reject:
            einfo = ExceptionInfo(internal=True)
        assert einfo is not None
        req = self.get_request(self.add.s(2, 2))
        req.task.backend = Mock()
        handler = Mock()
        task_failure.connect(handler, sender=req.task, weak=False)
        try:
            req.on_failure(einfo)
        finally:
            task_failure.disconnect(handler, sender=req.task)
        req.task.backend.mark_as_failure.assert_called_once()
        call = req.task.backend.mark_as_failure.call_args
        assert call.args[0] == req.id
        stored_exc = getattr(call.args[1], 'exc', call.args[1])
        assert isinstance(stored_exc, Reject)
        assert call.kwargs['request'] is req._context
        assert call.kwargs['store_result'] == req.store_errors
        handler.assert_called_once()
        assert handler.call_args.kwargs['task_id'] == req.id
        req.on_reject.assert_called_with(
            req_logger, req.connection_errors, False,
        )
        # a task-failed event is emitted so monitors show FAILURE, not STARTED
        assert any(
            c.args and c.args[0] == 'task-failed'
            for c in req.eventer.send.call_args_list
        )

    def test_on_failure_Reject_respects_send_failed_event(self):
        # send_failed_event=False must suppress the task-failed event for
        # Reject(requeue=False) too, while still recording the failure.
        einfo = None
        try:
            raise Reject('rejected')
        except Reject:
            einfo = ExceptionInfo(internal=True)
        assert einfo is not None
        req = self.get_request(self.add.s(2, 2))
        req.task.backend = Mock()
        req.on_failure(einfo, send_failed_event=False)
        req.task.backend.mark_as_failure.assert_called_once()
        assert not any(
            c.args and c.args[0] == 'task-failed'
            for c in req.eventer.send.call_args_list
        )

    def test_on_failure_Reject_marks_as_failure_when_already_acked(self):
        # With the default acks_late=False the message is acknowledged on
        # receipt, so self.reject() is a no-op; the terminal FAILURE result
        # must still be recorded (Issue #4222).
        einfo = None
        try:
            raise Reject(requeue=False)
        except Reject:
            einfo = ExceptionInfo(internal=True)
        assert einfo is not None
        req = self.get_request(self.add.s(2, 2))
        req.task.backend = Mock()
        req.acknowledged = True  # simulate the default early ack
        req.on_failure(einfo)
        req.task.backend.mark_as_failure.assert_called_once()

    def test_on_failure_Reject_rejects_with_requeue(self):
        einfo = None
        try:
            raise Reject(requeue=True)
        except Reject:
            einfo = ExceptionInfo(internal=True)
        assert einfo is not None
        req = self.get_request(self.add.s(2, 2))
        req.task.backend = Mock()
        req.on_failure(einfo)
        req.on_reject.assert_called_with(
            req_logger, req.connection_errors, True,
        )
        # A requeued message is redelivered and re-executed, so no terminal
        # result is stored and no task-failed event is emitted.
        req.task.backend.mark_as_failure.assert_not_called()
        assert not any(
            c.args and c.args[0] == 'task-failed'
            for c in req.eventer.send.call_args_list
        )

    def test_on_failure_WorkerLostError_rejects_with_requeue(self):
        try:
            raise WorkerLostError()
        except WorkerLostError:
            einfo = ExceptionInfo(internal=True)

        req = self.get_request(self.add.s(2, 2))
        req.task.acks_late = True
        req.task.reject_on_worker_lost = True
        req.delivery_info['redelivered'] = False
        req.task.backend = Mock()

        req.on_failure(einfo)

        req.on_reject.assert_called_with(
            req_logger, req.connection_errors, True)
        req.task.backend.mark_as_failure.assert_not_called()

    def _worker_lost_request(self, retries=0, **options):
        try:
            raise WorkerLostError()
        except WorkerLostError:
            einfo = ExceptionInfo(internal=True)

        req = self.get_request(
            self.add.s(2, 2).set(retries=retries, **options))
        req.task.acks_late = True
        req.task.reject_on_worker_lost = True
        req.task.retry_on_worker_lost = True
        req.task.max_retries = 3
        req.task.backend = Mock()
        return req, einfo

    def test_on_failure_WorkerLostError_retry_on_worker_lost(self):
        req, einfo = self._worker_lost_request(retries=1)

        retry_handler = Mock()
        task_retry.connect(retry_handler)
        try:
            with patch('celery.canvas.Signature.apply_async') as apply_async, \
                    patch.object(req.task, 'on_retry') as on_retry:
                req.on_failure(einfo)
        finally:
            task_retry.disconnect(retry_handler)

        apply_async.assert_called_once()
        req.on_ack.assert_called_once()
        req.on_reject.assert_not_called()
        req.task.backend.mark_as_retry.assert_called_once()
        req.task.backend.mark_as_failure.assert_not_called()
        assert any(
            c.args and c.args[0] == 'task-retried'
            for c in req.eventer.send.call_args_list
        )
        on_retry.assert_called_once()
        assert isinstance(on_retry.call_args.args[0], WorkerLostError)
        assert on_retry.call_args.args[1] == req.id
        retry_handler.assert_called_once()
        assert isinstance(retry_handler.call_args.kwargs['reason'], Retry)

    def test_on_failure_WorkerLostError_retry_on_worker_lost_options(self):
        req, einfo = self._worker_lost_request(retries=1)
        req.task.default_retry_delay = 30

        with patch.object(req.task, 'signature_from_request') as sfr:
            req.on_failure(einfo)

        _, kwargs = sfr.call_args
        assert kwargs['retries'] == 2
        assert kwargs['countdown'] == 30
        sfr.return_value.apply_async.assert_called_once_with()

    def test_on_failure_WorkerLostError_retry_on_worker_lost_exhausted(self):
        req, einfo = self._worker_lost_request(retries=3)

        with patch('celery.canvas.Signature.apply_async') as apply_async:
            req.on_failure(einfo)

        # No retries left: the task fails instead of being re-queued.
        apply_async.assert_not_called()
        req.on_reject.assert_not_called()
        req.on_ack.assert_called_once()
        req.task.backend.mark_as_failure.assert_called_once()

    def test_on_failure_WorkerLostError_retry_on_worker_lost_send_fails(self):
        req, einfo = self._worker_lost_request()

        with patch('celery.canvas.Signature.apply_async',
                   side_effect=ConnectionError('broker down')):
            req.on_failure(einfo)

        # Falls back to reject_on_worker_lost, so the task isn't lost.
        req.on_reject.assert_called_with(
            req_logger, req.connection_errors, True)
        req.task.backend.mark_as_retry.assert_not_called()
        req.task.backend.mark_as_failure.assert_not_called()

    def test_on_failure_WorkerLostError_retry_on_worker_lost_send_fails_no_reject(self):
        req, einfo = self._worker_lost_request()
        req.task.reject_on_worker_lost = False

        with patch('celery.canvas.Signature.apply_async',
                   side_effect=ConnectionError('broker down')):
            req.on_failure(einfo)

        req.on_reject.assert_not_called()
        req.task.backend.mark_as_retry.assert_not_called()
        req.task.backend.mark_as_failure.assert_called_once()

    def test_on_failure_WorkerLostError_retry_on_worker_lost_no_acks_late(self):
        req, einfo = self._worker_lost_request()
        req.task.acks_late = False

        with patch('celery.canvas.Signature.apply_async') as apply_async:
            req.on_failure(einfo)

        apply_async.assert_called_once()
        req.on_ack.assert_not_called()
        req.task.backend.mark_as_failure.assert_not_called()

    @pytest.mark.parametrize('ignored_by', ['task', 'call'])
    def test_on_failure_WorkerLostError_retry_on_worker_lost_ignore_result(
            self, ignored_by):
        # Like Task.retry(), don't store RETRY for a result that is ignored:
        # the retried run won't store anything, so RETRY would stay for good.
        if ignored_by == 'task':
            self.add.ignore_result = True
            req, einfo = self._worker_lost_request()
        else:
            req, einfo = self._worker_lost_request(ignore_result=True)

        with patch('celery.canvas.Signature.apply_async') as apply_async:
            req.on_failure(einfo)

        apply_async.assert_called_once()
        req.on_ack.assert_called_once()
        req.on_reject.assert_not_called()
        req.task.backend.mark_as_retry.assert_not_called()
        req.task.backend.mark_as_failure.assert_not_called()
        assert any(
            c.args and c.args[0] == 'task-retried'
            for c in req.eventer.send.call_args_list
        )

    def test_on_failure_WorkerLostError_retry_on_worker_lost_store_errors_even_if_ignored(self):
        req, einfo = self._worker_lost_request(ignore_result=True)
        req.task.store_errors_even_if_ignored = True

        with patch('celery.canvas.Signature.apply_async'):
            req.on_failure(einfo)

        req.task.backend.mark_as_retry.assert_called_once()

    def test_on_failure_WorkerLostError_redelivered_None(self):
        try:
            raise WorkerLostError()
        except WorkerLostError:
            einfo = ExceptionInfo(internal=True)

        req = self.get_request(self.add.s(2, 2))
        req.task.acks_late = True
        req.task.reject_on_worker_lost = True
        req.delivery_info['redelivered'] = None
        req.task.backend = Mock()

        req.on_failure(einfo)

        req.on_reject.assert_called_with(
            req_logger, req.connection_errors, True)
        req.task.backend.mark_as_failure.assert_not_called()

    def test_on_failure_WorkerLostError_redelivered_True(self):
        try:
            raise WorkerLostError()
        except WorkerLostError:
            einfo = ExceptionInfo(internal=True)

        req = self.get_request(self.add.s(2, 2))
        req.task.acks_late = False
        req.task.reject_on_worker_lost = True
        req.delivery_info['redelivered'] = True
        req.task.backend = Mock()

        # Don't assert the request directly, but capture it instead, as
        # errors may be captured differently in signal handlers.
        captured_request = []

        def assert_sender_has_request(sender, **kwargs):
            captured_request.append(sender.request)

        on_call = Mock(side_effect=assert_sender_has_request)
        task_failure.connect(on_call)
        sentinel = Mock()
        req.task.request_stack.push(sentinel)

        try:
            req.on_failure(einfo)
        finally:
            task_failure.disconnect(on_call)

        on_call.assert_called_once_with(
            signal=task_failure,
            sender=req.task,
            task_id=req.id,
            exception=einfo.exception.exc,
            args=req.args,
            kwargs=req.kwargs,
            traceback=einfo.traceback,
            einfo=einfo
        )

        assert captured_request[0] is req._context

        # after the on_failure, the previous task request is restored
        assert req.task.request_stack.top is sentinel
        req.task.request_stack.pop()

        req.task.backend.mark_as_failure.assert_called_once_with(req.id,
                                                                 einfo.exception.exc,
                                                                 request=req._context,
                                                                 store_result=True)

    def test_on_failure_TimeLimitExceeded_acks(self):
        try:
            raise TimeLimitExceeded()
        except TimeLimitExceeded:
            einfo = ExceptionInfo(internal=True)

        req = self.get_request(self.add.s(2, 2))
        req.task.acks_late = True
        req.task.acks_on_failure_or_timeout = True
        req.task.acks_on_timeout = True
        req.task.acks_on_failure = True
        req.delivery_info['redelivered'] = False
        req.task.backend = Mock()

        req.on_failure(einfo)

        req.on_ack.assert_called_with(
            req_logger, req.connection_errors)
        req.task.backend.mark_as_failure.assert_called_once_with(req.id,
                                                                 einfo.exception.exc,
                                                                 request=req._context,
                                                                 store_result=True)

    def test_on_failure_TimeLimitExceeded_rejects_with_requeue(self):
        try:
            raise TimeLimitExceeded()
        except TimeLimitExceeded:
            einfo = ExceptionInfo(internal=True)

        req = self.get_request(self.add.s(2, 2))
        req.task.acks_late = True
        req.task.acks_on_failure_or_timeout = False
        req.task.acks_on_timeout = False
        req.task.acks_on_failure = False
        req.delivery_info['redelivered'] = False
        req.task.backend = Mock()

        req.on_failure(einfo)

        req.on_reject.assert_called_with(
            req_logger, req.connection_errors, True)
        req.task.backend.mark_as_failure.assert_not_called()

    def test_tzlocal_is_cached(self):
        req = self.get_request(self.add.s(2, 2))
        req._tzlocal = 'foo'
        assert req.tzlocal == 'foo'

    def test_ignore_result_from_request_true(self):
        req = self.get_request(self.add.s(2, 2).set(ignore_result=True))
        assert req.ignore_result is True

    def test_ignore_result_from_request_false(self):
        req = self.get_request(self.add.s(2, 2).set(ignore_result=False))
        assert req.ignore_result is False

    def test_ignore_result_default_from_task_false(self):
        req = self.get_request(self.add.s(2, 2))
        assert req.ignore_result is False

    def test_ignore_result_default_from_task_true(self):
        self.add.ignore_result = True
        try:
            req = self.get_request(self.add.s(2, 2))
            assert req.ignore_result is True
        finally:
            self.add.ignore_result = False

    def test_ignore_result_request_overrides_task_true(self):
        self.add.ignore_result = True
        try:
            req = self.get_request(self.add.s(2, 2).set(ignore_result=False))
            assert req.ignore_result is False
        finally:
            self.add.ignore_result = False

    def test_task_wrapper_repr(self):
        assert repr(self.xRequest())

    def test_sets_store_errors(self):
        self.mytask.ignore_result = True
        job = self.xRequest()
        assert not job.store_errors

        self.mytask.store_errors_even_if_ignored = True
        job = self.xRequest()
        assert job.store_errors

    def test_store_errors_default(self):
        self.mytask.ignore_result = False
        job = self.xRequest()
        assert job.store_errors

    def test_store_errors_task_ignore_result(self):
        self.mytask.ignore_result = True
        job = self.xRequest()
        assert not job.store_errors

    def test_store_errors_request_overrides_task_ignore_result(self):
        self.mytask.ignore_result = True
        msg = self.task_message_from_sig(self.app, self.mytask.s())
        headers = msg.headers.copy()
        headers['ignore_result'] = False
        job = self.get_request(
            self.mytask.s(),
            headers=headers,
        )
        assert job.store_errors

    def test_ignore_result_from_request_none(self):
        self.mytask.ignore_result = True
        msg = self.task_message_from_sig(self.app, self.mytask.s())
        headers = msg.headers.copy()
        headers['ignore_result'] = None
        job = self.get_request(self.mytask.s(), headers=headers)
        assert job._ignore_result is True

    def test_send_event(self):
        job = self.xRequest()
        job.eventer = Mock(name='.eventer')
        job.send_event('task-frobulated')
        job.eventer.send.assert_called_with('task-frobulated', uuid=job.id)

    def test_send_events__disabled_at_task_level(self):
        job = self.xRequest()
        job.task.send_events = False
        job.eventer = Mock(name='.eventer')
        job.send_event('task-frobulated')
        job.eventer.send.assert_not_called()

    def test_on_retry(self):
        job = self.get_request(self.mytask.s(1, f='x'))
        job.eventer = Mock(name='.eventer')
        try:
            raise Retry('foo', KeyError('moofoobar'))
        except Retry:
            einfo = ExceptionInfo()
            job.on_failure(einfo)
            job.eventer.send.assert_called_with(
                'task-retried',
                uuid=job.id,
                exception=safe_repr(einfo.exception.exc),
                traceback=safe_str(einfo.traceback),
            )
            prev, module._does_info = module._does_info, False
            try:
                job.on_failure(einfo)
            finally:
                module._does_info = prev
            einfo.internal = True
            job.on_failure(einfo)

    def test_compat_properties(self):
        job = self.xRequest()
        assert job.task_id == job.id
        assert job.task_name == job.name
        job.task_id = 'ID'
        assert job.id == 'ID'
        job.task_name = 'NAME'
        assert job.name == 'NAME'

    def test_terminate__pool_ref(self):
        pool = Mock()
        signum = signal.SIGTERM
        job = self.get_request(self.mytask.s(1, f='x'))
        job._apply_result = Mock(name='_apply_result')
        with self.assert_signal_called(
                task_revoked, sender=job.task, request=job._context,
                terminated=True, expired=False, signum=signum):
            job.time_start = monotonic()
            job.worker_pid = 314
            job.terminate(pool, signal='TERM')
            job._apply_result().terminate.assert_called_with(signum)

            job._apply_result = Mock(name='_apply_result2')
            job._apply_result.return_value = None
            job.terminate(pool, signal='TERM')

    def test_terminate__task_started(self):
        pool = Mock()
        signum = signal.SIGTERM
        job = self.get_request(self.mytask.s(1, f='x'))
        with self.assert_signal_called(
                task_revoked, sender=job.task, request=job._context,
                terminated=True, expired=False, signum=signum):
            job.time_start = monotonic()
            job.worker_pid = 313
            job.terminate(pool, signal='TERM')
            pool.terminate_job.assert_called_with(job.worker_pid, signum)

    def test_cancel__pool_ref(self):
        pool = Mock()
        signum = signal.SIGTERM
        job = self.get_request(self.mytask.s(1, f='x'))
        job._apply_result = Mock(name='_apply_result')
        with self.assert_signal_called(
                task_retry, sender=job.task, request=job._context,
                einfo=None):
            job.time_start = monotonic()
            job.worker_pid = 314
            job.cancel(pool, signal='TERM')
            job._apply_result().terminate.assert_called_with(signum)

            job._apply_result = Mock(name='_apply_result2')
            job._apply_result.return_value = None
            job.cancel(pool, signal='TERM')

    def test_terminate__task_reserved(self):
        pool = Mock()
        job = self.get_request(self.mytask.s(1, f='x'))
        job.time_start = None
        job.terminate(pool, signal='TERM')
        pool.terminate_job.assert_not_called()
        assert job._terminate_on_ack == (pool, 15)
        job.terminate(pool, signal='TERM')

    def test_cancel__task_started(self):
        pool = Mock()
        signum = signal.SIGTERM
        job = self.get_request(self.mytask.s(1, f='x'))
        job._apply_result = Mock(name='_apply_result')
        with self.assert_signal_called(
                task_retry, sender=job.task, request=job._context,
                einfo=None):
            job.time_start = monotonic()
            job.worker_pid = 314
            job.cancel(pool, signal='TERM')
            job._apply_result().terminate.assert_called_with(signum)

    def test_cancel__task_reserved(self):
        pool = Mock()
        job = self.get_request(self.mytask.s(1, f='x'))
        job.time_start = None
        job.cancel(pool, signal='TERM')
        pool.terminate_job.assert_not_called()
        assert job._terminate_on_ack is None

    def test_cancel__emit_retry_true(self):
        pool = Mock()
        signum = signal.SIGTERM
        job = self.get_request(self.mytask.s(1, f='x'))
        job._apply_result = Mock(name='_apply_result')
        job.task.backend.mark_as_retry = Mock(name='mark_as_retry')
        job.task.on_retry = Mock(name='on_retry')
        with self.assert_signal_called(
                task_retry, sender=job.task, request=job._context,
                einfo=None):
            job.time_start = monotonic()
            job.worker_pid = 314
            job.cancel(pool, signal='TERM', emit_retry=True)
            pool.terminate_job.assert_called_with(job.worker_pid, signum)
            job.task.backend.mark_as_retry.assert_called_once()
            job.task.on_retry.assert_called_once()
            assert job._already_cancelled is True

    def test_cancel__emit_retry_false(self):
        pool = Mock()
        signum = signal.SIGTERM
        job = self.get_request(self.mytask.s(1, f='x'))
        job._apply_result = Mock(name='_apply_result')
        job.task.backend.mark_as_retry = Mock(name='mark_as_retry')
        job.task.on_retry = Mock(name='on_retry')
        job.time_start = monotonic()
        job.worker_pid = 314
        job.cancel(pool, signal='TERM', emit_retry=False)
        pool.terminate_job.assert_called_with(job.worker_pid, signum)
        job.task.backend.mark_as_retry.assert_not_called()
        job.task.on_retry.assert_not_called()
        assert job._already_cancelled is True

    def test_cancel__acknowledged_stores_failure_not_retry(self):
        # #11079: an early-ack task is acknowledged in on_accepted() when
        # it starts, so cancelling it (e.g. on cold shutdown) must not
        # store RETRY -- the message has been acked, so it will never be
        # redelivered or run again.
        pool = Mock()
        signum = signal.SIGTERM
        job = self.get_request(self.mytask.s(1, f='x'))
        job._apply_result = Mock(name='_apply_result')
        job.task.backend.mark_as_retry = Mock(name='mark_as_retry')
        job.task.backend.mark_as_failure = Mock(name='mark_as_failure')
        job.task.on_retry = Mock(name='on_retry')
        job.acknowledge()
        assert job.acknowledged
        job.time_start = monotonic()
        job.worker_pid = 314
        failure_handler = Mock(name='task_failure_handler')
        retry_handler = Mock(name='task_retry_handler')
        captured_request = []

        def on_failure(sender, **kwargs):
            captured_request.append(sender.request)
            return failure_handler(sender=sender, **kwargs)

        task_failure.connect(on_failure, sender=job.task, weak=False)
        task_retry.connect(retry_handler, sender=job.task, weak=False)
        try:
            job.cancel(pool, signal='TERM', emit_retry=True)
        finally:
            task_failure.disconnect(on_failure, sender=job.task)
            task_retry.disconnect(retry_handler, sender=job.task)
        pool.terminate_job.assert_called_with(job.worker_pid, signum)
        job.task.backend.mark_as_retry.assert_not_called()
        job.task.on_retry.assert_not_called()
        job.task.backend.mark_as_failure.assert_called_once()
        failure_exc = job.task.backend.mark_as_failure.call_args[0][1]
        assert isinstance(failure_exc, WorkerLostError)
        # The terminal FAILURE must fire task_failure, like the
        # worker-lost branch of on_failure() does, so that alerting
        # (Sentry and similar) sees the cancelled task.  task_retry
        # must not fire: the message is already acknowledged, so this
        # task will never run again.
        failure_handler.assert_called_once()
        kwargs = failure_handler.call_args[1]
        assert kwargs['task_id'] == job.id
        assert isinstance(kwargs['exception'], WorkerLostError)
        assert kwargs['args'] == job.args
        assert kwargs['kwargs'] == job.kwargs
        assert kwargs['traceback'] is not None
        assert kwargs['einfo'] is not None
        assert captured_request == [job._context]
        retry_handler.assert_not_called()
        assert job._already_cancelled is True

    def test_cancel__acknowledged_failure_info_setup_raises(self):
        # #11079: if building the failure info raises while announcing
        # a cancelled acknowledged task, the FAILURE is already stored
        # and the error propagates; the cleanup must not raise again.
        pool = Mock()
        job = self.get_request(self.mytask.s(1, f='x'))
        job._apply_result = Mock(name='_apply_result')
        job.task.backend.mark_as_retry = Mock(name='mark_as_retry')
        job.task.backend.mark_as_failure = Mock(name='mark_as_failure')
        job.task.on_retry = Mock(name='on_retry')
        job.acknowledge()
        assert job.acknowledged
        job.time_start = monotonic()
        job.worker_pid = 314
        with patch.object(
                module, 'ExceptionInfo',
                side_effect=RuntimeError('einfo failed')):
            with pytest.raises(RuntimeError, match='einfo failed'):
                job.cancel(pool, signal='TERM', emit_retry=True)
        job.task.backend.mark_as_failure.assert_called_once()
        failure_exc = job.task.backend.mark_as_failure.call_args[0][1]
        assert isinstance(failure_exc, WorkerLostError)
        assert failure_exc.__traceback__ is None

    def test_cancel__unacknowledged_acks_late_stores_retry(self):
        # An acks_late task that has not been acknowledged yet will be
        # redelivered by the broker (e.g. when cancelled on connection
        # loss), so RETRY is still the right state for it.
        pool = Mock()
        job = self.get_request(self.mytask.s(1, f='x'))
        job.task.acks_late = True
        job._apply_result = Mock(name='_apply_result')
        job.task.backend.mark_as_retry = Mock(name='mark_as_retry')
        job.task.backend.mark_as_failure = Mock(name='mark_as_failure')
        job.task.on_retry = Mock(name='on_retry')
        assert not job.acknowledged
        job.time_start = monotonic()
        job.worker_pid = 314
        with self.assert_signal_called(
                task_retry, sender=job.task, request=job._context,
                einfo=None):
            job.cancel(pool, signal='TERM', emit_retry=True)
        job.task.backend.mark_as_retry.assert_called_once()
        job.task.backend.mark_as_failure.assert_not_called()
        job.task.on_retry.assert_called_once()
        assert job._already_cancelled is True

    def test_cancel__acknowledged_emit_retry_false_stores_nothing(self):
        pool = Mock()
        job = self.get_request(self.mytask.s(1, f='x'))
        job._apply_result = Mock(name='_apply_result')
        job.task.backend.mark_as_retry = Mock(name='mark_as_retry')
        job.task.backend.mark_as_failure = Mock(name='mark_as_failure')
        job.task.on_retry = Mock(name='on_retry')
        job.acknowledge()
        assert job.acknowledged
        job.time_start = monotonic()
        job.worker_pid = 314
        job.cancel(pool, signal='TERM', emit_retry=False)
        job.task.backend.mark_as_retry.assert_not_called()
        job.task.backend.mark_as_failure.assert_not_called()
        job.task.on_retry.assert_not_called()
        assert job._already_cancelled is True

    def test_revoked_expires_expired(self):
        job = self.get_request(self.mytask.s(1, f='x').set(
            expires=datetime.now(timezone.utc) - timedelta(days=1)
        ))
        with self.assert_signal_called(
                task_revoked, sender=job.task, request=job._context,
                terminated=False, expired=True, signum=None):
            job.revoked()
            assert job.id in revoked
            self.app.set_current()
            assert self.mytask.backend.get_status(job.id) == states.REVOKED

    def test_revoked_expires_not_expired(self):
        job = self.xRequest(
            expires=datetime.now(timezone.utc) + timedelta(days=1),
        )
        job.revoked()
        assert job.id not in revoked
        assert self.mytask.backend.get_status(job.id) != states.REVOKED

    def test_revoked_expires_ignore_result(self):
        self.mytask.ignore_result = True
        job = self.xRequest(
            expires=datetime.now(timezone.utc) - timedelta(days=1),
        )
        job.revoked()
        assert job.id in revoked
        assert self.mytask.backend.get_status(job.id) != states.REVOKED

    def test_already_revoked(self):
        job = self.xRequest()
        job._already_revoked = True
        assert job.revoked()

    def test_revoked(self):
        job = self.xRequest()
        with self.assert_signal_called(
                task_revoked, sender=job.task, request=job._context,
                terminated=False, expired=False, signum=None):
            revoked.add(job.id)
            assert job.revoked()
            assert job._already_revoked
            assert job.acknowledged

    @pytest.mark.parametrize(
        "header_to_revoke",
        [
            {'header_A': 'value_1'},
            {'header_B': ['value_2', 'value_3']},
            {'header_C': ('value_2', 'value_3')},
            {'header_D': {'value_2', 'value_3'}},
            {'header_E': [1, '2', 3.0]},
        ],
    )
    def test_revoked_by_stamped_headers(self, header_to_revoke):
        revoked_stamps.clear()
        job = self.xRequest()
        stamps = header_to_revoke
        stamped_headers = list(header_to_revoke.keys())
        job._message.headers['stamps'] = stamps
        job._message.headers['stamped_headers'] = stamped_headers
        job._request_dict['stamps'] = stamps
        job._request_dict['stamped_headers'] = stamped_headers
        with self.assert_signal_called(
                task_revoked, sender=job.task, request=job._context,
                terminated=False, expired=False, signum=None):
            revoked_stamps.update(stamps)
            assert job.revoked()
            assert job._already_revoked
            assert job.acknowledged

    def _stamp(self, job, stamps):
        job._message.headers['stamps'] = stamps
        job._message.headers['stamped_headers'] = list(stamps)
        job._request_dict['stamps'] = stamps
        job._request_dict['stamped_headers'] = list(stamps)

    def test_revoked_by_second_stamped_header(self):
        """Test that revocation works when a later stamped header matches.

        Regression test for issue where the loop broke unconditionally after
        checking the first header in revoked_stamps, even if it didn't match.
        """
        revoked_stamps.clear()
        try:
            job = self.xRequest()
            self._stamp(job, {'a': 'x', 'b': 'y'})
            revoked_stamps.update({'a': ['other'], 'b': ['y']})
            with self.assert_signal_called(
                    task_revoked, sender=job.task, request=job._context,
                    terminated=False, expired=False, signum=None):
                assert job.revoked()
                assert job._already_revoked
                assert job.acknowledged
        finally:
            revoked_stamps.clear()

    def test_not_revoked_when_no_stamped_header_matches(self):
        """Test that task is not revoked when no stamped header matches."""
        revoked_stamps.clear()
        try:
            job = self.xRequest()
            self._stamp(job, {'a': 'x', 'b': 'y'})
            revoked_stamps.update({'a': ['other'], 'b': ['nope']})
            assert not job.revoked()
            assert not job._already_revoked
        finally:
            revoked_stamps.clear()

    def test_revoked_by_later_list_valued_stamped_header(self):
        """Test that revocation works when a later list-valued stamped header matches."""
        revoked_stamps.clear()
        try:
            job = self.xRequest()
            self._stamp(job, {'a': 'x', 'b': ['y1', 'y2']})
            revoked_stamps.update({'a': ['other'], 'b': ['y2']})
            assert job.revoked()
            assert job._already_revoked
        finally:
            revoked_stamps.clear()

    def test_revoked_by_header_skips_unflagged_headers(self):
        """Test that revocation works when only one header is flagged and it matches."""
        revoked_stamps.clear()
        try:
            job = self.xRequest()
            self._stamp(job, {'a': 'x', 'b': 'y'})
            revoked_stamps.update({'b': ['y']})
            assert job.revoked()
        finally:
            revoked_stamps.clear()

    def test_revoked_by_header_handles_missing_stamp_value(self):
        """Test that revocation handles missing stamped header values gracefully.

        Regression test for case where a header is listed in stamped_headers
        and flagged in revoked_stamps, but has no corresponding value in stamps.
        This should not raise KeyError and should not revoke the task.
        """
        revoked_stamps.clear()
        try:
            job = self.xRequest()
            # 'b' is in stamped_headers but not in stamps
            job._message.headers['stamps'] = {'a': 'x'}
            job._message.headers['stamped_headers'] = ['a', 'b']
            job._request_dict['stamps'] = {'a': 'x'}
            job._request_dict['stamped_headers'] = ['a', 'b']
            revoked_stamps.update({'a': ['other'], 'b': ['y']})
            # Should not raise KeyError
            assert not job.revoked()
            assert not job._already_revoked
        finally:
            revoked_stamps.clear()

    def test_revoked_by_header_after_missing_stamp_value(self):
        revoked_stamps.clear()
        try:
            job = self.xRequest()

            job._message.headers['stamps'] = {'b': 'y'}
            job._message.headers['stamped_headers'] = ['a', 'b']

            job._request_dict['stamps'] = {'b': 'y'}
            job._request_dict['stamped_headers'] = ['a', 'b']

            revoked_stamps.update({
                'a': ['x'],
                'b': ['y'],
            })

            assert job.revoked()
        finally:
            revoked_stamps.clear()

    def test_execute_does_not_execute_revoked(self):
        job = self.xRequest()
        revoked.add(job.id)
        job.execute()

    def test_execute_acks_late(self):
        self.mytask_raising.acks_late = True
        job = self.xRequest(
            name=self.mytask_raising.name,
            kwargs={},
        )
        job.execute()
        assert job.acknowledged
        job.execute()

    def test_execute_using_pool_does_not_execute_revoked(self):
        job = self.xRequest()
        revoked.add(job.id)
        with pytest.raises(TaskRevokedError):
            job.execute_using_pool(None)

    def _run_queued_pool_revocation(self, pool_type, expire=False):
        import threading

        if pool_type == 'gevent':
            gevent = pytest.importorskip('gevent')
            from gevent.event import Event as PoolEvent

            from celery.concurrency.gevent import TaskPool
            pool = TaskPool(1)
        else:
            from celery.concurrency.thread import TaskPool
            PoolEvent = threading.Event
            pool = TaskPool(1)

        ran = []
        started = PoolEvent()
        release = PoolEvent()

        @self.app.task(shared=False)
        def hold():
            started.set()
            assert release.wait(timeout=5)
            return 'held'

        @self.app.task(shared=False)
        def target(label):
            ran.append(label)
            return label

        def _trace(*args):
            self.app.set_current()
            return trace_task_ret(*args)

        req1_cls = create_request_cls(
            Request, hold, pool, 'foo', None, trace=_trace, app=self.app,
        )
        req2_cls = create_request_cls(
            Request, target, pool, 'foo', None, trace=_trace, app=self.app,
        )
        req1 = self.xRequest(name=hold.name, args=[], kwargs={}, Request=req1_cls)
        req2_head = {}
        if expire:
            req2_head['expires'] = (
                datetime.now(timezone.utc) + timedelta(seconds=60)
            ).isoformat()
        req2 = self.xRequest(
            name=target.name, args=['ran'], kwargs={}, Request=req2_cls,
            **req2_head,
        )

        pool.start()
        try:
            self.app.set_default()
            r1 = req1.execute_using_pool(pool)
            assert started.wait(timeout=5)

            if pool_type == 'gevent':
                # Pool.spawn blocks while limit=1 slot is busy, mirroring a
                # queued consumer greenlet waiting for pool capacity.
                submit_greenlet = gevent.spawn(req2.execute_using_pool, pool)
                gevent.sleep(0)
                if expire:
                    req2.expires = datetime.now(timezone.utc) - timedelta(seconds=1)
                else:
                    revoked.add(req2.id)
                release.set()
                r2 = submit_greenlet.get(timeout=5)
                assert submit_greenlet.exception is None
                r1.get(timeout=5)
                r2.get(timeout=5)
                assert r2.exception is None
            else:
                r2 = req2.execute_using_pool(pool)
                if expire:
                    req2.expires = datetime.now(timezone.utc) - timedelta(seconds=1)
                else:
                    revoked.add(req2.id)
                release.set()
                r1.get(timeout=5)
                r2.get(timeout=5)

            assert ran == []
            assert req2._already_revoked is True
            assert req2.acknowledged is True
            assert req2.time_start is None
        finally:
            release.set()
            revoked.discard(req2.id)
            pool.stop()

    @pytest.mark.parametrize('pool_type', ['thread', 'gevent'])
    def test_execute_using_pool__pool_skips_revoked_while_queued(self, pool_type):
        self._run_queued_pool_revocation(pool_type, expire=False)

    @pytest.mark.parametrize('pool_type', ['thread', 'gevent'])
    def test_execute_using_pool__pool_skips_expired_while_queued(self, pool_type):
        self._run_queued_pool_revocation(pool_type, expire=True)

    def test_on_accepted_acks_early(self):
        job = self.xRequest()
        job.on_accepted(pid=os.getpid(), time_accepted=monotonic())
        assert job.acknowledged
        prev, module._does_debug = module._does_debug, False
        try:
            job.on_accepted(pid=os.getpid(), time_accepted=monotonic())
        finally:
            module._does_debug = prev

    def test_on_accepted_acks_late(self):
        job = self.xRequest()
        self.mytask.acks_late = True
        job.on_accepted(pid=os.getpid(), time_accepted=monotonic())
        assert not job.acknowledged

    def test_on_accepted_terminates(self):
        signum = signal.SIGTERM
        pool = Mock()
        job = self.xRequest()
        with self.assert_signal_called(
                task_revoked, sender=job.task, request=job._context,
                terminated=True, expired=False, signum=signum):
            job.terminate(pool, signal='TERM')
            assert not pool.terminate_job.call_count
            job.on_accepted(pid=314, time_accepted=monotonic())
            pool.terminate_job.assert_called_with(314, signum)

    def test_on_accepted_time_start(self):
        job = self.xRequest()
        job.on_accepted(pid=os.getpid(), time_accepted=monotonic())
        assert time() - job.time_start < 1

    def test_on_success_acks_early(self):
        job = self.xRequest()
        job.time_start = 1
        job.on_success((0, 42, 0.001))
        prev, module._does_info = module._does_info, False
        try:
            job.on_success((0, 42, 0.001))
            assert not job.acknowledged
        finally:
            module._does_info = prev

    def test_on_success_BaseException(self):
        job = self.xRequest()
        job.time_start = 1
        with pytest.raises(SystemExit):
            try:
                raise SystemExit()
            except SystemExit:
                job.on_success((1, ExceptionInfo(), 0.01))
            else:
                assert False

    def test_on_success_eventer(self):
        job = self.xRequest()
        job.time_start = 1
        job.eventer = Mock()
        job.eventer.send = Mock()
        job.on_success((0, 42, 0.001))
        job.eventer.send.assert_called()

    def test_on_success_when_failure(self):
        job = self.xRequest()
        job.time_start = 1
        job.on_failure = Mock()
        try:
            raise KeyError('foo')
        except Exception:
            job.on_success((1, ExceptionInfo(), 0.001))
            job.on_failure.assert_called()

    def test_on_success_acks_late(self):
        job = self.xRequest()
        job.time_start = 1
        self.mytask.acks_late = True
        job.on_success((0, 42, 0.001))
        assert job.acknowledged

    def test_on_failure_WorkerLostError(self):

        def get_ei():
            try:
                raise WorkerLostError('do re mi')
            except WorkerLostError:
                return ExceptionInfo()

        job = self.xRequest()
        exc_info = get_ei()
        job.on_failure(exc_info)
        self.app.set_current()
        assert self.mytask.backend.get_status(job.id) == states.FAILURE

        self.mytask.ignore_result = True
        exc_info = get_ei()
        job = self.xRequest()
        job.on_failure(exc_info)
        assert self.mytask.backend.get_status(job.id) == states.PENDING

    def test_on_failure_WorkerLostError_after_success_was_stored(self):
        errbacks = []

        @self.app.task(shared=False)
        def report_failure(request, exc, traceback):
            errbacks.append(type(exc).__name__)

        job = self.xRequest(errbacks=[report_failure.s()])
        # The child stored the result, then died before handing it to the parent.
        self.mytask.backend.mark_as_done(job.id, 1)
        try:
            raise WorkerLostError('Worker exited prematurely: exitcode 1.')
        except WorkerLostError:
            exc_info = ExceptionInfo()
        job.on_failure(exc_info)

        assert self.mytask.backend.get_status(job.id) == states.SUCCESS
        assert errbacks == []

    def test_on_failure_WorkerLostError_after_success_was_stored_acks_late(self):
        try:
            raise WorkerLostError()
        except WorkerLostError:
            einfo = ExceptionInfo(internal=True)

        req = self.get_request(self.add.s(2, 2))
        req.task.acks_late = True
        req.task.reject_on_worker_lost = True
        req.task.backend = Mock()
        req.task.backend._ensure_retryable.return_value = {
            'status': states.SUCCESS, 'result': 42
        }
        req.task.backend._get_task_meta_for.return_value = {
            'status': states.SUCCESS, 'result': 42
        }
        req.task.backend.as_uri.return_value = 'redis://localhost'

        req.on_failure(einfo)

        req.on_ack.assert_called_with(req_logger, req.connection_errors)
        req.on_reject.assert_not_called()
        req.task.backend.mark_as_failure.assert_not_called()
        succeeded = [
            c for c in req.eventer.send.call_args_list
            if c.args and c.args[0] == 'task-succeeded'
        ]
        assert succeeded
        # Payload is saferepr'd like a normal success event, not the raw result.
        assert succeeded[0].kwargs['result'] == '42'

    def test_on_failure_WorkerLostError_after_success_skips_retry_on_worker_lost(self):
        try:
            raise WorkerLostError()
        except WorkerLostError:
            einfo = ExceptionInfo(internal=True)

        req = self.get_request(self.add.s(2, 2))
        req.task.acks_late = True
        req.task.reject_on_worker_lost = True
        req.task.retry_on_worker_lost = True
        req.task.max_retries = 3
        req.task.backend = Mock()
        # _success_was_stored calls backend._ensure_retryable(...) directly
        # with max_retries=3 (no more get_task_meta), so mock that instead.
        req.task.backend._ensure_retryable.return_value = {
            'status': states.SUCCESS, 'result': 7
        }
        # The task-succeeded event block still reads _get_task_meta_for.
        req.task.backend._get_task_meta_for.return_value = {
            'status': states.SUCCESS, 'result': 7
        }
        req.task.backend.as_uri.return_value = 'redis://localhost'

        with patch('celery.canvas.Signature.apply_async') as apply_async:
            req.on_failure(einfo)

        apply_async.assert_not_called()
        req.task.backend.mark_as_retry.assert_not_called()
        req.task.backend.mark_as_failure.assert_not_called()
        req.on_ack.assert_called_once()

    def test_on_failure_WorkerLostError_skips_lookup_for_rpc_backend(self):
        try:
            raise WorkerLostError()
        except WorkerLostError:
            einfo = ExceptionInfo(internal=True)

        req = self.get_request(self.add.s(2, 2))
        req.task.backend = Mock()
        req.task.backend.as_uri.return_value = 'rpc://'

        req.on_failure(einfo)

        req.task.backend.get_state.assert_not_called()
        req.task.backend.mark_as_failure.assert_called_once()

    def test_on_failure_WorkerLostError_skips_lookup_when_ignore_result(self):
        try:
            raise WorkerLostError()
        except WorkerLostError:
            einfo = ExceptionInfo(internal=True)

        req = self.get_request(self.add.s(2, 2))
        # Request-level ignore_result (e.g. apply_async(ignore_result=True)),
        # not only the task default.
        req._ignore_result = True
        req.task.ignore_result = False
        req.task.backend = Mock()

        req.on_failure(einfo)

        req.task.backend.get_state.assert_not_called()
        req.task.backend.mark_as_failure.assert_called_once()

    def test_on_failure_WorkerLostError_backend_unavailable(self):
        try:
            raise WorkerLostError()
        except WorkerLostError:
            einfo = ExceptionInfo(internal=True)

        req = self.get_request(self.add.s(2, 2))
        req.task.backend = Mock()
        req.task.backend.get_state.side_effect = ConnectionError()

        req.on_failure(einfo)

        req.task.backend.mark_as_failure.assert_called_once()

    def test_on_failure_acks_late_reject_on_worker_lost_enabled(self):
        try:
            raise WorkerLostError()
        except WorkerLostError:
            exc_info = ExceptionInfo()
        self.mytask.acks_late = True
        self.mytask.reject_on_worker_lost = True

        job = self.xRequest()
        job.delivery_info['redelivered'] = False
        job.on_failure(exc_info)

        assert self.mytask.backend.get_status(job.id) == states.PENDING

        job = self.xRequest()
        job.delivery_info['redelivered'] = True
        job.on_failure(exc_info)

        assert self.mytask.backend.get_status(job.id) == states.PENDING

    def test_on_failure_acks_late(self):
        job = self.xRequest()
        job.time_start = 1
        self.mytask.acks_late = True
        try:
            raise KeyError('foo')
        except KeyError:
            exc_info = ExceptionInfo()
            job.on_failure(exc_info)
        assert job.acknowledged

    def test_on_failure_SystemExit_cancelled_request_stays_unacked(self):
        # Billiard 4.3.0 marshals the SystemExit raised by the child's
        # SIGTERM handler back as a task failure; a request the worker
        # cancelled itself must not be acked, so the message is redelivered.
        job = self.xRequest()
        job.time_start = 1
        self.mytask.acks_late = True
        job._already_cancelled = True
        try:
            raise SystemExit(-241)
        except SystemExit:
            exc_info = ExceptionInfo()
        with patch.object(job.task.backend, 'mark_as_failure') as mark:
            job.on_failure(exc_info)
        assert not job.acknowledged
        mark.assert_not_called()

    def test_on_failure_SystemExit_revoked_request_stays_unacked(self):
        job = self.xRequest()
        job.time_start = 1
        self.mytask.acks_late = True
        job._already_revoked = True
        try:
            raise SystemExit(-241)
        except SystemExit:
            exc_info = ExceptionInfo()
        with patch.object(job.task.backend, 'mark_as_failure') as mark:
            job.on_failure(exc_info)
        assert not job.acknowledged
        mark.assert_not_called()

    @pytest.mark.parametrize('exc,status', [
        (SystemExit(1), 'exitcode 1'),
        (SystemExit(None), 'exitcode 0'),
        (SystemExit('boom'), 'exitcode 1'),
        (KeyboardInterrupt(), 'KeyboardInterrupt'),
    ])
    def test_on_failure_exit_from_task_itself_is_worker_lost(self, exc, status):
        job = self.xRequest()
        job.time_start = 1
        self.mytask.acks_late = True
        try:
            raise exc
        except BaseException:
            exc_info = ExceptionInfo()
        with patch.object(job.task.backend, 'mark_as_failure') as mark:
            job.on_failure(exc_info)
        assert job.acknowledged
        stored = mark.call_args[0][1]
        assert isinstance(stored, WorkerLostError)
        assert str(stored) == f'Worker exited prematurely: {status}.'

    def test_on_failure_SystemExit_from_task_itself_reject_on_worker_lost(self):
        job = self.xRequest()
        job.time_start = 1
        job._on_reject = Mock()
        self.mytask.acks_late = True
        self.mytask.reject_on_worker_lost = True
        try:
            raise SystemExit(None)
        except SystemExit:
            exc_info = ExceptionInfo()
        with patch.object(job.task.backend, 'mark_as_failure') as mark:
            job.on_failure(exc_info)
        job._on_reject.assert_called_with(req_logger, job.connection_errors,
                                          True)
        mark.assert_not_called()

    def test_on_failure_acks_on_failure_or_timeout_disabled_for_task(self):
        job = self.xRequest()
        job.time_start = 1
        job._on_reject = Mock()
        self.mytask.acks_late = True
        self.mytask.acks_on_failure_or_timeout = False
        self.mytask.acks_on_failure = False
        self.mytask.acks_on_timeout = False
        try:
            raise KeyError('foo')
        except KeyError:
            exc_info = ExceptionInfo()
            job.on_failure(exc_info)

        assert job.acknowledged is True
        job._on_reject.assert_called_with(req_logger, job.connection_errors,
                                          False)

    def test_on_failure_acks_on_failure_or_timeout_enabled_for_task(self):
        job = self.xRequest()
        job.time_start = 1
        self.mytask.acks_late = True
        self.mytask.acks_on_failure_or_timeout = True
        self.mytask.acks_on_failure = True
        self.mytask.acks_on_timeout = True
        try:
            raise KeyError('foo')
        except KeyError:
            exc_info = ExceptionInfo()
            job.on_failure(exc_info)
        assert job.acknowledged is True

    def test_on_failure_acks_on_failure_or_timeout_disabled(self):
        self.app.conf.acks_on_failure_or_timeout = False
        job = self.xRequest()
        job.time_start = 1
        self.mytask.acks_late = True
        self.mytask.acks_on_failure_or_timeout = False
        self.mytask.acks_on_failure = False
        self.mytask.acks_on_timeout = False
        try:
            raise KeyError('foo')
        except KeyError:
            exc_info = ExceptionInfo()
            job.on_failure(exc_info)
        assert job.acknowledged is True
        job._on_reject.assert_called_with(req_logger, job.connection_errors,
                                          False)
        self.app.conf.acks_on_failure_or_timeout = True

    def test_on_failure_acks_on_failure_or_timeout_enabled(self):
        self.app.conf.acks_on_failure_or_timeout = True
        job = self.xRequest()
        job.time_start = 1
        self.mytask.acks_late = True
        self.mytask.acks_on_failure = True
        self.mytask.acks_on_timeout = True
        try:
            raise KeyError('foo')
        except KeyError:
            exc_info = ExceptionInfo()
            job.on_failure(exc_info)
        assert job.acknowledged is True

    def test_on_failure_acks_on_failure_true_independent_of_timeout(self):
        """acks_on_failure=True should ack on regular failure regardless of acks_on_timeout."""
        job = self.xRequest()
        job.time_start = 1
        self.mytask.acks_late = True
        self.mytask.acks_on_failure = True
        self.mytask.acks_on_timeout = False
        try:
            raise KeyError('foo')
        except KeyError:
            exc_info = ExceptionInfo()
            job.on_failure(exc_info)
        assert job.acknowledged is True

    def test_on_failure_acks_on_failure_false_rejects(self):
        """acks_on_failure=False should reject (not requeue) on regular failure."""
        job = self.xRequest()
        job.time_start = 1
        job._on_reject = Mock()
        self.mytask.acks_late = True
        self.mytask.acks_on_failure = False
        self.mytask.acks_on_timeout = True
        try:
            raise KeyError('foo')
        except KeyError:
            exc_info = ExceptionInfo()
            job.on_failure(exc_info)
        assert job.acknowledged is True
        job._on_reject.assert_called_with(req_logger, job.connection_errors,
                                          False)

    def test_on_failure_timelimit_uses_acks_on_timeout_not_failure(self):
        """TimeLimitExceeded in on_failure should use acks_on_timeout, not acks_on_failure."""
        try:
            raise TimeLimitExceeded()
        except TimeLimitExceeded:
            einfo = ExceptionInfo(internal=True)

        req = self.get_request(self.add.s(2, 2))
        req.task.acks_late = True
        req.task.acks_on_failure = True
        req.task.acks_on_timeout = False
        req.delivery_info['redelivered'] = False
        req.task.backend = Mock()

        req.on_failure(einfo)

        req.on_reject.assert_called_with(
            req_logger, req.connection_errors, True)

    def test_on_failure_mixed_acks_on_failure_true_timeout_false(self):
        """Main use case: ack failures (dead letter) but requeue timeouts."""
        job = self.xRequest()
        job.time_start = 1
        self.mytask.acks_late = True
        self.mytask.acks_on_failure = True
        self.mytask.acks_on_timeout = False
        try:
            raise KeyError('foo')
        except KeyError:
            exc_info = ExceptionInfo()
            job.on_failure(exc_info)
        assert job.acknowledged is True

        try:
            raise TimeLimitExceeded()
        except TimeLimitExceeded:
            einfo = ExceptionInfo(internal=True)

        req = self.get_request(self.add.s(2, 2))
        req.task.acks_late = True
        req.task.acks_on_failure = True
        req.task.acks_on_timeout = False
        req.delivery_info['redelivered'] = False
        req.task.backend = Mock()

        req.on_failure(einfo)

        req.on_reject.assert_called_with(
            req_logger, req.connection_errors, True)

    def test_on_failure_backward_compat_old_combined_flag(self):
        """When only old combined flag is set, bind() resolves new flags from it."""
        # Simulate what bind() does: old flag True -> both new flags become True
        self.mytask.acks_late = True
        self.mytask.acks_on_failure_or_timeout = True
        self.mytask.acks_on_failure = True  # as bind() would set
        self.mytask.acks_on_timeout = True  # as bind() would set

        # Regular failure should be acked
        job = self.xRequest()
        job.time_start = 1
        try:
            raise KeyError('foo')
        except KeyError:
            exc_info = ExceptionInfo()
            job.on_failure(exc_info)
        assert job.acknowledged is True

        # Simulate old flag False -> both new flags become False
        self.mytask.acks_on_failure_or_timeout = False
        self.mytask.acks_on_failure = False  # as bind() would set
        self.mytask.acks_on_timeout = False  # as bind() would set

        job = self.xRequest()
        job.time_start = 1
        job._on_reject = Mock()
        try:
            raise KeyError('foo')
        except KeyError:
            exc_info = ExceptionInfo()
            job.on_failure(exc_info)
        assert job.acknowledged is True
        job._on_reject.assert_called_with(req_logger, job.connection_errors,
                                          False)

    def test_on_failure_task_cancelled(self):
        job = self.xRequest()
        job.eventer = Mock()
        job.time_start = 1
        job._already_cancelled = True

        try:
            raise Terminated()
        except Terminated:
            exc_info = ExceptionInfo()

            job.on_failure(exc_info)

        job.on_failure(exc_info)
        assert not job.eventer.send.called

    def test_on_failure_should_terminate(self):
        from celery.worker import state
        original_should_terminate = state.should_terminate
        state.should_terminate = True
        job = self.xRequest()
        job.send_event = Mock(name='send_event')
        job.task.backend = Mock(name='backend')

        try:
            try:
                raise KeyError('foo')
            except KeyError:
                exc_info = ExceptionInfo()
                job.on_failure(exc_info)

            job.send_event.assert_not_called()
            job.task.backend.mark_as_failure.assert_not_called()
        finally:
            state.should_terminate = original_should_terminate

    def test_from_message_invalid_kwargs(self):
        m = self.TaskMessage(self.mytask.name, args=(), kwargs='foo')
        req = Request(m, app=self.app)
        with pytest.raises(InvalidTaskError):
            raise req.execute().exception.exc

    def test_on_hard_timeout_acks_late(self, patching):
        error = patching('celery.worker.request.error')

        job = self.xRequest()
        job.acknowledge = Mock(name='ack')
        job.task.acks_late = True
        job.on_timeout(soft=False, timeout=1337)
        assert 'Hard time limit' in error.call_args[0][0]
        assert self.mytask.backend.get_status(job.id) == states.FAILURE
        job.acknowledge.assert_called_with()

        job = self.xRequest()
        job.acknowledge = Mock(name='ack')
        job.task.acks_late = False
        job.on_timeout(soft=False, timeout=1335)
        job.acknowledge.assert_not_called()

    def test_on_hard_timeout_acks_on_failure_or_timeout(self, patching):
        error = patching('celery.worker.request.error')

        job = self.xRequest()
        job.acknowledge = Mock(name='ack')
        job.reject = Mock(name='reject')
        job.task.acks_late = True
        job.task.acks_on_failure_or_timeout = True
        job.task.acks_on_timeout = True
        job.on_timeout(soft=False, timeout=1337)
        assert 'Hard time limit' in error.call_args[0][0]
        assert self.mytask.backend.get_status(job.id) == states.FAILURE
        job.acknowledge.assert_called_with()

        job = self.xRequest()
        job.acknowledge = Mock(name='ack')
        job.reject = Mock(name='reject')
        job.task.acks_late = True
        job.task.acks_on_failure_or_timeout = False
        job.task.acks_on_timeout = False
        job.on_timeout(soft=False, timeout=1337)
        assert 'Hard time limit' in error.call_args[0][0]
        assert self.mytask.backend.get_status(job.id) == states.PENDING
        job.acknowledge.assert_not_called()
        job.reject.assert_called_with(requeue=True)

        job = self.xRequest()
        job.acknowledge = Mock(name='ack')
        job.reject = Mock(name='reject')
        job.task.acks_late = False
        job.task.acks_on_failure_or_timeout = True
        job.task.acks_on_timeout = True
        job.on_timeout(soft=False, timeout=1335)
        job.acknowledge.assert_not_called()

        # An early-ack message is not requeued, so the failure is stored.
        job = self.xRequest()
        job.reject = Mock(name='reject')
        job.task.acks_late = False
        job.task.acks_on_failure_or_timeout = False
        job.task.acks_on_timeout = False
        job.on_timeout(soft=False, timeout=1335)
        assert self.mytask.backend.get_status(job.id) == states.FAILURE
        job.reject.assert_not_called()

    def test_on_hard_timeout_acks_on_timeout_true(self, patching):
        """on_timeout with acks_on_timeout=True should acknowledge regardless of acks_on_failure."""
        error = patching('celery.worker.request.error')

        job = self.xRequest()
        job.acknowledge = Mock(name='ack')
        job.reject = Mock(name='reject')
        job.task.acks_late = True
        job.task.acks_on_timeout = True
        job.task.acks_on_failure = False
        job.on_timeout(soft=False, timeout=1337)
        assert 'Hard time limit' in error.call_args[0][0]
        job.acknowledge.assert_called_with()
        job.reject.assert_not_called()

    def test_on_hard_timeout_acks_on_timeout_false_requeues(self, patching):
        """on_timeout with acks_on_timeout=False should reject with requeue."""
        error = patching('celery.worker.request.error')

        job = self.xRequest()
        job.acknowledge = Mock(name='ack')
        job.reject = Mock(name='reject')
        job.task.acks_late = True
        job.task.acks_on_timeout = False
        job.task.acks_on_failure = True
        job.on_timeout(soft=False, timeout=1337)
        assert 'Hard time limit' in error.call_args[0][0]
        job.acknowledge.assert_not_called()
        job.reject.assert_called_with(requeue=True)

    def test_on_soft_timeout(self, patching):
        warn = patching('celery.worker.request.warn')

        job = self.xRequest()
        job.acknowledge = Mock(name='ack')
        job.task.acks_late = True
        job.on_timeout(soft=True, timeout=1337)
        assert 'Soft time limit' in warn.call_args[0][0]
        assert self.mytask.backend.get_status(job.id) == states.PENDING
        job.acknowledge.assert_not_called()

        self.mytask.ignore_result = True
        job = self.xRequest()
        job.on_timeout(soft=True, timeout=1336)
        assert self.mytask.backend.get_status(job.id) == states.PENDING

    def test_on_timeout_should_terminate(self, patching):
        from celery.worker import state
        warn = patching('celery.worker.request.warn')
        error = patching('celery.worker.request.error')

        original_should_terminate = state.should_terminate
        try:
            state.should_terminate = True
            job = self.xRequest()
            job.on_timeout(None, None)
            warn.assert_not_called()
            error.assert_not_called()
            assert self.mytask.backend.get_status(job.id) == states.PENDING
        finally:
            state.should_terminate = original_should_terminate

    def test_on_hard_timeout_calls_task_on_failure(self, patching):
        """Hard timeout must invoke task.on_failure so user hooks fire."""
        patching('celery.worker.request.error')

        job = self.xRequest()
        job.task.on_failure = Mock(name='on_failure')
        job.on_timeout(soft=False, timeout=1337)

        job.task.on_failure.assert_called_once()
        call_args = job.task.on_failure.call_args[0]
        exc, task_id = call_args[0], call_args[1]
        assert isinstance(exc, TimeLimitExceeded)
        assert task_id == job.id

    def test_on_hard_timeout_sends_task_failure_signal(self, patching):
        """Hard timeout must send the task_failure signal."""
        patching('celery.worker.request.error')

        handler = Mock(name='signal_handler')
        task_failure.connect(handler)
        try:
            job = self.xRequest()
            job.on_timeout(soft=False, timeout=1337)
        finally:
            task_failure.disconnect(handler)

        handler.assert_called_once()
        kwargs = handler.call_args[1]
        assert isinstance(kwargs['exception'], TimeLimitExceeded)
        assert kwargs['task_id'] == job.id

    def test_on_hard_timeout_sends_task_failed_event(self, patching):
        """Hard timeout must emit a task-failed monitoring event."""
        patching('celery.worker.request.error')

        job = self.xRequest()
        job.send_event = Mock(name='send_event')
        job.on_timeout(soft=False, timeout=1337)

        job.send_event.assert_called_once_with(
            'task-failed',
            exception=ANY,
            traceback=ANY,
        )

    def test_hard_time_limit_failure_not_handled_twice(self, patching):
        """The pool reports a hard time limit by first setting the job
        result, which calls on_failure(), and then calling on_timeout()
        for the same exception: the failure handling (backend store,
        task_failure signal, task-failed event) must run only once.
        """
        patching('celery.worker.request.error')

        handler = Mock(name='signal_handler')
        task_failure.connect(handler)
        original_mark = self.mytask.backend.mark_as_failure
        try:
            job = self.xRequest()
            job.send_event = Mock(name='send_event')
            mark_mock = Mock(name='mark_as_failure')
            job.task.backend.mark_as_failure = mark_mock
            try:
                raise TimeLimitExceeded(30)
            except TimeLimitExceeded:
                job.on_failure(ExceptionInfo())
            job.on_timeout(soft=False, timeout=30)
        finally:
            task_failure.disconnect(handler)
            self.mytask.backend.mark_as_failure = original_mark

        handler.assert_called_once()
        mark_mock.assert_called_once()
        failed_events = [
            c for c in job.send_event.call_args_list
            if c.args[0] == 'task-failed'
        ]
        assert len(failed_events) == 1

    def test_hard_time_limit_after_on_failure_still_calls_task_hooks(self, patching):
        """Task.on_failure and after_return are only called from on_timeout(),
        so they must still run when on_failure() already stored the failure.
        """
        patching('celery.worker.request.error')

        on_failure_mock = Mock(name='on_failure')
        after_return_mock = Mock(name='after_return')

        class TaskWithHooks(self.app.Task):
            name = 'test.task_with_hooks_after_on_failure'

            def run(self):
                pass

            def on_failure(self, exc, task_id, args, kwargs, einfo):
                on_failure_mock(exc, task_id)

            def after_return(self, status, retval, task_id, args, kwargs, einfo):
                after_return_mock(status, retval, task_id)

        self.app.tasks.register(TaskWithHooks())

        job = self.xRequest(name=TaskWithHooks.name)
        job.send_event = Mock(name='send_event')
        mark_mock = Mock(name='mark_as_failure')
        job.task.backend.mark_as_failure = mark_mock
        try:
            raise TimeLimitExceeded(30)
        except TimeLimitExceeded:
            job.on_failure(ExceptionInfo())
        job.on_timeout(soft=False, timeout=30)

        mark_mock.assert_called_once()
        on_failure_mock.assert_called_once()
        assert isinstance(on_failure_mock.call_args[0][0], TimeLimitExceeded)
        after_return_mock.assert_called_once()
        assert after_return_mock.call_args[0][0] == 'FAILURE'

    @pytest.mark.parametrize('pool_calls_on_failure', [True, False])
    def test_hard_time_limit_requeue_runs_no_failure_handling(
            self, patching, pool_calls_on_failure):
        """With acks_late and acks_on_timeout off, a hard time limit
        requeues the message and the task runs again, so nothing is stored
        and no failure hook runs. The prefork pool calls on_failure() and
        then on_timeout(); the gevent pool calls only on_timeout().
        """
        patching('celery.worker.request.error')

        on_failure_mock = Mock(name='on_failure')
        after_return_mock = Mock(name='after_return')

        class RequeuedTask(self.app.Task):
            name = 'test.requeued_on_hard_time_limit'
            acks_late = True
            acks_on_timeout = False

            def run(self):
                pass

            def on_failure(self, exc, task_id, args, kwargs, einfo):
                on_failure_mock(exc, task_id)

            def after_return(self, status, retval, task_id, args, kwargs, einfo):
                after_return_mock(status, retval, task_id)

        self.app.tasks.register(RequeuedTask())

        handler = Mock(name='signal_handler')
        task_failure.connect(handler)
        job = self.xRequest(name=RequeuedTask.name)
        job.send_event = Mock(name='send_event')
        try:
            with patch.object(job.task.backend, 'mark_as_failure') as mark_mock:
                if pool_calls_on_failure:
                    try:
                        raise TimeLimitExceeded(30)
                    except TimeLimitExceeded:
                        job.on_failure(ExceptionInfo())
                job.on_timeout(soft=False, timeout=30)
        finally:
            task_failure.disconnect(handler)

        mark_mock.assert_not_called()
        handler.assert_not_called()
        on_failure_mock.assert_not_called()
        after_return_mock.assert_not_called()
        events = [c.args[0] for c in job.send_event.call_args_list]
        assert events == ['task-rejected']
        job.on_reject.assert_called_once_with(
            req_logger, job.connection_errors, True)

    def test_on_hard_timeout_calls_after_return(self, patching):
        """Hard timeout must invoke task.after_return when overridden."""
        patching('celery.worker.request.error')

        after_return_mock = Mock(name='after_return')

        class TaskWithAfterReturn(self.app.Task):
            name = 'test.task_with_after_return'

            def run(self):
                pass

            def after_return(self, status, retval, task_id, args, kwargs, einfo):
                after_return_mock(status, retval, task_id, args, kwargs, einfo)

        task_instance = TaskWithAfterReturn()
        self.app.tasks.register(task_instance)

        job = self.xRequest(name=TaskWithAfterReturn.name)
        job.on_timeout(soft=False, timeout=1337)

        after_return_mock.assert_called_once()
        call_args = after_return_mock.call_args[0]
        assert call_args[0] == 'FAILURE'
        assert isinstance(call_args[1], TimeLimitExceeded)
        assert call_args[2] == job.id

    def test_on_hard_timeout_clears_synthetic_traceback(self, patching):
        """exc.__traceback__ must be None after on_timeout returns (memory leak fix #8882).

        The synthetic traceback created to build ExceptionInfo captures the
        on_timeout frame, which holds self (the Request object) and all task
        state.  If not cleared this prevents timely garbage-collection under
        frequent hard timeouts.
        """
        patching('celery.worker.request.error')

        captured = {}
        original_mark = self.mytask.backend.mark_as_failure

        def capture_exc(task_id, exc, **kw):
            captured['exc'] = exc
            return original_mark(task_id, exc, **kw)

        with patch.object(self.mytask.backend, 'mark_as_failure', capture_exc):
            job = self.xRequest()
            job.on_timeout(soft=False, timeout=1337)

        assert 'exc' in captured, "mark_as_failure should have been called"
        assert captured['exc'].__traceback__ is None, (
            "exc.__traceback__ must be cleared after on_timeout to prevent "
            "the on_timeout frame (and its locals including self/Request) from "
            "being retained by the traceback reference cycle"
        )
        assert self.app.use_fast_trace_task is False
        setup_worker_optimizations(self.app)
        assert self.app.use_fast_trace_task is True
        tid = uuid()
        message = self.TaskMessage(self.mytask.name, tid, args=[4])
        assert len(message.payload) == 3
        try:
            self.mytask.__trace__ = build_tracer(
                self.mytask.name, self.mytask, self.app.loader, 'test',
                app=self.app,
            )
            failed, res, runtime = fast_trace_task(
                self.mytask.name, tid, message.headers, message.body,
                message.content_type, message.content_encoding)
            assert not failed
            assert res == repr(4 ** 4)
            assert runtime is not None
            assert isinstance(runtime, numbers.Real)
        finally:
            reset_worker_optimizations(self.app)
            assert self.app.use_fast_trace_task is False
        delattr(self.mytask, '__trace__')
        failed, res, runtime = trace_task_ret(
            self.mytask.name, tid, message.headers, message.body,
            message.content_type, message.content_encoding, app=self.app,
        )
        assert not failed
        assert res == repr(4 ** 4)
        assert runtime is not None
        assert isinstance(runtime, numbers.Real)

    def test_trace_task_ret(self):
        self.mytask.__trace__ = build_tracer(
            self.mytask.name, self.mytask, self.app.loader, 'test',
            app=self.app,
        )
        tid = uuid()
        message = self.TaskMessage(self.mytask.name, tid, args=[4])
        _, R, _ = trace_task_ret(
            self.mytask.name, tid, message.headers,
            message.body, message.content_type,
            message.content_encoding, app=self.app,
        )
        assert R == repr(4 ** 4)

    def test_trace_task_ret__no_trace(self):
        try:
            delattr(self.mytask, '__trace__')
        except AttributeError:
            pass
        tid = uuid()
        message = self.TaskMessage(self.mytask.name, tid, args=[4])
        _, R, _ = trace_task_ret(
            self.mytask.name, tid, message.headers,
            message.body, message.content_type,
            message.content_encoding, app=self.app,
        )
        assert R == repr(4 ** 4)

    def test_trace_catches_exception(self):

        @self.app.task(request=None, shared=False)
        def raising():
            raise KeyError('baz')

        with pytest.warns(RuntimeWarning):
            res = trace_task(raising, uuid(), [], {}, app=self.app)[0]
            assert isinstance(res, ExceptionInfo)

    def test_worker_task_trace_handle_retry(self):
        tid = uuid()
        self.mytask.push_request(id=tid)
        try:
            raise ValueError('foo')
        except Exception as exc:
            try:
                raise Retry(str(exc), exc=exc)
            except Retry as exc:
                w = TraceInfo(states.RETRY, exc)
                w.handle_retry(
                    self.mytask, self.mytask.request, store_errors=False,
                )
                assert self.mytask.backend.get_status(tid) == states.PENDING
                w.handle_retry(
                    self.mytask, self.mytask.request, store_errors=True,
                )
                assert self.mytask.backend.get_status(tid) == states.RETRY
        finally:
            self.mytask.pop_request()

    def test_worker_task_trace_handle_failure(self):
        tid = uuid()
        self.mytask.push_request()
        try:
            self.mytask.request.id = tid
            try:
                raise ValueError('foo')
            except Exception as exc:
                w = TraceInfo(states.FAILURE, exc)
                w.handle_failure(
                    self.mytask, self.mytask.request, store_errors=False,
                )
                assert self.mytask.backend.get_status(tid) == states.PENDING
                w.handle_failure(
                    self.mytask, self.mytask.request, store_errors=True,
                )
                assert self.mytask.backend.get_status(tid) == states.FAILURE
        finally:
            self.mytask.pop_request()

    def test_from_message(self):
        us = 'æØåveéðƒeæ'
        tid = uuid()
        m = self.TaskMessage(
            self.mytask.name, tid, args=[2], kwargs={us: 'bar'},
        )
        job = Request(m, app=self.app)
        assert isinstance(job, Request)
        assert job.name == self.mytask.name
        assert job.id == tid
        assert job.message is m

    def test_from_message_empty_args(self):
        tid = uuid()
        m = self.TaskMessage(self.mytask.name, tid, args=[], kwargs={})
        job = Request(m, app=self.app)
        assert isinstance(job, Request)

    def test_from_message_missing_required_fields(self):
        m = self.TaskMessage(self.mytask.name)
        m.headers.clear()
        with pytest.raises(KeyError):
            Request(m, app=self.app)

    def test_from_message_nonexistant_task(self):
        m = self.TaskMessage(
            'cu.mytask.doesnotexist',
            args=[2], kwargs={'æØåveéðƒeæ': 'bar'},
        )
        with pytest.raises(KeyError):
            Request(m, app=self.app)

    def test_execute(self):
        tid = uuid()
        job = self.xRequest(id=tid, args=[4], kwargs={})
        assert job.execute() == 256
        meta = self.mytask.backend.get_task_meta(tid)
        assert meta['status'] == states.SUCCESS
        assert meta['result'] == 256

    def test_execute_backend_error_acks_late(self):
        """direct call to execute should reject task in case of internal failure."""
        tid = uuid()
        self.mytask.acks_late = True
        job = self.xRequest(id=tid, args=[4], kwargs={})
        job._on_reject = Mock()
        job._on_ack = Mock()
        self.mytask.backend = BaseDictBackend(app=self.app)
        self.mytask.backend.mark_as_done = Mock()
        self.mytask.backend.mark_as_done.side_effect = Exception()
        self.mytask.backend.mark_as_failure = Mock()
        self.mytask.backend.mark_as_failure.side_effect = Exception()

        job.execute()

        assert job.acknowledged
        job._on_reject.assert_called_once()
        job._on_ack.assert_not_called()

    def test_execute_success_no_kwargs(self):

        @self.app.task  # traverses coverage for decorator without parens
        def mytask_no_kwargs(i):
            return i ** i

        tid = uuid()
        job = self.xRequest(
            name=mytask_no_kwargs.name,
            id=tid,
            args=[4],
            kwargs={},
        )
        assert job.execute() == 256
        meta = mytask_no_kwargs.backend.get_task_meta(tid)
        assert meta['result'] == 256
        assert meta['status'] == states.SUCCESS

    def test_execute_ack(self):
        scratch = {'ACK': False}

        def on_ack(*args, **kwargs):
            scratch['ACK'] = True

        tid = uuid()
        job = self.xRequest(id=tid, args=[4], on_ack=on_ack)
        assert job.execute() == 256
        meta = self.mytask.backend.get_task_meta(tid)
        assert scratch['ACK']
        assert meta['result'] == 256
        assert meta['status'] == states.SUCCESS

    def test_execute_fail(self):
        tid = uuid()
        job = self.xRequest(
            name=self.mytask_raising.name,
            id=tid,
            args=[4],
            kwargs={},
        )
        assert isinstance(job.execute(), ExceptionInfo)
        assert self.mytask_raising.backend.serializer == 'pickle'
        meta = self.mytask_raising.backend.get_task_meta(tid)
        assert meta['status'] == states.FAILURE
        assert isinstance(meta['result'], KeyError)

    def test_execute_using_pool(self):
        tid = uuid()
        job = self.xRequest(id=tid, args=[4])
        p = Mock()
        job.execute_using_pool(p)
        p.apply_async.assert_called_once()
        trace = p.apply_async.call_args[0][0]
        assert trace == trace_task_ret
        args = p.apply_async.call_args[1]['args']
        assert args[0] == self.mytask.name
        assert args[1] == tid
        assert args[2] == job.request_dict
        assert args[3] == job.message.body

    @pytest.mark.parametrize('timeout,soft_timeout', [(8, None), (None, 5), (8, 5)])
    def test_execute_using_pool_sends_the_pool_time_limits(self, timeout, soft_timeout):
        # The worker's --time-limit and --soft-time-limit, which the pool
        # gives a task without one: the tracer needs them to stop waiting
        # for the result backend before the limit.
        job = self.xRequest(id=uuid(), args=[4])
        p = Mock()
        p._pool = SimpleNamespace(timeout=timeout, soft_timeout=soft_timeout)
        job.execute_using_pool(p)
        request = p.apply_async.call_args[1]['args'][2]
        assert request['_time_limits'] == (timeout, soft_timeout)
        # They travel on a copy: in the request itself they would be a
        # custom header, which a retry publishes.
        assert '_time_limits' not in job.request_dict
        assert Context(job.request_dict).headers is None

    def test_execute_using_pool_sends_the_time_limit_of_a_gevent_pool(self):
        job = self.xRequest(id=uuid(), args=[4])
        p = Mock()
        p._pool = object()
        p.timeout = 8
        job.execute_using_pool(p)
        assert p.apply_async.call_args[1]['args'][2]['_time_limits'] == (8, None)

    def test_execute_using_pool_sends_the_limits_of_the_task_first(self):
        job = self.xRequest(id=uuid(), args=[4])
        job.time_limits = (10, None)
        p = Mock()
        p._pool = SimpleNamespace(timeout=8, soft_timeout=5)
        job.execute_using_pool(p)
        assert p.apply_async.call_args[1]['args'][2]['_time_limits'] == (10, 5)

    def test_execute_using_pool_without_time_limits(self):
        job = self.xRequest(id=uuid(), args=[4])
        p = Mock()
        p._pool = SimpleNamespace(timeout=None, soft_timeout=None)
        p.timeout = None
        job.execute_using_pool(p)
        assert p.apply_async.call_args[1]['args'][2] is job.request_dict

    def test_execute_using_pool_sends_no_limit_a_pool_does_not_enforce(self):
        # The threads, solo and eventlet pools enforce no time limit, and
        # gevent enforces no soft one.
        job = self.xRequest(id=uuid(), args=[4])
        job.time_limits = (10, 5)
        p = SimpleNamespace(apply_async=Mock(), _pool=object())
        job.execute_using_pool(p)
        assert p.apply_async.call_args[1]['args'][2] is job.request_dict
        p.timeout = None
        job.execute_using_pool(p)
        assert p.apply_async.call_args[1]['args'][2]['_time_limits'] == (10, None)

    def test_execute_using_pool_drops_time_limits_from_the_message(self):
        # Only this worker says which limits it enforces.
        job = self.xRequest(id=uuid(), args=[4])
        job.request_dict['_time_limits'] = (1, 1)
        p = Mock()
        job.execute_using_pool(p)
        assert '_time_limits' not in p.apply_async.call_args[1]['args'][2]

    def test_execute_using_pool_fast_trace_task(self):
        self.app.use_fast_trace_task = True
        tid = uuid()
        job = self.xRequest(id=tid, args=[4])
        p = Mock()
        job.execute_using_pool(p)
        p.apply_async.assert_called_once()
        trace = p.apply_async.call_args[0][0]
        assert trace == fast_trace_task
        args = p.apply_async.call_args[1]['args']
        assert args[0] == self.mytask.name
        assert args[1] == tid
        assert args[2] == job.request_dict
        assert args[3] == job.message.body

    def _test_on_failure(self, exception, **kwargs):
        tid = uuid()
        job = self.xRequest(id=tid, args=[4])
        job.send_event = Mock(name='send_event')
        job.task.backend.mark_as_failure = Mock(name='mark_as_failure')
        try:
            raise exception
        except type(exception):
            exc_info = ExceptionInfo()
            job.on_failure(exc_info, **kwargs)
            job.send_event.assert_called()
        return job

    def test_on_failure(self):
        self._test_on_failure(Exception('Inside unit tests'))

    def test_on_failure__unicode_exception(self):
        self._test_on_failure(Exception('Бобры атакуют'))

    def test_on_failure__utf8_exception(self):
        self._test_on_failure(Exception(
            from_utf8('Бобры атакуют')))

    def test_on_failure__WorkerLostError(self):
        exc = WorkerLostError()
        job = self._test_on_failure(exc)
        job.task.backend.mark_as_failure.assert_called_with(
            job.id, exc, request=job._context, store_result=True,
        )

    def test_on_failure__return_ok(self):
        self._test_on_failure(KeyError(), return_ok=True)

    def test_reject(self):
        job = self.xRequest(id=uuid())
        job.on_reject = Mock(name='on_reject')
        job.reject(requeue=True)
        job.on_reject.assert_called_with(
            req_logger, job.connection_errors, True,
        )
        assert job.acknowledged
        job.on_reject.reset_mock()
        job.reject(requeue=True)
        job.on_reject.assert_not_called()

    def test_group(self):
        gid = uuid()
        job = self.xRequest(id=uuid(), group=gid)
        assert job.group == gid

    def test_group_index(self):
        group_index = 42
        job = self.xRequest(id=uuid(), group_index=group_index)
        assert job.group_index == group_index

    # Tests for the blocking issue in PR #10752.
    # These tests verify that `_success_was_stored` uses a bounded retry so
    # that a down backend cannot block the worker's main process, and that
    # the `task-succeeded` event block bypasses `_ensure_retryable` via
    # `_get_task_meta_for`.
    def _setup_blocking_backend(self, req):
        """Configure req.task.backend to raise ConnectionError on every read.

        Returns (read_calls, sleep_calls) so the test can assert on retries.
        """
        backend = req.task.backend
        backend.always_retry = True
        backend.max_retries = 3
        backend.base_sleep_between_retries_ms = 50
        backend.max_sleep_between_retries_ms = 50
        backend.url = 'cache+memory://'
        backend._cache.clear()

        read_calls = []
        sleep_calls = []

        def failing_meta(task_id):
            read_calls.append(task_id)
            raise ConnectionError("backend down")

        backend._get_task_meta_for = failing_meta
        backend._sleep = lambda amount: sleep_calls.append(amount)
        backend.exception_safe_to_retry = lambda exc: True
        backend.on_backend_retryable_error = lambda exc: None
        return read_calls, sleep_calls

    def test_repro_10957_event_block_does_not_retry_on_backend_down(self):
        """
        The `task-succeeded` event block must not go through `_ensure_retryable`.
        Expected: 0 retries.
        """
        req = self.get_request(self.add.s(2, 2))
        req._ignore_result = False

        backend = req.task.backend
        backend.always_retry = True
        backend.max_retries = 3
        backend.base_sleep_between_retries_ms = 50
        backend.max_sleep_between_retries_ms = 50
        backend.url = 'cache+memory://'
        backend._cache.clear()

        sleep_calls = []

        def failing_meta(task_id):
            raise ConnectionError("backend down")

        backend._get_task_meta_for = failing_meta
        backend._sleep = lambda amount: sleep_calls.append(amount)
        backend.exception_safe_to_retry = lambda exc: True
        backend.on_backend_retryable_error = lambda exc: None

        try:
            raise WorkerLostError()
        except WorkerLostError:
            einfo = ExceptionInfo()

        # Force `_success_was_stored` to return True so we enter the event block.
        with patch.object(req, '_success_was_stored', return_value={'status': states.SUCCESS, 'result': '42'}):
            req.on_failure(einfo, send_failed_event=False)

        assert len(sleep_calls) == 0, (
            f"Expected 0 retries in event block, got {len(sleep_calls)} sleeps."
        )

    def test_repro_10957_requeue_with_failing_backend(self):
        """
        With acks_late and reject_on_worker_lost, on_failure should requeue
        the task without blocking on the backend write, using a bounded retry.
        """
        try:
            raise WorkerLostError()
        except WorkerLostError:
            einfo = ExceptionInfo(internal=True)

        req = self.get_request(self.add.s(2, 2))
        req.task.acks_late = True
        req.task.reject_on_worker_lost = True

        backend = req.task.backend
        backend.always_retry = True
        backend.max_retries = float('inf')  # Default
        backend.exception_safe_to_retry = lambda exc: True
        backend.on_backend_retryable_error = lambda exc: None

        backend._get_task_meta_for = Mock(side_effect=ConnectionError("backend down"))
        backend._store_result = Mock(side_effect=ConnectionError("backend down"))

        sleep_calls = [0]

        def counting_sleep(amount):
            sleep_calls[0] += 1
            if sleep_calls[0] >= 10:
                raise RuntimeError("Stop retrying!")

        backend._sleep = counting_sleep

        req.on_failure(einfo)

        req.on_reject.assert_called_with(req_logger, req.connection_errors, True)
        backend._store_result.assert_not_called()
        # On main: reaches 10. On this branch: stops at 3.
        assert sleep_calls[0] <= 3

    def test_repro_10957_does_not_hang_on_inf_retries(self):
        """
        On main, _success_was_stored uses get_state() -> _ensure_retryable
        with max_retries=inf, so it retries until _sleep raises (10 times).
        On this branch, the retry is bounded to 3, so it returns False fast.
        """
        req = self.get_request(self.add.s(2, 2))
        req._ignore_result = False

        backend = req.task.backend
        backend.always_retry = True
        backend.max_retries = float('inf')
        backend.exception_safe_to_retry = lambda exc: True
        backend.on_backend_retryable_error = lambda exc: None

        backend._get_task_meta_for = Mock(side_effect=ConnectionError("backend down"))

        sleep_calls = [0]

        def counting_sleep(amount):
            sleep_calls[0] += 1
            if sleep_calls[0] >= 10:
                raise RuntimeError("Stop retrying!")

        backend._sleep = counting_sleep

        result = req._success_was_stored()
        assert result is False
        # On main: reaches 10 (RuntimeError). On this branch: stops at 3.
        assert sleep_calls[0] <= 3

    def test_success_was_stored_keeps_a_lower_max_retries(self):
        req = self.get_request(self.add.s(2, 2))
        backend = req.task.backend
        backend.always_retry = True
        backend.max_retries = 1
        backend.exception_safe_to_retry = lambda exc: True
        backend.on_backend_retryable_error = lambda exc: None
        backend._get_task_meta_for = Mock(side_effect=ConnectionError("backend down"))
        backend._sleep = Mock()

        assert req._success_was_stored() is False
        assert backend._sleep.call_count == 1

    def test_on_failure_reads_the_backend_only_when_the_worker_is_lost(self):
        req = self.get_request(self.add.s(2, 2))
        req._success_was_stored = Mock(return_value=False)
        try:
            raise KeyError('boom')
        except KeyError:
            einfo = ExceptionInfo()

        req.on_failure(einfo)

        req._success_was_stored.assert_not_called()


def _worker_lost():
    try:
        raise WorkerLostError('Worker exited prematurely: signal 9 (SIGKILL).')
    except WorkerLostError:
        return ExceptionInfo()


class ChildLost(BaseException):
    """The pool process died here: nothing after this point runs."""


class test_callbacks_marker(RequestCase):
    """#10954: a pool process lost after it sent the task's link."""

    @pytest.fixture(autouse=True)
    def marker_dir(self, tmp_path):
        _set_callbacks_marker_dir(str(tmp_path))
        yield str(tmp_path)
        _set_callbacks_marker_dir(None)

    def _tasks(self):
        errbacks = []

        @self.app.task(shared=False)
        def report_failure(request, exc, traceback):
            errbacks.append(type(exc).__name__)

        @self.app.task(shared=False)
        def announce(result):
            return result

        return announce, report_failure, errbacks

    def _trace(self, job, **request):
        # What the pool process gets: headers plus the embedded callbacks
        # and errbacks, as in Request.execute().
        tracer = build_tracer(self.mytask.name, self.mytask, app=self.app, eager=False)
        child_request = dict(job._request_dict, **(job._payload[2] or {}), **request)
        return tracer(job.id, job.args, job.kwargs, child_request)

    def _write_marker(self, job, result=42):
        _write_callbacks_marker(self.mytask.backend, job.id, result, job._context)

    def _run_crash(self, crash_at):
        announce, report_failure, errbacks = self._tasks()
        published, ops, dead = [], [], []
        job = self.xRequest(callbacks=[announce.s()], errbacks=[report_failure.s()])
        backend = self.mytask.backend

        def on_publish(sender=None, **_):
            if sender == announce.name:
                published.append(sender)

        def wrap(name):
            real = getattr(backend, name)

            def call(*args, **kwargs):
                if published:
                    if dead or len(ops) == crash_at:
                        dead.append(name)
                        raise ChildLost(name)
                    ops.append(name)
                return real(*args, **kwargs)
            return call

        after_task_publish.connect(on_publish, weak=False)
        try:
            with patch.multiple(backend, get=wrap('get'), set=wrap('set'),
                                delete=wrap('delete'), mget=wrap('mget')):
                try:
                    self._trace(job)
                except ChildLost:
                    pass
        finally:
            after_task_publish.disconnect(on_publish)
        if not dead:
            return None, ops
        job.on_failure(_worker_lost())
        return {'link': len(published), 'errback': len(errbacks),
                'state': backend.get_status(job.id)}, ops

    @pytest.mark.parametrize('crash_at', range(2))
    def test_link_and_errback_never_both(self, crash_at):
        # Lose the pool process at each backend call after the link is sent.
        outcome, ops = self._run_crash(crash_at)
        if outcome is None:
            pytest.skip(f'no backend call #{crash_at} after the publish ({ops})')
        assert outcome == {'link': 1, 'errback': 0, 'state': states.SUCCESS}, ops

    def test_promote_stores_success_and_skips_errbacks(self, marker_dir):
        _, report_failure, errbacks = self._tasks()
        job = self.xRequest(errbacks=[report_failure.s()])
        self._write_marker(job)
        job.on_failure(_worker_lost())
        assert self.mytask.backend.get_status(job.id) == states.SUCCESS
        assert self.mytask.backend.get_result(job.id) == 42
        assert errbacks == []
        assert os.listdir(marker_dir) == []

    def test_promote_acks_late_message(self):
        self.mytask.acks_late = True
        job = self.xRequest()
        self._write_marker(job)
        job.on_failure(_worker_lost())
        job.on_ack.assert_called_once()
        job.on_reject.assert_not_called()

    def test_promote_acks_late_with_reject_on_worker_lost(self):
        # The link is out: requeueing would run the task and the link again.
        self.mytask.acks_late = True
        self.mytask.reject_on_worker_lost = True
        job = self.xRequest()
        self._write_marker(job)
        job.on_failure(_worker_lost())
        job.on_ack.assert_called_once()
        job.on_reject.assert_not_called()

    def test_promote_sends_task_succeeded(self):
        job = self.xRequest()
        self._write_marker(job)
        with patch.object(job, 'send_event') as send_event:
            job.on_failure(_worker_lost())
        assert [c.args[0] for c in send_event.call_args_list] == ['task-succeeded']

    def test_promote_restores_children_from_marker(self):
        announce, _, _ = self._tasks()
        job = self.xRequest(callbacks=[announce.s()])
        backend = self.mytask.backend
        # The pool process writes the marker with the link's result, then
        # dies before mark_as_done().
        with patch.object(backend, 'mark_as_done', side_effect=ChildLost):
            with pytest.raises(ChildLost):
                self._trace(job)
        fresh = self.xRequest(id=job.id, callbacks=[announce.s()])
        fresh.on_failure(_worker_lost())
        assert backend.get_status(job.id) == states.SUCCESS
        assert len(self.app.AsyncResult(job.id).children) == 1

    def test_promote_makes_no_backend_read(self):
        # Only _success_was_stored() reads the backend from on_failure(),
        # with its bounded retry (#10957).
        job = self.xRequest()
        self._write_marker(job)
        backend = self.mytask.backend
        with patch.object(backend, '_get_task_meta_for',
                          wraps=backend._get_task_meta_for) as read, \
                patch.object(backend, '_ensure_retryable',
                             wraps=backend._ensure_retryable) as retryable:
            job.on_failure(_worker_lost())
        assert read.call_count == 2  # _success_was_stored() and the SUCCESS write
        assert retryable.call_args_list[0].kwargs['max_retries'] == 3

    def test_promote_store_error_still_skips_errbacks(self):
        _, report_failure, errbacks = self._tasks()
        job = self.xRequest(errbacks=[report_failure.s()])
        self._write_marker(job)
        with patch.object(self.mytask.backend, 'mark_as_done',
                          side_effect=ConnectionError('backend gone')):
            job.on_failure(_worker_lost())
        assert errbacks == []

    def test_no_marker_records_failure(self):
        _, report_failure, errbacks = self._tasks()
        job = self.xRequest(errbacks=[report_failure.s()])
        job.on_failure(_worker_lost())
        assert self.mytask.backend.get_status(job.id) == states.FAILURE
        assert errbacks == ['WorkerLostError']

    def test_unreadable_marker_records_failure(self, marker_dir):
        _, report_failure, errbacks = self._tasks()
        job = self.xRequest(errbacks=[report_failure.s()])
        self._write_marker(job)
        (path,) = os.listdir(marker_dir)
        with open(os.path.join(marker_dir, path), 'wb') as fh:
            fh.write(b'not a payload')
        job.on_failure(_worker_lost())
        assert self.mytask.backend.get_status(job.id) == states.FAILURE
        assert os.listdir(marker_dir) == []

    def test_success_already_stored_removes_marker(self, marker_dir):
        # Lost after mark_as_done() but before the marker was removed.
        job = self.xRequest()
        self._write_marker(job)
        self.mytask.backend.mark_as_done(job.id, 42)
        with patch.object(self.mytask.backend, 'mark_as_done') as mark_as_done:
            job.on_failure(_worker_lost())
        mark_as_done.assert_not_called()
        assert os.listdir(marker_dir) == []

    def test_other_failures_ignore_marker(self):
        job = self.xRequest()
        self._write_marker(job)
        try:
            raise KeyError('boom')
        except KeyError:
            job.on_failure(ExceptionInfo())
        assert self.mytask.backend.get_status(job.id) == states.FAILURE

    def test_hard_time_limit_after_callbacks_stores_success(self, marker_dir):
        # A hard time limit kills the pool process too. The pool calls
        # on_failure() and then on_timeout() for it.
        _, report_failure, errbacks = self._tasks()
        job = self.xRequest(errbacks=[report_failure.s()])
        self._write_marker(job)
        try:
            raise TimeLimitExceeded(2)
        except TimeLimitExceeded:
            job.on_failure(ExceptionInfo())
        job.on_timeout(soft=False, timeout=2)
        assert self.mytask.backend.get_status(job.id) == states.SUCCESS
        assert self.mytask.backend.get_result(job.id) == 42
        assert errbacks == []
        assert os.listdir(marker_dir) == []


class test_create_request_class(RequestCase):

    def setup_method(self):
        self.task = Mock(name='task')
        self.pool = Mock(name='pool')
        self.eventer = Mock(name='eventer')
        super().setup_method()

    def create_request_cls(self, **kwargs):
        return create_request_cls(
            Request, self.task, self.pool, 'foo', self.eventer, app=self.app,
            **kwargs
        )

    def zRequest(self, Request=None, revoked_tasks=None, ref=None, **kwargs):
        return self.xRequest(
            Request=Request or self.create_request_cls(
                ref=ref,
                revoked_tasks=revoked_tasks,
            ),
            **kwargs)

    def test_on_success(self):
        self.zRequest(id=uuid()).on_success((False, 'hey', 3.1222))

    def test_on_success__SystemExit(self,
                                    errors=(SystemExit, KeyboardInterrupt)):
        for exc in errors:
            einfo = None
            try:
                raise exc()
            except exc:
                einfo = ExceptionInfo()
            with pytest.raises(exc):
                self.zRequest(id=uuid()).on_success((True, einfo, 1.0))

    def test_on_success__calls_failure(self):
        job = self.zRequest(id=uuid())
        einfo = Mock(name='einfo')
        job.on_failure = Mock(name='on_failure')
        job.on_success((True, einfo, 1.0))
        job.on_failure.assert_called_with(einfo, return_ok=True)

    def test_on_success__propagates_MemoryError(self):
        self.task.acks_late = True
        self.mytask.acks_late = True
        einfo = None
        try:
            raise MemoryError('out of memory')
        except MemoryError:
            einfo = ExceptionInfo(internal=True)
        assert einfo is not None

        with pytest.raises(MemoryError, match='Process got: out of memory'):
            self.zRequest(id=uuid()).on_success((True, einfo, 1.0))

    def test_on_success__acks_late_enabled(self):
        self.task.acks_late = True
        job = self.zRequest(id=uuid())
        job.acknowledge = Mock(name='ack')
        job.on_success((False, 'foo', 1.0))
        job.acknowledge.assert_called_with()

    def test_on_success__acks_late_disabled(self):
        self.task.acks_late = False
        job = self.zRequest(id=uuid())
        job.acknowledge = Mock(name='ack')
        job.on_success((False, 'foo', 1.0))
        job.acknowledge.assert_not_called()

    def test_on_success__no_events(self):
        self.eventer = None
        job = self.zRequest(id=uuid())
        job.send_event = Mock(name='send_event')
        job.on_success((False, 'foo', 1.0))
        job.send_event.assert_not_called()

    def test_on_success__with_events(self):
        job = self.zRequest(id=uuid())
        job.send_event = Mock(name='send_event')
        job.on_success((False, 'foo', 1.0))
        job.send_event.assert_called_with(
            'task-succeeded', result='foo', runtime=1.0,
        )

    def test_execute_using_pool_sends_the_pool_time_limits(self):
        self.pool._pool = SimpleNamespace(timeout=8, soft_timeout=5)
        job = self.zRequest(id=uuid(), revoked_tasks=set(),
                            ref=Mock(name='weakref.ref'))
        job.execute_using_pool(self.pool)
        request = self.pool.apply_async.call_args[1]['args'][2]
        assert request['_time_limits'] == (8, 5)
        assert '_time_limits' not in job.request_dict

    def test_execute_using_pool__revoked(self):
        tid = uuid()
        job = self.zRequest(id=tid, revoked_tasks={tid})
        job.revoked = Mock()
        job.revoked.return_value = True
        with pytest.raises(TaskRevokedError):
            job.execute_using_pool(self.pool)

    def test_execute_using_pool__expired(self):
        tid = uuid()
        job = self.zRequest(id=tid, revoked_tasks=set())
        job.expires = 1232133
        job.revoked = Mock()
        job.revoked.return_value = True
        with pytest.raises(TaskRevokedError):
            job.execute_using_pool(self.pool)

    def test_execute_using_pool(self):
        weakref_ref = Mock(name='weakref.ref')
        job = self.zRequest(id=uuid(), revoked_tasks=set(), ref=weakref_ref)
        job.execute_using_pool(self.pool)
        self.pool.apply_async.assert_called_with(
            trace_task_ret,
            args=(job.type, job.id, job.request_dict, job.body,
                  job.content_type, job.content_encoding),
            accept_callback=job.on_accepted,
            timeout_callback=job.on_timeout,
            callback=job.on_success,
            error_callback=job.on_failure,
            soft_timeout=self.task.soft_time_limit,
            timeout=self.task.time_limit,
            correlation_id=job.id,
        )
        assert job._apply_result
        weakref_ref.assert_called_with(self.pool.apply_async())
        assert job._apply_result is weakref_ref()

    def test_execute_using_pool_with_use_fast_trace_task(self):
        self.app.use_fast_trace_task = True
        weakref_ref = Mock(name='weakref.ref')
        job = self.zRequest(id=uuid(), revoked_tasks=set(), ref=weakref_ref)
        job.execute_using_pool(self.pool)
        self.pool.apply_async.assert_called_with(
            fast_trace_task,
            args=(job.type, job.id, job.request_dict, job.body,
                  job.content_type, job.content_encoding),
            accept_callback=job.on_accepted,
            timeout_callback=job.on_timeout,
            callback=job.on_success,
            error_callback=job.on_failure,
            soft_timeout=self.task.soft_time_limit,
            timeout=self.task.time_limit,
            correlation_id=job.id,
        )
        assert job._apply_result
        weakref_ref.assert_called_with(self.pool.apply_async())
        assert job._apply_result is weakref_ref()

    def test_execute_using_pool_with_none_timelimit_header(self):
        weakref_ref = Mock(name='weakref.ref')
        job = self.zRequest(id=uuid(),
                            revoked_tasks=set(),
                            ref=weakref_ref,
                            headers={'timelimit': None})
        job.execute_using_pool(self.pool)
        self.pool.apply_async.assert_called_with(
            trace_task_ret,
            args=(job.type, job.id, job.request_dict, job.body,
                  job.content_type, job.content_encoding),
            accept_callback=job.on_accepted,
            timeout_callback=job.on_timeout,
            callback=job.on_success,
            error_callback=job.on_failure,
            soft_timeout=self.task.soft_time_limit,
            timeout=self.task.time_limit,
            correlation_id=job.id,
        )
        assert job._apply_result
        weakref_ref.assert_called_with(self.pool.apply_async())
        assert job._apply_result is weakref_ref()

    def test_execute_using_pool__defaults_of_hybrid_to_proto2(self):
        weakref_ref = Mock(name='weakref.ref')
        headers = strategy.hybrid_to_proto2(Mock(headers=None), {'id': uuid(),
                                                                 'task': self.mytask.name})[
            1]
        job = self.zRequest(revoked_tasks=set(), ref=weakref_ref, **headers)
        job.execute_using_pool(self.pool)
        assert job._apply_result
        weakref_ref.assert_called_with(self.pool.apply_async())
        assert job._apply_result is weakref_ref()

    def test_execute_using_pool__non_signal_safe_accept_callback_revoked(self):
        from celery.concurrency.base import apply_target

        self.pool.signal_safe = False
        job = self.zRequest(
            id=uuid(), revoked_tasks=set(), ref=Mock(name='weakref.ref'),
        )
        job.execute_using_pool(self.pool)
        accept_callback = self.pool.apply_async.call_args[1]['accept_callback']
        assert accept_callback is not job.on_accepted

        target = Mock(name='target')
        callback = Mock(name='callback')
        revoked.add(job.id)
        try:
            apply_target(target, accept_callback=accept_callback, callback=callback)
        finally:
            revoked.discard(job.id)

        target.assert_not_called()
        callback.assert_not_called()
        assert job._already_revoked is True
        assert job.acknowledged is True
        assert job.time_start is None
        assert job.task.backend.get_status(job.id) == states.REVOKED

    def test_execute_using_pool__non_signal_safe_accept_callback_runs(self):
        from celery.concurrency.base import apply_target

        self.pool.signal_safe = False
        job = self.zRequest(
            id=uuid(), revoked_tasks=set(), ref=Mock(name='weakref.ref'),
        )
        job.execute_using_pool(self.pool)
        accept_callback = self.pool.apply_async.call_args[1]['accept_callback']

        target = Mock(name='target', return_value=(False, 'ok', 0.01))
        callback = Mock(name='callback')
        apply_target(target, accept_callback=accept_callback, callback=callback)

        target.assert_called_once_with()
        callback.assert_called_once_with((False, 'ok', 0.01))
        assert job._already_revoked is False
        assert job.time_start is not None

    def test_execute_using_pool__base_request_checks_again(self):
        # Request.execute_using_pool() has its own copy of the call.
        self.pool.signal_safe = False
        job = self.xRequest(id=uuid())
        job.execute_using_pool(self.pool)
        accept_callback = self.pool.apply_async.call_args[1]['accept_callback']

        revoked.add(job.id)
        try:
            with pytest.raises(TaskRevokedError):
                accept_callback(1, 1.0)
        finally:
            revoked.discard(job.id)
        assert job.time_start is None

    def test_execute_using_pool__pool_without_signal_safe_is_left_alone(self):
        del self.pool.signal_safe
        job = self.zRequest(
            id=uuid(), revoked_tasks=set(), ref=Mock(name='weakref.ref'),
        )
        job.execute_using_pool(self.pool)
        accept_callback = self.pool.apply_async.call_args[1]['accept_callback']
        assert accept_callback == job.on_accepted

    def test_execute_using_pool__terminated_while_waiting(self):
        # revoke(terminate=True) on a task that waits in a pool that cannot
        # kill a job: the task is skipped, announced once and not left active.
        from celery.worker import state as worker_state

        self.pool.signal_safe = False
        self.pool.terminate_job.side_effect = NotImplementedError()
        job = self.xRequest(id=uuid())
        job.execute_using_pool(self.pool)
        accept_callback = self.pool.apply_async.call_args[1]['accept_callback']

        revoked.add(job.id)
        try:
            job.terminate(self.pool, signal='TERM')
            with self.assert_signal_called(
                    task_revoked, sender=job.task, request=job._context,
                    terminated=False, signum=None, expired=False):
                with pytest.raises(TaskRevokedError):
                    accept_callback(1, 1.0)
            assert job.time_start is None
            assert job not in worker_state.active_requests
            self.pool.terminate_job.assert_not_called()
        finally:
            revoked.discard(job.id)
            worker_state.active_requests.discard(job)
