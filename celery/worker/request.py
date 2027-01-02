"""Task request.

This module defines the :class:`Request` class, that specifies
how tasks are executed.
"""
import logging
import sys
from datetime import datetime
from time import monotonic, time
from weakref import ref

from billiard.common import TERM_SIGNAME, human_status
from billiard.einfo import ExceptionInfo, ExceptionWithTraceback
from kombu.utils.encoding import safe_repr, safe_str
from kombu.utils.objects import cached_property

from celery import current_app, signals, states
from celery.app.task import Context
from celery.app.trace import _pop_callbacks_marker, fast_trace_task, task_has_custom, trace_task, trace_task_ret
from celery.concurrency.base import BasePool
from celery.exceptions import (BackendGetMetaError, Ignore, InvalidTaskError, Reject, Replaced, Retry,
                               TaskRevokedError, Terminated, TimeLimitExceeded, WorkerLostError)
from celery.platforms import signals as _signals
from celery.result import result_from_tuple
from celery.utils.functional import maybe, maybe_list, noop
from celery.utils.log import get_logger
from celery.utils.nodenames import gethostname
from celery.utils.saferepr import saferepr
from celery.utils.serialization import get_pickled_exception
from celery.utils.time import maybe_iso8601, maybe_make_aware, timezone

from . import state

__all__ = ('Request',)

# pylint: disable=redefined-outer-name
# We cache globals and attribute lookups, so disable this warning.

IS_PYPY = hasattr(sys, 'pypy_version_info')

logger = get_logger(__name__)
debug, info, warn, error = (logger.debug, logger.info,
                            logger.warning, logger.error)
_does_info = False
_does_debug = False


def __optimize__():
    # this is also called by celery.app.trace.setup_worker_optimizations
    global _does_debug
    global _does_info
    _does_debug = logger.isEnabledFor(logging.DEBUG)
    _does_info = logger.isEnabledFor(logging.INFO)


__optimize__()

# Localize
tz_or_local = timezone.tz_or_local
send_revoked = signals.task_revoked.send
send_retry = signals.task_retry.send

task_accepted = state.task_accepted
task_ready = state.task_ready
revoked_tasks = state.revoked
revoked_stamps = state.revoked_stamps


class Request:
    """A request for task execution."""

    acknowledged = False
    time_start = None
    worker_pid = None
    time_limits = (None, None)
    _already_revoked = False
    _already_cancelled = False
    _time_limit_failure_handled = False
    _callbacks_sent_promoted = False
    _terminate_on_ack = None
    _apply_result = None
    _tzlocal = None

    #: Weak reference to the timer entry for this request's pending
    #: ETA/countdown callback, set by
    #: :mod:`celery.worker.strategy` when the request is scheduled so that
    #: :meth:`celery.worker.consumer.Consumer.on_close` can cancel it on
    #: connection loss.  It must be a weak reference: the entry's args hold
    #: this request, so a strong one would create a reference cycle that
    #: keeps the request (and its message body) alive until a full GC run.
    #: ``None`` for requests without an ETA.
    _eta_timer_entry = None

    if not IS_PYPY:  # pragma: no cover
        __slots__ = (
            '_app', '_type', 'name', 'id', '_root_id', '_parent_id',
            '_on_ack', '_body', '_hostname', '_eventer', '_connection_errors',
            '_task', '_eta', '_expires', '_request_dict', '_on_reject', '_utc',
            '_content_type', '_content_encoding', '_argsrepr', '_kwargsrepr',
            '_args', '_kwargs', '_decoded', '__payload',
            '__weakref__', '__dict__',
        )

    def __init__(self, message, on_ack=noop,
                 hostname=None, eventer=None, app=None,
                 connection_errors=None, request_dict=None,
                 task=None, on_reject=noop, body=None,
                 headers=None, decoded=False, utc=True,
                 maybe_make_aware=maybe_make_aware,
                 maybe_iso8601=maybe_iso8601, **opts):
        self._message = message
        self._request_dict = (message.headers.copy() if headers is None
                              else headers.copy())
        self._body = message.body if body is None else body
        self._app = app
        self._utc = utc
        self._decoded = decoded
        if decoded:
            self._content_type = self._content_encoding = None
        else:
            self._content_type, self._content_encoding = (
                message.content_type, message.content_encoding,
            )
        self.__payload = self._body if self._decoded else message.payload
        self.id = self._request_dict['id']
        self._type = self.name = self._request_dict['task']
        if 'shadow' in self._request_dict:
            self.name = self._request_dict['shadow'] or self.name
        self._root_id = self._request_dict.get('root_id')
        self._parent_id = self._request_dict.get('parent_id')
        timelimit = self._request_dict.get('timelimit', None)
        if timelimit:
            self.time_limits = timelimit
        self._argsrepr = self._request_dict.get('argsrepr', '')
        self._kwargsrepr = self._request_dict.get('kwargsrepr', '')
        self._on_ack = on_ack
        self._on_reject = on_reject
        self._hostname = hostname or gethostname()
        self._eventer = eventer
        self._connection_errors = connection_errors or ()
        self._task = task or self._app.tasks[self._type]
        ignore_result = self._request_dict.get('ignore_result', None)
        if ignore_result is None:
            ignore_result = self._task.ignore_result
        self._ignore_result = ignore_result

        # timezone means the message is timezone-aware, and the only timezone
        # supported at this point is UTC.
        eta = self._request_dict.get('eta')
        if eta is not None:
            try:
                eta = maybe_iso8601(eta)
            except (AttributeError, ValueError, TypeError) as exc:
                raise InvalidTaskError(
                    f'invalid ETA value {eta!r}: {exc}')
            self._eta = maybe_make_aware(eta, self.tzlocal)
        else:
            self._eta = None

        expires = self._request_dict.get('expires')
        if expires is not None:
            try:
                expires = maybe_iso8601(expires)
            except (AttributeError, ValueError, TypeError) as exc:
                raise InvalidTaskError(
                    f'invalid expires value {expires!r}: {exc}')
            self._expires = maybe_make_aware(expires, self.tzlocal)
        else:
            self._expires = None

        delivery_info = message.delivery_info or {}
        properties = message.properties or {}
        self._delivery_info = {
            'exchange': delivery_info.get('exchange'),
            'routing_key': delivery_info.get('routing_key'),
            'priority': properties.get('priority'),
            'redelivered': delivery_info.get('redelivered', False),
        }
        self._request_dict.update({
            'properties': properties,
            'reply_to': properties.get('reply_to'),
            'correlation_id': properties.get('correlation_id'),
            'hostname': self._hostname,
            'delivery_info': self._delivery_info
        })
        # this is a reference pass to avoid memory usage burst
        self._request_dict['args'], self._request_dict['kwargs'], _ = self.__payload
        self._args = self._request_dict['args']
        self._kwargs = self._request_dict['kwargs']

    @property
    def delivery_info(self):
        return self._delivery_info

    @property
    def message(self):
        return self._message

    @property
    def request_dict(self):
        return self._request_dict

    @property
    def body(self):
        return self._body

    @property
    def app(self):
        return self._app

    @property
    def utc(self):
        return self._utc

    @property
    def content_type(self):
        return self._content_type

    @property
    def content_encoding(self):
        return self._content_encoding

    @property
    def type(self):
        return self._type

    @property
    def root_id(self):
        return self._root_id

    @property
    def parent_id(self):
        return self._parent_id

    @property
    def argsrepr(self):
        return self._argsrepr

    @property
    def args(self):
        return self._args

    @property
    def kwargs(self):
        return self._kwargs

    @property
    def kwargsrepr(self):
        return self._kwargsrepr

    @property
    def on_ack(self):
        return self._on_ack

    @property
    def on_reject(self):
        return self._on_reject

    @on_reject.setter
    def on_reject(self, value):
        self._on_reject = value

    @property
    def hostname(self):
        return self._hostname

    @property
    def ignore_result(self):
        return self._ignore_result

    @property
    def eventer(self):
        return self._eventer

    @eventer.setter
    def eventer(self, eventer):
        self._eventer = eventer

    @property
    def connection_errors(self):
        return self._connection_errors

    @property
    def task(self):
        return self._task

    @property
    def eta(self):
        return self._eta

    @property
    def expires(self):
        return self._expires

    @expires.setter
    def expires(self, value):
        self._expires = value

    @property
    def tzlocal(self):
        if self._tzlocal is None:
            self._tzlocal = self._app.conf.timezone
        return self._tzlocal

    @property
    def store_errors(self):
        return (not self._ignore_result or
                self.task.store_errors_even_if_ignored)

    @property
    def task_id(self):
        # XXX compat
        return self.id

    @task_id.setter
    def task_id(self, value):
        self.id = value

    @property
    def task_name(self):
        # XXX compat
        return self.name

    @task_name.setter
    def task_name(self, value):
        self.name = value

    @property
    def reply_to(self):
        # used by rpc backend when failures reported by parent process
        return self._request_dict['reply_to']

    @property
    def replaced_task_nesting(self):
        return self._request_dict.get('replaced_task_nesting', 0)

    @property
    def groups(self):
        return self._request_dict.get('groups', [])

    @property
    def stamped_headers(self) -> list:
        return self._request_dict.get('stamped_headers') or []

    @property
    def stamps(self) -> dict:
        stamps = self._request_dict.get('stamps') or {}
        return {header: stamps.get(header) for header in self.stamped_headers}

    @property
    def correlation_id(self):
        # used similarly to reply_to
        return self._request_dict['correlation_id']

    def execute_using_pool(self, pool: BasePool, **kwargs):
        """Used by the worker to send this task to the pool.

        Arguments:
            pool (~celery.concurrency.base.TaskPool): The execution pool
                used to execute this request.

        Raises:
            celery.exceptions.TaskRevokedError: if the task was revoked.
        """
        task_id = self.id
        task = self._task
        if self.revoked():
            raise TaskRevokedError(task_id)

        time_limit, soft_time_limit = self.time_limits
        soft_timeout = soft_time_limit or task.soft_time_limit
        timeout = time_limit or task.time_limit
        trace = fast_trace_task if self._app.use_fast_trace_task else trace_task_ret
        result = pool.apply_async(
            trace,
            args=(self._type, task_id,
                  _with_time_limits(self._request_dict, pool, timeout, soft_timeout),
                  self._body, self._content_type, self._content_encoding),
            accept_callback=self._new_accept_callback(pool),
            timeout_callback=self.on_timeout,
            callback=self.on_success,
            error_callback=self.on_failure,
            soft_timeout=soft_timeout,
            timeout=timeout,
            correlation_id=task_id,
        )
        # cannot create weakref to None
        self._apply_result = maybe(ref, result)
        return result

    def execute(self, loglevel=None, logfile=None):
        """Execute the task in a :func:`~celery.app.trace.trace_task`.

        Arguments:
            loglevel (int): The loglevel used by the task.
            logfile (str): The logfile used by the task.
        """
        if self.revoked():
            return

        # acknowledge task as being processed.
        if not self.task.acks_late:
            self.acknowledge()

        _, _, embed = self._payload
        request = self._request_dict
        # pylint: disable=unpacking-non-sequence
        #    payload is a property, so pylint doesn't think it's a tuple.
        request.update({
            'loglevel': loglevel,
            'logfile': logfile,
            'is_eager': False,
        }, **embed or {})

        retval, I, _, _ = trace_task(self.task, self.id, self._args, self._kwargs, request,
                                     hostname=self._hostname, loader=self._app.loader,
                                     app=self._app)

        if I:
            self.reject(requeue=False)
        else:
            self.acknowledge()
        return retval

    def maybe_expire(self):
        """If expired, mark the task as revoked."""
        if self.expires:
            now = datetime.now(timezone.utc if self.expires.tzinfo else None)
            if now > self.expires:
                revoked_tasks.add(self.id)
                return True

    def terminate(self, pool, signal=None):
        signal = _signals.signum(signal or TERM_SIGNAME)
        if self.time_start:
            pool.terminate_job(self.worker_pid, signal)
            self._announce_revoked('terminated', True, signal, False)
        else:
            self._terminate_on_ack = pool, signal
        if self._apply_result is not None:
            obj = self._apply_result()  # is a weakref
            if obj is not None:
                obj.terminate(signal)

    def cancel(self, pool, signal=None, emit_retry=True):
        signal = _signals.signum(signal or TERM_SIGNAME)
        if self.time_start:
            pool.terminate_job(self.worker_pid, signal)
            self._announce_cancelled(emit_retry=emit_retry)

        if self._apply_result is not None:
            obj = self._apply_result()  # is a weakref
            if obj is not None:
                obj.terminate(signal)

    def _announce_cancelled(self, emit_retry=True):
        task_ready(self)
        self.send_event('task-cancelled')

        if emit_retry and self.acknowledged:
            # The message has already been acknowledged (the default
            # early-ack case: on_accepted() acks when the task starts),
            # so the broker will not redeliver it and nothing will run
            # this task again.  Storing RETRY would claim otherwise and
            # leave a caller waiting on the result until its timeout,
            # so store a terminal FAILURE instead, as the worker-lost
            # path does (#11079).  Unacknowledged requests keep the
            # RETRY behaviour below: their message is redelivered, so
            # the task really will run again (e.g. acks_late tasks
            # cancelled on connection loss).
            exc = WorkerLostError('cancelled by Celery')
            self.task.backend.mark_as_failure(
                self.id, exc, request=self._context,
                store_result=self.store_errors,
            )
            # Like the other terminal-FAILURE paths in this file (the
            # worker-lost branch of on_failure(), Reject(requeue=False),
            # the hard time-limit path), fire the task_failure signal
            # so that alerting (Sentry and similar) sees the failure.
            # The RETRY branch this replaces fired on_retry/task_retry
            # instead, but those do not apply here: the message is
            # already acknowledged, so this task will never run again.
            einfo = None
            try:
                try:
                    raise exc
                except WorkerLostError:
                    einfo = ExceptionInfo()
                # Temporarily add the context to the request stack so
                # that the task_failure handlers can access it.
                self.task.request_stack.push(self._context)
                try:
                    signals.task_failure.send(
                        sender=self.task, task_id=self.id, exception=exc,
                        args=self.args, kwargs=self.kwargs,
                        traceback=einfo.traceback, einfo=einfo,
                    )
                finally:
                    self.task.request_stack.pop()
            finally:
                # Break the exc -> traceback -> frame reference cycle
                # so this frame can be garbage-collected promptly.
                if einfo is not None:
                    del einfo
                exc.__traceback__ = None
            self._already_cancelled = True
            return

        if emit_retry:
            reason = 'cancelled by Celery'
            exc = Retry(message=reason)
            self.task.backend.mark_as_retry(self.id,
                                            exc,
                                            request=self._context)

            self.task.on_retry(exc, self.id, self.args, self.kwargs, None)

        self._already_cancelled = True

        if emit_retry:
            send_retry(self.task, request=self._context, einfo=None)

    def _announce_revoked(self, reason, terminated, signum, expired):
        task_ready(self)
        self.send_event('task-revoked',
                        terminated=terminated, signum=signum, expired=expired)
        self.task.backend.mark_as_revoked(
            self.id, reason, request=self._context,
            store_result=self.store_errors,
        )
        self.acknowledge()
        self._already_revoked = True
        send_revoked(self.task, request=self._context,
                     terminated=terminated, signum=signum, expired=expired)

    def revoked(self):
        """If revoked, skip task and mark state."""
        expired = False
        if self._already_revoked:
            return True
        if self.expires:
            expired = self.maybe_expire()
        revoked_by_id = self.id in revoked_tasks
        revoked_by_header, revoking_header = False, None

        if not revoked_by_id and self.stamped_headers:
            for stamp in self.stamped_headers:
                if stamp in revoked_stamps:
                    revoked_header = revoked_stamps[stamp]
                    stamped_header = self.stamps.get(stamp)
                    if stamped_header is None:
                        continue

                    if isinstance(stamped_header, (list, tuple)):
                        for stamped_value in stamped_header:
                            if stamped_value in maybe_list(revoked_header):
                                revoked_by_header = True
                                revoking_header = {stamp: stamped_value}
                                break
                    else:
                        revoked_by_header = any([
                            stamped_header in maybe_list(revoked_header),
                            stamped_header == revoked_header,  # When the header is a single set value
                        ])
                        revoking_header = {stamp: stamped_header}
                    if revoked_by_header:
                        break

        if any((expired, revoked_by_id, revoked_by_header)):
            log_msg = 'Discarding revoked task: %s[%s]'
            if revoked_by_header:
                log_msg += ' (revoked by header: %s)' % revoking_header
            info(log_msg, self.name, self.id)
            self._announce_revoked(
                'expired' if expired else 'revoked', False, None, expired,
            )
            return True
        return False

    def send_event(self, type, **fields):
        if self._eventer and self._eventer.enabled and self.task.send_events:
            self._eventer.send(type, uuid=self.id, **fields)

    def _new_accept_callback(self, pool: BasePool):
        """Return an accept callback that re-checks revocation for non-signal pools."""
        if getattr(pool, 'signal_safe', True):
            return self.on_accepted

        def on_accepted(pid, time_accepted):
            if self.revoked():
                raise TaskRevokedError(self.id)
            return self.on_accepted(pid, time_accepted)

        return on_accepted

    def on_accepted(self, pid, time_accepted):
        """Handler called when task is accepted by worker pool."""
        self.worker_pid = pid
        # Convert monotonic time_accepted to absolute time
        self.time_start = time() - (monotonic() - time_accepted)
        task_accepted(self)
        if not self.task.acks_late:
            self.acknowledge()
        self.send_event('task-started')
        if _does_debug:
            debug('Task accepted: %s[%s] pid:%r', self.name, self.id, pid)
        if self._terminate_on_ack is not None:
            self.terminate(*self._terminate_on_ack)

    def on_timeout(self, soft, timeout):
        """Handler called if the task times out."""
        if soft:
            warn('Soft time limit (%ss) exceeded for %s[%s]',
                 timeout, self.name, self.id)
        else:
            task_ready(self)
            if self._callbacks_sent_promoted:
                # on_failure() stored SUCCESS for this same hard limit: the
                # task's link was already sent (#10954).
                return
            # A message that is requeued below runs the task again, so the
            # task has not failed: store no result and run no failure hooks,
            # as on_failure() does when it requeues.
            requeue = self.task.acks_late and not self.task.acks_on_timeout
            # This is a special case where the task timeout handling is done during
            # the cold shutdown process.
            if not state.should_terminate:
                error('Hard time limit (%ss) exceeded for %s[%s]', timeout, self.name, self.id)
            if not state.should_terminate and not requeue:
                # on_failure() may already have stored the failure, run the
                # errbacks and sent task_failure/task-failed for this same hard
                # limit; only skip those here. Task.on_failure and after_return
                # are not called from Request.on_failure, so they still run.
                already_handled = self._time_limit_failure_handled
                exc = TimeLimitExceeded(timeout)

                if not already_handled:
                    self.task.backend.mark_as_failure(
                        self.id, exc, request=self._context,
                        store_result=self.store_errors,
                    )

                # Invoke the same failure hooks that a normal task failure
                # triggers so that on_failure callbacks, errbacks, and
                # the task_failure signal all fire for hard timeouts.
                einfo = None
                try:
                    try:
                        raise exc
                    except TimeLimitExceeded:
                        einfo = ExceptionInfo()

                    self.task.on_failure(exc, self.id, self.args, self.kwargs, einfo)

                    if task_has_custom(self.task, 'after_return'):
                        self.task.after_return(
                            states.FAILURE, exc, self.id, self.args, self.kwargs, None,
                        )

                    if not already_handled:
                        signals.task_failure.send(
                            sender=self.task,
                            task_id=self.id,
                            exception=exc,
                            args=self.args,
                            kwargs=self.kwargs,
                            traceback=exc.__traceback__,
                            einfo=einfo,
                        )

                        self.send_event(
                            'task-failed',
                            exception=safe_repr(get_pickled_exception(einfo.exception)),
                            traceback=einfo.traceback,
                        )
                finally:
                    # Break the exc → traceback → frame reference cycle
                    # (this frame's own `exc` local points at exc, and
                    # exc.__traceback__ points back at this frame) so the
                    # on_timeout frame — and the Request/self it holds —
                    # can be garbage-collected promptly.
                    #
                    # Note: a `traceback_clear(exc)` call previously lived
                    # here too, but it is a guaranteed no-op in this
                    # location: exc is raised and caught within this same
                    # function, so the only frame in exc.__traceback__ is
                    # this currently-executing frame, and CPython's
                    # frame.clear() always raises "cannot clear an
                    # executing frame" for a frame still on the call
                    # stack. That RuntimeError was being silently
                    # swallowed inside traceback_clear(), so the call
                    # appeared to succeed while doing nothing.
                    if einfo is not None:
                        del einfo
                    exc.__traceback__ = None

            if self.task.acks_late:
                if self.task.acks_on_timeout:
                    self.acknowledge()
                else:
                    self.reject(requeue=True)

    def on_success(self, failed__retval__runtime, **kwargs):
        """Handler called if the task was successfully processed."""
        failed, retval, runtime = failed__retval__runtime
        if failed:
            exc = retval.exception
            if isinstance(exc, ExceptionWithTraceback):
                exc = exc.exc
            if isinstance(exc, (SystemExit, KeyboardInterrupt)):
                raise exc
            return self.on_failure(retval, return_ok=True)
        task_ready(self, successful=True)

        if self.task.acks_late:
            self.acknowledge()

        self.send_event('task-succeeded', result=retval, runtime=runtime)

    def on_retry(self, exc_info):
        """Handler called if the task should be retried."""
        if self.task.acks_late:
            self.acknowledge()

        self.send_event('task-retried',
                        exception=safe_repr(exc_info.exception.exc),
                        traceback=safe_str(exc_info.traceback))

    def on_failure(self, exc_info, send_failed_event=True, return_ok=False):
        """Handler called if the task raised an exception."""
        task_ready(self)
        exc = exc_info.exception

        if isinstance(exc, ExceptionWithTraceback):
            exc = exc.exc

        is_terminated = isinstance(exc, Terminated)
        if is_terminated:
            # If the task was terminated and the task was not cancelled due
            # to a connection loss, it is revoked.

            # We always cancel the tasks inside the master process.
            # If the request was cancelled, it was not revoked and there's
            # nothing to be done.
            # According to the comment below, we need to check if the task
            # is already revoked and if it wasn't, we should announce that
            # it was.
            if not self._already_cancelled and not self._already_revoked:
                # This is a special case where the process
                # would not have had time to write the result.
                self._announce_revoked(
                    'terminated', True, str(exc), False)
            return
        if isinstance(exc, (SystemExit, KeyboardInterrupt)):
            if self._already_cancelled or self._already_revoked:
                # The child was killed by the signal we sent, so this is not
                # a task failure; leave the message unacked so it gets
                # redelivered.
                return
            # Billiard >= 4.3.0 reports the exit before the child terminates;
            # the process is still gone, so keep treating it as a lost worker.
            exc_info = self._worker_lost_info(exc)
            exc = exc_info.exception
            if isinstance(exc, ExceptionWithTraceback):
                exc = exc.exc
        elif isinstance(exc, MemoryError):
            raise MemoryError(f'Process got: {exc}')
        elif isinstance(exc, Reject):
            if not exc.requeue:
                # A task that rejects its message without requeueing will
                # never run again, so record a terminal FAILURE result and
                # fire the task_failure signal instead of leaving the task
                # stuck in PENDING/STARTED forever (Issue #4222).
                self.task.backend.mark_as_failure(
                    self.id, exc, request=self._context,
                    store_result=self.store_errors,
                )
                signals.task_failure.send(
                    sender=self.task, task_id=self.id, exception=exc,
                    args=self.args, kwargs=self.kwargs,
                    traceback=exc_info.traceback, einfo=exc_info,
                )
                if send_failed_event:
                    self.send_event(
                        'task-failed',
                        exception=safe_repr(
                            get_pickled_exception(exc_info.exception)),
                        traceback=exc_info.traceback,
                    )
            return self.reject(requeue=exc.requeue)
        elif isinstance(exc, Ignore):
            if not isinstance(exc, Replaced):
                # A replaced task continues under the same id: its
                # replacement sends the last event.
                self.send_event('task-ignored')
            return self.acknowledge()
        elif isinstance(exc, Retry):
            return self.on_retry(exc_info)

        is_worker_lost = isinstance(exc, WorkerLostError)
        # A pool process that sent the task's link leaves a marker on this
        # host until the result is stored. Remove it whatever happens next.
        # A hard time limit kills the pool process too.
        process_lost = is_worker_lost or isinstance(exc, TimeLimitExceeded)
        marker = _pop_callbacks_marker(self.id) if process_lost else None

        # _success_was_stored() returns the meta dictionary if the task
        # already stored SUCCESS, or False otherwise. This allows us to reuse
        # the fetched metadata below without a second backend round-trip.
        success_meta = self._success_was_stored() if is_worker_lost else False

        if success_meta:
            # The pool child stored SUCCESS and was lost afterwards, e.g. in
            # on_success, a task_postrun receiver or process_cleanup.
            # Recording a failure here would fire the errbacks and count a
            # chord header twice, and requeueing would run the task again.
            warn('Task %s[%s] succeeded before the worker was lost: %r',
                 self.name, self.id, exc)
            if self.task.acks_late:
                self.acknowledge()

            # Emit the success event so Flower/events.State do not stay STARTED.
            # Reuse the metadata we just fetched instead of hitting the backend
            # again from the worker's main process (which can be slow during
            # an outage).
            result = success_meta.get('result')
            self.send_event(
                'task-succeeded',
                result=saferepr(result, self.task.resultrepr_maxsize),
                runtime=None,
            )
            return

        if marker is not None and self._promote_callbacks_sent(marker):
            # The pool process sent the link or next chain step and was lost
            # before storing the result (#10954).
            self._callbacks_sent_promoted = True
            return

        max_retries_exceeded = False
        if is_worker_lost and self.task.retry_on_worker_lost:
            max_retries = self.task.max_retries
            max_retries_exceeded = (
                max_retries is not None and self._context.retries >= max_retries
            )
            # If sending the retry fails, fall through so the message is
            # still rejected/requeued as it would be without this setting.
            if not max_retries_exceeded and self._retry_worker_lost(exc, exc_info):
                return

        # (acks_late) acknowledge after result stored.
        requeue = False
        if self.task.acks_late:
            is_timeout = isinstance(exc, TimeLimitExceeded)
            ack_flag = self.task.acks_on_timeout if is_timeout else self.task.acks_on_failure
            reject = (
                (self.task.reject_on_worker_lost and is_worker_lost
                 and not max_retries_exceeded)
                or (is_timeout and not ack_flag)
            )
            if reject:
                requeue = True
                self.reject(requeue=requeue)
                send_failed_event = False
            elif ack_flag:
                self.acknowledge()
            else:
                # supporting the behaviour where a task failed and
                # need to be removed from prefetched local queue
                self.reject(requeue=False)

        # This is a special case where the task failure handling is done during
        # the cold shutdown process.
        if state.should_terminate:
            return_ok = True
            send_failed_event = False

        # This is a special case where the process would not have had time
        # to write the result.
        if not requeue and (is_worker_lost or not return_ok):
            # only mark as failure if task has not been requeued
            self.task.backend.mark_as_failure(
                self.id, exc, request=self._context,
                store_result=self.store_errors,
            )

            # Temporarily add the context to the request stack so that
            # the task_failure handlers can access it.
            self.task.request_stack.push(self._context)
            try:
                signals.task_failure.send(sender=self.task, task_id=self.id,
                                          exception=exc, args=self.args,
                                          kwargs=self.kwargs,
                                          traceback=exc_info.traceback,
                                          einfo=exc_info)
            finally:
                self.task.request_stack.pop()

            if isinstance(exc, TimeLimitExceeded):
                # A hard time limit makes the pool call on_timeout() for
                # this same exception right after on_failure(); the failure
                # handling above (backend store, errbacks, task_failure)
                # must not run a second time there.
                self._time_limit_failure_handled = True

        if send_failed_event:
            self.send_event(
                'task-failed',
                exception=safe_repr(get_pickled_exception(exc_info.exception)),
                traceback=exc_info.traceback,
            )

        if not return_ok:
            error('Task handler raised error: %r', exc,
                  exc_info=exc_info.exc_info)

    def _retry_worker_lost(self, exc, exc_info):
        """Retry the task after its worker was lost, return False if not retried."""
        task = self.task
        request = self._context
        countdown = task.default_retry_delay
        try:
            task.signature_from_request(
                request, countdown=countdown, retries=request.retries + 1,
            ).apply_async()
        except Exception as send_exc:
            error('Failed to retry task %s[%s] after worker was lost: %r',
                  self.task_name, self.id, send_exc, exc_info=True)
            return False

        # As Task.retry() does: an ignored result isn't stored, so the
        # retried run wouldn't replace this RETRY with its outcome.
        if self.store_errors:
            task.backend.mark_as_retry(
                self.id, exc, exc_info.traceback, request=request,
            )
        if task.acks_late:
            self.acknowledge()
        self.send_event('task-retried',
                        exception=safe_repr(exc),
                        traceback=safe_str(exc_info.traceback))

        reason = Retry(exc=exc, when=countdown)
        task.request_stack.push(request)
        try:
            task.on_retry(exc, self.id, self.args, self.kwargs, exc_info)
            send_retry(task, request=request, reason=reason, einfo=exc_info)
        finally:
            task.request_stack.pop()
        info('Task %s[%s] retry: %s', self.task_name, self.id, reason)
        return True

    def _success_was_stored(self):
        # ignore_result never writes SUCCESS, and rpc:// results live on the
        # caller's queue: a lookup here would always see PENDING and would
        # declare a durable per-worker reply queue as a side effect.
        # Use the request's ignore_result so apply_async(ignore_result=...)
        # is honored, not only the task-level default.
        if self.ignore_result:
            return False
        backend = self.task.backend
        as_uri = getattr(backend, 'as_uri', None)
        if callable(as_uri) and as_uri() == 'rpc://':
            return False

        # Bounded retry: keep the retry for transient blips, but cap it at
        # 3 attempts so a down backend can't block the worker's main process
        # indefinitely. Respect a lower user-configured
        # result_backend_max_retries via min(). Pass max_retries explicitly
        # instead of mutating backend.max_retries, which is shared across
        # threads when result_backend_thread_safe=True. The isinstance guard
        # is only around the min() computation to tolerate Mock backends in
        # tests (a non-numeric max_retries falls back to the 3-attempt cap).
        configured_max_retries = backend.max_retries
        if isinstance(configured_max_retries, (int, float)):
            bounded_max_retries = min(configured_max_retries, 3)
        else:
            bounded_max_retries = 3

        try:
            meta = backend._ensure_retryable(
                backend._get_task_meta_for,
                fallback_exc=BackendGetMetaError,
                fallback_msg="failed to get meta",
                task_id=self.id,
                max_retries=bounded_max_retries,
            )
            if meta['status'] == states.SUCCESS:
                return meta
            return False
        except Exception:  # pylint: disable=broad-except
            # No backend, or it can't be reached: keep the failure handling.
            return False

    def _promote_callbacks_sent(self, marker):
        """Store SUCCESS for a task lost after its link was sent (#10954).

        ``marker`` is what the pool process wrote with
        ``celery.app.trace._write_callbacks_marker()`` right after it
        published the link or next chain step: the return value and the
        children. The link will run, so recording FAILURE and calling the
        errbacks would give the task both outcomes. Store what the pool
        process was about to store instead.
        """
        backend = self.task.backend
        context = self._context
        try:
            meta = backend.decode(marker)
            result = meta['result']
            # Restore request.children so the stored result lists the link
            # it published (#1936).
            context.children.extend(
                result_from_tuple(child, app=self.task.app)
                for child in meta.get('children') or ()
            )
        except Exception:  # pylint: disable=broad-except
            error('Task %s[%s] could not read its callbacks-sent marker',
                  self.name, self.id, exc_info=True)
            return False

        warn('Task %s[%s] sent its callbacks before the worker was lost; '
             'storing SUCCESS', self.name, self.id)
        try:
            backend.mark_as_done(self.id, result, request=context)
        except Exception:  # pylint: disable=broad-except
            # The link is out either way: don't call the errbacks, but say
            # that the result is missing.
            error('Task %s[%s] sent its callbacks but its result could not '
                  'be stored', self.name, self.id, exc_info=True)
        if self.task.acks_late:
            self.acknowledge()
        self.send_event(
            'task-succeeded',
            result=saferepr(result, self.task.resultrepr_maxsize),
            runtime=None,
        )
        return True

    def _worker_lost_info(self, exc):
        if isinstance(exc, SystemExit):
            code = exc.code
            if code is None:
                code = 0
            elif not isinstance(code, int):
                code = 1
            status = human_status(code)
        else:
            status = type(exc).__name__
        try:
            raise WorkerLostError(f'Worker exited prematurely: {status}.')
        except WorkerLostError:
            return ExceptionInfo()

    def acknowledge(self):
        """Acknowledge task."""
        if not self.acknowledged:
            self._on_ack(logger, self._connection_errors)
            self.acknowledged = True

    def reject(self, requeue=False):
        if not self.acknowledged:
            self._on_reject(logger, self._connection_errors, requeue)
            self.acknowledged = True
            self.send_event('task-rejected', requeue=requeue)

    def info(self, safe=False):
        return {
            'id': self.id,
            'name': self.name,
            'args': self._args if not safe else self._argsrepr,
            'kwargs': self._kwargs if not safe else self._kwargsrepr,
            'type': self._type,
            'hostname': self._hostname,
            'time_start': self.time_start,
            'acknowledged': self.acknowledged,
            'delivery_info': self.delivery_info,
            'worker_pid': self.worker_pid,
        }

    def humaninfo(self):
        return '{0.name}[{0.id}]'.format(self)

    def __str__(self):
        """``str(self)``."""
        return ' '.join([
            self.humaninfo(),
            f' ETA:[{self._eta}]' if self._eta else '',
            f' expires:[{self._expires}]' if self._expires else '',
        ]).strip()

    def __repr__(self):
        """``repr(self)``."""
        return '<{}: {} {} {}>'.format(
            type(self).__name__, self.humaninfo(),
            self._argsrepr, self._kwargsrepr,
        )

    @cached_property
    def _payload(self):
        return self.__payload

    @cached_property
    def chord(self):
        # used by backend.mark_as_failure when failure is reported
        # by parent process
        # pylint: disable=unpacking-non-sequence
        #    payload is a property, so pylint doesn't think it's a tuple.
        _, _, embed = self._payload
        return embed.get('chord')

    @cached_property
    def errbacks(self):
        # used by backend.mark_as_failure when failure is reported
        # by parent process
        # pylint: disable=unpacking-non-sequence
        #    payload is a property, so pylint doesn't think it's a tuple.
        _, _, embed = self._payload
        return embed.get('errbacks')

    @cached_property
    def group(self):
        # used by backend.on_chord_part_return when failures reported
        # by parent process
        return self._request_dict.get('group')

    @cached_property
    def _context(self):
        """Context (:class:`~celery.app.task.Context`) of this task."""
        request = self._request_dict
        # pylint: disable=unpacking-non-sequence
        #    payload is a property, so pylint doesn't think it's a tuple.
        _, _, embed = self._payload
        request.update(**embed or {})
        return Context(request)

    @cached_property
    def group_index(self):
        # used by backend.on_chord_part_return to order return values in group
        return self._request_dict.get('group_index')


def _first_time_limit(*limits):
    for limit in limits:
        if isinstance(limit, (int, float)) and not isinstance(limit, bool) and limit > 0:
            return limit


def _with_time_limits(request_dict, pool, timeout, soft_timeout):
    """Return the request to trace, with the time limits the pool enforces.

    The tracer stops waiting for the result backend before a limit, so the
    task can still be requeued. It can't tell which limits the pool enforces,
    and it doesn't know the worker's own
    :option:`--time-limit <celery worker --time-limit>` and
    :option:`--soft-time-limit <celery worker --soft-time-limit>`, which the
    pool gives a task without one. The limits travel on a copy: they must not
    become a header of this request, which a retry would publish.
    """
    hard = soft = None
    billiard_pool = getattr(pool, '_pool', None)
    if hasattr(billiard_pool, 'soft_timeout'):
        # prefork enforces both limits.
        hard = _first_time_limit(timeout, getattr(billiard_pool, 'timeout', None))
        soft = _first_time_limit(soft_timeout, billiard_pool.soft_timeout)
    elif hasattr(pool, 'timeout'):
        # gevent enforces the hard one. The other pools enforce neither.
        hard = _first_time_limit(timeout, pool.timeout)
    if hard or soft:
        return dict(request_dict, _time_limits=(hard, soft))
    if '_time_limits' in request_dict:
        # Only this worker says which limits it enforces.
        return {key: value for key, value in request_dict.items()
                if key != '_time_limits'}
    return request_dict


def create_request_cls(base, task, pool, hostname, eventer,
                       ref=ref, revoked_tasks=revoked_tasks,
                       task_ready=task_ready, trace=None, app=current_app):
    default_time_limit = task.time_limit
    default_soft_time_limit = task.soft_time_limit
    apply_async = pool.apply_async
    acks_late = task.acks_late
    events = eventer and eventer.enabled

    if trace is None:
        trace = fast_trace_task if app.use_fast_trace_task else trace_task_ret

    class Request(base):

        def execute_using_pool(self, pool, **kwargs):
            task_id = self.task_id
            if self.revoked():
                raise TaskRevokedError(task_id)

            time_limit, soft_time_limit = self.time_limits
            soft_timeout = soft_time_limit or default_soft_time_limit
            timeout = time_limit or default_time_limit
            result = apply_async(
                trace,
                args=(self.type, task_id,
                      _with_time_limits(self.request_dict, pool, timeout, soft_timeout),
                      self.body, self.content_type, self.content_encoding),
                accept_callback=self._new_accept_callback(pool),
                timeout_callback=self.on_timeout,
                callback=self.on_success,
                error_callback=self.on_failure,
                soft_timeout=soft_timeout,
                timeout=timeout,
                correlation_id=task_id,
            )
            # cannot create weakref to None
            # pylint: disable=attribute-defined-outside-init
            self._apply_result = maybe(ref, result)
            return result

        def on_success(self, failed__retval__runtime, **kwargs):
            failed, retval, runtime = failed__retval__runtime
            if failed:
                exc = retval.exception
                if isinstance(exc, ExceptionWithTraceback):
                    exc = exc.exc
                if isinstance(exc, (SystemExit, KeyboardInterrupt)):
                    raise exc
                return self.on_failure(retval, return_ok=True)
            task_ready(self, successful=True)

            if acks_late:
                self.acknowledge()

            if events:
                self.send_event(
                    'task-succeeded', result=retval, runtime=runtime,
                )

    return Request
