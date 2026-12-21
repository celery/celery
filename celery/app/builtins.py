"""Built-in Tasks.

The built-in tasks are always available in all app instances.
"""
from celery._state import connect_on_app_finalize
from celery.utils.log import get_logger

__all__ = ()
logger = get_logger(__name__)


@connect_on_app_finalize
def add_backend_cleanup_task(app):
    """Task used to clean up expired results.

    If the configured backend requires periodic cleanup this task is also
    automatically configured to run every day at 4am (requires
    :program:`celery beat` to be running).
    """
    @app.task(name='celery.backend_cleanup', shared=False, lazy=False)
    def backend_cleanup():
        app.backend.cleanup()
    return backend_cleanup


@connect_on_app_finalize
def add_accumulate_task(app):
    """Task used by Task.replace when replacing task with group."""
    @app.task(bind=True, name='celery.accumulate', shared=False, lazy=False)
    def accumulate(self, *args, **kwargs):
        index = kwargs.get('index')
        return args[index] if index is not None else args
    return accumulate


@connect_on_app_finalize
def add_unlock_chord_task(app):
    """Task used by result backends without native chord support.

    Will joins chord by creating a task chain polling the header
    for completion.
    """
    from celery.backends.base import _create_chord_error_with_cause
    from celery.canvas import maybe_signature
    from celery.exceptions import Retry
    from celery.result import allow_join_result, result_from_tuple

    @app.task(name='celery.chord_unlock', max_retries=None, shared=False,
              default_retry_delay=app.conf.result_chord_retry_interval, ignore_result=True, lazy=False, bind=True)
    def unlock_chord(self, group_id, callback, interval=None,
                     max_retries=None, result=None,
                     Result=app.AsyncResult, GroupResult=app.GroupResult,
                     result_from_tuple=result_from_tuple, **kwargs):
        if interval is None:
            interval = self.default_retry_delay

        # check if the task group is ready, and if so apply the callback.
        deps = GroupResult(
            group_id,
            [result_from_tuple(r, app=app) for r in result],
            app=app,
        )
        j = deps.join_native if deps.supports_native_join else deps.join

        # Preserve exchange_type for retries; it is not included in delivery_info.
        exchange_type = kwargs.pop('_chord_unlock_exchange_type', None)
        retry_options = {}
        if exchange_type is not None:
            retry_options['exchange_type'] = exchange_type
        callback = maybe_signature(callback, app=app)
        ready_error = None
        try:
            try:
                ready = deps.ready()
            except Exception as exc:
                ready_error = exc
                raise self.retry(
                    exc=exc, countdown=interval, max_retries=max_retries,
                    **retry_options,
                )
            else:
                if not ready:
                    raise self.retry(
                        countdown=interval, max_retries=max_retries,
                        **retry_options,
                    )
        except Retry:
            raise
        except Exception as exc:
            # Reject (broker refused the retry), MaxRetriesExceededError, or
            # the deps.ready() error re-raised once retries ran out: nothing
            # will poll this chord again, so fail it instead of leaving the
            # body PENDING forever.
            logger.exception(
                'Chord %r: chord_unlock could not be retried: %r',
                group_id, exc,
            )
            cause = getattr(exc, 'reason', None) or exc
            reason = f'chord_unlock could not be retried: {cause!r}'
            if ready_error is not None and ready_error is not cause:
                reason += f' (after deps.ready() raised {ready_error!r})'
            chord_error = _create_chord_error_with_cause(
                message=reason, original_exc=cause,
            )
            app.backend.chord_error_from_stack(callback=callback, exc=chord_error)
            raise

        join_error = None
        ret = None
        try:
            with allow_join_result():
                ret = j(
                    timeout=app.conf.result_chord_join_timeout,
                    propagate=True,
                )
        except Exception as exc:  # pylint: disable=broad-except
            try:
                culprit = next(deps._failed_join_report())
                reason = f'Dependency {culprit.id} raised {exc!r}'
            except StopIteration:
                reason = repr(exc)
            logger.exception('Chord %r raised: %r', group_id, exc)
            join_error = _create_chord_error_with_cause(message=reason, original_exc=exc)

        # The header is finished, one way or the other: this run is
        # about to either dispatch the body or fail the chord.  Claim
        # that terminal step first, so a copy of this task redelivered
        # after a lost worker (task_acks_late) does not dispatch the
        # body -- or fail the chord -- a second time (#11037).  The
        # claim is only taken now, not while polling above, so the
        # normal retry chain is unaffected.
        try:
            claim_status, claim_token = app.backend.try_claim_chord_unlock(group_id)
        except Exception:  # pylint: disable=broad-except
            # A backend (or a test double) without the claim API must
            # not lose the body: fall back to finishing the chord.
            claim_status, claim_token = 'claimed', None
        if claim_status == 'dispatched':
            logger.info(
                'Chord %r: body already dispatched by a previous '
                'chord_unlock run, skipping', group_id,
            )
            return
        if claim_status == 'in_progress':
            # Another live worker is finishing this chord.  Poll
            # again later: by then it will either have stored the
            # dispatched marker (and this run skips) or its claim
            # lease will have been abandoned (and this run takes
            # over, so the body is not lost with the worker).
            try:
                raise self.retry(
                    countdown=interval, max_retries=max_retries,
                    **retry_options,
                )
            except Retry:
                raise
            except Exception:  # pylint: disable=broad-except
                # The retry could not be scheduled, but failing the
                # chord would race the worker that owns it: leave the
                # chord to that worker instead.
                logger.warning(
                    'Chord %r: chord_unlock is being finished by '
                    'another worker and could not be rescheduled to '
                    'wait for it', group_id, exc_info=True,
                )
                return

        try:
            if join_error is not None:
                try:
                    raise join_error
                except Exception:  # pylint: disable=broad-except
                    # chord_error_from_stack() ends in
                    # fail_from_current_stack(), which reads
                    # sys.exc_info(): it must run inside an except
                    # block handling this error, or the traceback is
                    # None and it crashes before the body's failure
                    # is stored.
                    app.backend.chord_error_from_stack(callback=callback, exc=join_error)
            else:
                try:
                    app.amqp._retry_publish(callback.delay, ret)
                except Exception as exc:  # pylint: disable=broad-except
                    logger.exception('Chord %r raised: %r', group_id, exc)
                    chord_error = _create_chord_error_with_cause(
                        message=f'Callback error: {exc!r}', original_exc=exc)
                    app.backend.chord_error_from_stack(callback=callback, exc=chord_error)
        finally:
            app.backend.mark_chord_unlock_dispatched(group_id, claim_token)
    return unlock_chord


def _apply_mapped_item(task, args):
    """Execute one map/starmap/chunks item through the task trace.

    ``chunks`` fans out through ``celery.starmap``, which used to invoke
    each item with ``task(*args)``.  That marks the request as
    ``called_directly``, so :meth:`~celery.app.task.Task.retry` re-raises
    the original exception instead of retrying (issue #6755).  Running
    the item with :meth:`~celery.app.task.Task.apply` gives it a real
    request context, so ``retry()`` and ``autoretry_for`` work.

    ``throw=False`` is required so that eager ``Retry`` is returned to
    :meth:`~celery.app.task.Task.apply` and retried, rather than raised
    out of the tracer.  Failures are then propagated by
    ``EagerResult.get()``.

    ``Ignore`` and ``Reject`` are recorded on the eager result rather
    than raised, and ``EagerResult.get()`` does not propagate them, so
    they are re-raised to keep the previous map/starmap behaviour of
    stopping the whole batch.
    """
    from celery import states
    from celery.exceptions import Ignore, Reject

    result = task.apply(args=args, throw=False)
    if result.state in (states.IGNORED, states.REJECTED):
        exc = result.result
        if isinstance(exc, Exception):
            raise exc
        if result.state == states.IGNORED:
            raise Ignore()
        raise Reject()
    return result.get(disable_sync_subtasks=False)


@connect_on_app_finalize
def add_map_task(app):
    from celery.canvas import signature

    @app.task(name='celery.map', shared=False, lazy=False)
    def xmap(task, it):
        task = signature(task, app=app).type
        return [_apply_mapped_item(task, (item,)) for item in it]
    return xmap


@connect_on_app_finalize
def add_starmap_task(app):
    from celery.canvas import signature

    @app.task(name='celery.starmap', shared=False, lazy=False)
    def xstarmap(task, it):
        task = signature(task, app=app).type
        return [_apply_mapped_item(task, item) for item in it]
    return xstarmap


@connect_on_app_finalize
def add_chunk_task(app):
    from celery.canvas import chunks as _chunks

    @app.task(name='celery.chunks', shared=False, lazy=False)
    def chunks(task, it, n):
        return _chunks.apply_chunks(task, it, n)
    return chunks


@connect_on_app_finalize
def add_group_task(app):
    """No longer used, but here for backwards compatibility."""
    from celery.canvas import maybe_signature
    from celery.result import result_from_tuple

    @app.task(name='celery.group', bind=True, shared=False, lazy=False)
    def group(self, tasks, result, group_id, partial_args, add_to_parent=True):
        app = self.app
        result = result_from_tuple(result, app)
        # any partial args are added to all tasks in the group
        taskit = (maybe_signature(task, app=app).clone(partial_args)
                  for i, task in enumerate(tasks))
        with app.producer_or_acquire() as producer:
            [stask.apply_async(group_id=group_id, producer=producer,
                               add_to_parent=False) for stask in taskit]
        parent = app.current_worker_task
        if add_to_parent and parent:
            parent.add_trail(result)
        return result
    return group


@connect_on_app_finalize
def add_chain_task(app):
    """No longer used, but here for backwards compatibility."""
    @app.task(name='celery.chain', shared=False, lazy=False)
    def chain(*args, **kwargs):
        raise NotImplementedError('chain is not a real task')
    return chain


@connect_on_app_finalize
def add_chord_task(app):
    """No longer used, but here for backwards compatibility."""
    from celery import chord as _chord
    from celery import group
    from celery.canvas import maybe_signature

    @app.task(name='celery.chord', bind=True, ignore_result=False,
              shared=False, lazy=False)
    def chord(self, header, body, partial_args=(), interval=None,
              countdown=1, max_retries=None, eager=False, **kwargs):
        app = self.app
        # - convert back to group if serialized
        tasks = header.tasks if isinstance(header, group) else header
        header = group([
            maybe_signature(s, app=app) for s in tasks
        ], app=self.app)
        body = maybe_signature(body, app=app)
        ch = _chord(header, body)
        return ch.run(header, body, partial_args, app, interval,
                      countdown, max_retries, **kwargs)
    return chord
