"""Regression tests for chord part return on WorkerLostError after SUCCESS (#11038)."""

from unittest.mock import Mock

from billiard.einfo import ExceptionInfo

from celery import states
from celery.exceptions import WorkerLostError
from celery.worker.request import Request


class _RedisLikeBackend:
    """Minimal stand-in that opts into Redis-safe chord recovery."""

    _chord_part_return_script = object()
    max_retries = 3


def _redis_like_backend(result=42):
    backend = _RedisLikeBackend()
    meta = {'status': states.SUCCESS, 'result': result}
    backend._get_task_meta_for = Mock(return_value=meta)
    # New signature: _ensure_retryable(fn, ..., task_id=...)
    backend._ensure_retryable = Mock(return_value=meta)
    backend.on_chord_part_return = Mock(name='on_chord_part_return')
    backend.mark_as_failure = Mock(name='mark_as_failure')
    backend.as_uri = Mock(return_value='redis://localhost')
    return backend



def _make_worker_lost_einfo():
    try:
        raise WorkerLostError('Worker exited prematurely: signal 9 (SIGKILL)')
    except WorkerLostError:
        return ExceptionInfo(internal=True)


def test_on_failure_worker_lost_after_success_runs_chord_part_return(app):
    @app.task(shared=False)
    def header_task():
        return 42

    chord_callback = {'task': 'proj.body', 'args': (), 'kwargs': {}}
    body = ((), {}, {'callbacks': None, 'errbacks': None, 'chain': None, 'chord': chord_callback})
    headers = {
        'id': 'chord-header-1',
        'task': header_task.name,
        'group': 'chord-group-1',
        'group_index': 0,
    }
    message = Mock()
    message.headers = headers
    message.properties = {'correlation_id': 'chord-header-1', 'reply_to': ''}
    message.delivery_info = {'routing_key': 'celery'}

    req = Request(
        message,
        on_ack=Mock(),
        on_reject=Mock(),
        app=app,
        task=header_task,
        decoded=True,
        body=body,
    )
    req.task.acks_late = True
    req.task.backend = _redis_like_backend(42)

    req.on_failure(_make_worker_lost_einfo())

    req.task.backend.on_chord_part_return.assert_called_once_with(
        req._context, states.SUCCESS, 42,
    )
    assert req.acknowledged


def test_on_failure_worker_lost_after_success_without_chord_skips_chord_return(app):
    @app.task(shared=False)
    def plain_task():
        return 7

    body = ((), {}, {'callbacks': None, 'errbacks': None, 'chain': None, 'chord': None})
    headers = {'id': 'plain-task-1', 'task': plain_task.name}
    message = Mock()
    message.headers = headers
    message.properties = {'correlation_id': 'plain-task-1', 'reply_to': ''}
    message.delivery_info = {'routing_key': 'celery'}

    req = Request(
        message,
        on_ack=Mock(),
        on_reject=Mock(),
        app=app,
        task=plain_task,
        decoded=True,
        body=body,
    )
    req.task.backend = Mock()
    req.task.backend.max_retries = 3
    req.task.backend._ensure_retryable.return_value = {
        'status': states.SUCCESS,
        'result': 7,
    }

    req.on_failure(_make_worker_lost_einfo())

    req.task.backend.on_chord_part_return.assert_not_called()


def test_on_failure_worker_lost_skips_chord_return_without_redis_helper(app):
    @app.task(shared=False)
    def header_task():
        return 42

    chord_callback = {'task': 'proj.body', 'args': (), 'kwargs': {}}
    body = ((), {}, {'callbacks': None, 'errbacks': None, 'chain': None, 'chord': chord_callback})
    headers = {
        'id': 'chord-header-cache',
        'task': header_task.name,
        'group': 'chord-group-cache',
        'group_index': 0,
    }
    message = Mock()
    message.headers = headers
    message.properties = {'correlation_id': 'chord-header-cache', 'reply_to': ''}
    message.delivery_info = {'routing_key': 'celery'}

    req = Request(
        message,
        on_ack=Mock(),
        on_reject=Mock(),
        app=app,
        task=header_task,
        decoded=True,
        body=body,
    )
    req.task.acks_late = True
    req.task.backend = Mock()
    req.task.backend.max_retries = 3
    req.task.backend._ensure_retryable.return_value = {
        'status': states.SUCCESS,
        'result': 42,
    }

    req.on_failure(_make_worker_lost_einfo())

    req.task.backend.on_chord_part_return.assert_not_called()
    assert req.acknowledged


def test_on_failure_worker_lost_counts_the_header_before_the_ack(app):
    # If the part return raised after the ack, nothing would redeliver the
    # header and the chord would stay PENDING.
    @app.task(shared=False, acks_late=True)
    def header_task():
        return 42

    chord_callback = {'task': 'proj.body', 'args': (), 'kwargs': {}}
    message = Mock()
    message.headers = {'id': 'chord-header-2', 'task': header_task.name,
                       'group': 'chord-group-2', 'group_index': 0}
    message.properties = {'correlation_id': 'chord-header-2', 'reply_to': ''}
    message.delivery_info = {'routing_key': 'celery'}
    calls = Mock()
    req = Request(
        message, on_ack=calls.ack, on_reject=Mock(), app=app,
        task=header_task, decoded=True,
        body=((), {}, {'callbacks': None, 'errbacks': None, 'chain': None,
                       'chord': chord_callback}),
    )
    req.task.backend = _redis_like_backend(42)
    req.task.backend.on_chord_part_return = calls.part_return

    req.on_failure(_make_worker_lost_einfo())

    assert [call[0] for call in calls.mock_calls] == ['part_return', 'ack']
