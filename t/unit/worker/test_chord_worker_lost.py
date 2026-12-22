"""Chord headers whose pool process is lost after SUCCESS was stored (#11038)."""

from unittest.mock import Mock

from billiard.einfo import ExceptionInfo

from celery import states, uuid
from celery.app.task import Context
from celery.backends.cache import CacheBackend
from celery.exceptions import WorkerLostError
from celery.worker.request import Request


class Killed(BaseException):
    """Stands for a SIGKILL: backend cleanup must not run."""


def _worker_lost_einfo():
    try:
        raise WorkerLostError('Worker exited prematurely: signal 9 (SIGKILL)')
    except WorkerLostError:
        return ExceptionInfo(internal=True)


def _header_request(app, task, task_id, group_id, chord_body, group_index):
    message = Mock()
    message.headers = {
        'id': task_id,
        'task': task.name,
        'group': group_id,
        'group_index': group_index,
    }
    message.properties = {'correlation_id': task_id, 'reply_to': ''}
    message.delivery_info = {'routing_key': 'celery'}
    return Request(
        message,
        on_ack=Mock(name='on_ack'),
        on_reject=Mock(name='on_reject'),
        app=app,
        task=task,
        decoded=True,
        body=((), {}, {
            'callbacks': None, 'errbacks': None, 'chain': None,
            'chord': dict(chord_body),
        }),
    )


def _prepare_chord(app):
    app._backend = backend = CacheBackend(backend='memory://', app=app)
    app.conf.task_always_eager = True
    app.conf.task_store_eager_result = True
    app.conf.result_chord_join_timeout = 1
    bodies, errors = [], []

    @app.task(name=f'chord_worker_lost.body.{uuid()}', shared=False)
    def body(results):
        bodies.append(list(results))

    @app.task(name=f'chord_worker_lost.errback.{uuid()}', shared=False)
    def errback(request, exc, traceback):
        errors.append(exc)

    @app.task(name=f'chord_worker_lost.header.{uuid()}', shared=False)
    def header(value):
        return value

    group_id = uuid()
    header_ids = [uuid(), uuid()]
    chord_body = body.s().on_error(errback.s())
    chord_body['chord_size'] = 2
    chord_body.freeze()
    backend.apply_chord(
        (group_id, [app.AsyncResult(task_id) for task_id in header_ids]),
        chord_body,
    )
    return backend, header, group_id, header_ids, chord_body, bodies, errors


def test_chord_completes_when_header_lost_after_success_before_count(app):
    backend, header, group_id, header_ids, chord_body, bodies, errors = (
        _prepare_chord(app)
    )
    first, lost = header_ids
    backend.mark_as_done(first, 1, request=Context(
        id=first, group=group_id, group_index=0, chord=chord_body,
        task=header.name,
    ))
    # The second header stored SUCCESS, then its process died before counting.
    backend.store_result(lost, 2, states.SUCCESS)

    request = _header_request(
        app, header, lost, group_id, chord_body, group_index=1,
    )
    request.task.acks_late = True
    request.on_failure(_worker_lost_einfo())

    assert bodies == [[1, 2]]
    assert errors == []
    assert backend.get_state(lost) == states.SUCCESS
    request.on_ack.assert_called_once()


def test_chord_completes_when_header_lost_after_claim_before_body(app):
    backend, header, group_id, header_ids, chord_body, bodies, errors = (
        _prepare_chord(app)
    )
    first, lost = header_ids
    backend.mark_as_done(first, 1, request=Context(
        id=first, group=group_id, group_index=0, chord=chord_body,
        task=header.name,
    ))
    lost_request = Context(
        id=lost, group=group_id, group_index=1, chord=chord_body,
        task=header.name,
    )
    original_join = backend._complete_chord_once

    def claim_then_die(request, deps):
        claimed = original_join(request, deps)
        if claimed:
            raise Killed()
        return claimed

    backend._complete_chord_once = claim_then_die
    try:
        backend.mark_as_done(lost, 2, request=lost_request)
    except Killed:
        pass
    finally:
        backend._complete_chord_once = original_join

    assert bodies == []
    assert backend.get_state(lost) == states.SUCCESS

    request = _header_request(
        app, header, lost, group_id, chord_body, group_index=1,
    )
    request.task.acks_late = True
    request.on_failure(_worker_lost_einfo())

    assert bodies == [[1, 2]]
    assert errors == []


def test_recover_after_counted_header_does_not_run_body_twice(app):
    backend, header, group_id, header_ids, chord_body, bodies, errors = (
        _prepare_chord(app)
    )
    first, second = header_ids
    backend.mark_as_done(first, 1, request=Context(
        id=first, group=group_id, group_index=0, chord=chord_body,
        task=header.name,
    ))
    backend.mark_as_done(second, 2, request=Context(
        id=second, group=group_id, group_index=1, chord=chord_body,
        task=header.name,
    ))
    assert bodies == [[1, 2]]

    request = _header_request(
        app, header, second, group_id, chord_body, group_index=1,
    )
    request.on_failure(_worker_lost_einfo())

    assert bodies == [[1, 2]]
    assert errors == []
    assert backend.get_state(second) == states.SUCCESS
