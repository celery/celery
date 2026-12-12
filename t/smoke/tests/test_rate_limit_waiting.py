import time

from pytest_celery import RESULT_TIMEOUT, CeleryTestSetup

from t.smoke.tasks import rate_limited_noop


def _wait_until(predicate, timeout=RESULT_TIMEOUT, interval=0.5):
    deadline = time.monotonic() + timeout
    result = predicate()
    while not result and time.monotonic() < deadline:
        time.sleep(interval)
        result = predicate()
    return result


class test_rate_limit_waiting:
    """#11091: tasks that wait for a rate limit show in inspect, and follow
    a limit changed with ``control.rate_limit()``."""

    def test_waiting_tasks_are_reserved_and_follow_a_new_limit(self, celery_setup: CeleryTestSetup):
        app = celery_setup.app
        hostname = celery_setup.worker.hostname()
        queue = celery_setup.worker.worker_queue
        name = rate_limited_noop.name

        def set_rate_limit(limit):
            replies = app.control.rate_limit(
                name, limit, destination=[hostname], reply=True, timeout=RESULT_TIMEOUT)
            assert replies and 'ok' in replies[0][hostname], replies

        def reserved_ids():
            inspect = app.control.inspect(destination=[hostname], timeout=RESULT_TIMEOUT)
            return {r['id'] for r in (inspect.reserved() or {}).get(hostname, [])}

        # One task an hour: the first one runs and the others wait.
        set_rate_limit('1/h')
        results = [rate_limited_noop.s().apply_async(queue=queue) for _ in range(4)]
        waiting = {r.id for r in results[1:]}
        results[0].get(timeout=RESULT_TIMEOUT)

        assert _wait_until(lambda: reserved_ids() == waiting), reserved_ids()
        inspect = app.control.inspect(destination=[hostname], timeout=RESULT_TIMEOUT)
        found = (inspect.query_task(*waiting) or {}).get(hostname, {})
        assert {task_id: state for task_id, (state, _) in found.items()} == dict.fromkeys(waiting, 'reserved')

        set_rate_limit('100/s')
        for result in results[1:]:
            result.get(timeout=30)
        assert _wait_until(lambda: not reserved_ids())
