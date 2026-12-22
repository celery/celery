from pytest_celery import RESULT_TIMEOUT, CeleryTestSetup

from t.smoke.tasks import applies_failing_task


class test_apply_with_throw_in_a_worker:
    """#5666: a task applied with throw=True still runs its failure hooks."""

    def test_on_failure_runs_before_the_exception_propagates(self, celery_setup: CeleryTestSetup):
        queue = celery_setup.worker.worker_queue
        assert applies_failing_task.apply_async(queue=queue).get(timeout=RESULT_TIMEOUT) == "handled"
        celery_setup.worker.assert_log_exists("on_failure called for t.smoke.tasks.fails_with_on_failure")
