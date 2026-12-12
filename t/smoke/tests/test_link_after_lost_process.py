import pytest
from pytest_celery import RESULT_TIMEOUT, CeleryTestSetup

from t.smoke.tasks import (exceed_time_limit_before_storing_result, identity, log_errback,
                           lose_process_before_storing_result)


class test_link_sent_before_the_process_is_lost:
    """#10954: a task that sent its link has one outcome, not two."""

    @pytest.mark.parametrize(
        "task",
        [lose_process_before_storing_result, exceed_time_limit_before_storing_result],
    )
    def test_task_succeeds_and_errback_does_not_run(self, celery_setup: CeleryTestSetup, task):
        queue = celery_setup.worker.worker_queue
        link = identity.s().set(queue=queue)
        link_result = link.freeze()
        result = task.apply_async(queue=queue, link=link, link_error=log_errback.s())
        assert link_result.get(timeout=RESULT_TIMEOUT) == 1
        assert result.get(timeout=RESULT_TIMEOUT) == 1
        celery_setup.worker.assert_log_does_not_exist("log_errback called")
