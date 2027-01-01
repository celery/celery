from __future__ import annotations

from time import sleep

import pytest
from pytest_celery import CeleryTestSetup

from celery import group
from t.smoke.tasks import long_running_task, noop

RESULT_TIMEOUT = 60
STALE_FD_WARNING = "Encountered error when accessing fd"


class test_prefork_pool_fds_after_broker_restart:
    """Children retired by max-tasks-per-child must not leave fds behind
    for the pool to poll again after the broker connection is lost (#11221).
    """

    @pytest.fixture
    def default_worker_command(self, default_worker_container_cls):
        return default_worker_container_cls.command(
            "--pool=prefork", "--autoscale=6,1", "--max-tasks-per-child=5",
        )

    @pytest.fixture
    def default_worker_env(self, default_worker_env: dict) -> dict:
        default_worker_env["AUTOSCALE_KEEPALIVE"] = "5"
        return default_worker_env

    def test_no_stale_fd_and_tasks_run(self, celery_setup: CeleryTestSetup):
        worker = celery_setup.worker
        queue = worker.worker_queue

        # Enough tasks for every child to be replaced several times.
        for _ in range(3):
            burst = group(long_running_task.si(0.5).set(queue=queue) for _ in range(30))
            assert burst.delay().get(timeout=RESULT_TIMEOUT) == [True] * 30

        sleep(15)  # let the autoscaler shrink the pool
        celery_setup.broker.restart()

        after = group(noop.si().set(queue=queue) for _ in range(12))
        assert after.delay().get(timeout=RESULT_TIMEOUT) == [None] * 12
        assert STALE_FD_WARNING not in worker.logs()
