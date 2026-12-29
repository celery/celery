from __future__ import annotations

from time import sleep

import pytest
from pytest_celery import RESULT_TIMEOUT, CeleryTestSetup

from celery import Celery
from celery.exceptions import TaskRevokedError
from t.smoke.tasks import long_running_task, noop


class RevokeQueued:
    """#11078: a task revoked or expired while it waits inside the pool is not run."""

    @pytest.fixture
    def default_worker_app(self, default_worker_app: Celery) -> Celery:
        app = default_worker_app
        app.conf.worker_prefetch_multiplier = 4
        return app

    def send_blocker_and_waiting(self, celery_setup: CeleryTestSetup, **options):
        queue = celery_setup.worker.worker_queue
        blocker = long_running_task.s(8).apply_async(queue=queue)
        celery_setup.worker.wait_for_log("Starting long running task")
        waiting = noop.s().apply_async(queue=queue, **options)
        # The pool has one slot, so the worker hands this task to the pool
        # while the first one still runs.
        celery_setup.worker.wait_for_log(f"t.smoke.tasks.noop[{waiting.id}] received")
        return blocker, waiting

    def assert_did_not_run(self, celery_setup: CeleryTestSetup, waiting):
        # The result is REVOKED on its own even when the task ran, so check
        # the worker. A later task gives it time to log the first one.
        queue = celery_setup.worker.worker_queue
        noop.s().apply_async(queue=queue).get(timeout=RESULT_TIMEOUT)
        assert f"t.smoke.tasks.noop[{waiting.id}] succeeded" not in celery_setup.worker.logs()

    def test_revoked_while_waiting(self, celery_setup: CeleryTestSetup):
        blocker, waiting = self.send_blocker_and_waiting(celery_setup)
        # "received" is logged just before the hand-off to the pool. Give the
        # worker time to finish it, so the revoke arrives while the task waits
        # in the pool and not before.
        sleep(2)
        waiting.revoke()
        assert blocker.get(timeout=RESULT_TIMEOUT) is True
        with pytest.raises(TaskRevokedError):
            waiting.get(timeout=RESULT_TIMEOUT)
        self.assert_did_not_run(celery_setup, waiting)

    def test_expired_while_waiting(self, celery_setup: CeleryTestSetup):
        blocker, waiting = self.send_blocker_and_waiting(celery_setup, expires=3)
        assert blocker.get(timeout=RESULT_TIMEOUT) is True
        with pytest.raises(TaskRevokedError):
            waiting.get(timeout=RESULT_TIMEOUT)
        self.assert_did_not_run(celery_setup, waiting)


class test_revoke_queued_threads(RevokeQueued):
    @pytest.fixture
    def default_worker_command(self, default_worker_container_cls):
        return default_worker_container_cls.command("--pool=threads", "--concurrency=1")


class test_revoke_queued_gevent(RevokeQueued):
    @pytest.fixture
    def default_worker_command(self, default_worker_container_cls):
        return default_worker_container_cls.command("--pool=gevent", "--concurrency=1")
