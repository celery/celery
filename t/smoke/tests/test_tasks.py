from __future__ import annotations

from time import monotonic, sleep

import pytest
from pytest_celery import RESULT_TIMEOUT, CeleryTestSetup, CeleryTestWorker, CeleryWorkerCluster
from tenacity import retry, stop_after_attempt, wait_fixed

from celery import Celery, signature
from celery.exceptions import SoftTimeLimitExceeded, TimeLimitExceeded, WorkerLostError
from t.integration.conftest import get_redis_connection
from t.integration.tasks import add, add_with_result, errback_new_style, identity, sleeping
from t.smoke.conftest import SuiteOperations, TaskTermination
from t.smoke.tasks import (exceeds_time_limit_on_first_delivery, ignores, noop, replace_with_task,
                           self_termination_delay_timeout, self_termination_sigkill_with_retries,
                           soft_time_limit_lower_than_time_limit, soft_time_limit_must_exceed_time_limit)


class test_apply_async:
    def test_apply_async_does_not_alter_cached_execution_options(self, celery_setup: CeleryTestSetup):
        app = celery_setup.app
        app.conf.task_default_queue = celery_setup.worker.worker_queue
        task = app.tasks[add_with_result.name]
        original_options = task._get_exec_options().copy()

        before = app.send_task(task.name, args=(1, 2))
        # Empty options must not cache the task's ignore_result default.
        task.apply_async(args=(3, 4))
        assert task._get_exec_options() == original_options
        after = app.send_task(task.name, args=(5, 6))

        assert before.get(timeout=RESULT_TIMEOUT) == 3
        assert after.get(timeout=RESULT_TIMEOUT) == 11


class test_task_termination(SuiteOperations):
    @pytest.fixture
    def default_worker_app(self, default_worker_app: Celery) -> Celery:
        app = default_worker_app
        app.conf.worker_prefetch_multiplier = 1
        app.conf.worker_concurrency = 1
        return app

    @pytest.mark.parametrize(
        "method,expected_error",
        [
            (TaskTermination.Method.SIGKILL, WorkerLostError),
            (TaskTermination.Method.SYSTEM_EXIT, WorkerLostError),
            (TaskTermination.Method.DELAY_TIMEOUT, TimeLimitExceeded),
            # Exhausting the memory messes up the CI environment
            # (TaskTermination.Method.EXHAUST_MEMORY, WorkerLostError),
        ],
    )
    def test_child_process_respawn(
        self,
        celery_setup: CeleryTestSetup,
        method: TaskTermination.Method,
        expected_error: Exception,
    ):
        pinfo_before = celery_setup.worker.get_running_processes_info(
            ["pid", "name"],
            filters={"name": "celery"},
        )

        pids_before = {item["pid"] for item in pinfo_before}

        with pytest.raises(expected_error):
            self.apply_self_termination_task(celery_setup.worker, method).get()

        # Allowing the worker to respawn the child process before we continue
        @retry(
            stop=stop_after_attempt(42),
            wait=wait_fixed(0.1),
            reraise=True,
        )
        def wait_for_new_child_process():
            pinfo_current = celery_setup.worker.get_running_processes_info(
                ["pid", "name"],
                filters={"name": "celery"},
            )
            pids_current = {item["pid"] for item in pinfo_current}
            # The old child can still be alive when the count is back to
            # two, so wait for a pid that was not there before the task.
            if len(pids_current) != 2 or not pids_current - pids_before:
                assert False, f"Child process did not respawn with method: {method.name}"
            return pids_current

        pids_after = wait_for_new_child_process()
        assert len(pids_before | pids_after) == 3

    @pytest.mark.parametrize(
        "method,expected_log,expected_exception_msg",
        [
            (
                TaskTermination.Method.SIGKILL,
                "Worker exited prematurely: signal 9 (SIGKILL)",
                None,
            ),
            (
                TaskTermination.Method.SYSTEM_EXIT,
                "Worker exited prematurely: exitcode 1",
                None,
            ),
            (
                TaskTermination.Method.DELAY_TIMEOUT,
                "Hard time limit (2s) exceeded for t.smoke.tasks.self_termination_delay_timeout",
                "TimeLimitExceeded(2,)",
            ),
            # Exhausting the memory messes up the CI environment
            # (
            #     TaskTermination.Method.EXHAUST_MEMORY,
            #     "Worker exited prematurely: signal 9 (SIGKILL)",
            #     None,
            # ),
        ],
    )
    def test_terminated_task_logs_correct_error(
        self,
        celery_setup: CeleryTestSetup,
        method: TaskTermination.Method,
        expected_log: str,
        expected_exception_msg: str | None,
    ):
        try:
            self.apply_self_termination_task(celery_setup.worker, method).get()
        except Exception as err:
            assert expected_exception_msg or expected_log in str(err)

        celery_setup.worker.assert_log_exists(expected_log)


class test_retry_on_worker_lost:
    @pytest.fixture
    def default_worker_app(self, default_worker_app: Celery) -> Celery:
        app = default_worker_app
        app.conf.worker_prefetch_multiplier = 1
        app.conf.worker_concurrency = 1
        app.conf.task_acks_late = True
        app.conf.task_reject_on_worker_lost = True
        app.conf.task_retry_on_worker_lost = True
        return app

    def test_task_fails_when_retries_run_out(self, celery_setup: CeleryTestSetup):
        worker = celery_setup.worker
        sig = self_termination_sigkill_with_retries.si().set(queue=worker.worker_queue)
        res = sig.apply_async()

        with pytest.raises(WorkerLostError):
            res.get(timeout=RESULT_TIMEOUT)

        assert worker.logs().count(f"{sig.name}[{res.id}] received") == 3
        assert worker.logs().count(f"{sig.name}[{res.id}] retry:") == 2


class test_replace:
    @pytest.fixture
    def celery_worker_cluster(
        self,
        celery_worker: CeleryTestWorker,
        celery_other_dev_worker: CeleryTestWorker,
    ) -> CeleryWorkerCluster:
        cluster = CeleryWorkerCluster(celery_worker, celery_other_dev_worker)
        yield cluster
        cluster.teardown()

    def test_sanity(self, celery_setup: CeleryTestSetup):
        queues = [w.worker_queue for w in celery_setup.worker_cluster]
        assert len(queues) == 2
        assert queues[0] != queues[1]
        replace_with = signature(identity, args=(40,), queue=queues[1])
        sig1 = replace_with_task.s(replace_with)
        sig2 = add.s(2).set(queue=queues[1])
        c = sig1 | sig2
        r = c.apply_async(queue=queues[0])
        assert r.get(timeout=RESULT_TIMEOUT) == 42


class test_time_limit:
    def test_soft_time_limit_lower_than_time_limit(self, celery_setup: CeleryTestSetup):
        sig = soft_time_limit_lower_than_time_limit.s()
        result = sig.apply_async(queue=celery_setup.worker.worker_queue)
        with pytest.raises(SoftTimeLimitExceeded):
            result.get(timeout=RESULT_TIMEOUT) is None

    def test_soft_time_limit_must_exceed_time_limit(self, celery_setup: CeleryTestSetup):
        sig = soft_time_limit_must_exceed_time_limit.s()
        with pytest.raises(ValueError, match="soft_time_limit must be less than or equal to time_limit"):
            sig.apply_async(queue=celery_setup.worker.worker_queue)

    def test_hard_timeout_worker_remains_functional(self, celery_setup: CeleryTestSetup):
        """Verify the worker remains functional after a hard timeout."""
        timeout_result = self_termination_delay_timeout.apply_async(
            queue=celery_setup.worker.worker_queue,
        )

        with pytest.raises(TimeLimitExceeded):
            timeout_result.get(timeout=RESULT_TIMEOUT)

        result = noop.apply_async(
            queue=celery_setup.worker.worker_queue,
        )

        assert result.get(timeout=RESULT_TIMEOUT) is None

    def test_hard_timeout_calls_the_errback_once(self, celery_setup: CeleryTestSetup):
        """A hard time limit runs the failure handling once (#11090)."""
        queue = celery_setup.worker.worker_queue
        sig = self_termination_delay_timeout.s().set(queue=queue)
        sig.link_error(errback_new_style.s().set(queue=queue))
        task_id = sig.freeze().id
        redis_connection = get_redis_connection()
        redis_connection.delete(task_id)

        with pytest.raises(TimeLimitExceeded):
            sig.apply_async().get(timeout=RESULT_TIMEOUT)

        # The errback counts its calls under the id of the failed task.
        # Give a second call time to arrive before counting.
        sleep(5)
        assert int(redis_connection.get(task_id)) == 1
        redis_connection.delete(task_id)

    def test_hard_timeout_with_requeue_stores_only_the_last_run(self, celery_setup: CeleryTestSetup):
        """A task that is requeued after a hard time limit has not failed (#11090)."""
        queue = celery_setup.worker.worker_queue
        sig = exceeds_time_limit_on_first_delivery.s().set(queue=queue)
        sig.link_error(errback_new_style.s().set(queue=queue))
        task_id = sig.freeze().id
        redis_connection = get_redis_connection()
        redis_connection.delete(task_id)

        assert sig.apply_async().get(timeout=RESULT_TIMEOUT) == "second delivery"

        # The errback counts its calls under the id of the failed task.
        # Give a call time to arrive before checking that none did.
        sleep(5)
        assert redis_connection.get(task_id) is None


class test_task_ignored_event:
    @pytest.fixture
    def default_worker_app(self, default_worker_app: Celery) -> Celery:
        app = default_worker_app
        app.conf.worker_send_task_events = True
        return app

    def watch(self, celery_setup: CeleryTestSetup, sig, until: str):
        """Run ``sig`` and follow its events, as a monitor would, up to ``until``."""
        app = celery_setup.app
        state = app.events.State()
        seen = []
        sent = []
        deadline = monotonic() + RESULT_TIMEOUT

        def on_event(event):
            state.event(event)
            if sent and event.get("uuid") == sent[0].id:
                seen.append(event["type"])
            # Worker heartbeats keep this handler running, so the
            # deadline ends the capture when ``until`` never comes.
            if until in seen or monotonic() > deadline:
                receiver.should_stop = True

        def on_consume_ready(*args, **kwargs):
            sent.append(sig.apply_async(queue=celery_setup.worker.worker_queue))

        with app.connection() as connection:
            receiver = app.events.Receiver(connection, handlers={"*": on_event})
            receiver.on_consume_ready = on_consume_ready
            receiver.capture(wakeup=False)
        return state.tasks[sent[0].id], seen

    def test_ignored_task_ends_as_ignored(self, celery_setup: CeleryTestSetup):
        task, seen = self.watch(celery_setup, ignores.si(), "task-ignored")
        assert seen[-1:] == ["task-ignored"]
        assert task.state == "IGNORED"

    def test_replaced_task_is_not_shown_as_ignored(self, celery_setup: CeleryTestSetup):
        # The replacement sleeps so that every event of the replaced
        # task is in before the last one.
        replace_with = signature(sleeping, args=(2,), queue=celery_setup.worker.worker_queue)
        task, seen = self.watch(celery_setup, replace_with_task.si(replace_with), "task-succeeded")
        assert seen[-1:] == ["task-succeeded"]
        assert "task-ignored" not in seen
        assert task.state == "SUCCESS"
