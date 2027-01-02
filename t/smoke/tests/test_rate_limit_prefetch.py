import pytest
from pytest_celery import RESULT_TIMEOUT, CeleryBrokerCluster, CeleryTestSetup, RedisTestBroker

from celery import Celery
from celery.canvas import group
from t.smoke.tasks import noop, rate_limited_noop

ETA_TASK_LIMIT = 10


@pytest.fixture
def celery_broker_cluster(celery_redis_broker: RedisTestBroker) -> CeleryBrokerCluster:
    # A broker with per-consumer prefetch keeps the old behaviour.
    cluster = CeleryBrokerCluster(celery_redis_broker)
    yield cluster
    cluster.teardown()


def prefetch_count(celery_setup: CeleryTestSetup) -> int:
    stats = celery_setup.app.control.inspect(timeout=RESULT_TIMEOUT).stats()
    (worker_stats,) = stats.values()
    return worker_stats["prefetch_count"]


class test_rate_limited_backlog:
    """#8119: tasks waiting for a rate limit and the prefetch window."""

    def test_other_tasks_are_not_blocked(self, celery_setup: CeleryTestSetup):
        queue = celery_setup.worker.worker_queue
        # rate_limited_noop runs 5 times a second: 16 seconds of work, far
        # more than the worker prefetches.
        backlog = group(rate_limited_noop.s().set(queue=queue) for _ in range(80)).apply_async()
        assert noop.s().apply_async(queue=queue).get(timeout=3) is None
        backlog.get(timeout=RESULT_TIMEOUT)


class test_rate_limited_backlog_with_eta_task_limit:
    @pytest.fixture
    def default_worker_app(self, default_worker_app: Celery) -> Celery:
        app = default_worker_app
        app.conf.worker_prefetch_multiplier = 1
        app.conf.worker_eta_task_limit = ETA_TASK_LIMIT
        return app

    def test_limit_holds_and_prefetch_count_returns(self, celery_setup: CeleryTestSetup):
        queue = celery_setup.worker.worker_queue
        baseline = prefetch_count(celery_setup)
        assert baseline < ETA_TASK_LIMIT
        backlog = group(rate_limited_noop.s().set(queue=queue) for _ in range(40)).apply_async()
        assert prefetch_count(celery_setup) <= ETA_TASK_LIMIT
        backlog.get(timeout=RESULT_TIMEOUT)
        assert prefetch_count(celery_setup) == baseline
