"""A worker that sends groups without waiting keeps no finished channels (#6963)."""
import pytest
from pytest_celery import RESULT_TIMEOUT, CeleryBackendCluster, CeleryTestSetup, RedisTestBackend

from t.smoke.tasks import count_result_channels, send_groups_without_waiting


@pytest.fixture
def celery_backend_cluster(celery_redis_backend: RedisTestBackend) -> CeleryBackendCluster:
    cluster = CeleryBackendCluster(celery_redis_backend)
    yield cluster
    cluster.teardown()


class test_worker_sends_groups_without_waiting:
    """#6963: a task that sends groups and doesn't wait for their results."""

    @pytest.fixture
    def default_worker_command(self, default_worker_container_cls):
        # One pool process, so both tasks below run in the same one.
        return default_worker_container_cls.command("--concurrency=1")

    def test_result_consumer_forgets_finished_groups(self, celery_setup: CeleryTestSetup):
        queue = celery_setup.worker.worker_queue
        send_groups_without_waiting.apply_async((200,), queue=queue).get(timeout=RESULT_TIMEOUT)
        kept = count_result_channels.apply_async((60,), queue=queue).get(timeout=RESULT_TIMEOUT)
        # The 60 groups just sent are still subscribed: two tasks each.
        assert kept <= 2 * 60 + 20
