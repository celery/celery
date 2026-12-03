import pytest
from pytest_celery import RESULT_TIMEOUT, CeleryBrokerCluster, CeleryTestSetup, RabbitMQTestBroker

from t.smoke.tasks import noop, sleep_with_slow_ack


@pytest.fixture
def celery_broker_cluster(celery_rabbitmq_broker: RabbitMQTestBroker) -> CeleryBrokerCluster:
    cluster = CeleryBrokerCluster(celery_rabbitmq_broker)
    yield cluster
    cluster.teardown()


class test_gevent_revoke_acknowledges_once:
    """#11140: revoking a running late-ack task acknowledges its message once.

    With the gevent pool the greenlet that handles the revoke and the task's
    own greenlet, which the revoke kills, both acknowledge the request.
    """

    @pytest.fixture
    def default_worker_command(self, default_worker_container_cls):
        return default_worker_container_cls.command("--pool=gevent", "--concurrency=4")

    def test_revoke_with_terminate(self, celery_setup: CeleryTestSetup):
        worker = celery_setup.worker
        queue = worker.worker_queue
        result = sleep_with_slow_ack.apply_async(queue=queue)
        worker.assert_log_exists(f"sleep_with_slow_ack[{result.id}] received")
        celery_setup.app.control.revoke(result.id, terminate=True)
        worker.assert_log_exists(f"Terminating {result.id}")
        # The worker is still up and takes new work.
        assert noop.s().apply_async(queue=queue).get(timeout=RESULT_TIMEOUT) is None
        worker.assert_log_does_not_exist("Message already acknowledged", timeout=3)
