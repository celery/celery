import re

import pytest
from pytest_celery import CeleryBrokerCluster, CeleryTestSetup
from pytest_docker_tools.wrappers.container import wait_for_callable


@pytest.fixture
def celery_broker_cluster(celery_redis_broker):
    return CeleryBrokerCluster(celery_redis_broker)


@pytest.fixture
def celery_backend_cluster():
    return None


@pytest.fixture
def default_worker_command(request, default_worker_command):
    return [*default_worker_command, '-B', '--pool=' + request.param, '--concurrency=1']


@pytest.fixture
def default_worker_app(default_worker_app, default_worker_container_cls):
    app = default_worker_app
    app.conf.worker_redirect_stdouts_level = 'INFO'
    app.conf.beat_schedule_filename = '/tmp/beat-socket-logging-schedule'
    app.conf.beat_schedule = {
        'socket-logging-probe': {
            'task': 't.smoke.tasks.noop',
            'schedule': 0.5,
            'options': {'queue': default_worker_container_cls.worker_queue()},
        },
    }
    return app


@pytest.fixture
def default_worker_initial_content(default_worker_initial_content):
    # Register only in this test's worker, without changing logging in pytest
    # or other smoke tests. Both sockets must be open before beat forks.
    default_worker_initial_content['app.py'] += b'''
import logging
from logging.handlers import DatagramHandler, SysLogHandler
from celery.signals import after_setup_logger

@after_setup_logger.connect(weak=False)
def add_socket_handlers(logger, **kwargs):
    logger.addHandler(SysLogHandler(address=('127.0.0.1', 19514)))
    logger.addHandler(DatagramHandler('127.0.0.1', 19518))
    logger.info('Open socket log handlers before beat forks')
'''
    return default_worker_initial_content


class test_embedded_beat_logging:

    @pytest.mark.parametrize('default_worker_command', ['solo', 'prefork'], indirect=True)
    def test_socket_handlers_survive_startup(self, celery_setup: CeleryTestSetup, default_worker_command):
        worker = celery_setup.worker
        # A dispatch log precedes publication. Wait for actual task successes
        # to confirm that the schedule was opened and beat kept publishing.
        wait_for_callable(
            message='Waiting for periodic tasks from embedded beat',
            func=lambda: len(re.findall(
                r'Task t\.smoke\.tasks\.noop\[[^]]+\] succeeded', worker.logs(),
            )) >= 2,
            timeout=30,
        )
        logs = worker.logs()
        assert 'beat: Starting...' in logs
        assert 'Open socket log handlers before beat forks' in logs
        assert 'Logging error' not in logs, logs
        assert 'Bad file descriptor' not in logs, logs
        assert 'Socket operation on non-socket' not in logs, logs
