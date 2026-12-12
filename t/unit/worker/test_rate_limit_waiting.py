from unittest.mock import Mock

import pytest

from celery.worker import control
from celery.worker import state as worker_state
from celery.worker.consumer.consumer import Consumer
from celery.worker.request import Request


class test_rate_limit_waiting_requests:

    @pytest.fixture(autouse=True)
    def clean_worker_state(self):
        worker_state.reset_state()
        yield
        worker_state.reset_state()

    def setup_method(self):
        @self.app.task(shared=False, rate_limit='1/h')
        def limited():
            pass

        self.limited = limited

    def get_consumer(self):
        consumer = Consumer(
            on_task_request=Mock(name='on_task_request'),
            init_callback=Mock(), pool=Mock(), app=self.app, timer=Mock(),
            controller=Mock(), hub=Mock(),
        )
        consumer.qos = Mock()
        return consumer

    def get_request(self, task_id):
        request = Mock(name=task_id, spec=Request)
        request.id = task_id
        request.task_name = self.limited.name
        return request

    def fill_bucket(self, consumer, count=3):
        """Take the only token, then make ``count`` requests wait."""
        bucket = consumer.task_buckets[self.limited.name]
        assert bucket.can_consume(1)
        requests = [self.get_request(f'id-{i}') for i in range(count)]
        for request in requests:
            consumer._limit_task(request, bucket, 1)
        consumer.on_task_request.assert_not_called()
        return bucket, requests

    def test_waiting_request_is_reserved(self):
        consumer = self.get_consumer()
        _, requests = self.fill_bucket(consumer)

        panel = Mock(tset=set)
        assert len(control.reserved(panel)) == 3
        assert set(control.query_task(panel, [r.id for r in requests])) == {
            'id-0', 'id-1', 'id-2'}

    def test_request_waiting_after_its_eta_is_reserved(self):
        consumer = self.get_consumer()
        bucket = consumer.task_buckets[self.limited.name]
        assert bucket.can_consume(1)
        request = self.get_request('id-eta')
        worker_state.task_scheduled(request)

        consumer._limit_post_eta(request, bucket, 1)

        assert request in worker_state.reserved_requests
        assert request not in worker_state.scheduled_requests
        assert request in worker_state.rate_limit_waiting_requests

    def test_removed_rate_limit_releases_waiting_requests(self):
        consumer = self.get_consumer()
        old_bucket, requests = self.fill_bucket(consumer)
        _, entry = consumer._limit_timers[old_bucket]

        self.limited.rate_limit = None
        consumer.reset_rate_limits()

        assert [c.args[0] for c in consumer.on_task_request.call_args_list] == requests
        assert not old_bucket.contents
        consumer.timer.cancel.assert_called_once_with(entry)
        assert old_bucket not in consumer._limit_timers

    def test_new_rate_limit_applies_to_waiting_requests(self):
        consumer = self.get_consumer()
        old_bucket, requests = self.fill_bucket(consumer)
        _, entry = consumer._limit_timers[old_bucket]

        self.limited.rate_limit = '2/h'
        consumer.reset_rate_limits()

        new_bucket = consumer.task_buckets[self.limited.name]
        assert new_bucket is not old_bucket
        assert not old_bucket.contents
        # The new bucket starts with one token, so the first request runs
        # and the others wait in it, in the order they arrived.
        consumer.on_task_request.assert_called_once_with(requests[0])
        assert list(new_bucket.contents) == [
            (requests[1], 1), (requests[2], 1)]
        consumer.timer.cancel.assert_called_once_with(entry)
        assert old_bucket not in consumer._limit_timers
        assert new_bucket in consumer._limit_timers


    def test_eta_request_received_before_the_change_uses_the_new_limit(self):
        # The strategy looks the bucket up when the message arrives, and
        # passes that bucket to _limit_post_eta() when the ETA is reached.
        consumer = self.get_consumer()
        old_bucket = consumer.task_buckets[self.limited.name]
        assert old_bucket.can_consume(1)
        request = self.get_request('id-eta')
        worker_state.task_scheduled(request)

        self.limited.rate_limit = None
        consumer.reset_rate_limits()
        consumer._limit_post_eta(request, old_bucket, 1)

        consumer.on_task_request.assert_called_once_with(request)

    def get_tasks_step(self, consumer_slots):
        from celery.worker.consumer.tasks import Tasks
        self.app.conf.worker_disable_prefetch = True
        c = Mock()
        c.app = self.app
        c.pool.num_processes = consumer_slots
        c.controller.max_concurrency = None
        c.initial_prefetch_count = 8
        c.connection.connection_errors = ()
        c.connection.channel_errors = ()
        c.connection.transport.driver_type = 'redis'
        c.task_consumer.channel.qos.can_consume = Mock(return_value=True)
        c.app.amqp = Mock()
        c.app.amqp.TaskConsumer = Mock(return_value=c.task_consumer)
        Tasks(c).start(c)
        return c.task_consumer.channel.qos

    def test_disable_prefetch_does_not_count_waiting_requests(self):
        consumer = self.get_consumer()
        _, waiting = self.fill_bucket(consumer)
        qos = self.get_tasks_step(consumer_slots=2)

        running = [self.get_request('run-0')]
        worker_state.task_reserved(running[0])
        assert qos.can_consume() is True

        running.append(self.get_request('run-1'))
        worker_state.task_reserved(running[1])
        assert qos.can_consume() is False

    def test_autoscale_does_not_count_waiting_requests(self):
        from celery.worker.autoscale import Autoscaler
        consumer = self.get_consumer()
        _, waiting = self.fill_bucket(consumer)
        running = self.get_request('run-0')
        worker_state.task_reserved(running)

        scaler = Autoscaler(Mock(name='pool'), 10, 0, worker=Mock(name='worker'))
        assert len(worker_state.reserved_requests) == 4
        assert scaler.qty == 1

    def test_reset_state_forgets_waiting_requests(self):
        consumer = self.get_consumer()
        _, waiting = self.fill_bucket(consumer)
        assert len(worker_state.rate_limit_waiting_requests) == 3

        worker_state.reset_state()

        assert not worker_state.rate_limit_waiting_requests

    def test_reset_moves_requests_when_the_timer_cancel_fails(self):
        consumer = self.get_consumer()
        old_bucket, requests = self.fill_bucket(consumer)
        consumer.timer.cancel.side_effect = RuntimeError('cancel failed')

        self.limited.rate_limit = None
        consumer.reset_rate_limits()

        assert [c.args[0] for c in consumer.on_task_request.call_args_list] == requests
        assert old_bucket not in consumer._limit_timers

    def test_reset_moves_requests_from_a_bucket_without_a_timer(self):
        consumer = self.get_consumer()
        old_bucket, requests = self.fill_bucket(consumer)
        consumer._limit_timers.clear()

        self.limited.rate_limit = None
        consumer.reset_rate_limits()

        assert [c.args[0] for c in consumer.on_task_request.call_args_list] == requests
        consumer.timer.cancel.assert_not_called()

    def test_running_request_is_not_waiting(self):
        consumer = self.get_consumer()
        bucket = consumer.task_buckets[self.limited.name]
        request = self.get_request('id-first')

        consumer._limit_task(request, bucket, 1)

        consumer.on_task_request.assert_called_once_with(request)
        assert request in worker_state.reserved_requests
        assert request not in worker_state.rate_limit_waiting_requests
