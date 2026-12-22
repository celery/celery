import os
import pickle
import sys
from importlib import import_module
from time import monotonic, time
from unittest.mock import Mock, patch

import pytest

from celery import uuid
from celery.exceptions import ImproperlyConfigured, WorkerShutdown, WorkerTerminate
from celery.platforms import EX_OK
from celery.utils.collections import LimitedSet
from celery.worker import state


@pytest.fixture
def reset_state():
    yield
    state.reset_state()


class MockShelve(dict):
    filename = None
    in_sync = False
    closed = False

    def open(self, filename, **kwargs):
        self.filename = filename
        return self

    def sync(self):
        self.in_sync = True

    def close(self):
        self.closed = True


class MyPersistent(state.Persistent):
    storage = MockShelve()


class test_maybe_shutdown:

    def teardown_method(self):
        state.should_stop = None
        state.should_terminate = None

    def test_should_stop(self):
        state.should_stop = True
        with pytest.raises(WorkerShutdown):
            state.maybe_shutdown()
        state.should_stop = 0
        with pytest.raises(WorkerShutdown):
            state.maybe_shutdown()
        state.should_stop = False
        try:
            state.maybe_shutdown()
        except SystemExit:
            raise RuntimeError('should not have exited')
        state.should_stop = None
        try:
            state.maybe_shutdown()
        except SystemExit:
            raise RuntimeError('should not have exited')

        state.should_stop = 0
        try:
            state.maybe_shutdown()
        except SystemExit as exc:
            assert exc.code == 0
        else:
            raise RuntimeError('should have exited')

        state.should_stop = 303
        try:
            state.maybe_shutdown()
        except SystemExit as exc:
            assert exc.code == 303
        else:
            raise RuntimeError('should have exited')

    @pytest.mark.parametrize('should_stop', (None, False, True, EX_OK))
    def test_should_terminate(self, should_stop):
        state.should_stop = should_stop
        state.should_terminate = True
        with pytest.raises(WorkerTerminate):
            state.maybe_shutdown()


@pytest.mark.usefixtures('reset_state')
class test_merge_revoked:

    def test_nothing(self):
        size = len(state.revoked)
        state.merge_revoked(None)
        state.merge_revoked([])
        state.merge_revoked({})
        assert len(state.revoked) == size

    def test_ids_only(self):
        ahead = monotonic() + 10 ** 6
        try:
            state.merge_revoked({'from-dict': [ahead, 0, 'from-dict']})
            state.merge_revoked(['from-list'])
            stamps = state.revoked.as_dict()
            assert stamps['from-dict'] <= monotonic()
            assert stamps['from-list'] <= monotonic()
        finally:
            state.revoked.discard('from-dict')
            state.revoked.discard('from-list')


class test_Persistent:

    @pytest.fixture
    def p(self):
        return MyPersistent(state, filename='celery-state')

    def test_close_twice(self, p):
        p._is_open = False
        p.close()

    def test_constructor(self, p):
        assert p.db == {}
        assert p.db.filename == p.filename

    def test_save(self, p):
        p.db['foo'] = 'bar'
        p.save()
        assert p.db.in_sync
        assert p.db.closed

    def add_revoked(self, p, *ids):
        for id in ids:
            p.db.setdefault('revoked', LimitedSet()).add(id)

    def test_merge(self, p, data=['foo', 'bar', 'baz']):
        state.revoked.update(data)
        p.merge()
        for item in data:
            assert item in state.revoked

    def test_merge_stamps_saved_items_locally(self, p):
        # The stamps in the state db count from the boot of the host the
        # worker ran on; after a reboot they are ahead of the clock.
        saved = LimitedSet()
        saved.add('rebooted', now=monotonic() + 10 ** 6)
        p.db['zrevoked'] = p.compress(p._dumps(saved))
        p.merge()
        assert 'rebooted' in state.revoked
        assert state.revoked.as_dict()['rebooted'] <= monotonic()
        state.revoked.discard('rebooted')

    def test_merge_dict(self, p):
        p.clock = Mock()
        p.clock.adjust.return_value = 626
        d = {'revoked': {'abc': time()}, 'clock': 313}
        p._merge_with(d)
        p.clock.adjust.assert_called_with(313)
        assert d['clock'] == 626
        assert 'abc' in state.revoked

    def test_sync_clock_and_purge(self, p):
        passthrough = Mock()
        passthrough.side_effect = lambda x: x
        with patch('celery.worker.state.revoked') as revoked:
            d = {'clock': 0}
            p.clock = Mock()
            p.clock.forward.return_value = 627
            p._dumps = passthrough
            p.compress = passthrough
            p._sync_with(d)
            revoked.purge.assert_called_with()
            assert d['clock'] == 627
            assert 'revoked' not in d
            assert d['zrevoked'] is revoked

    def test_sync(self, p,
                  data1=['foo', 'bar', 'baz'], data2=['baz', 'ini', 'koz']):
        self.add_revoked(p, *data1)
        for item in data2:
            state.revoked.add(item)
        p.sync()

        assert p.db['zrevoked']
        pickled = p.decompress(p.db['zrevoked'])
        assert pickled
        saved = pickle.loads(pickled)
        for item in data2:
            assert item in saved


class SimpleReq:

    def __init__(self, name):
        self.id = uuid()
        self.name = name


@pytest.mark.usefixtures('reset_state')
class test_state:

    def test_accepted(self, requests=[SimpleReq('foo'),
                                      SimpleReq('bar'),
                                      SimpleReq('baz'),
                                      SimpleReq('baz')]):
        for request in requests:
            state.task_accepted(request)
        for req in requests:
            assert req in state.active_requests
        assert state.total_count['foo'] == 1
        assert state.total_count['bar'] == 1
        assert state.total_count['baz'] == 2

    def test_accepted_counter_increment(self):
        """Test that task_accepted correctly increments per-task and overall counters."""
        # Test single task
        request1 = SimpleReq('task1')
        state.task_accepted(request1)
        assert state.total_count['task1'] == 1
        assert state.all_total_count[0] == 1

        # Test repeated calls for same task
        request2 = SimpleReq('task1')
        state.task_accepted(request2)
        assert state.total_count['task1'] == 2
        assert state.all_total_count[0] == 2

        # Test different task names are counted independently
        request3 = SimpleReq('task2')
        state.task_accepted(request3)
        assert state.total_count['task1'] == 2
        assert state.total_count['task2'] == 1
        assert state.all_total_count[0] == 3

    def test_ready(self, requests=[SimpleReq('foo'),
                                   SimpleReq('bar')]):
        for request in requests:
            state.task_accepted(request)
        assert len(state.active_requests) == 2
        for request in requests:
            state.task_ready(request)
        assert len(state.active_requests) == 0

    def test_scheduled(self):
        request = SimpleReq('foo')
        state.task_scheduled(request)
        assert request in state.scheduled_requests
        assert request not in state.reserved_requests
        assert state.requests[request.id] is request

    def test_reserved_discards_scheduled(self):
        request = SimpleReq('foo')
        state.task_scheduled(request)
        assert request in state.scheduled_requests

        state.task_reserved(request)
        assert request not in state.scheduled_requests
        assert request in state.reserved_requests

    def test_ready_discards_scheduled(self):
        request = SimpleReq('foo')
        state.task_scheduled(request)
        assert request in state.scheduled_requests

        state.task_ready(request)
        assert request not in state.scheduled_requests
        assert request.id not in state.requests

    def test_scheduled_is_noop_when_already_reserved(self):
        """Regression: with a threaded timer (``celery.utils.timer2.Timer``,
        used by the non-eventloop pools) an ETA already in the past fires on
        the timer thread immediately, so ``apply_eta_task()`` ->
        ``task_reserved()`` can run *before* the strategy reaches
        ``task_scheduled()``.  Re-adding the request to
        ``scheduled_requests`` then would misreport its state and let
        ``Consumer.on_close()`` drop a still-running task from ``requests``.
        """
        request = SimpleReq('foo')
        state.task_reserved(request)

        state.task_scheduled(request)

        assert request not in state.scheduled_requests
        assert request in state.reserved_requests
        assert state.requests[request.id] is request

    def test_scheduled_is_noop_when_already_active(self):
        request = SimpleReq('foo')
        state.task_accepted(request)

        state.task_scheduled(request)

        assert request not in state.scheduled_requests
        assert request in state.active_requests
        assert state.requests[request.id] is request

    def test_reset_state_clears_scheduled(self):
        state.task_scheduled(SimpleReq('foo'))
        assert len(state.scheduled_requests) == 1
        state.reset_state()
        assert len(state.scheduled_requests) == 0


class test_state_configuration():

    @staticmethod
    def import_state():
        worker_package = import_module('celery.worker')
        original = sys.modules['celery.worker.state']
        try:
            with patch.dict(sys.modules):
                del sys.modules['celery.worker.state']
                return import_module('celery.worker.state')
        finally:
            # ``import_module`` also rebinds the ``state`` attribute on the
            # ``celery.worker`` package, and ``patch.dict`` only restores
            # ``sys.modules``.  Without putting the original back, every
            # later ``from celery.worker import state`` would hand out this
            # throwaway copy -- with its own empty ``requests`` /
            # ``*_requests`` containers -- while the rest of celery (e.g.
            # ``celery.worker.consumer.consumer``) keeps using the real
            # ones, so any test touching both would silently work on two
            # different sets of state.
            worker_package.state = original

    @patch.dict(os.environ, {
        'CELERY_WORKER_REVOKES_MAX': '50001',
        'CELERY_WORKER_SUCCESSFUL_MAX': '1001',
        'CELERY_WORKER_REVOKE_EXPIRES': '10801',
        'CELERY_WORKER_SUCCESSFUL_EXPIRES': '10801',
    })
    def test_custom_configuration(self):
        state = self.import_state()
        assert state.REVOKES_MAX == 50001
        assert state.SUCCESSFUL_MAX == 1001
        assert state.REVOKE_EXPIRES == 10801
        assert state.SUCCESSFUL_EXPIRES == 10801

    def test_default_configuration(self):
        state = self.import_state()
        assert state.REVOKES_MAX == 50000
        assert state.SUCCESSFUL_MAX == 1000
        assert state.REVOKE_EXPIRES == 10800
        assert state.SUCCESSFUL_EXPIRES == 10800

    def test_default_float_type_preserved(self):
        """Ensure float defaults remain float type, not int."""
        state = self.import_state()
        assert isinstance(state.REVOKE_EXPIRES, float)
        assert isinstance(state.SUCCESSFUL_EXPIRES, float)

    @patch.dict(os.environ, {
        'CELERY_WORKER_REVOKES_MAX': 'abc',
    })
    def test_malformed_revokes_max_raises_improperly_configured(self):
        with pytest.raises(ImproperlyConfigured) as exc_info:
            self.import_state()
        assert 'CELERY_WORKER_REVOKES_MAX' in str(exc_info.value)
        assert 'expected int' in str(exc_info.value)
        assert 'abc' in str(exc_info.value)

    @patch.dict(os.environ, {
        'CELERY_WORKER_SUCCESSFUL_MAX': 'not_a_number',
    })
    def test_malformed_successful_max_raises_improperly_configured(self):
        with pytest.raises(ImproperlyConfigured) as exc_info:
            self.import_state()
        assert 'CELERY_WORKER_SUCCESSFUL_MAX' in str(exc_info.value)
        assert 'expected int' in str(exc_info.value)
        assert 'not_a_number' in str(exc_info.value)

    @patch.dict(os.environ, {
        'CELERY_WORKER_REVOKE_EXPIRES': 'invalid_float',
    })
    def test_malformed_revoke_expires_raises_improperly_configured(self):
        with pytest.raises(ImproperlyConfigured) as exc_info:
            self.import_state()
        assert 'CELERY_WORKER_REVOKE_EXPIRES' in str(exc_info.value)
        assert 'expected float' in str(exc_info.value)
        assert 'invalid_float' in str(exc_info.value)

    @patch.dict(os.environ, {
        'CELERY_WORKER_SUCCESSFUL_EXPIRES': 'xyz',
    })
    def test_malformed_successful_expires_raises_improperly_configured(self):
        with pytest.raises(ImproperlyConfigured) as exc_info:
            self.import_state()
        assert 'CELERY_WORKER_SUCCESSFUL_EXPIRES' in str(exc_info.value)
        assert 'expected float' in str(exc_info.value)
        assert 'xyz' in str(exc_info.value)
