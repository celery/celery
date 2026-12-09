import os
import pickle
from struct import pack
from unittest.mock import Mock

import pytest

from celery.concurrency.asynpool import AsynPool, ResultHandler


def make_connection(fd):
    connection = Mock(closed=False)
    connection.fileno.return_value = fd

    def close():
        connection.closed = True
        connection.fileno.side_effect = OSError('handle is closed')

    connection.close.side_effect = close
    return connection


@pytest.fixture
def exited_pool():
    def create(synack=False, outq_fd=102):
        inq = Mock(_reader=make_connection(100),
                   _writer=make_connection(101))
        outq = Mock(_reader=make_connection(outq_fd),
                    _writer=make_connection(103))
        synq = (Mock(_reader=make_connection(104),
                     _writer=make_connection(105)) if synack else None)
        queues = inq, outq, synq
        proc = Mock(inq=inq, outq=outq, synq=synq, dead=False,
                    inqW_fd=101, outqR_fd=outq_fd,
                    synqW_fd=105 if synack else None)
        proc._is_alive.return_value = False
        pool = Mock(spec=AsynPool)
        pool._queues = {queues: proc}
        pool._waiting_to_start = {proc}
        pool._fileno_to_inq = {proc.inqW_fd: proc}
        pool._fileno_to_outq = {proc.outqR_fd: proc}
        pool._fileno_to_synq = {proc.synqW_fd: proc}
        pool._all_inqueues = {proc.inqW_fd}
        pool._busy_workers = set()
        pool._active_writes = set()
        pool._active_writers = set()
        pool._cache = {}
        pool._pool = []
        pool.timers = {}
        pool._registered_with_event_loop = False
        pool.handle_result_event = Mock()
        pool.on_poll_start = Mock()
        pool._put_back = Mock()
        pool.on_inqueue_close = Mock()
        pool.hub_remove = Mock()
        pool.destroy_queues.side_effect = lambda q, p: AsynPool.destroy_queues(
            pool, q, p)
        pool._find_worker_queues.side_effect = lambda p: AsynPool._find_worker_queues(pool, p)
        pool.create_process_queues.return_value = (Mock(), Mock(), None)
        return pool, proc, queues

    return create


class test_AsynPool_queue_cleanup:
    def test_missing_queues_cleans_dead_process_before_reregistering(
            self, exited_pool):
        pool, proc, _ = exited_pool(synack=True)
        replacement = Mock(name='replacement')
        pool._queues = {(Mock(), Mock(), None): replacement}
        pool._fileno_to_inq[106] = replacement
        pool._fileno_to_outq[107] = replacement
        pool._fileno_to_synq[108] = replacement
        pool._all_inqueues.add(106)
        pool._busy_workers.add(proc.inqW_fd)
        pool._active_writes.add(proc.inqW_fd)
        pool._registered_with_event_loop = True
        pool._result_handler = Mock()
        hub = Mock()
        AsynPool._create_process_handlers(pool, hub)

        AsynPool.on_partial_read(
            pool, Mock(spec=['_accepted'], _accepted=False), proc)
        pool.on_process_down(proc)
        AsynPool.register_with_event_loop(pool, hub)

        readers = [call.args[0] for call in hub.add_reader.call_args_list]
        assert proc.dead
        assert proc.outqR_fd not in readers
        assert 107 in readers
        assert proc not in pool._fileno_to_outq.values()
        assert proc not in pool._fileno_to_synq.values()
        assert proc not in pool._fileno_to_inq.values()
        assert pool._fileno_to_outq[107] is replacement
        assert pool._fileno_to_synq[108] is replacement
        assert pool._fileno_to_inq[106] is replacement
        assert proc.inqW_fd not in pool._all_inqueues
        assert proc.inqW_fd not in pool._busy_workers
        assert proc.inqW_fd not in pool._active_writes
        assert proc not in pool._waiting_to_start

    @pytest.mark.parametrize('synack', [False, True])
    def test_partial_read_removes_exited_process_indices(
            self, exited_pool, synack):
        pool, proc, queues = exited_pool(synack)
        AsynPool._create_process_handlers(pool, Mock())
        job = Mock(spec=['_accepted'], _accepted=False)

        AsynPool.on_partial_read(pool, job, proc)
        pool.on_process_down(proc)

        assert proc.dead
        assert proc not in pool._fileno_to_outq.values()
        assert proc not in pool._fileno_to_synq.values()
        assert queues not in pool._queues
        assert len(pool._queues) == 1
        pool._put_back.assert_called_once_with(job)

    @pytest.mark.parametrize('synack', [False, True])
    @pytest.mark.parametrize('already_closed', [False, True])
    def test_destroy_queues_removes_indices(
            self, exited_pool, synack, already_closed):
        pool, proc, queues = exited_pool(synack)
        if already_closed:
            for queue in queues:
                if queue:
                    queue._reader.close()
                    queue._writer.close()

        assert AsynPool.destroy_queues(pool, queues, proc) == 1
        assert pool._fileno_to_outq == {}
        assert pool._fileno_to_synq == {}
        assert proc not in pool._waiting_to_start
        assert AsynPool.destroy_queues(pool, queues, proc) == 0

    @pytest.mark.parametrize('synack', [False, True])
    def test_destroy_queues_preserves_new_fd_owners(self, exited_pool, synack):
        pool, proc, queues = exited_pool(synack)
        for queue in queues:
            if queue:
                queue._reader.close()
                queue._writer.close()
        replacement = Mock(name='replacement')
        pool._fileno_to_outq[proc.outqR_fd] = replacement
        pool._fileno_to_synq[proc.synqW_fd] = replacement

        AsynPool.destroy_queues(pool, queues, proc)

        assert pool._fileno_to_outq.get(proc.outqR_fd) is replacement
        assert pool._fileno_to_synq.get(proc.synqW_fd) is replacement

    def test_reregister_does_not_consume_task_from_reused_fd(self, exited_pool):
        reader, writer = os.pipe()
        os.set_blocking(reader, False)
        try:
            # Model an old result fd being reused by a new task pipe.
            # Queue connections are mocked; the replacement pipe is real.
            pool, proc, queues = exited_pool(outq_fd=reader)
            AsynPool.on_partial_read(
                pool, Mock(spec=['_accepted'], _accepted=False), proc)

            handler = ResultHandler(
                Mock(), Mock(), {}, Mock(), Mock(), Mock(), Mock(), Mock(),
                fileno_to_outq=pool._fileno_to_outq,
                on_process_alive=Mock(), on_job_ready=Mock(),
            )
            handler.on_state_change = Mock()
            pool._result_handler = handler
            hub = Mock(readers={})
            hub.add_reader.side_effect = lambda fd, callback, *args: hub.readers.update({fd: (callback, args)})
            hub.remove_reader.side_effect = lambda fd: hub.readers.pop(fd, None)
            AsynPool.register_with_event_loop(pool, hub)

            body = pickle.dumps(('task', ('task-id',)), pickle.HIGHEST_PROTOCOL)
            payload = pack('>i', len(body)) + body
            os.write(writer, payload)
            if reader in hub.readers:
                callback, args = hub.readers[reader]
                callback(*args)

            handler.on_state_change.assert_not_called()
            assert os.read(reader, len(payload)) == payload
        finally:
            os.close(reader)
            os.close(writer)
