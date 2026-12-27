"""Internal worker state (global).

This includes the currently active and reserved tasks,
statistics, and revoked tasks.
"""
import os
import platform
import shelve
import sys
import threading
import weakref
import zlib
from collections import Counter

from kombu.serialization import pickle, pickle_protocol
from kombu.utils.objects import cached_property

from celery import __version__
from celery.exceptions import ImproperlyConfigured, WorkerShutdown, WorkerTerminate
from celery.utils.collections import LimitedSet

__all__ = (
    'SOFTWARE_INFO', 'reserved_requests', 'active_requests',
    'scheduled_requests', 'total_count', 'revoked', 'task_reserved',
    'task_scheduled', 'maybe_shutdown', 'task_accepted', 'task_ready',
    'merge_revoked', 'Persistent',
)


def _int_env(name: str, default: int) -> int:
    """Parse an integer environment variable with proper error handling."""
    value = os.environ.get(name)
    if value is None:
        return default

    try:
        return int(value)
    except ValueError as exc:
        raise ImproperlyConfigured(
            f"Invalid value for {name}: expected int, got {value!r}"
        ) from exc


def _float_env(name: str, default: float) -> float:
    """Parse a float environment variable with proper error handling."""
    value = os.environ.get(name)
    if value is None:
        return float(default)

    try:
        return float(value)
    except ValueError as exc:
        raise ImproperlyConfigured(
            f"Invalid value for {name}: expected float, got {value!r}"
        ) from exc


#: Worker software/platform information.
SOFTWARE_INFO = {
    'sw_ident': 'py-celery',
    'sw_ver': __version__,
    'sw_sys': platform.system(),
}

#: maximum number of revokes to keep in memory.
REVOKES_MAX = _int_env('CELERY_WORKER_REVOKES_MAX', 50000)

#: maximum number of successful tasks to keep in memory.
SUCCESSFUL_MAX = _int_env('CELERY_WORKER_SUCCESSFUL_MAX', 1000)

#: how many seconds a revoke will be active before
#: being expired when the max limit has been exceeded.
REVOKE_EXPIRES = _float_env('CELERY_WORKER_REVOKE_EXPIRES', 10800)

#: how many seconds a successful task will be cached in memory
#: before being expired when the max limit has been exceeded.
SUCCESSFUL_EXPIRES = _float_env('CELERY_WORKER_SUCCESSFUL_EXPIRES', 10800)

#: Mapping of reserved task_id->Request.
requests = {}

#: set of all reserved :class:`~celery.worker.request.Request`'s.
reserved_requests = weakref.WeakSet()

#: set of currently active :class:`~celery.worker.request.Request`'s.
active_requests = weakref.WeakSet()

#: set of :class:`~celery.worker.request.Request`'s scheduled for an
#: ETA/countdown and not yet handed over to the pool.
#:
#: A request is discarded from here by :func:`task_reserved` once its
#: ETA/countdown has elapsed.  Note that for a rate-limited task the ETA
#: firing only moves the request into its token bucket
#: (``Consumer._limit_post_eta``); it stays in this set until a token frees
#: up and ``Consumer._limit_move_to_pool`` reserves it, so such a request
#: keeps reporting ``scheduled`` after its ETA has passed even though
#: ``inspect scheduled`` no longer lists it.
scheduled_requests = weakref.WeakSet()

#: A limited set of successful :class:`~celery.worker.request.Request`'s.
successful_requests = LimitedSet(maxlen=SUCCESSFUL_MAX,
                                 expires=SUCCESSFUL_EXPIRES)

#: count of tasks accepted by the worker, sorted by type.
total_count = Counter()

#: count of all tasks accepted by the worker
all_total_count = [0]

#: the list of currently revoked tasks.  Persistent if ``statedb`` set.
revoked = LimitedSet(maxlen=REVOKES_MAX, expires=REVOKE_EXPIRES)

#: Mapping of stamped headers flagged for revoking.
revoked_stamps = {}

#: Lock serializing updates to :data:`revoked_stamps`.
revoked_stamps_lock = threading.Lock()


def merge_revoked(task_ids):
    """Add task ids revoked elsewhere: on another worker, or before a restart.

    Only the ids are taken, stamped with the local clock; the stamps they
    may come with are dropped.  :data:`revoked` stamps its items with
    :func:`time.monotonic`, which counts from the boot of the host, so a
    stamp taken on another host (received on mingle) or before a reboot
    (read from the state db) is not comparable with the local ones: a
    stamp ahead of the local clock never expires here, and once such
    stamps fill the set up to its limit, every id revoked here is purged
    as the oldest one the moment it is added.  The ids received live
    ``REVOKE_EXPIRES`` seconds from now on rather than from the time they
    were revoked.

    Arguments:
        task_ids (Iterable): the ids, or a mapping/:class:`LimitedSet`
            of them, in which case its stamps are ignored.  The order
            matters when the local set is full: the ids are added in it,
            and the first ones are then the first to be purged.
    """
    if not task_ids:
        return
    revoked.update(list(task_ids))


should_stop = None
should_terminate = None


def reset_state():
    requests.clear()
    reserved_requests.clear()
    active_requests.clear()
    scheduled_requests.clear()
    successful_requests.clear()
    total_count.clear()
    all_total_count[:] = [0]
    revoked.clear()
    # No revoked_stamps_lock here: this runs in freshly forked pool children
    # (process_initializer), where a lock held by a parent thread at fork
    # time would never be released.
    revoked_stamps.clear()


def maybe_shutdown():
    """Shutdown if flags have been set."""
    if should_terminate is not None and should_terminate is not False:
        raise WorkerTerminate(should_terminate)
    elif should_stop is not None and should_stop is not False:
        raise WorkerShutdown(should_stop)


def task_reserved(request,
                  add_request=requests.__setitem__,
                  add_reserved_request=reserved_requests.add,
                  discard_scheduled_request=scheduled_requests.discard):
    """Update global state when a task has been reserved."""
    add_request(request.id, request)
    add_reserved_request(request)
    discard_scheduled_request(request)


def task_scheduled(request,
                   add_request=requests.__setitem__,
                   add_scheduled_request=scheduled_requests.add,
                   all_reserved_requests=reserved_requests,
                   all_active_requests=active_requests):
    """Update global state when a task has been scheduled for an ETA/countdown.

    Unlike :func:`task_reserved`, this doesn't add the request to
    ``reserved_requests``: the request isn't waiting for a worker pool slot
    yet, it's only registered so that it can be found (e.g. by the
    ``query_task`` remote control command) before its ETA/countdown elapses.

    This is a no-op for a request that already moved on to being reserved or
    active: with a threaded timer (:class:`celery.utils.timer2.Timer`, used by
    the non-eventloop pools) an ETA that's already in the past fires on the
    timer thread right away, so ``apply_eta_task()`` -> :func:`task_reserved`
    can run before the strategy gets here.  Adding the request back to
    ``scheduled_requests`` then would misreport its state and let
    ``Consumer.on_close()`` drop a still-running task from ``requests``.
    """
    if request in all_reserved_requests or request in all_active_requests:
        return
    add_request(request.id, request)
    add_scheduled_request(request)


def task_accepted(request,
                  _all_total_count=None,
                  add_request=requests.__setitem__,
                  add_active_request=active_requests.add,
                  add_to_total_count=total_count.update):
    """Update global state when a task has been accepted."""
    if not _all_total_count:
        _all_total_count = all_total_count
    add_request(request.id, request)
    add_active_request(request)
    add_to_total_count({request.name: 1})
    all_total_count[0] += 1


def task_ready(request,
               successful=False,
               remove_request=requests.pop,
               discard_active_request=active_requests.discard,
               discard_reserved_request=reserved_requests.discard,
               discard_scheduled_request=scheduled_requests.discard):
    """Update global state when a task is ready."""
    if successful:
        successful_requests.add(request.id)

    remove_request(request.id, None)
    discard_active_request(request)
    discard_reserved_request(request)
    discard_scheduled_request(request)


C_BENCH = os.environ.get('C_BENCH') or os.environ.get('CELERY_BENCH')
C_BENCH_EVERY = int(os.environ.get('C_BENCH_EVERY') or
                    os.environ.get('CELERY_BENCH_EVERY') or 1000)
if C_BENCH:  # pragma: no cover
    import atexit
    from time import monotonic

    from billiard.process import current_process

    from celery.utils.debug import memdump, sample_mem

    all_count = 0
    bench_first = None
    bench_start = None
    bench_last = None
    bench_every = C_BENCH_EVERY
    bench_sample = []
    __reserved = task_reserved
    __ready = task_ready

    if current_process()._name == 'MainProcess':
        @atexit.register
        def on_shutdown():
            if bench_first is not None and bench_last is not None:
                print('- Time spent in benchmark: {!r}'.format(
                    bench_last - bench_first))
                print('- Avg: {}'.format(
                    sum(bench_sample) / len(bench_sample)))
                memdump()

    def task_reserved(request):
        """Called when a task is reserved by the worker."""
        global bench_start
        global bench_first
        now = None
        if bench_start is None:
            bench_start = now = monotonic()
        if bench_first is None:
            bench_first = now

        return __reserved(request)

    def task_ready(request):
        """Called when a task is completed."""
        global all_count
        global bench_start
        global bench_last
        all_count += 1
        if not all_count % bench_every:
            now = monotonic()
            diff = now - bench_start
            print('- Time spent processing {} tasks (since first '
                  'task received): ~{:.4f}s\n'.format(bench_every, diff))
            sys.stdout.flush()
            bench_start = bench_last = now
            bench_sample.append(diff)
            sample_mem()
        return __ready(request)


class Persistent:
    """Stores worker state between restarts.

    This is the persistent data stored by the worker when
    :option:`celery worker --statedb` is enabled.

    Currently only stores revoked task id's.
    """

    storage = shelve
    protocol = pickle_protocol
    compress = zlib.compress
    decompress = zlib.decompress
    _is_open = False

    def __init__(self, state, filename, clock=None):
        self.state = state
        self.filename = filename
        self.clock = clock
        self.merge()

    def open(self):
        return self.storage.open(
            self.filename, protocol=self.protocol, writeback=True,
        )

    def merge(self):
        self._merge_with(self.db)

    def sync(self):
        self._sync_with(self.db)
        self.db.sync()

    def close(self):
        if self._is_open:
            self.db.close()
            self._is_open = False

    def save(self):
        self.sync()
        self.close()

    def _merge_with(self, d):
        self._merge_revoked(d)
        self._merge_clock(d)
        return d

    def _sync_with(self, d):
        self._revoked_tasks.purge()
        d.update({
            '__proto__': 3,
            'zrevoked': self.compress(self._dumps(self._revoked_tasks)),
            'clock': self.clock.forward() if self.clock else 0,
        })
        return d

    def _merge_clock(self, d):
        if self.clock:
            d['clock'] = self.clock.adjust(d.get('clock') or 0)

    def _merge_revoked(self, d):
        try:
            self._merge_revoked_v3(d['zrevoked'])
        except KeyError:
            try:
                self._merge_revoked_v2(d.pop('revoked'))
            except KeyError:
                pass
        # purge expired items at boot
        self._revoked_tasks.purge()

    def _merge_revoked_v3(self, zrevoked):
        if zrevoked:
            self._merge_revoked_v1(pickle.loads(self.decompress(zrevoked)))

    def _merge_revoked_v2(self, saved):
        # a LimitedSet, or a dict before 3.0.18
        self._merge_revoked_v1(saved)

    def _merge_revoked_v1(self, saved):
        # The saved stamps are dropped whatever the format: they may come
        # from before a reboot, see merge_revoked().
        self.state.merge_revoked(saved)

    def _dumps(self, obj):
        return pickle.dumps(obj, protocol=self.protocol)

    @property
    def _revoked_tasks(self):
        return self.state.revoked

    @cached_property
    def db(self):
        self._is_open = True
        return self.open()
