"""Redis result store backend."""
import math
import select
import selectors
import socket
import threading
import time
import warnings
from contextlib import contextmanager
from functools import partial
from ssl import CERT_NONE, CERT_OPTIONAL, CERT_REQUIRED
from urllib.parse import unquote
from uuid import uuid4

from kombu.utils import symbol_by_name
from kombu.utils.functional import retry_over_time
from kombu.utils.objects import cached_property
from kombu.utils.url import _parse_url, maybe_sanitize_url
from redis import CredentialProvider

from celery import states
from celery._state import task_join_will_block
from celery.app.amqp import _callback_publish_max_retries
from celery.backends.base import _create_chord_error_with_cause
from celery.canvas import maybe_signature
from celery.exceptions import BackendStoreError, ChordError, ImproperlyConfigured
from celery.result import GroupResult, allow_join_result
from celery.utils.functional import _regen, dictfilter
from celery.utils.log import get_logger
from celery.utils.time import humanize_seconds

from .asynchronous import AsyncBackendMixin, BaseResultConsumer
from .base import BaseKeyValueStoreBackend

try:
    import redis.connection
    from kombu.transport.redis import get_redis_error_classes
except ImportError:
    redis = None
    get_redis_error_classes = None

try:
    import redis.sentinel
except ImportError:
    pass

__all__ = ('RedisBackend', 'SentinelBackend')

E_REDIS_MISSING = """
You need to install the redis library in order to use \
the Redis result store backend.
"""

E_REDIS_SENTINEL_MISSING = """
You need to install the redis library with support of \
sentinel in order to use the Redis result store backend.
"""

W_REDIS_COMPRESSION_DISABLED = """\
The Redis result backend is configured with decode_responses enabled.
The result_compression setting is ignored and results are stored uncompressed.
"""

W_REDIS_SSL_CERT_OPTIONAL = """
Setting ssl_cert_reqs=CERT_OPTIONAL when connecting to redis means that \
celery might not validate the identity of the redis broker when connecting. \
This leaves you vulnerable to man in the middle attacks.
"""

W_REDIS_SSL_CERT_NONE = """
Setting ssl_cert_reqs=CERT_NONE when connecting to redis means that celery \
will not validate the identity of the redis broker when connecting. This \
leaves you vulnerable to man in the middle attacks.
"""

E_REDIS_SSL_PARAMS_AND_SCHEME_MISMATCH = """
SSL connection parameters have been provided but the specified URL scheme \
is redis://. A Redis SSL connection URL should use the scheme rediss://.
"""

E_REDIS_SSL_CERT_REQS_MISSING_INVALID = """
A rediss:// URL must have parameter ssl_cert_reqs and this must be set to \
CERT_REQUIRED, CERT_OPTIONAL, or CERT_NONE
"""

E_LOST = 'Connection to Redis lost: Retry (%s/%s) %s.'

# Records the result of a chord header task, unless a result for the same
# task was already recorded: a header task can run more than once (e.g.
# redelivered after a lost worker when using acks_late), and must only count
# once, even if the runs returned different results. Returns the number of
# results recorded so far, and the chord's total diff and size.
#
# When the chord completes, this script atomically acquires the callback
# dispatch claim within the same execution. This prevents a race where two
# workers both detect completion and attempt to dispatch the callback.
CHORD_PART_RETURN_LUA = """
local jkey, tkey, skey, dkey, gkey, ckey = KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[5], KEYS[6]
local tid, value, ordered, score = ARGV[1], ARGV[2], ARGV[3], ARGV[4]
local expires, group_expires = tonumber(ARGV[5]), tonumber(ARGV[6])
local claim_expires = tonumber(ARGV[7])
local claim_token = ARGV[8]

-- Prevent late duplicates from recreating chord state after successful cleanup.
local done_marker = redis.call('GET', ckey)
if done_marker == 'done' then
    return {-1, 0, 0, 0}
end

-- Key the check on the task id and header index, so it doesn't merge two
-- header entries that share the task id of a reused frozen signature.
local member = tid .. ':' .. score
if redis.call('SISMEMBER', dkey, member) == 0 then
    if ordered == '1' then
        redis.call('ZADD', jkey, score, value)
    else
        redis.call('RPUSH', jkey, value)
    end
    redis.call('SADD', dkey, member)
end
local readycount
if ordered == '1' then
    readycount = redis.call('ZCOUNT', jkey, '-inf', '+inf')
else
    readycount = redis.call('LLEN', jkey)
end
if expires > 0 then
    for _, key in ipairs({jkey, tkey, skey, dkey}) do
        redis.call('EXPIRE', key, expires)
    end
    if group_expires > 0 then
        redis.call('EXPIRE', gkey, group_expires)
    end
end

local totaldiff = redis.call('GET', tkey)
local size = redis.call('GET', skey)
local claimed = 0
if size and readycount == tonumber(size) + tonumber(totaldiff or 0) then
    if redis.call('SET', ckey, claim_token, 'NX', 'EX', claim_expires) then
        claimed = 1
    end
end

return {readycount, totaldiff, size, claimed}
"""

# Release the claim and remove chord data atomically if the token matches.
# After successful cleanup, set a done marker to prevent late duplicates from
# recreating chord state or dispatching the callback again.
CHORD_CLEANUP_LUA = """
local ckey = KEYS[1]
local jkey = KEYS[2]
local tkey = KEYS[3]
local skey = KEYS[4]
local dkey = KEYS[5]
local token = ARGV[1]
local done_expires = tonumber(ARGV[2])

if redis.call('GET', ckey) == token then
    redis.call('DEL', jkey, tkey, skey, dkey)
    if done_expires and done_expires > 0 then
        redis.call('SET', ckey, 'done', 'EX', done_expires)
    end
    return 1
end
return 0
"""

# Extend a dispatch lease while this worker still owns it, or reacquire an
# expired lease while chord data remains. The checks and updates are atomic.
CHORD_CLAIM_EXTEND_LUA = """
local ckey, skey = KEYS[1], KEYS[2]
local token = ARGV[1]
local expires = tonumber(ARGV[2])
if redis.call('GET', ckey) == token then
    return redis.call('EXPIRE', ckey, expires)
end
if not redis.call('GET', ckey) and redis.call('EXISTS', skey) == 1 then
    return redis.call('SET', ckey, token, 'EX', expires, 'NX') and 1 or 0
end
return 0
"""

logger = get_logger(__name__)

_NO_SOCKET = object()


class _LockDepth(threading.local):
    #: how many ``_locked()`` blocks this thread is inside.
    value = 0


def _socket_readable(sock, timeout):
    try:
        # looked up per call so gevent/eventlet patching after import applies
        poll = getattr(select, 'poll', None)
        if poll is not None:
            poller = poll()
            poller.register(sock, select.POLLIN)
            return bool(poller.poll(None if timeout is None else timeout * 1000))
        with selectors.DefaultSelector() as selector:
            selector.register(sock, selectors.EVENT_READ)
            return bool(selector.select(timeout))
    except (OSError, ValueError):
        # closed or replaced while we were not holding the lock
        return True


class ResultConsumer(BaseResultConsumer):
    _pubsub = None

    #: Most replies :meth:`consume_from` reads before it subscribes.  Each
    #: task sent adds at most three: the replies to its subscribe and
    #: unsubscribe, and its result.  Reading more than that per call keeps
    #: the backlog from growing.
    max_drain_received = 10

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._get_key_for_task = self.backend.get_key_for_task
        self._decode_result = self.backend.decode_result
        self._ensure = self.backend.ensure
        self._connection_errors = self.backend.connection_errors
        self.subscribed_to = set()
        # redis-py pubsub is not safe for concurrent use, but subscribe/
        # unsubscribe can be called from any thread or greenlet (e.g. from
        # AsyncResult.__del__ during garbage collection) while the drainer
        # is polling the same socket.  Serialize all pubsub operations.
        self._reset_sync()

    def _reset_sync(self):
        self._pubsub_lock = threading.RLock()
        # keys whose unsubscribe is left to the current lock holder, see
        # cancel_for().
        self._pending_unsubscribe = set()
        # only one thread waits on the socket, the others wait for it here.
        self._pubsub_read = threading.Condition(self._pubsub_lock)
        self._socket_waiter = False
        self._lock_depth = _LockDepth()

    def on_after_fork(self):
        # the lock may have been held by a thread that did not survive
        # the fork, so the child starts with a fresh one.
        self._reset_sync()
        try:
            self.backend.client.connection_pool.reset()
            with self._locked():
                if self._pubsub is not None:
                    self._pubsub.close()
        except KeyError as e:
            logger.warning(str(e))
        super().on_after_fork()

    def _read_subscribed_metas(self):
        """Deliver the stored meta of every subscribed task, if any."""
        if self.subscribed_to:
            metas = self.backend.client.mget(self.subscribed_to)
            metas = [meta for meta in metas if meta]
            for meta in metas:
                self.on_state_change(self._decode_result(meta), None)

    def _reconnect_pubsub(self):
        with self._locked():
            self._pubsub = None
            self.backend.client.connection_pool.reset()
            # task state might have changed when the connection was down so we
            # retrieve meta for all subscribed tasks before going into pubsub mode
            self._read_subscribed_metas()
            self._pubsub = self.backend.client.pubsub(
                ignore_subscribe_messages=True,
            )
            # Cancels queued so far (e.g. by on_state_change above) are only
            # sent when the lock is released.  The new connection never
            # subscribed to those channels, so just forget them: left in
            # subscribed_to, a later consume_from() of the same task would
            # think it is subscribed and never get its result.
            self.subscribed_to -= self._pending_unsubscribe
            self._pending_unsubscribe.clear()
            if self.subscribed_to:
                self._pubsub.subscribe(*self.subscribed_to)
                # A result stored between the read above and this
                # subscribe is never published to us -- its publish was
                # missed -- so read the metas once more now that the
                # subscription is live (#11089).
                self._read_subscribed_metas()
            else:
                # redis-py < 5.3.0 requires ``command_name`` as a positional
                # argument to ``ConnectionPool.get_connection``. The argument was
                # made optional (and ignored) in 5.3.0+, so passing it stays
                # compatible across both ranges (#10294).
                try:
                    self._pubsub.connection = (
                        self._pubsub.connection_pool.get_connection()
                    )
                except TypeError:
                    self._pubsub.connection = (
                        self._pubsub.connection_pool.get_connection('pubsub')
                    )
                # even if there is nothing to subscribe, we should not lose the callback after connecting.
                # The on_connect callback will re-subscribe to any channels we previously subscribed to.
                self._pubsub.connection.register_connect_callback(self._pubsub.on_connect)

    def _reconnect(self):
        """Re-establish the Redis pub/sub connection with retry."""
        self._ensure(self._reconnect_pubsub, ())

    def _maybe_cancel_ready_task(self, meta):
        if meta['status'] in states.READY_STATES:
            task_id = meta['task_id']
            self.cancel_for(task_id)

    def on_state_change(self, meta, message):
        super().on_state_change(meta, message)
        self._maybe_cancel_ready_task(meta)

    def start(self, initial_task_id, **kwargs):
        with self._locked():
            self._pubsub = self.backend.client.pubsub(
                ignore_subscribe_messages=True,
            )
            self._consume_from(initial_task_id)

    def on_wait_for_pending(self, result, **kwargs):
        for meta in result._iter_meta(**kwargs):
            if meta is not None:
                self.on_state_change(meta, None)
                # After on_state_change processes a READY meta, clean up any
                # leaked entry in _pending_messages. on_state_change may have
                # buffered this READY meta there (if the result was already
                # resolved from _pending_results). Since the subscription is now
                # canceled and the task is complete, this entry will never be
                # consumed and would leak memory. We only clean up SUCCESS and
                # FAILURE because REVOKED may still be needed by waiters
                # (e.g., integration tests for revoke-by-headers).
                if meta['status'] in (states.SUCCESS, states.FAILURE):
                    pending_messages = self.backend._pending_messages
                    task_id = meta['task_id']
                    try:
                        buf = pending_messages.pop(task_id)
                    except KeyError:
                        pass
                    else:
                        pending_messages.total -= len(buf)

    def stop(self):
        with self._locked():
            if self._pubsub is not None:
                self._pubsub.close()

    def drain_events(self, timeout=None):
        # Only hold the lock to read.  Waiting for the socket under it would
        # starve subscribe/unsubscribe callers for the whole poll interval,
        # and forever under gevent, whose lock does not hand off on release.
        with self._locked():
            pubsub = self._pubsub
            if pubsub is not None:
                if self._socket_waiter:
                    # a message it reads may be ours, and then the socket
                    # would stay quiet for us until the timeout.
                    self._pubsub_read.wait(1.0 if timeout is None else timeout)
                    return
                if self._drain_one(pubsub, timeout):
                    return
                self._socket_waiter = True
        if pubsub is None:
            if timeout:
                time.sleep(timeout)
            return
        readable = False
        try:
            readable = self._wait_for_pubsub(pubsub, timeout)
        finally:
            with self._locked():
                self._socket_waiter = False
                try:
                    if readable and self._pubsub is pubsub:
                        self._drain_one(pubsub, timeout)
                finally:
                    self._pubsub_read.notify_all()

    def _drain_one(self, pubsub, timeout):
        with self.reconnect_on_error():
            connection = pubsub.connection
            # checked before waiting on the raw socket: data already in the
            # parser buffer, or decrypted by TLS, is invisible to poll().
            if not (pubsub.subscribed and connection is not None and
                    connection.can_read(timeout=0)):
                return False
            message = pubsub.get_message(timeout=timeout)
            if message and message['type'] == 'message':
                self.on_state_change(
                    self._decode_result(message['data']), message)
        return True

    def _wait_for_pubsub(self, pubsub, timeout):
        # Runs without the lock, so it must not touch the connection's
        # parser or buffer; it only waits on the raw socket.
        # Capped: poll() is not woken when a reconnect closes this socket.
        wait = 1.0 if timeout is None else min(timeout, 1.0)
        if not pubsub.subscribed:
            return pubsub.subscribed_event.wait(wait)
        # _sock is private redis-py API.  None means disconnected, so report
        # readable and let the locked can_read() reconnect.  Should it ever
        # go away, fall back to checking once per interval.
        sock = getattr(pubsub.connection, '_sock', _NO_SOCKET)
        if sock is _NO_SOCKET:
            time.sleep(wait)
            return True
        if sock is None:
            return True
        return _socket_readable(sock, wait)

    def consume_from(self, task_id):
        with self._locked():
            if self._pubsub is None:
                return self.start(task_id)
            if not self._socket_waiter:
                # Someone in drain_events() is waiting on the socket and
                # reads it: reading here could take its message.
                self._drain_received()
            self._consume_from(task_id)

    def _drain_received(self):
        # Redis replies to every subscribe and unsubscribe, and redis-py
        # keeps an unsubscribed channel in ``channels`` and
        # ``pending_unsubscribe_channels`` until it reads that reply.  A
        # process that sends tasks but doesn't wait for their results never
        # drains the connection, so both grow with every task sent, and so
        # does the server's output buffer for the connection (#6963).  Read
        # what has already arrived, without waiting for more.
        try:
            for _ in range(self.max_drain_received):
                if not self._drain_one(self._pubsub, 0):
                    break
        except socket.timeout:
            pass

    def _consume_from(self, task_id):
        key = self._get_key_for_task(task_id)
        self._pending_unsubscribe.discard(key)
        if key not in self.subscribed_to:
            self.subscribed_to.add(key)
            with self.reconnect_on_error():
                self._pubsub.subscribe(key)

    def cancel_for(self, task_id):
        # Never blocks: this runs from AsyncResult.__del__, where a gevent
        # greenlet cannot switch away.  If the lock is busy, or this thread
        # already holds it, the holder unsubscribes on the way out.
        self._pending_unsubscribe.add(self._get_key_for_task(task_id))
        self._flush_pending_unsubscribe()

    def _flush_pending_unsubscribe(self):
        if self._lock_depth.value:
            # This thread is inside a pubsub operation, e.g. the garbage
            # collector ran AsyncResult.__del__ in the middle of a subscribe
            # or get_message().  The lock is reentrant and would let us in,
            # but the connection must only see one operation at a time (and
            # before 6.4 redis-py's own pubsub lock is not reentrant, so a
            # nested command deadlocks).  The outermost _locked() flushes on
            # exit.
            return
        # Re-check after every release: a key added while we held the lock
        # may have missed its own acquire attempt.
        while self._pending_unsubscribe and \
                self._pubsub_lock.acquire(blocking=False):
            self._lock_depth.value += 1
            try:
                while self._pending_unsubscribe:
                    key = self._pending_unsubscribe.pop()
                    if key in self.subscribed_to:
                        self.subscribed_to.discard(key)
                        if self._pubsub:
                            with self.reconnect_on_error():
                                self._pubsub.unsubscribe(key)
            finally:
                self._lock_depth.value -= 1
                self._pubsub_lock.release()

    @contextmanager
    def _locked(self):
        # Every pubsub operation runs in here, one at a time: the lock keeps
        # other threads out, and the depth makes cancel_for() calls from this
        # thread (e.g. AsyncResult.__del__ run by the garbage collector)
        # wait until the outermost block is done with the connection.
        depth = self._lock_depth
        try:
            with self._pubsub_lock:
                depth.value += 1
                try:
                    yield
                finally:
                    depth.value -= 1
        except BaseException:
            # The pending keys may belong to other results, so failing to
            # unsubscribe them must not replace this operation's own error.
            try:
                self._flush_pending_unsubscribe()
            except Exception:
                logger.exception('Failed to unsubscribe pending results')
            raise
        self._flush_pending_unsubscribe()


class RedisBackend(BaseKeyValueStoreBackend, AsyncBackendMixin):
    """Redis task result store.

    It makes use of the following commands:
    GET, MGET, DEL, INCRBY, EXPIRE, SET, SETEX
    """

    ResultConsumer = ResultConsumer

    #: :pypi:`redis` client module.
    redis = redis
    connection_class_ssl = redis.SSLConnection if redis else None

    #: Maximum number of connections in the pool.
    max_connections = None

    supports_autoexpire = True
    supports_native_join = True
    # Redis preserves binary payloads; response decoding disables compression.
    supports_result_compression = True
    supports_group_progress = True
    supports_failure_expires = True

    #: Maximal length of string value in Redis.
    #: 512 MB - https://redis.io/topics/data-types
    _MAX_STR_VALUE_SIZE = 536870912

    def __init__(self, host=None, port=None, db=None, password=None,
                 max_connections=None, url=None,
                 connection_pool=None, **kwargs):
        super().__init__(expires_type=int, **kwargs)
        _get = self.app.conf.get
        failure_expires = _get('result_failure_expires')
        self.failure_expires = (
            self.expires if failure_expires is None
            else self.prepare_expires(failure_expires, type=int))
        if self.redis is None:
            raise ImproperlyConfigured(E_REDIS_MISSING.strip())

        if host and '://' in host:
            url, host = host, None

        self.max_connections = (
            max_connections or
            _get('redis_max_connections') or
            self.max_connections)
        self._ConnectionPool = connection_pool

        socket_timeout = _get('redis_socket_timeout')
        socket_connect_timeout = _get('redis_socket_connect_timeout')
        retry_on_timeout = _get('redis_retry_on_timeout')
        socket_keepalive = _get('redis_socket_keepalive')
        health_check_interval = _get('redis_backend_health_check_interval')
        credential_provider = _get('redis_backend_credential_provider')

        self.connparams = {
            'host': _get('redis_host') or 'localhost',
            'port': _get('redis_port') or 6379,
            'db': _get('redis_db') or 0,
            'password': _get('redis_password'),
            'max_connections': self.max_connections,
            'socket_timeout': socket_timeout and float(socket_timeout),
            'retry_on_timeout': retry_on_timeout or False,
            'socket_connect_timeout':
                socket_connect_timeout and float(socket_connect_timeout),
            'client_name': _get('redis_client_name'),
        }

        username = _get('redis_username')
        if username:
            # We're extra careful to avoid including this configuration value
            # if it wasn't specified since older versions of py-redis
            # don't support specifying a username.
            # Only Redis>6.0 supports username/password authentication.

            # TODO: Include this in connparams' definition once we drop
            #       support for py-redis<3.4.0.
            self.connparams['username'] = username

        if credential_provider:
            # if credential provider passed as string or query param
            if isinstance(credential_provider, str):
                credential_provider_cls = symbol_by_name(credential_provider)
                credential_provider = credential_provider_cls()

            if not isinstance(credential_provider, CredentialProvider):
                raise ValueError(
                    "Credential provider is not an instance of a redis.CredentialProvider or a subclass"
                )

            self.connparams['credential_provider'] = credential_provider

            # drop username and password if credential provider is configured
            self.connparams.pop("username", None)
            self.connparams.pop("password", None)

        if health_check_interval:
            self.connparams["health_check_interval"] = health_check_interval

        # absent in redis.connection.UnixDomainSocketConnection
        if socket_keepalive:
            self.connparams['socket_keepalive'] = socket_keepalive

        # "redis_backend_use_ssl" must be a dict with the keys:
        # 'ssl_cert_reqs', 'ssl_ca_certs', 'ssl_certfile', 'ssl_keyfile'
        # (the same as "broker_use_ssl")
        ssl = _get('redis_backend_use_ssl')
        if ssl:
            self.connparams.update(ssl)
            self.connparams['connection_class'] = self.connection_class_ssl

        if url:
            self.connparams = self._params_from_url(url, self.connparams)

        if self.compression and self.connparams.get('decode_responses'):
            warnings.warn(W_REDIS_COMPRESSION_DISABLED, UserWarning)
            self.compression = None

        # If we've received SSL parameters via query string or the
        # redis_backend_use_ssl dict, check ssl_cert_reqs is valid. If set
        # via query string ssl_cert_reqs will be a string so convert it here
        if ('connection_class' in self.connparams and
                issubclass(self.connparams['connection_class'], redis.SSLConnection)):
            ssl_cert_reqs_missing = 'MISSING'
            ssl_string_to_constant = {'CERT_REQUIRED': CERT_REQUIRED,
                                      'CERT_OPTIONAL': CERT_OPTIONAL,
                                      'CERT_NONE': CERT_NONE,
                                      'required': CERT_REQUIRED,
                                      'optional': CERT_OPTIONAL,
                                      'none': CERT_NONE}
            ssl_cert_reqs = self.connparams.get('ssl_cert_reqs', ssl_cert_reqs_missing)
            ssl_cert_reqs = ssl_string_to_constant.get(ssl_cert_reqs, ssl_cert_reqs)
            if ssl_cert_reqs not in ssl_string_to_constant.values():
                raise ValueError(E_REDIS_SSL_CERT_REQS_MISSING_INVALID)

            if ssl_cert_reqs == CERT_OPTIONAL:
                logger.warning(W_REDIS_SSL_CERT_OPTIONAL)
            elif ssl_cert_reqs == CERT_NONE:
                logger.warning(W_REDIS_SSL_CERT_NONE)
            self.connparams['ssl_cert_reqs'] = ssl_cert_reqs

        self.url = url

        # Add driver identification for redis-py
        self._add_driver_info()

        self.connection_errors, self.channel_errors = (
            get_redis_error_classes() if get_redis_error_classes
            else ((), ()))
        transport_options = self.app.conf.get(
            'result_backend_transport_options', {})
        additional = transport_options.get(
            'additional_connection_errors', ())
        if additional is None:
            additional = ()
        elif isinstance(additional, (str, type)):
            additional = (additional,)
        else:
            try:
                iter(additional)
            except TypeError:
                additional = (additional,)
        if additional:
            extra = []
            for cls in additional:
                try:
                    resolved = (
                        symbol_by_name(cls)
                        if isinstance(cls, str) else cls
                    )
                except (ImportError, AttributeError) as exc:
                    logger.warning(
                        'Ignoring unresolvable'
                        ' additional_connection_errors'
                        ' entry %r: %r', cls, exc,
                    )
                    continue
                if (isinstance(resolved, type)
                        and issubclass(resolved, Exception)):
                    extra.append(resolved)
                else:
                    logger.warning(
                        'Ignoring invalid additional_connection_errors'
                        ' entry %r (resolved: %r): expected an'
                        ' exception class or dotted path to one.',
                        cls, resolved,
                    )
            if extra:
                self.connection_errors = (
                    self.connection_errors + tuple(extra)
                )
        self.result_consumer = self.ResultConsumer(
            self, self.app, self.accept,
            self._pending_results, self._pending_messages,
        )

    def _params_from_url(self, url, defaults):
        scheme, host, port, username, password, path, query = _parse_url(url)
        connparams = dict(
            defaults, **dictfilter({
                'host': host, 'port': port, 'username': username,
                'password': password, 'db': query.pop('virtual_host', None)})
        )

        if scheme == 'socket':
            # use 'path' as path to the socket… in this case
            # the database number should be given in 'query'
            connparams.update({
                'connection_class': self.redis.UnixDomainSocketConnection,
                'path': '/' + path,
            })
            # host+port are invalid options when using this connection type.
            connparams.pop('host', None)
            connparams.pop('port', None)
            connparams.pop('socket_connect_timeout')
        else:
            connparams['db'] = path

        ssl_param_keys = ['ssl_ca_certs', 'ssl_certfile', 'ssl_keyfile',
                          'ssl_cert_reqs']

        if scheme == 'redis':
            # If the query string contains SSL params, raise an error. SSL
            # params configured by redis_backend_use_ssl are already in
            # defaults/connparams and should be honored, matching the Redis
            # broker behavior when broker_use_ssl is used with a redis:// URL.
            if any(key in query for key in ssl_param_keys):
                raise ValueError(E_REDIS_SSL_PARAMS_AND_SCHEME_MISMATCH)

        if scheme == 'rediss':
            connparams['connection_class'] = redis.SSLConnection
            # The following parameters, if present in the URL, are encoded. We
            # must add the decoded values to connparams.
            for ssl_setting in ssl_param_keys:
                ssl_val = query.pop(ssl_setting, None)
                if ssl_val:
                    connparams[ssl_setting] = unquote(ssl_val)

        # db may be string and start with / like in kombu.
        db = connparams.get('db') or 0
        db = db.strip('/') if isinstance(db, str) else db
        connparams['db'] = int(db)

        # credential provider as query string
        credential_provider = query.pop("credential_provider", None)
        if credential_provider:
            if isinstance(credential_provider, str):
                credential_provider_cls = symbol_by_name(credential_provider)
                credential_provider = credential_provider_cls()

            if not isinstance(credential_provider, CredentialProvider):
                raise ValueError(
                    "Credential provider is not an instance of a redis.CredentialProvider or a subclass"
                )

            connparams['credential_provider'] = credential_provider
            # drop username and password if credential provider is configured
            connparams.pop("username", None)
            connparams.pop("password", None)

        for key, value in query.items():
            if key in redis.connection.URL_QUERY_ARGUMENT_PARSERS:
                query[key] = redis.connection.URL_QUERY_ARGUMENT_PARSERS[key](
                    value
                )

        # Query parameters override other parameters
        connparams.update(query)
        return connparams

    def _add_driver_info(self):
        """Add driver identification to connection parameters.

        Uses DriverInfo class if available, or falls back to
        lib_name/lib_version for older versions.
        """
        from celery import __version__

        # Try to use DriverInfo class
        try:
            from redis import DriverInfo
            driver_info = DriverInfo().add_upstream_driver('celery', __version__)
            self.connparams['driver_info'] = driver_info
        except (ImportError, AttributeError):
            # Fallback: use lib_name/lib_version
            # Format: lib_name='redis-py(celery_v{version})'
            self.connparams['lib_name'] = f'redis-py(celery_v{__version__})'
            # lib_version should be the redis client version
            try:
                import redis
                redis_version = redis.__version__
            except (ImportError, AttributeError):
                redis_version = 'unknown'
            self.connparams['lib_version'] = redis_version

    def exception_safe_to_retry(self, exc):
        if isinstance(exc, self.connection_errors):
            return True
        return False

    @cached_property
    def retry_policy(self):
        retry_policy = super().retry_policy
        if "retry_policy" in self._transport_options:
            retry_policy = retry_policy.copy()
            retry_policy.update(self._transport_options['retry_policy'])

        return retry_policy

    def on_task_call(self, producer, task_id):
        if not task_join_will_block():
            self.result_consumer.consume_from(task_id)

    def get(self, key):
        return self.client.get(key)

    def mget(self, keys):
        return self.client.mget(keys)

    def ensure(self, fun, args, **policy):
        retry_policy = dict(self.retry_policy, **policy)
        max_retries = retry_policy.get('max_retries')
        return retry_over_time(
            fun, self.connection_errors, args, {},
            partial(self.on_connection_error, max_retries),
            **retry_policy)

    def on_connection_error(self, max_retries, exc, intervals, retries):
        tts = next(intervals)
        logger.error(
            E_LOST.strip(),
            retries, max_retries or 'Inf', humanize_seconds(tts, 'in '))
        return tts

    def _set_with_state(self, key, value, state):
        if state == states.FAILURE:
            return self.set(key, value, expires=self.failure_expires)
        return self.set(key, value)

    def set(self, key, value, expires=None, **retry_policy):
        if isinstance(value, str) and len(value) > self._MAX_STR_VALUE_SIZE:
            raise BackendStoreError('value too large for Redis backend')

        return self.ensure(self._set, (key, value, expires), **retry_policy)

    def _set(self, key, value, expires=None):
        if expires is None:
            expires = self.expires
        with self.client.pipeline() as pipe:
            if expires:
                pipe.setex(key, expires, value)
            else:
                pipe.set(key, value)
            pipe.publish(key, value)
            pipe.execute()

    def forget(self, task_id):
        super().forget(task_id)
        self.result_consumer.cancel_for(task_id)

    def _delete_group(self, group_id):
        """Delete group metadata including progress tracking keys.

        Deletes the base group key as well as progress tracking keys (.p and .p.seen)
        if they exist. This ensures cleanup when GroupResult.delete() is called.
        """
        # Delete base group key (inherited behavior)
        super()._delete_group(group_id)

        # Delete progress tracking keys
        pkey = self.get_key_for_group(group_id, '.p')
        seen_key = self.get_key_for_group(group_id, '.p.seen')
        with self.client.pipeline() as pipe:
            pipe.delete(pkey)
            pipe.delete(seen_key)
            pipe.execute()

    def delete(self, key):
        self.client.delete(key)

    def incr(self, key):
        return self.client.incr(key)

    def expire(self, key, value):
        return self.client.expire(key, value)

    def add_to_chord(self, group_id, result):
        self.client.incr(self.get_key_for_group(group_id, '.t'), 1)

    def _unpack_chord_result(self, tup, decode,
                             EXCEPTION_STATES=states.EXCEPTION_STATES,
                             PROPAGATE_STATES=states.PROPAGATE_STATES):
        _, tid, state, retval = decode(tup)
        if state in EXCEPTION_STATES:
            retval = self.exception_to_python(retval)
        if state in PROPAGATE_STATES:
            chord_error = _create_chord_error_with_cause(
                message=f'Dependency {tid} raised {retval!r}', original_exc=retval
            )
            raise chord_error
        return retval

    def _set_chord_key(self, key, value):
        if isinstance(value, str) and len(value) > self._MAX_STR_VALUE_SIZE:
            raise BackendStoreError('value too large for Redis backend')
        set_key = partial(self.client.set, ex=self.chord_expires or None)
        return self.ensure(set_key, (key, value))

    def set_chord_size(self, group_id, chord_size):
        # Reapplying a frozen chord reuses its group id, but represents a new run.
        self.ensure(
            self.client.delete,
            (self.get_key_for_group(group_id, '.c'),),
        )
        self._set_chord_key(self.get_key_for_group(group_id, '.s'), chord_size)

    def set_group_progress_size(self, group_id, size):
        """Set the total size of a group for progress tracking.

        Uses a Redis hash to store both count and total.
        Key format: <group_id>.p
        Hash fields: 'count' (completed), 'total' (expected)

        Note:
            TTL is only set if result_expires is configured (self.expires is set).
            This is consistent with existing chord key behavior (.s, .j, .t keys).
            If result_expires is not configured, the progress keys will not expire
            and will persist until manually deleted or Redis evicts them.
        """
        pkey = self.get_key_for_group(group_id, '.p')
        seen_key = self.get_key_for_group(group_id, '.p.seen')
        with self.client.pipeline() as pipe:
            pipe.hset(pkey, 'total', size)
            pipe.hset(pkey, 'count', 0)
            pipe.delete(seen_key)  # Clear any existing seen set
            if self.expires:
                pipe.expire(pkey, self.expires)
                pipe.expire(seen_key, self.expires)
            pipe.execute()

    def increment_group_progress(self, group_id, task_id):
        """Increment the completed count for a group.

        Uses a Redis set to track seen task IDs and only increments the counter
        for new task IDs, making this operation idempotent. This prevents
        double-counting if the same task completion is reported multiple times
        (e.g., due to task redelivery after worker crash).

        Uses a Lua script for atomicity to ensure the check-and-increment
        operation is atomic even under concurrent updates.

        Key format:
            <group_id>.p - Hash with 'count' and 'total' fields
            <group_id>.p.seen - Set of task IDs already counted

        Arguments:
            group_id (str): The group ID.
            task_id (str): The task ID to check/add to the seen set.

        Returns:
            int: 1 if the counter was incremented (new task), 0 if the task
                 was already seen (duplicate) or if the group was never
                 initialized for progress tracking.
        """
        pkey = self.get_key_for_group(group_id, '.p')
        seen_key = self.get_key_for_group(group_id, '.p.seen')

        # Lua script for atomic idempotent increment
        # KEYS[1] = progress hash key (.p)
        # KEYS[2] = seen set key (.p.seen)
        # ARGV[1] = task_id to check/add
        # Returns: 1 if incremented (new task), 0 if already seen (duplicate)
        #          or if group was never initialized
        lua_script = """
        local pkey = KEYS[1]
        local seen_key = KEYS[2]
        local task_id = ARGV[1]

       -- Check if the group was initialized for progress tracking
        -- (i.e., has a 'total' field set by set_group_progress_size)
        if redis.call('HEXISTS', pkey, 'total') == 0 then
            return 0  -- Group not initialized, do nothing
        end

        -- Check if task_id is already in the seen set
        if redis.call('SISMEMBER', seen_key, task_id) == 1 then
            return 0  -- Already counted, no increment
        end

        -- Add to seen set and increment counter
        redis.call('SADD', seen_key, task_id)
        redis.call('HINCRBY', pkey, 'count', 1)

        -- Set TTL on seen set to match the progress hash if it exists
        local ttl = redis.call('TTL', pkey)
        if ttl > 0 then
            redis.call('EXPIRE', seen_key, ttl)
        end

        return 1  -- Incremented
        """

        return self.client.eval(lua_script, 2, pkey, seen_key, task_id)

    def get_group_progress(self, group_id):
        """Get the progress of a group.

        Returns the count and total from the Redis hash.
        Handles both bytes and str keys depending on Redis client configuration.

        Returns (None, None) if the group was never initialized for progress
        tracking (i.e., no 'total' field exists), even if the hash happens to
        exist with other fields. This is defensive against old buggy keys that
        may have been created before the initialization check was added.
        """
        pkey = self.get_key_for_group(group_id, '.p')
        data = self.client.hgetall(pkey)
        if not data:
            return None, None

        # Handle both bytes and str keys (decode_responses=True vs False)
        # Try bytes first, fall back to str if not found
        total = data.get(b'total', data.get('total', None))
        if total is None:
            # Group was never initialized for progress tracking
            return None, None

        count = int(data.get(b'count', data.get('count', 0)))
        total = int(total)
        return count, total

    def apply_chord(self, header_result_args, body, **kwargs):
        # If any of the child results of this chord are complex (ie. group
        # results themselves), we need to save `header_result` to ensure that
        # the expected structure is retained when we finish the chord and pass
        # the results onward to the body in `on_chord_part_return()`. We don't
        # do this is all cases to retain an optimisation in the common case
        # where a chord header is comprised of simple result objects.
        if not isinstance(header_result_args[1], _regen):
            header_result = self.app.GroupResult(*header_result_args)
            if any(isinstance(nr, GroupResult) for nr in header_result.results):
                self._set_chord_key(
                    self.get_key_for_group(header_result.id),
                    self.encode({'result': header_result.as_tuple()}))

    @cached_property
    def _chord_zset(self):
        return self._transport_options.get('result_chord_ordered', True)

    @cached_property
    def _transport_options(self):
        return self.app.conf.get('result_backend_transport_options', {})

    @cached_property
    def _chord_part_return_script(self):
        return self.client.register_script(CHORD_PART_RETURN_LUA)

    @cached_property
    def _chord_cleanup_script(self):
        return self.client.register_script(CHORD_CLEANUP_LUA)

    @cached_property
    def _chord_claim_extend_script(self):
        return self.client.register_script(CHORD_CLAIM_EXTEND_LUA)

    def _chord_publish_claim_expires(self, initial_expires, callback):
        """Estimate the time needed for callback publish retries."""
        conf = self.app.conf
        callback_options = callback.options
        default_policy = conf.task_publish_retry_policy or {}
        policy = dict(default_policy)
        policy.update(callback_options.get('retry_policy') or {})
        retry = callback_options.get('retry')
        if retry is None:
            retry = conf.task_publish_retry
        retries = (
            _callback_publish_max_retries(policy, default_policy)
            if retry else 0
        )
        timeout = conf.broker_connection_timeout
        if timeout is None:
            return initial_expires * 2
        retries = max(0, int(retries))
        timeout = max(0, float(timeout))
        start = float(policy.get('interval_start', 0))
        step = float(policy.get('interval_step', 0.2))
        maximum = float(policy.get('interval_max', 1))
        waits = sum(min(start + step * n, maximum) for n in range(retries))
        # This is an estimate of connection-attempt time, with one additional
        # connection timeout to leave room for publish and broker confirmation.
        return max(
            initial_expires,
            math.ceil((retries + 1) * timeout + waits + max(timeout, 1)),
        )

    def on_chord_part_return(self, request, state, result,
                             propagate=None, **kwargs):
        app = self.app
        tid, gid, group_index = request.id, request.group, request.group_index
        if not gid or not tid:
            return
        if group_index is None:
            group_index = '+inf'

        client = self.client
        jkey = self.get_key_for_group(gid, '.j')
        tkey = self.get_key_for_group(gid, '.t')
        skey = self.get_key_for_group(gid, '.s')
        dkey = self.get_key_for_group(gid, '.d')
        ckey = self.get_key_for_group(gid, '.c')
        result = self.encode_result(result, state)
        encoded = self.encode([1, tid, state, result])

        # Keep the initial claim tied to the join timeout for crash recovery.
        # The publishing retry budget is added only after joining, just before
        # callback.delay(), so slow publishing does not consume that budget.
        #
        # When result_chord_join_timeout is None, the join can wait indefinitely
        # but the claim still has a bounded lifetime (default 10 seconds). This is
        # a known trade-off: a worker with an unbounded join timeout could lose
        # its claim to another worker while still waiting, potentially causing a
        # duplicate dispatch. Users requiring unbounded joins should be aware of
        # this limitation.
        join_timeout = app.conf.result_chord_join_timeout or 5.0
        claim_expires = max(5, int(join_timeout * 2))
        claim_token = uuid4().hex

        done_expires = int(max(claim_expires * 2, 300))

        readycount, totaldiff, chord_size_bytes, claimed = self._chord_part_return_script(
            keys=[jkey, tkey, skey, dkey, self.get_key_for_group(gid), ckey],
            args=[tid, encoded, 1 if self._chord_zset else 0, group_index,
                  self.chord_expires or 0, self._chord_result_expires,
                  claim_expires, claim_token],
            client=client,
        )

        if readycount == -1:
            return

        if chord_size_bytes:
            try:
                callback = maybe_signature(request.chord, app=app)
                totaldiff = int(totaldiff or 0)
                total = int(chord_size_bytes or 0) + totaldiff
                if readycount == total and claimed:
                    header_result = GroupResult.restore(gid, app=app)
                    if header_result is not None:
                        # If we manage to restore a `GroupResult`, then it must
                        # have been complex and saved by `apply_chord()` earlier.
                        #
                        # Before we can join the `GroupResult`, it needs to be
                        # manually marked as ready to avoid blocking
                        header_result.on_ready()
                        # We'll `join()` it to get the results and ensure they are
                        # structured as intended rather than the flattened version
                        # we'd construct without any other information.
                        join_func = (
                            header_result.join_native
                            if header_result.supports_native_join
                            else header_result.join
                        )
                        with allow_join_result():
                            resl = join_func(
                                timeout=app.conf.result_chord_join_timeout,
                                propagate=True
                            )
                    else:
                        # Otherwise simply extract and decode the results we
                        # stashed along the way, which should be faster for large
                        # numbers of simple results in the chord header.
                        decode, unpack = self.decode, self._unpack_chord_result
                        with client.pipeline() as pipe:
                            if self._chord_zset:
                                pipeline = pipe.zrange(jkey, 0, -1)
                            else:
                                pipeline = pipe.lrange(jkey, 0, total)
                            resl, = pipeline.execute()
                        resl = [unpack(tup, decode) for tup in resl]
                    publish_expires = self._chord_publish_claim_expires(
                        claim_expires, callback,
                    )
                    extended = self._chord_claim_extend_script(
                        keys=[ckey, skey],
                        args=[claim_token, publish_expires],
                        client=client,
                    )
                    if not extended:
                        logger.warning(
                            'Chord callback for %r not published: dispatch '
                            'claim is no longer owned by this worker', gid,
                        )
                        return
                    try:
                        app.amqp._retry_publish(callback.delay, resl)
                    except Exception as exc:  # pylint: disable=broad-except
                        logger.exception(
                            'Chord callback for %r raised: %r', request.group, exc)
                        return self.chord_error_from_stack(
                            callback,
                            ChordError(f'Callback error: {exc!r}'),
                        )
                    finally:
                        cleaned = self._chord_cleanup_script(
                            keys=[ckey, jkey, tkey, skey, dkey],
                            args=[claim_token, done_expires],
                            client=client,
                        )
                        if not cleaned:
                            logger.warning(
                                'Chord callback claim for %r was lost before '
                                'cleanup; chord data was left for expiry', gid,
                            )
            except ChordError as exc:
                logger.exception('Chord %r raised: %r', request.group, exc)
                try:
                    return self.chord_error_from_stack(callback, exc)
                finally:
                    # Drop the chord size, so a copy of a header task that
                    # arrives later doesn't fail the chord again. The saved
                    # results stay, as before.
                    client.delete(skey)
            except Exception as exc:  # pylint: disable=broad-except
                logger.exception('Chord %r raised: %r', request.group, exc)
                try:
                    return self.chord_error_from_stack(
                        callback,
                        ChordError(f'Join error: {exc!r}'),
                    )
                finally:
                    client.delete(skey)

    def _create_client(self, **params):
        return self._get_client()(
            connection_pool=self._get_pool(**params),
        )

    def _get_client(self):
        return self.redis.StrictRedis

    def _get_pool(self, **params):
        return self.ConnectionPool(**params)

    @property
    def ConnectionPool(self):
        if self._ConnectionPool is None:
            self._ConnectionPool = self.redis.ConnectionPool
        return self._ConnectionPool

    @cached_property
    def client(self):
        return self._create_client(**self.connparams)

    def __reduce__(self, args=(), kwargs=None):
        kwargs = {} if not kwargs else kwargs
        return super().__reduce__(
            args, dict(kwargs, expires=self.expires, url=self.url))


if getattr(redis, "sentinel", None):
    class SentinelManagedSSLConnection(
            redis.sentinel.SentinelManagedConnection,
            redis.SSLConnection):
        """Connect to a Redis server using Sentinel + TLS.

        Use Sentinel to identify which Redis server is the current master
        to connect to and when connecting to the Master server, use an
        SSL Connection.
        """


class SentinelBackend(RedisBackend):
    """Redis sentinel task result store."""

    # URL looks like `sentinel://0.0.0.0:26347/3;sentinel://0.0.0.0:26348/3`
    _SERVER_URI_SEPARATOR = ";"

    sentinel = getattr(redis, "sentinel", None)
    connection_class_ssl = SentinelManagedSSLConnection if sentinel else None

    def __init__(self, *args, **kwargs):
        if self.sentinel is None:
            raise ImproperlyConfigured(E_REDIS_SENTINEL_MISSING.strip())

        super().__init__(*args, **kwargs)

    def as_uri(self, include_password=False):
        """Return the server addresses as URIs, sanitizing the password or not."""
        # Allow superclass to do work if we don't need to force sanitization
        if include_password:
            return super().as_uri(
                include_password=include_password,
            )
        # Otherwise we need to ensure that all components get sanitized rather
        # by passing them one by one to the `kombu` helper
        uri_chunks = (
            maybe_sanitize_url(chunk)
            for chunk in (self.url or "").split(self._SERVER_URI_SEPARATOR)
        )
        # Similar to the superclass, strip the trailing slash from URIs with
        # all components empty other than the scheme
        return self._SERVER_URI_SEPARATOR.join(
            uri[:-1] if uri.endswith(":///") else uri
            for uri in uri_chunks
        )

    def _params_from_url(self, url, defaults):
        chunks = url.split(self._SERVER_URI_SEPARATOR)
        connparams = dict(defaults, hosts=[])
        for chunk in chunks:
            data = super()._params_from_url(
                url=chunk, defaults=defaults)
            connparams['hosts'].append(data)
        for param in ("host", "port", "db", "password"):
            connparams.pop(param)

        # Adding db/password/username in connparams to connect to the correct instance
        for param in ("db", "password", "username"):
            if connparams['hosts'] and param in connparams['hosts'][0]:
                connparams[param] = connparams['hosts'][0].get(param)
        return connparams

    def _get_sentinel_instance(self, **params):
        connparams = params.copy()

        hosts = connparams.pop("hosts")
        min_other_sentinels = self._transport_options.get("min_other_sentinels", 0)
        sentinel_kwargs = self._transport_options.get("sentinel_kwargs", {})

        sentinel_instance = self.sentinel.Sentinel(
            [(cp['host'], cp['port']) for cp in hosts],
            min_other_sentinels=min_other_sentinels,
            sentinel_kwargs=sentinel_kwargs,
            **connparams)

        return sentinel_instance

    def _get_pool(self, **params):
        sentinel_instance = self._get_sentinel_instance(**params)

        master_name = self._transport_options.get("master_name", None)

        credentials = {
            k: params[k] for k in ("username", "password") if k in params
        }

        return sentinel_instance.master_for(
            service_name=master_name,
            redis_class=self._get_client(),
            **credentials,
        ).connection_pool
