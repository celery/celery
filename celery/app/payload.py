"""Offloading large task arguments to a payload store.

When the serialized arguments of a task are larger than
:setting:`task_payload_offload_threshold`, the producer writes them to a
payload store and sends only a reference to them in the message headers
(the *claim-check* pattern).  The pool process that runs the task fetches
them back before calling the task, so the task's code doesn't change.

This keeps task messages under the size limits of brokers such as
Amazon SQS (256 KiB) or RabbitMQ (``max_message_size``).
"""
from kombu.compression import compress, decompress
from kombu.serialization import dumps, loads
from kombu.utils.encoding import bytes_to_str

from celery import states
from celery.exceptions import ImproperlyConfigured, PayloadNotFoundError
from celery.utils.imports import symbol_by_name
from celery.utils.log import get_logger

__all__ = (
    'PAYLOAD_REF_HEADER', 'PAYLOAD_ERROR_KEY', 'PayloadStore', 'BackendPayloadStore',
    'get_payload_store', 'maybe_offload_payload', 'resolve_payload',
    'load_request_payload', 'maybe_delete_payload',
)

logger = get_logger(__name__)

#: Message header holding the reference to an offloaded payload.
PAYLOAD_REF_HEADER = 'payload_ref'

#: Request key holding the error raised while fetching a payload, for the
#: tracer to raise as the task's own.
PAYLOAD_ERROR_KEY = '_payload_error'

STORE_ALIASES = {
    'backend': 'celery.app.payload:BackendPayloadStore',
}

E_NOT_KV_BACKEND = """\
task_payload_store='backend' needs a key/value result backend \
(such as Redis or memcached), but the configured result backend is {0!r}. \
Use one of those, or set task_payload_store to a custom PayloadStore.\
"""


class PayloadStore:
    """Where offloaded task arguments are kept.

    Subclass this to keep payloads in another place, such as an object
    store, and point :setting:`task_payload_store` to the subclass.
    """

    def __init__(self, app):
        self.app = app

    def put(self, task_id, data, expires=None):
        """Store ``data`` (:class:`bytes`) for ``task_id``.

        Arguments:
            task_id (str): Id of the task the arguments belong to.
            data (bytes): The serialized (and maybe compressed) arguments.
            expires (int): Seconds to keep the payload, or :const:`None`
                for the store's default.

        Returns:
            str: The key to fetch the payload with.
        """
        raise NotImplementedError('PayloadStore.put')

    def get(self, key):
        """Return the payload stored at ``key``, or :const:`None`."""
        raise NotImplementedError('PayloadStore.get')

    def delete(self, key):
        """Delete the payload stored at ``key``, if any."""
        raise NotImplementedError('PayloadStore.delete')


class BackendPayloadStore(PayloadStore):
    """Keep payloads in the result backend.

    Needs a key/value result backend, such as Redis, Valkey or memcached.
    Payload keys use the ``celery-task-payload-`` prefix, after the
    backend's ``global_keyprefix`` if one is set.
    """

    @property
    def backend(self):
        # Imported here: celery.backends.base imports celery.app.
        from celery.backends.base import BaseKeyValueStoreBackend
        backend = self.app.backend
        if not isinstance(backend, BaseKeyValueStoreBackend):
            raise ImproperlyConfigured(
                E_NOT_KV_BACKEND.format(type(backend).__name__))
        return backend

    def put(self, task_id, data, expires=None):
        backend = self.backend
        key = backend.get_key_for_payload(task_id)
        backend.set_payload(key, data, expires)
        return bytes_to_str(key)

    def get(self, key):
        backend = self.backend
        return backend.get(backend.key_t(key))

    def delete(self, key):
        backend = self.backend
        backend.delete(backend.key_t(key))


def get_payload_store(app):
    """Return the app's payload store, creating it on first use."""
    store = getattr(app, '_payload_store', None)
    if store is None:
        name = app.conf.task_payload_store or 'backend'
        cls = symbol_by_name(name, aliases=STORE_ALIASES)
        store = app._payload_store = cls(app)
    return store


def _expires(app):
    expires = app.conf.task_payload_store_expires
    if expires is None:
        return None
    if hasattr(expires, 'total_seconds'):
        expires = expires.total_seconds()
    return int(expires)


def maybe_offload_payload(app, task_id, body, headers,
                          serializer, compression, threshold):
    """Offload the arguments in a task message body if they are too big.

    Arguments:
        app (~celery.Celery): The app sending the task.
        task_id (str): Id of the task.
        body (Tuple): Protocol 2 message body ``(args, kwargs, embed)``.
        headers (Dict): Message headers, updated with the reference
            when the arguments are offloaded.
        serializer (str): Serializer used for the message.
        compression (str): Compression used for the message, if any.
        threshold (int): Size in bytes above which the serialized
            arguments are offloaded.

    Returns:
        Tuple: The body to send: either ``body`` unchanged, or
        ``((), {}, embed)`` if the arguments were offloaded.
    """
    args, kwargs, embed = body
    content_type, content_encoding, data = dumps(
        (args, kwargs), serializer=serializer)
    if isinstance(data, str):
        data = data.encode(content_encoding or 'utf-8')
    size = len(data)
    if size <= threshold:
        return body

    compression_type = None
    if compression:
        data, compression_type = compress(data, compression)
    key = get_payload_store(app).put(task_id, data, _expires(app))
    headers[PAYLOAD_REF_HEADER] = {
        'key': key,
        'content_type': content_type,
        'content_encoding': content_encoding,
        'compression': compression_type,
        'size': size,
    }
    return (), {}, embed


def resolve_payload(app, request, args, kwargs, accept=None):
    """Return the task's arguments, fetching them if they were offloaded.

    Raises:
        ~celery.exceptions.PayloadNotFoundError: if the payload is gone,
            for instance because it expired before the task ran.
    """
    ref = request.get(PAYLOAD_REF_HEADER) if request else None
    if not ref:
        return args, kwargs
    data = get_payload_store(app).get(ref['key'])
    if data is None:
        raise PayloadNotFoundError(
            f"Arguments of task {request.get('id')} were offloaded to "
            f"{ref['key']!r}, which no longer exists.")
    if ref.get('compression'):
        data = decompress(data, ref['compression'])
    args, kwargs = loads(
        data, ref['content_type'], ref['content_encoding'], accept=accept)
    return args, kwargs


def load_request_payload(app, request, args, kwargs, accept=None):
    """Fetch the arguments of a request about to be traced.

    Errors aren't raised here, outside the tracer, where they would stop
    the solo pool's worker and go unnoticed in the threads pool.  They're
    left in the request for the tracer, which fails the task with them.

    Returns:
        Tuple: ``(args, kwargs, ref)``, where ``ref`` is the reference the
        arguments were fetched with, or :const:`None` if they weren't.
    """
    ref = request.get(PAYLOAD_REF_HEADER)
    if not ref:
        return args, kwargs, None
    try:
        args, kwargs = resolve_payload(app, request, args, kwargs, accept)
    except Exception as exc:
        request[PAYLOAD_ERROR_KEY] = exc
        return args, kwargs, None
    # The request has its arguments now.  Without the reference, a retry
    # sends the arguments it's given, even if they're empty.
    del request[PAYLOAD_REF_HEADER]
    return args, kwargs, ref


def maybe_delete_payload(app, ref, info):
    """Delete the task's offloaded arguments once the task has finished.

    Does nothing unless :setting:`task_payload_delete_on_completion` is
    enabled: the same message can be delivered more than once, and each
    delivery needs the payload.

    The payload is only deleted when the task succeeded or failed for
    good.  When it is retried, rejected or ignored, the message may run
    again, and the payload is left to expire.
    """
    if not ref or not app.conf.task_payload_delete_on_completion:
        return
    if info is not None and info.state != states.FAILURE:
        return
    try:
        get_payload_store(app).delete(ref['key'])
    except Exception as exc:
        logger.warning('Failed to delete offloaded arguments %r: %r',
                       ref['key'], exc, exc_info=True)
