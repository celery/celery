"""SQLAlchemy result store backend."""
import logging
import pickle
import time
from contextlib import contextmanager
from datetime import datetime, timezone

from kombu.utils.encoding import ensure_bytes

from celery import states
from celery.backends.base import BaseBackend
from celery.exceptions import ImproperlyConfigured, TimeoutError
from celery.result import result_from_tuple
from celery.utils.imports import symbol_by_name
from celery.utils.time import is_naive, maybe_timedelta

from .models import Task, TaskExtended, TaskSet
from .session import SessionManager

try:
    from sqlalchemy.exc import DatabaseError, IntegrityError, InterfaceError, InvalidRequestError
    from sqlalchemy.orm import defer
    from sqlalchemy.orm.attributes import flag_modified
    from sqlalchemy.orm.exc import StaleDataError
except ImportError:
    raise ImproperlyConfigured(
        'The database result backend requires SQLAlchemy to be installed. '
        'See https://pypi.org/project/SQLAlchemy/')

logger = logging.getLogger(__name__)

__all__ = ('DatabaseBackend',)

RETRYABLE_DB_ERRORS = (
    DatabaseError,
    InterfaceError,
    InvalidRequestError,
    StaleDataError,
)


@contextmanager
def session_cleanup(session):
    try:
        yield
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


class DatabaseBackend(BaseBackend):
    """The database result backend."""

    # ResultSet.iterate should sleep this much between each pool,
    # to not bombard the database with queries.
    subpolling_interval = 0.5

    task_cls = Task
    taskset_cls = TaskSet

    #: Group results are read with one query per poll (see :meth:`get_many`).
    supports_native_join = True

    #: Task ids per ``IN (...)`` query in :meth:`get_many`, well under the
    #: bound-parameter limits of SQLite (999 before 3.32) and other databases.
    get_many_chunk_size = 500

    def __init__(self, dburi=None, engine_options=None, url=None, **kwargs):
        # The `url` argument was added later and is used by
        # the app to set backend by url (celery.app.backends.by_url)
        super().__init__(expires_type=maybe_timedelta,
                         url=url, **kwargs)
        conf = self.app.conf

        # Override retry defaults to preserve backward compatibility.
        # Previously, DatabaseBackend used a custom @retry decorator that always
        # retried with max_retries=3. We maintain this behavior by default.
        # Both settings always have a value, so check if the user set them.
        # None also means the default.
        if not conf.value_set_for('result_backend_always_retry') or self.always_retry is None:
            self.always_retry = True
        if not conf.value_set_for('result_backend_max_retries') or self.max_retries is None:
            self.max_retries = 3

        if self.extended_result:
            self.task_cls = TaskExtended

        self.url = url or dburi or conf.database_url

        # Merge engine options: defaults from config <- constructor overrides
        # The defaults (pool_pre_ping=True, pool_recycle=3600) are defined in
        # celery/app/defaults.py under database_engine_options
        self.engine_options = dict(
            conf.database_engine_options or {},
            **(engine_options or {})
        )
        self.short_lived_sessions = kwargs.get(
            'short_lived_sessions',
            conf.database_short_lived_sessions)

        schemas = conf.database_table_schemas or {}
        tablenames = conf.database_table_names or {}
        self.task_cls.configure(
            schema=schemas.get('task'),
            name=tablenames.get('task'))
        self.taskset_cls.configure(
            schema=schemas.get('group'),
            name=tablenames.get('group'))

        if not self.url:
            raise ImproperlyConfigured(
                'Missing connection string! Do you have the'
                ' database_url setting set to a real value?')

        engine_callback = kwargs.get(
            'engine_callback', conf.database_engine_callback)
        if isinstance(engine_callback, str):
            engine_callback = symbol_by_name(engine_callback)
        if engine_callback is not None and not callable(engine_callback):
            raise ImproperlyConfigured(
                'database_engine_callback must be callable, got {!r}'.format(
                    engine_callback))
        self.session_manager = SessionManager(
            engine_callback=engine_callback)

        create_tables_at_setup = conf.database_create_tables_at_setup
        if create_tables_at_setup is True:
            try:
                self._create_tables()
            except Exception as exc:
                # The database is unreachable for now. Creating the backend
                # must not fail on that, or a client can't send tasks and a
                # worker can't start: the tables are created on first use.
                if not self.exception_safe_to_retry(exc):
                    raise
                logger.warning(
                    'Could not create the result tables at setup, they will '
                    'be created when the database is first used: %r', exc)

    @property
    def extended_result(self):
        return self.app.conf.find_value_for_key('extended', 'result')

    def exception_safe_to_retry(self, exc):
        return isinstance(exc, RETRYABLE_DB_ERRORS)

    def on_backend_retryable_error(self, exc):
        self.session_manager.invalidate(self.url)

    def _create_tables(self):
        """Create the task and taskset tables."""
        self._ensure_retryable(self.ResultSession)

    def ResultSession(self, session_manager=None):
        if session_manager is None:
            session_manager = self.session_manager
        return session_manager.session_factory(
            dburi=self.url,
            short_lived_sessions=self.short_lived_sessions,
            **self.engine_options)

    def _query_task(self, session, task_id, for_update=False):
        """Query task by id, falling back to deferring missing columns from database."""
        query = session.query(self.task_cls)
        if for_update:
            # Lock the row, and read it again even if the session has it.
            query = query.with_for_update().populate_existing()
        tasks = self._filter_tasks(query, self.task_cls.task_id == task_id)
        return tasks and tasks[0]

    def _filter_tasks(self, query, criterion):
        """Run ``query.filter(criterion)``, falling back to deferring missing columns from database."""
        try:
            return list(query.filter(criterion))
        except DatabaseError as exc:
            exc_str = str(exc).lower()
            defers = []
            if 'children' in exc_str and hasattr(self.task_cls, 'children'):
                defers.append(defer(self.task_cls.children))
            if 'stamps' in exc_str and hasattr(self.task_cls, 'stamps'):
                defers.append(defer(self.task_cls.stamps))
            if defers:
                return list(query.options(*defers).filter(criterion))
            raise

    def _store_result(self, task_id, result, state, traceback=None,
                      request=None, **kwargs):
        """Store return value and state of an executed task."""
        session = self.ResultSession()
        with session_cleanup(session):
            task = self._query_task(session, task_id)
            if task:
                # Lock the row and read it again, so a run that stores SUCCESS
                # at the same time can't be written over. Only an existing row
                # is locked: on MySQL, locking a missing row takes a gap lock,
                # which deadlocks concurrent inserts.
                task = self._query_task(session, task_id, for_update=True)
            if not task:
                task = self.task_cls(task_id)
                task.task_id = task_id
                session.add(task)
                session.flush()
            elif task.status == states.SUCCESS:
                # Like BaseKeyValueStoreBackend, ignore any write after a
                # SUCCESS is saved, so a repeated run of the task doesn't
                # replace its result.
                return

            self._update_result(task, result, state, traceback=traceback, request=request)
            # Write the state even if it looks unchanged. Without row locks, as
            # on SQLite, another run may have saved a SUCCESS after we read the
            # row, and that SUCCESS must not stay next to the result written here.
            flag_modified(task, 'status')
            session.commit()

    def _update_result(self, task, result, state, traceback=None,
                       request=None):

        meta = self._get_result_meta(result=ensure_bytes(self.encode(result)), state=state,
                                     traceback=traceback, request=request,
                                     format_date=False, encode=True)

        date_done = meta.get('date_done')
        if date_done is not None and not is_naive(date_done):
            # The database column stores a naive UTC timestamp.
            meta['date_done'] = date_done.astimezone(timezone.utc).replace(tzinfo=None)

        # Exclude the primary key id, task_id, children, and stamps columns
        # as we should not set it None or handle them separately
        columns = [column.name for column in self.task_cls.__table__.columns
                   if column.name not in {'id', 'task_id', 'children', 'stamps'}]

        # Iterate through the columns name of the table
        # to set the value from meta.
        # If the value is not present in meta, set None
        for column in columns:
            value = meta.get(column)
            setattr(task, column, value)

        if hasattr(task, 'children') and 'children' in self.task_cls.__table__.columns:
            children = meta.get('children')
            if children:
                setattr(task, 'children', ensure_bytes(self.encode(children)))
            else:
                setattr(task, 'children', None)

        if hasattr(task, 'stamps') and 'stamps' in self.task_cls.__table__.columns:
            stamped_headers = meta.get('stamped_headers')
            if stamped_headers:
                stamps_data = {
                    h: meta.get(h) for h in stamped_headers if h in meta
                }
                stamps_info = {
                    'stamped_headers': stamped_headers,
                    'stamps': stamps_data,
                }
                setattr(task, 'stamps', ensure_bytes(self.encode(stamps_info)))
            elif getattr(task, 'stamps', None) is None:
                setattr(task, 'stamps', None)

    def _get_task_meta_for(self, task_id):
        """Get task meta-data for a task by id."""
        session = self.ResultSession()
        with session_cleanup(session):
            task = self._query_task(session, task_id)
            if not task:
                task = self.task_cls(task_id)
                task.status = states.PENDING
                task.result = None
            return self._meta_from_task(task)

    def _meta_from_task(self, task):
        """Decode a row of the task table into a result meta dict."""
        data = task.to_dict()
        data['result'] = self._decode_stored_result(data['result'])
        if data.get('args', None) is not None:
            data['args'] = self.decode(data['args'])
        if data.get('kwargs', None) is not None:
            data['kwargs'] = self.decode(data['kwargs'])
        if data.get('children', None) is not None:
            data['children'] = self.decode(data['children'])
        raw_stamps = data.pop('stamps', None)
        if raw_stamps is not None:
            try:
                stamps_info = self.decode(raw_stamps)
                if isinstance(stamps_info, dict):
                    if 'stamped_headers' in stamps_info:
                        data['stamped_headers'] = stamps_info['stamped_headers']
                    if 'stamps' in stamps_info and isinstance(stamps_info['stamps'], dict):
                        data.update(stamps_info['stamps'])
            except Exception:
                pass
        return self.meta_from_decoded(data)

    def get_many(self, task_ids, timeout=None, interval=0.5, no_ack=True,
                 on_message=None, on_interval=None, max_iterations=None,
                 READY_STATES=states.READY_STATES):
        """Wait for many results, reading them with one query per poll.

        Takes the same arguments as the key/value backends' ``get_many``.
        """
        interval = 0.5 if interval is None else interval
        ids = set(task_ids)
        for task_id in list(ids):
            cached = self._cache.get(task_id)
            if cached is not None and cached['status'] in READY_STATES:
                ids.discard(task_id)
                yield task_id, cached
        started = time.monotonic()
        # with a timeout, retry a failing query only until it runs out
        deadline = None
        if timeout is not None and self.always_retry:
            deadline = started + timeout
        iterations = 0
        while ids:
            ready = self._ensure_retryable(
                self._get_ready_metas, ids, READY_STATES, deadline=deadline,
                max_retries=None if deadline is None else 0)
            self._cache.update(ready)
            ids.difference_update(ready)
            for task_id, meta in ready.items():
                if on_message is not None:
                    on_message(meta)
                yield task_id, meta
            if not ids:
                break
            if timeout is not None and time.monotonic() - started >= timeout:
                raise TimeoutError(f'Operation timed out ({timeout})')
            if on_interval:
                on_interval()
            iterations += 1
            if max_iterations and iterations >= max_iterations:
                break
            nap = interval
            if timeout is not None:
                nap = max(0, min(interval, timeout - (time.monotonic() - started)))
            time.sleep(nap)

    def _get_ready_metas(self, task_ids, READY_STATES=states.READY_STATES):
        """Return ``{task_id: meta}`` for the ids whose result is ready."""
        task_ids = list(task_ids)
        ready = {}
        session = self.ResultSession()
        with session_cleanup(session):
            for i in range(0, len(task_ids), self.get_many_chunk_size):
                chunk = task_ids[i:i + self.get_many_chunk_size]
                tasks = self._filter_tasks(
                    session.query(self.task_cls),
                    self.task_cls.task_id.in_(chunk))
                for task in tasks:
                    if task.status in READY_STATES:
                        ready[task.task_id] = self._meta_from_task(task)
        return ready

    def _decode_stored_result(self, payload):
        """Decode a value stored in the ``result`` column.

        Rows written before the fix for celery/celery#3025 always stored a
        raw pickle blob regardless of the configured ``result_serializer``,
        so a row that can't be decoded with the current serializer, but
        looks like a pickle payload (starts with the pickle protocol 2+
        marker that every pickle Celery/kombu produces starts with), is
        assumed to be one of those and is unpickled directly instead.
        Anything else re-raises the original decode error instead of
        blindly unpickling arbitrary bytes.
        """
        if payload is None:
            return payload
        payload = ensure_bytes(payload)
        try:
            return self.decode(payload)
        except Exception:
            # Legacy rows written before celery/celery#3025 were stored via
            # SQLAlchemy's PickleType, which uses a binary pickle protocol.
            if payload[:1] != b'\x80':
                raise
            logger.warning(
                'Task result payload could not be decoded using the '
                'configured result_serializer; falling back to pickle '
                'for backward compatibility with pre-fix data.',
                exc_info=True,
            )
            return pickle.loads(payload)

    def task_result_exists(self, task_id):
        """Check if a result exists in the database for the given task ID.

        .. versionadded:: 5.7.0
        """
        return self._ensure_retryable(
            self._task_result_exists, task_id=task_id)

    def _task_result_exists(self, task_id):
        session = self.ResultSession()
        with session_cleanup(session):
            return session.query(self.task_cls).filter(
                self.task_cls.task_id == task_id
            ).first() is not None

    def try_claim_chord_unlock(self, group_id):
        """Claim the right to finish the chord waiting on ``group_id``.

        Atomic version of :meth:`BaseBackend.try_claim_chord_unlock`:
        ``task_id`` is unique in the task table, so inserting the claim
        row decides the winner in a single step -- two copies claiming
        at the same moment cannot both succeed.  Taking over an
        abandoned lease is decided with a conditional ``UPDATE`` on
        the stored lease, which is atomic on every database -- the
        row lock (``SELECT ... FOR UPDATE``) SQLite ignores is not
        relied on.  The generic read-then-write implementation stays
        the fallback for backends without a unique key to insert
        against.

        Returns the same ``(status, token)`` pair as the base method.
        A storage failure fails open to ``('claimed', token)``, so the
        body is never lost because the claim could not be stored.
        """
        from kombu.utils.uuid import uuid

        token = uuid()
        claim_id = self._chord_unlock_claim_id(group_id)
        session = self.ResultSession()
        with session_cleanup(session):
            try:
                task = self.task_cls(claim_id)
                self._update_result(
                    task,
                    {'token': token, 'claimed_at': time.time()},
                    states.STARTED,
                )
                session.add(task)
                try:
                    session.flush()
                except IntegrityError:
                    # Another copy inserted the claim row first: the
                    # unique task_id decides the winner in one step.
                    session.rollback()
                    task = None
                if task is not None:
                    session.commit()
                    return 'claimed', token
                # Lost the insert race (or the row pre-existed): decide
                # on the stored row under a lock.
                task = self._query_task(session, claim_id, for_update=True)
                if not task:
                    # The row vanished (reset) between the insert and
                    # the read: try the insert once more.  (_query_task
                    # returns [] -- not None -- when the row is missing,
                    # like everywhere else in this file.)
                    task = self.task_cls(claim_id)
                    self._update_result(
                        task,
                        {'token': token, 'claimed_at': time.time()},
                        states.STARTED,
                    )
                    session.add(task)
                    try:
                        session.flush()
                    except IntegrityError:
                        session.rollback()
                        return 'in_progress', None
                    session.commit()
                    return 'claimed', token
                return self._decide_chord_unlock_claim(session, task, token)
            except Exception:  # pylint: disable=broad-except
                logger.warning(
                    'Chord %r: could not claim the chord_unlock dispatch; '
                    'finishing the chord without a claim', group_id,
                    exc_info=True,
                )
                return 'claimed', token

    def _decide_chord_unlock_claim(self, session, task, token):
        """Decide a claim against the stored claim row, locked for update.

        The caller reads the row under a row lock (``SELECT ... FOR
        UPDATE``) where the database supports it, but the takeover
        below does not rely on the lock: it is a conditional
        ``UPDATE`` on the stored lease, so only one copy can replace
        it -- also on databases without row locks (SQLite).
        """
        if task.status == states.SUCCESS:
            return 'dispatched', None
        payload = self._decode_stored_result(task.result)
        claimed_at = payload.get('claimed_at', 0) if isinstance(payload, dict) else 0
        try:
            claimed_at = float(claimed_at)
        except (TypeError, ValueError):
            claimed_at = 0.0
        if time.time() - claimed_at < self.chord_unlock_claim_lease:
            return 'in_progress', None
        # The lease was abandoned: take it over with a conditional
        # UPDATE on the stored lease, so no other copy can take it at
        # the same moment -- even where the row lock above is ignored.
        taken = session.query(self.task_cls).filter(
            self.task_cls.id == task.id,
            self.task_cls.status == states.STARTED,
            self.task_cls.result == task.result,
        ).update({
            'result': ensure_bytes(self.encode(
                {'token': token, 'claimed_at': time.time()})),
            'date_done': datetime.now(timezone.utc).replace(tzinfo=None),
        }, synchronize_session=False)
        session.commit()
        if taken == 1:
            return 'claimed', token
        return 'in_progress', None

    def _save_group(self, group_id, result):
        """Store the result of an executed group."""
        session = self.ResultSession()
        with session_cleanup(session):
            value = ensure_bytes(self.encode(self.prepare_value(result)))
            group = self.taskset_cls(group_id, value)
            session.add(group)
            session.flush()
            session.commit()
            return result

    def _restore_group(self, group_id):
        """Get meta-data for group by id."""
        session = self.ResultSession()
        with session_cleanup(session):
            group = session.query(self.taskset_cls).filter(
                self.taskset_cls.taskset_id == group_id).first()
            if group:
                data = group.to_dict()
                value = self._decode_stored_result(data['result'])
                data['result'] = (
                    value if value is None else result_from_tuple(value, self.app)
                )
                return data

    def _delete_group(self, group_id):
        """Delete meta-data for group by id."""
        session = self.ResultSession()
        with session_cleanup(session):
            session.query(self.taskset_cls).filter(
                self.taskset_cls.taskset_id == group_id).delete()
            session.flush()
            session.commit()

    def _forget(self, task_id):
        """Forget about result."""
        session = self.ResultSession()
        with session_cleanup(session):
            session.query(self.task_cls).filter(self.task_cls.task_id == task_id).delete()
            session.commit()

    def cleanup(self):
        """Delete expired meta-data."""
        self._ensure_retryable(self._cleanup)

    def _cleanup(self):
        session = self.ResultSession()
        expires = self.expires
        # date_done holds naive UTC, so compare with a naive UTC value.
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        with session_cleanup(session):
            session.query(self.task_cls).filter(
                self.task_cls.date_done < (now - expires)).delete()
            session.query(self.taskset_cls).filter(
                self.taskset_cls.date_done < (now - expires)).delete()
            session.commit()

    def __reduce__(self, args=(), kwargs=None):
        kwargs = {} if not kwargs else kwargs
        kwargs.update(
            {'dburi': self.url,
             'expires': self.expires,
             'engine_options': self.engine_options})
        return super().__reduce__(args, kwargs)
