"""Database models used by the SQLAlchemy result store backend."""
from datetime import datetime, timezone

import sqlalchemy as sa

from celery import states

from .session import ResultModelBase

__all__ = ('Task', 'TaskExtended', 'TaskSet')


DialectSpecificInteger = sa.Integer().with_variant(sa.BigInteger, 'mssql')


def _get_utc_now():
    """Return current naive UTC datetime.

    This helper is used as a callable for SQLAlchemy column defaults
    to ensure the timestamp is evaluated at INSERT/UPDATE time,
    not at module import time.
    """
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _rename_indexes_with_table(table, old_name):
    # SQLAlchemy names an ``index=True`` index after the table name it had
    # when the model was declared, so rename it with the table: index names
    # must be unique per schema (PostgreSQL) or per database (SQLite).
    # An index that was given a name of its own keeps it.
    for index in table.indexes:
        columns = list(index.columns)
        if len(columns) == 1 and index.name == f'ix_{old_name}_{columns[0].name}':
            index.name = sa.schema.conv(f'ix_{table.name}_{columns[0].name}')


class Task(ResultModelBase):
    """Task result/status."""

    __tablename__ = 'celery_taskmeta'
    __table_args__ = {'sqlite_autoincrement': True}

    id = sa.Column(DialectSpecificInteger, sa.Sequence('task_id_sequence'),
                   primary_key=True, autoincrement=True)
    task_id = sa.Column(sa.String(155), unique=True)
    status = sa.Column(sa.String(50), default=states.PENDING)
    result = sa.Column(sa.LargeBinary, nullable=True)
    date_done = sa.Column(sa.DateTime, default=_get_utc_now,
                          onupdate=_get_utc_now, nullable=True, index=True)
    traceback = sa.Column(sa.Text, nullable=True)
    children = sa.Column(sa.LargeBinary, nullable=True)

    def __init__(self, task_id):
        self.task_id = task_id

    def to_dict(self):
        try:
            children = self.children
        except Exception:
            children = None
        return {
            'task_id': self.task_id,
            'status': self.status,
            'result': self.result,
            'traceback': self.traceback,
            'date_done': self.date_done,
            'children': children,
        }

    def __repr__(self):
        return '<Task {0.task_id} state: {0.status}>'.format(self)

    @classmethod
    def configure(cls, schema=None, name=None):
        cls.__table__.schema = schema
        cls.id.default.schema = schema
        old_name = cls.__table__.name
        cls.__table__.name = name or cls.__tablename__
        _rename_indexes_with_table(cls.__table__, old_name)


class TaskExtended(Task):
    """For the extend result."""

    __tablename__ = 'celery_taskmeta'
    __table_args__ = {'sqlite_autoincrement': True, 'extend_existing': True}

    name = sa.Column(sa.String(155), nullable=True)
    args = sa.Column(sa.LargeBinary, nullable=True)
    kwargs = sa.Column(sa.LargeBinary, nullable=True)
    worker = sa.Column(sa.String(155), nullable=True)
    retries = sa.Column(sa.Integer, nullable=True)
    queue = sa.Column(sa.String(155), nullable=True)
    stamps = sa.Column(sa.LargeBinary, nullable=True)

    def to_dict(self):
        task_dict = super().to_dict()
        try:
            stamps = self.stamps
        except Exception:
            stamps = None
        task_dict.update({
            'name': self.name,
            'args': self.args,
            'kwargs': self.kwargs,
            'worker': self.worker,
            'retries': self.retries,
            'queue': self.queue,
            'stamps': stamps,
        })
        return task_dict


class TaskSet(ResultModelBase):
    """TaskSet result."""

    __tablename__ = 'celery_tasksetmeta'
    __table_args__ = {'sqlite_autoincrement': True}

    id = sa.Column(DialectSpecificInteger, sa.Sequence('taskset_id_sequence'),
                   autoincrement=True, primary_key=True)
    taskset_id = sa.Column(sa.String(155), unique=True)
    result = sa.Column(sa.LargeBinary, nullable=True)
    date_done = sa.Column(sa.DateTime, default=_get_utc_now,
                          nullable=True, index=True)

    def __init__(self, taskset_id, result):
        self.taskset_id = taskset_id
        self.result = result

    def to_dict(self):
        return {
            'taskset_id': self.taskset_id,
            'result': self.result,
            'date_done': self.date_done,
        }

    def __repr__(self):
        return f'<TaskSet: {self.taskset_id}>'

    @classmethod
    def configure(cls, schema=None, name=None):
        cls.__table__.schema = schema
        cls.id.default.schema = schema
        old_name = cls.__table__.name
        cls.__table__.name = name or cls.__tablename__
        _rename_indexes_with_table(cls.__table__, old_name)
