import datetime
from pickle import dumps, loads
from unittest.mock import ANY, MagicMock, Mock, patch, sentinel

import dns.version
import pymongo
import pytest
from bson import BSON
from dateutil import tz as dateutil_tz
from kombu.exceptions import EncodeError

try:
    from pymongo.errors import ConfigurationError
except ImportError:
    ConfigurationError = None


import sys

if sys.version_info >= (3, 9):
    from zoneinfo import ZoneInfo
else:
    from backports.zoneinfo import ZoneInfo

from celery import states, uuid
from celery.backends.mongodb import Binary, DuplicateKeyError, InvalidDocument, MongoBackend
from celery.contrib.abortable import ABORTED
from celery.exceptions import ImproperlyConfigured
from t.unit import conftest

COLLECTION = 'taskmeta_celery'
TASK_ID = uuid()
MONGODB_HOST = 'localhost'
MONGODB_PORT = 27017
MONGODB_USER = 'mongo'
MONGODB_PASSWORD = '1234'
MONGODB_DATABASE = 'testing'
MONGODB_COLLECTION = 'collection1'
MONGODB_GROUP_COLLECTION = 'group_collection1'
# uri with user, password, database name, replica set, DNS seedlist format
MONGODB_SEEDLIST_URI = ('srv://'
                        'celeryuser:celerypassword@'
                        'dns-seedlist-host.example.com/'
                        'celerydatabase')
MONGODB_BACKEND_HOST = [
    'mongo1.example.com:27017',
    'mongo2.example.com:27017',
    'mongo3.example.com:27017',
]
CELERY_USER = 'celeryuser'
CELERY_PASSWORD = 'celerypassword'
CELERY_DATABASE = 'celerydatabase'

pytest.importorskip('pymongo')


def fake_resolver_dnspython():
    TXT = pytest.importorskip('dns.rdtypes.ANY.TXT').TXT
    SRV = pytest.importorskip('dns.rdtypes.IN.SRV').SRV

    def mock_resolver(_, rdtype, rdclass=None, lifetime=None, **kwargs):

        if rdtype == 'SRV':
            return [
                SRV(0, 0, 0, 0, 27017, hostname)
                for hostname in [
                    'mongo1.example.com',
                    'mongo2.example.com',
                    'mongo3.example.com'
                ]
            ]
        elif rdtype == 'TXT':
            return [TXT(0, 0, [b'replicaSet=rs0'])]

    return mock_resolver


class test_MongoBackend:
    default_url = 'mongodb://uuuu:pwpw@hostname.dom/database'
    replica_set_url = (
        'mongodb://uuuu:pwpw@hostname.dom,'
        'hostname.dom/database?replicaSet=rs'
    )
    sanitized_default_url = 'mongodb://uuuu:**@hostname.dom/database'
    sanitized_replica_set_url = (
        'mongodb://uuuu:**@hostname.dom/,'
        'hostname.dom/database?replicaSet=rs'
    )

    def setup_method(self):
        self.patching('celery.backends.mongodb.MongoBackend.encode')
        self.patching('celery.backends.mongodb.MongoBackend.decode')
        self.patching('celery.backends.mongodb.Binary')
        self.backend = MongoBackend(app=self.app, url=self.default_url)

    def test_init_no_mongodb(self, patching):
        patching('celery.backends.mongodb.pymongo', None)
        with pytest.raises(ImproperlyConfigured):
            MongoBackend(app=self.app)

    def test_init_no_settings(self):
        self.app.conf.mongodb_backend_settings = []
        with pytest.raises(ImproperlyConfigured):
            MongoBackend(app=self.app)

    def test_init_settings_is_None(self):
        self.app.conf.mongodb_backend_settings = None
        MongoBackend(app=self.app)

    def test_init_with_settings(self):
        self.app.conf.mongodb_backend_settings = None
        # empty settings
        mb = MongoBackend(app=self.app)

        # uri
        uri = 'mongodb://localhost:27017'
        mb = MongoBackend(app=self.app, url=uri)
        assert mb.mongo_host == ['localhost:27017']
        assert mb.options == mb._prepare_client_options()
        assert mb.database_name == 'celery'

        # uri with database name
        uri = 'mongodb://localhost:27017/celerydb'
        mb = MongoBackend(app=self.app, url=uri)
        assert mb.database_name == 'celerydb'

        # uri with user, password, database name, replica set
        uri = ('mongodb://'
               'celeryuser:celerypassword@'
               'mongo1.example.com:27017,'
               'mongo2.example.com:27017,'
               'mongo3.example.com:27017/'
               'celerydatabase?replicaSet=rs0')
        mb = MongoBackend(app=self.app, url=uri)
        assert mb.mongo_host == MONGODB_BACKEND_HOST
        if 'replicaSet' in mb.options:  # pragma: no cover  # pymongo >= 4.14
            replicaset_option = 'replicaSet'
        else:  # pragma: no cover  # pymongo < 4.14
            replicaset_option = 'replicaset'
        assert mb.options == {
            **mb._prepare_client_options(),
            replicaset_option: 'rs0',
        }
        assert mb.user == CELERY_USER
        assert mb.password == CELERY_PASSWORD
        assert mb.database_name == CELERY_DATABASE

        # same uri, change some parameters in backend settings
        self.app.conf.mongodb_backend_settings = {
            replicaset_option: 'rs1',
            'user': 'backenduser',
            'database': 'another_db',
            'options': {
                'socketKeepAlive': True,
            },
        }
        mb = MongoBackend(app=self.app, url=uri)
        assert mb.mongo_host == MONGODB_BACKEND_HOST
        assert mb.options == {
            **mb._prepare_client_options(),
            replicaset_option: 'rs1',
            'socketKeepAlive': True,
        }
        assert mb.user == 'backenduser'
        assert mb.password == CELERY_PASSWORD
        assert mb.database_name == 'another_db'

        mb = MongoBackend(app=self.app, url='mongodb://')

    @pytest.mark.skipif(dns.version.MAJOR > 1,
                        reason="For dnspython version > 1, pymongo's"
                               "srv_resolver calls resolver.resolve")
    @pytest.mark.skipif(pymongo.version_tuple[0] > 3,
                        reason="For pymongo version > 3, options returns ssl")
    def test_init_mongodb_dnspython1_pymongo3_seedlist(self):
        resolver = fake_resolver_dnspython()
        self.app.conf.mongodb_backend_settings = None

        with patch('dns.resolver.query', side_effect=resolver):
            mb = self.perform_seedlist_assertions()
            assert mb.options == dict(
                mb._prepare_client_options(),
                replicaset='rs0',
                ssl=True
            )

    @pytest.mark.skipif(dns.version.MAJOR <= 1,
                        reason="For dnspython versions 1.X, pymongo's"
                               "srv_resolver calls resolver.query")
    @pytest.mark.skipif(pymongo.version_tuple[0] > 3,
                        reason="For pymongo version > 3, options returns ssl")
    def test_init_mongodb_dnspython2_pymongo3_seedlist(self):
        resolver = fake_resolver_dnspython()
        self.app.conf.mongodb_backend_settings = None

        with patch('dns.resolver.resolve', side_effect=resolver):
            mb = self.perform_seedlist_assertions()
            assert mb.options == dict(
                mb._prepare_client_options(),
                replicaset='rs0',
                ssl=True
            )

    @pytest.mark.skipif(dns.version.MAJOR > 1,
                        reason="For dnspython version >= 2, pymongo's"
                               "srv_resolver calls resolver.resolve")
    @pytest.mark.skipif(pymongo.version_tuple[0] <= 3,
                        reason="For pymongo version > 3, options returns tls")
    def test_init_mongodb_dnspython1_pymongo4_seedlist(self):
        resolver = fake_resolver_dnspython()
        self.app.conf.mongodb_backend_settings = None

        with patch('dns.resolver.query', side_effect=resolver):
            mb = self.perform_seedlist_assertions()
            assert mb.options == dict(
                mb._prepare_client_options(),
                replicaset='rs0',
                tls=True
            )

    @pytest.mark.skipif(dns.version.MAJOR <= 1,
                        reason="For dnspython versions 1.X, pymongo's"
                               "srv_resolver calls resolver.query")
    @pytest.mark.skipif(pymongo.version_tuple[0] <= 3,
                        reason="For pymongo version > 3, options returns tls")
    def test_init_mongodb_dnspython2_pymongo4_seedlist(self):
        resolver = fake_resolver_dnspython()
        self.app.conf.mongodb_backend_settings = None

        with patch('dns.resolver.resolve', side_effect=resolver):
            mb = self.perform_seedlist_assertions()
            if 'replicaSet' in mb.options:  # pragma: no cover  # pymongo >= 4.14
                replicaset_option = 'replicaSet'
            else:  # pragma: no cover  # pymongo < 4.14
                replicaset_option = 'replicaset'
            assert mb.options == {
                **mb._prepare_client_options(),
                replicaset_option: 'rs0',
                'tls': True,
            }

    def perform_seedlist_assertions(self):
        mb = MongoBackend(app=self.app, url=MONGODB_SEEDLIST_URI)
        assert mb.mongo_host == MONGODB_BACKEND_HOST
        assert mb.user == CELERY_USER
        assert mb.password == CELERY_PASSWORD
        assert mb.database_name == CELERY_DATABASE
        return mb

    def test_ensure_mongodb_uri_compliance(self):
        mb = MongoBackend(app=self.app, url=None)
        compliant_uri = mb._ensure_mongodb_uri_compliance

        assert compliant_uri('mongodb://') == 'mongodb://localhost'

        assert compliant_uri('mongodb+something://host') == \
            'mongodb+something://host'

        assert compliant_uri('something://host') == 'mongodb+something://host'

    def test_init_srv_uri_passthrough(self):
        resolver = fake_resolver_dnspython()
        self.app.conf.mongodb_backend_settings = None
        uri = ('mongodb+srv://celeryuser:celerypassword@'
               'dns-seedlist-host.example.com/celerydatabase')
        with patch('dns.resolver.resolve', side_effect=resolver, create=True), \
                patch('dns.resolver.query', side_effect=resolver, create=True):
            mb = MongoBackend(app=self.app, url=uri)
        assert mb.url == uri
        assert mb.mongo_host == MONGODB_BACKEND_HOST
        assert mb.user == CELERY_USER
        assert mb.password == CELERY_PASSWORD
        assert mb.database_name == CELERY_DATABASE

    def test_by_url_srv_full_uri(self):
        # regression: end-to-end through by_url() the full
        # mongodb+srv:// URI must reach the backend intact
        from celery.app import backends as app_backends
        resolver = fake_resolver_dnspython()
        self.app.conf.mongodb_backend_settings = None
        uri = ('mongodb+srv://celeryuser:celerypassword@'
               'dns-seedlist-host.example.com/celerydatabase')
        with patch('dns.resolver.resolve', side_effect=resolver, create=True), \
                patch('dns.resolver.query', side_effect=resolver, create=True):
            backend_cls, url_ = app_backends.by_url(uri, self.app.loader)
            assert url_ == uri
            mb = backend_cls(app=self.app, url=url_)
        assert mb.url == uri
        assert mb.mongo_host == MONGODB_BACKEND_HOST
        assert mb.user == CELERY_USER
        assert mb.password == CELERY_PASSWORD
        assert mb.database_name == CELERY_DATABASE

    @pytest.mark.usefixtures('depends_on_current_app')
    def test_reduce(self):
        x = MongoBackend(app=self.app)
        assert loads(dumps(x))

    def test_get_connection_connection_exists(self):
        with patch('pymongo.MongoClient') as mock_Connection:
            self.backend._connection = sentinel._connection

            connection = self.backend._get_connection()

            assert sentinel._connection == connection
            mock_Connection.assert_not_called()

    def test_get_connection_no_connection_host(self):
        with patch('pymongo.MongoClient') as mock_Connection:
            self.backend._connection = None
            self.backend.host = MONGODB_HOST
            self.backend.port = MONGODB_PORT
            mock_Connection.return_value = sentinel.connection

            connection = self.backend._get_connection()
            mock_Connection.assert_called_once_with(
                host='mongodb://localhost:27017',
                **self.backend._prepare_client_options()
            )
            assert sentinel.connection == connection

    def test_get_connection_no_connection_host_non_default_port(self):
        # regression: a plain hostname with a non-default port must keep
        # that port in the rebuilt URI, not silently fall back to 27017
        with patch('pymongo.MongoClient') as mock_Connection:
            self.backend._connection = None
            self.backend.host = 'localhost'
            self.backend.port = 27018
            mock_Connection.return_value = sentinel.connection

            connection = self.backend._get_connection()
            mock_Connection.assert_called_once_with(
                host='mongodb://localhost:27018',
                **self.backend._prepare_client_options()
            )
            assert sentinel.connection == connection

    def test_get_connection_no_connection_mongodb_uri(self):
        with patch('pymongo.MongoClient') as mock_Connection:
            mongodb_uri = 'mongodb://%s:%d' % (MONGODB_HOST, MONGODB_PORT)
            self.backend._connection = None
            self.backend.host = mongodb_uri

            mock_Connection.return_value = sentinel.connection

            connection = self.backend._get_connection()
            mock_Connection.assert_called_once_with(
                host=mongodb_uri, **self.backend._prepare_client_options()
            )
            assert sentinel.connection == connection

    def test_get_connection_no_connection_mongodb_srv_uri(self):
        with patch('pymongo.MongoClient') as mock_Connection:
            srv_uri = ('mongodb+srv://celeryuser:celerypassword@'
                       'cluster.example.com/celerydatabase')
            self.backend._connection = None
            self.backend.mongo_host = None
            self.backend.host = srv_uri
            self.backend.user = None
            self.backend.password = None

            mock_Connection.return_value = sentinel.connection

            connection = self.backend._get_connection()
            mock_Connection.assert_called_once_with(
                host=srv_uri, **self.backend._prepare_client_options()
            )
            assert sentinel.connection == connection

    def test_get_connection_srv_uri_settings_host(self):
        # regression: a mongodb+srv:// URI given through
        # mongodb_backend_settings['host'] must reach pymongo intact,
        # not be rebuilt as 'mongodb://mongodb+srv://...'
        with patch('pymongo.MongoClient') as mock_Connection:
            srv_uri = ('mongodb+srv://celeryuser:celerypassword@'
                       'cluster.example.com/celerydatabase')
            self.app.conf.mongodb_backend_settings = {'host': srv_uri}
            mock_Connection.return_value = sentinel.connection
            mb = MongoBackend(app=self.app)

            connection = mb._get_connection()
            mock_Connection.assert_called_once_with(
                host=srv_uri, **mb._prepare_client_options()
            )
            assert sentinel.connection == connection
        self.app.conf.mongodb_backend_settings = None

    def test_get_connection_with_authmechanism(self):
        with patch('pymongo.MongoClient') as mock_Connection:
            self.app.conf.mongodb_backend_settings = None
            uri = ('mongodb://'
                   'celeryuser:celerypassword@'
                   'localhost:27017/'
                   'celerydatabase?authMechanism=SCRAM-SHA-256')
            mb = MongoBackend(app=self.app, url=uri)
            mock_Connection.return_value = sentinel.connection
            connection = mb._get_connection()
            if 'authMechanism' in mb.options:  # pragma: no cover  # pymongo >= 4.14
                authmechanism_option = 'authMechanism'
            else:  # pragma: no cover  # pymongo < 4.14
                authmechanism_option = 'authmechanism'
            mock_Connection.assert_called_once_with(
                host=['localhost:27017'],
                username=CELERY_USER,
                password=CELERY_PASSWORD,
                **{**mb._prepare_client_options(), authmechanism_option: 'SCRAM-SHA-256'}
            )
            assert sentinel.connection == connection

    def test_get_connection_with_authmechanism_no_username(self):
        with patch('pymongo.MongoClient') as mock_Connection:
            self.app.conf.mongodb_backend_settings = None
            uri = ('mongodb://'
                   'localhost:27017/'
                   'celerydatabase?authMechanism=SCRAM-SHA-256')
            mb = MongoBackend(app=self.app, url=uri)
            mock_Connection.side_effect = ConfigurationError(
                'SCRAM-SHA-256 requires a username.')
            with pytest.raises(ConfigurationError):
                mb._get_connection()
            if 'authMechanism' in mb.options:  # pragma: no cover  # pymongo >= 4.14
                authmechanism_option = 'authMechanism'
            else:  # pragma: no cover  # pymongo < 4.14
                authmechanism_option = 'authmechanism'
            mock_Connection.assert_called_once_with(
                host=['localhost:27017'],
                **{**mb._prepare_client_options(), authmechanism_option: 'SCRAM-SHA-256'}
            )

    @patch('celery.backends.mongodb.MongoBackend._get_connection')
    def test_get_database_no_existing(self, mock_get_connection):
        # Should really check for combinations of these two, to be complete.
        self.backend.user = MONGODB_USER
        self.backend.password = MONGODB_PASSWORD

        mock_database = Mock()
        mock_connection = MagicMock(spec=['__getitem__'])
        mock_connection.__getitem__.return_value = mock_database
        mock_get_connection.return_value = mock_connection

        database = self.backend.database

        assert database is mock_database
        assert self.backend.__dict__['database'] is mock_database

    @patch('celery.backends.mongodb.MongoBackend._get_connection')
    def test_get_database_no_existing_no_auth(self, mock_get_connection):
        # Should really check for combinations of these two, to be complete.
        self.backend.user = None
        self.backend.password = None

        mock_database = Mock()
        mock_connection = MagicMock(spec=['__getitem__'])
        mock_connection.__getitem__.return_value = mock_database
        mock_get_connection.return_value = mock_connection

        database = self.backend.database

        assert database is mock_database
        assert self.backend.__dict__['database'] is mock_database

    @patch('celery.backends.mongodb.MongoBackend._get_database')
    def test_store_result(self, mock_get_database):
        self.backend.taskmeta_collection = MONGODB_COLLECTION

        mock_database = MagicMock(spec=['__getitem__', '__setitem__'])
        mock_collection = Mock()

        mock_get_database.return_value = mock_database
        mock_database.__getitem__.return_value = mock_collection

        ret_val = self.backend._store_result(
            sentinel.task_id, sentinel.result, sentinel.status)

        mock_get_database.assert_called_once_with()
        mock_database.__getitem__.assert_called_once_with(MONGODB_COLLECTION)
        mock_collection.replace_one.assert_called_once_with(ANY, ANY,
                                                            upsert=True)
        assert sentinel.result == ret_val

        mock_collection.replace_one.side_effect = InvalidDocument("bad")
        with pytest.raises(EncodeError):
            self.backend._store_result(
                sentinel.task_id, sentinel.result, sentinel.status)

    @patch('celery.backends.mongodb.MongoBackend._get_database')
    def test_store_result_after_success_is_ignored(self, mock_get_database):
        self.backend.taskmeta_collection = MONGODB_COLLECTION

        mock_database = MagicMock(spec=['__getitem__', '__setitem__'])
        mock_collection = Mock()
        # A stored SUCCESS does not match the filter, so the upsert
        # raises DuplicateKeyError on both attempts and is ignored.
        mock_collection.replace_one.side_effect = DuplicateKeyError('dup')

        mock_get_database.return_value = mock_database
        mock_database.__getitem__.return_value = mock_collection

        ret_val = self.backend._store_result(
            sentinel.task_id, sentinel.result, states.STARTED)

        assert sentinel.result == ret_val
        expected_filter = {
            '_id': sentinel.task_id,
            'status': {'$ne': states.SUCCESS},
        }
        assert mock_collection.replace_one.call_count == 2
        for call in mock_collection.replace_one.call_args_list:
            assert call.args[0] == expected_filter

    @patch('celery.backends.mongodb.MongoBackend._get_database')
    def test_store_result_retries_duplicate_key(self, mock_get_database):
        self.backend.taskmeta_collection = MONGODB_COLLECTION

        mock_database = MagicMock(spec=['__getitem__', '__setitem__'])
        mock_collection = Mock()
        # Another run inserted the document first; the retry stores.
        mock_collection.replace_one.side_effect = [
            DuplicateKeyError('dup'), None]

        mock_get_database.return_value = mock_database
        mock_database.__getitem__.return_value = mock_collection

        ret_val = self.backend._store_result(
            sentinel.task_id, sentinel.result, states.STARTED)

        assert sentinel.result == ret_val
        assert mock_collection.replace_one.call_count == 2

    @patch('celery.backends.mongodb.MongoBackend._get_database')
    def test_store_result_with_request(self, mock_get_database):
        self.backend.taskmeta_collection = MONGODB_COLLECTION

        mock_database = MagicMock(spec=['__getitem__', '__setitem__'])
        mock_collection = Mock()
        mock_request = MagicMock(spec=['parent_id'])

        mock_get_database.return_value = mock_database
        mock_database.__getitem__.return_value = mock_collection
        mock_request.parent_id = sentinel.parent_id

        ret_val = self.backend._store_result(
            sentinel.task_id, sentinel.result, sentinel.status,
            request=mock_request)

        mock_get_database.assert_called_once_with()
        mock_database.__getitem__.assert_called_once_with(MONGODB_COLLECTION)
        parameters = mock_collection.replace_one.call_args[0][1]
        assert parameters['parent_id'] == sentinel.parent_id
        assert sentinel.result == ret_val

        mock_collection.replace_one.side_effect = InvalidDocument("bad")
        with pytest.raises(EncodeError):
            self.backend._store_result(
                sentinel.task_id, sentinel.result, sentinel.status)

    @patch('celery.backends.mongodb.MongoBackend._get_database')
    def test_get_task_meta_for(self, mock_get_database):
        self.backend.taskmeta_collection = MONGODB_COLLECTION

        mock_database = MagicMock(spec=['__getitem__', '__setitem__'])
        mock_collection = Mock()
        mock_collection.find_one.return_value = MagicMock()

        mock_get_database.return_value = mock_database
        mock_database.__getitem__.return_value = mock_collection

        ret_val = self.backend._get_task_meta_for(sentinel.task_id)

        mock_get_database.assert_called_once_with()
        mock_database.__getitem__.assert_called_once_with(MONGODB_COLLECTION)
        assert list(sorted([
            'status', 'task_id', 'date_done',
            'traceback', 'result', 'children',
        ])) == list(sorted(ret_val.keys()))

    @patch('celery.backends.mongodb.MongoBackend._get_database')
    def test_get_task_meta_for_result_extended(self, mock_get_database):
        self.backend.taskmeta_collection = MONGODB_COLLECTION

        mock_database = MagicMock(spec=['__getitem__', '__setitem__'])
        mock_collection = Mock()
        mock_collection.find_one.return_value = MagicMock()

        mock_get_database.return_value = mock_database
        mock_database.__getitem__.return_value = mock_collection

        self.app.conf.result_extended = True
        ret_val = self.backend._get_task_meta_for(sentinel.task_id)

        mock_get_database.assert_called_once_with()
        mock_database.__getitem__.assert_called_once_with(MONGODB_COLLECTION)
        assert list(sorted([
            'status', 'task_id', 'date_done',
            'traceback', 'result', 'children',
            'name', 'args', 'queue', 'kwargs', 'worker', 'retries',
        ])) == list(sorted(ret_val.keys()))

    @patch('celery.backends.mongodb.MongoBackend._get_database')
    def test_get_task_meta_for_result_extended_with_request(
            self, mock_get_database):
        self.backend.taskmeta_collection = MONGODB_COLLECTION

        mock_database = MagicMock(spec=['__getitem__', '__setitem__'])
        mock_collection = Mock()
        mock_collection.find_one.return_value = {
            '_id': sentinel.task_id,
            'name': 'proj.tasks.add',
            'args': sentinel.args,
            'queue': 'celery',
            'kwargs': sentinel.kwargs,
            'status': states.SUCCESS,
            'worker': 'worker1@example.com',
            'retries': 2,
            'children': [],
            'date_done': sentinel.date_done,
            'traceback': None,
            'result': sentinel.result,
        }

        mock_get_database.return_value = mock_database
        mock_database.__getitem__.return_value = mock_collection

        self.app.conf.result_extended = True
        ret_val = self.backend._get_task_meta_for(sentinel.task_id)

        assert ret_val['task_id'] is sentinel.task_id
        assert ret_val['name'] == 'proj.tasks.add'
        assert ret_val['args'] is sentinel.args
        assert ret_val['queue'] == 'celery'
        assert ret_val['kwargs'] is sentinel.kwargs
        assert ret_val['status'] == states.SUCCESS
        assert ret_val['worker'] == 'worker1@example.com'
        assert ret_val['retries'] == 2

    @patch('celery.backends.mongodb.MongoBackend._get_database')
    def test_get_task_meta_for_result_extended_without_request(
            self, mock_get_database):
        # A result stored without a request (as AbortableAsyncResult.abort
        # does) has no request-derived fields, see
        # https://github.com/celery/celery/issues/8877
        self.backend.taskmeta_collection = MONGODB_COLLECTION

        mock_database = MagicMock(spec=['__getitem__', '__setitem__'])
        mock_collection = Mock()
        mock_collection.find_one.return_value = {
            '_id': sentinel.task_id,
            'status': ABORTED,
            'result': sentinel.result,
            'traceback': None,
            'children': None,
            'date_done': None,
        }

        mock_get_database.return_value = mock_database
        mock_database.__getitem__.return_value = mock_collection

        self.app.conf.result_extended = True
        ret_val = self.backend._get_task_meta_for(sentinel.task_id)

        assert ret_val['task_id'] is sentinel.task_id
        assert ret_val['status'] == ABORTED
        for key in ('name', 'args', 'queue', 'kwargs', 'worker', 'retries'):
            assert ret_val[key] is None

    @patch('celery.backends.mongodb.MongoBackend._get_database')
    def test_get_task_meta_for_result_extended_aborted_roundtrip(
            self, mock_get_database):
        # End to end: store an aborted result the way
        # AbortableAsyncResult.abort does, then read the stored document
        # back through _get_task_meta_for.
        self.backend.taskmeta_collection = MONGODB_COLLECTION

        mock_database = MagicMock(spec=['__getitem__', '__setitem__'])
        mock_collection = Mock()
        mock_get_database.return_value = mock_database
        mock_database.__getitem__.return_value = mock_collection

        self.app.conf.result_extended = True
        self.backend.store_result(
            sentinel.task_id, result=None, state=ABORTED, traceback=None,
        )

        stored = mock_collection.replace_one.call_args[0][1]
        assert 'name' not in stored

        mock_collection.find_one.return_value = stored
        ret_val = self.backend._get_task_meta_for(sentinel.task_id)

        assert ret_val['task_id'] is sentinel.task_id
        assert ret_val['status'] == ABORTED
        assert ret_val['name'] is None

    @patch('celery.backends.mongodb.MongoBackend._get_database')
    def test_get_task_meta_for_no_result(self, mock_get_database):
        self.backend.taskmeta_collection = MONGODB_COLLECTION

        mock_database = MagicMock(spec=['__getitem__', '__setitem__'])
        mock_collection = Mock()
        mock_collection.find_one.return_value = None

        mock_get_database.return_value = mock_database
        mock_database.__getitem__.return_value = mock_collection

        ret_val = self.backend._get_task_meta_for(sentinel.task_id)

        mock_get_database.assert_called_once_with()
        mock_database.__getitem__.assert_called_once_with(MONGODB_COLLECTION)
        assert {'status': states.PENDING, 'result': None} == ret_val

    @patch('celery.backends.mongodb.MongoBackend._get_database')
    def test_task_result_exists_found(self, mock_get_database):
        self.backend.taskmeta_collection = MONGODB_COLLECTION
        mock_database = MagicMock(spec=['__getitem__', '__setitem__'])
        mock_collection = Mock()
        mock_collection.find_one.return_value = {'_id': sentinel.task_id, 'status': 'SUCCESS'}
        mock_get_database.return_value = mock_database
        mock_database.__getitem__.return_value = mock_collection

        assert self.backend.task_result_exists(sentinel.task_id) is True
        mock_collection.find_one.assert_called_once_with({"_id": sentinel.task_id})

    @patch('celery.backends.mongodb.MongoBackend._get_database')
    def test_task_result_exists_not_found(self, mock_get_database):
        self.backend.taskmeta_collection = MONGODB_COLLECTION
        mock_database = MagicMock(spec=['__getitem__', '__setitem__'])
        mock_collection = Mock()
        mock_collection.find_one.return_value = None
        mock_get_database.return_value = mock_database
        mock_database.__getitem__.return_value = mock_collection

        assert self.backend.task_result_exists(sentinel.task_id) is False
        mock_collection.find_one.assert_called_once_with({"_id": sentinel.task_id})

    @patch('celery.backends.mongodb.MongoBackend._get_database')
    def test_save_group(self, mock_get_database):
        self.backend.groupmeta_collection = MONGODB_GROUP_COLLECTION

        mock_database = MagicMock(spec=['__getitem__', '__setitem__'])
        mock_collection = Mock()

        mock_get_database.return_value = mock_database
        mock_database.__getitem__.return_value = mock_collection
        res = [self.app.AsyncResult(i) for i in range(3)]
        ret_val = self.backend._save_group(
            sentinel.taskset_id, res,
        )
        mock_get_database.assert_called_once_with()
        mock_database.__getitem__.assert_called_once_with(
            MONGODB_GROUP_COLLECTION,
        )
        mock_collection.replace_one.assert_called_once_with(ANY, ANY,
                                                            upsert=True)
        assert res == ret_val

    @patch('celery.backends.mongodb.MongoBackend._get_database')
    def test_restore_group(self, mock_get_database):
        self.backend.groupmeta_collection = MONGODB_GROUP_COLLECTION

        mock_database = MagicMock(spec=['__getitem__', '__setitem__'])
        mock_collection = Mock()
        mock_collection.find_one.return_value = {
            '_id': sentinel.taskset_id,
            'result': [uuid(), uuid()],
            'date_done': 1,
        }
        self.backend.decode.side_effect = lambda r: r

        mock_get_database.return_value = mock_database
        mock_database.__getitem__.return_value = mock_collection

        ret_val = self.backend._restore_group(sentinel.taskset_id)

        mock_get_database.assert_called_once_with()
        mock_collection.find_one.assert_called_once_with(
            {'_id': sentinel.taskset_id})
        assert (sorted(['date_done', 'result', 'task_id']) ==
                sorted(list(ret_val.keys())))

        mock_collection.find_one.return_value = None
        self.backend._restore_group(sentinel.taskset_id)

    @patch('celery.backends.mongodb.MongoBackend._get_database')
    def test_delete_group(self, mock_get_database):
        self.backend.taskmeta_collection = MONGODB_COLLECTION

        mock_database = MagicMock(spec=['__getitem__', '__setitem__'])
        mock_collection = Mock()

        mock_get_database.return_value = mock_database
        mock_database.__getitem__.return_value = mock_collection

        self.backend._delete_group(sentinel.taskset_id)

        mock_get_database.assert_called_once_with()
        mock_collection.delete_one.assert_called_once_with(
            {'_id': sentinel.taskset_id})

    @patch('celery.backends.mongodb.MongoBackend._get_database')
    def test__forget(self, mock_get_database):
        # note: here tested _forget method, not forget method
        self.backend.taskmeta_collection = MONGODB_COLLECTION

        mock_database = MagicMock(spec=['__getitem__', '__setitem__'])
        mock_collection = Mock()

        mock_get_database.return_value = mock_database
        mock_database.__getitem__.return_value = mock_collection

        self.backend._forget(sentinel.task_id)

        mock_get_database.assert_called_once_with()
        mock_database.__getitem__.assert_called_once_with(
            MONGODB_COLLECTION)
        mock_collection.delete_one.assert_called_once_with(
            {'_id': sentinel.task_id})

    @patch('celery.backends.mongodb.MongoBackend._get_database')
    def test_cleanup(self, mock_get_database):
        self.backend.taskmeta_collection = MONGODB_COLLECTION
        self.backend.groupmeta_collection = MONGODB_GROUP_COLLECTION

        mock_database = Mock(spec=['__getitem__', '__setitem__'],
                             name='MD')
        self.backend.collections = mock_collection = Mock()

        mock_get_database.return_value = mock_database
        mock_database.__getitem__ = Mock(name='MD.__getitem__')
        mock_database.__getitem__.return_value = mock_collection

        def now_func():
            return datetime.datetime.now(datetime.timezone.utc)

        self.backend.app.now = now_func
        self.backend.cleanup()

        mock_get_database.assert_called_once_with()
        mock_collection.delete_many.assert_called()

        self.backend.collections = mock_collection = Mock()
        self.backend.expires = None

        self.backend.cleanup()
        mock_collection.delete_many.assert_not_called()

    @pytest.mark.parametrize('tz_factory', [
        pytest.param(ZoneInfo, id='zoneinfo'),
        pytest.param(dateutil_tz.gettz, id='dateutil'),
    ])
    @pytest.mark.parametrize('zone,now,expires,expected_cutoff', [
        pytest.param(
            'America/New_York', datetime.datetime(2026, 11, 1, 1, 30, fold=0), 30,
            datetime.datetime(2026, 11, 1, 5, 29, 30),
            id='fall-back-first-hour',
        ),
        pytest.param(
            'America/New_York', datetime.datetime(2026, 11, 1, 1, 30, fold=1), 30,
            datetime.datetime(2026, 11, 1, 6, 29, 30),
            id='fall-back-repeated-hour',
        ),
        pytest.param(
            'America/New_York', datetime.datetime(2026, 11, 1, 1, 30, microsecond=125000, fold=1), 30.125,
            datetime.datetime(2026, 11, 1, 6, 29, 30),
            id='fractional-expiration-during-fall-back',
        ),
        pytest.param(
            'America/New_York', datetime.datetime(2026, 11, 1, 1, 30, microsecond=125000, fold=1),
            datetime.timedelta(seconds=30.125),
            datetime.datetime(2026, 11, 1, 6, 29, 30),
            id='timedelta-expiration-during-fall-back',
        ),
        pytest.param(
            'America/New_York', datetime.datetime(2026, 11, 1, 2, 30), 2 * 60 * 60,
            datetime.datetime(2026, 11, 1, 5, 30),
            id='across-fall-back',
        ),
        pytest.param(
            'America/New_York', datetime.datetime(2026, 3, 8, 3, 30), 2 * 60 * 60,
            datetime.datetime(2026, 3, 8, 5, 30),
            id='across-spring-forward',
        ),
        pytest.param(
            'America/New_York', datetime.datetime(2026, 3, 9, 0, 30), 24 * 60 * 60,
            datetime.datetime(2026, 3, 8, 4, 30),
            id='elapsed-day-spring-forward',
        ),
        pytest.param(
            'America/New_York', datetime.datetime(2026, 11, 2, 0, 30), 24 * 60 * 60,
            datetime.datetime(2026, 11, 1, 5, 30),
            id='elapsed-day-fall-back',
        ),
        pytest.param(
            'Australia/Lord_Howe', datetime.datetime(2026, 4, 5, 1, 45, fold=1), 30,
            datetime.datetime(2026, 4, 4, 15, 14, 30),
            id='half-hour-fall-back',
        ),
        pytest.param(
            'Australia/Lord_Howe', datetime.datetime(2026, 10, 4, 2, 45), 60 * 60,
            datetime.datetime(2026, 10, 3, 14, 45),
            id='half-hour-spring-forward',
        ),
        pytest.param(
            'America/Havana', datetime.datetime(2026, 3, 8, 1, 30), 60 * 60,
            datetime.datetime(2026, 3, 8, 4, 30),
            id='midnight-spring-forward',
        ),
        pytest.param(
            'America/Havana', datetime.datetime(2025, 11, 2, 0, 30, fold=1), 30,
            datetime.datetime(2025, 11, 2, 5, 29, 30),
            id='repeated-midnight',
        ),
        pytest.param(
            'Asia/Kathmandu', datetime.datetime(1986, 1, 1, 0, 30), 60 * 60,
            datetime.datetime(1985, 12, 31, 17, 45),
            id='quarter-hour-midnight-gap',
        ),
        pytest.param(
            'Pacific/Apia', datetime.datetime(2011, 12, 31, 0, 30), 24 * 60 * 60,
            datetime.datetime(2011, 12, 29, 10, 30),
            id='elapsed-day-skipped-date',
        ),
        pytest.param(
            'America/New_York', datetime.datetime(2026, 6, 15, 12), 30,
            datetime.datetime(2026, 6, 15, 15, 59, 30),
            id='away-from-transitions',
        ),
    ])
    def test_cleanup_expiration_cutoff_across_timezones(self, tz_factory, zone, now, expires, expected_cutoff):
        self.app.conf.timezone = tz_factory(zone)
        self.app.conf.result_expires = expires
        self.backend = MongoBackend(app=self.app, url=self.default_url)
        self.backend.app.now = Mock(return_value=now.replace(tzinfo=self.app.timezone))
        self.backend.collection = Mock()
        self.backend.group_collection = Mock()

        self.backend.cleanup()

        # BSON converts aware datetimes to UTC, matching MongoDB comparisons.
        for collection in (self.backend.collection, self.backend.group_collection):
            collection.delete_many.assert_called_once()
            query = collection.delete_many.call_args[0][0]
            assert BSON.encode(query).decode() == {'date_done': {'$lt': expected_cutoff}}

    @pytest.mark.parametrize('now,expires,expected_cutoff', [
        pytest.param(
            datetime.datetime(2026, 11, 1, 6, 30, tzinfo=datetime.timezone.utc),
            30,
            datetime.datetime(2026, 11, 1, 6, 29, 30),
            id='utc',
        ),
        pytest.param(
            datetime.datetime(2026, 11, 1, 6, 30),
            30,
            datetime.datetime(2026, 11, 1, 6, 29, 30),
            id='naive-utc',
        ),
        pytest.param(
            datetime.datetime(2026, 11, 1, 12, tzinfo=datetime.timezone(datetime.timedelta(hours=5, minutes=30))),
            30,
            datetime.datetime(2026, 11, 1, 6, 29, 30),
            id='fixed-offset',
        ),
        pytest.param(
            datetime.datetime(2026, 11, 1, 6, 30, microsecond=125000, tzinfo=datetime.timezone.utc),
            0.125,
            datetime.datetime(2026, 11, 1, 6, 30),
            id='fractional-seconds',
        ),
        pytest.param(
            datetime.datetime(2026, 11, 1, 6, 30, microsecond=1001, tzinfo=datetime.timezone.utc),
            0.0005,
            datetime.datetime(2026, 11, 1, 6, 30),
            id='bson-millisecond-precision',
        ),
        pytest.param(
            datetime.datetime(2026, 11, 1, 6, 30, tzinfo=datetime.timezone.utc),
            -30,
            datetime.datetime(2026, 11, 1, 6, 30, 30),
            id='negative-expiration',
        ),
    ])
    def test_cleanup_expiration_cutoff_without_dst(self, now, expires, expected_cutoff):
        self.app.conf.result_expires = expires
        self.backend = MongoBackend(app=self.app, url=self.default_url)
        self.backend.app.now = Mock(return_value=now)
        self.backend.collection = Mock()
        self.backend.group_collection = Mock()

        self.backend.cleanup()

        # BSON converts aware datetimes to UTC, matching MongoDB comparisons.
        for collection in (self.backend.collection, self.backend.group_collection):
            collection.delete_many.assert_called_once()
            query = collection.delete_many.call_args[0][0]
            assert BSON.encode(query).decode() == {'date_done': {'$lt': expected_cutoff}}

    @pytest.mark.parametrize('expires', [None, 0])
    def test_cleanup_without_expiration(self, expires):
        self.app.conf.result_expires = expires
        self.backend = MongoBackend(app=self.app, url=self.default_url)
        self.backend.app.now = Mock()
        self.backend.collection = Mock()
        self.backend.group_collection = Mock()

        self.backend.cleanup()

        self.backend.app.now.assert_not_called()
        self.backend.collection.delete_many.assert_not_called()
        self.backend.group_collection.delete_many.assert_not_called()

    def test_prepare_client_options(self):
        with patch('pymongo.version_tuple', new=(3, 0, 3)):
            options = self.backend._prepare_client_options()
            assert options == {
                'maxPoolSize': self.backend.max_pool_size
            }

    def test_as_uri_include_password(self):
        assert self.backend.as_uri(True) == self.default_url

    def test_as_uri_exclude_password(self):
        assert self.backend.as_uri() == self.sanitized_default_url

    def test_as_uri_include_password_replica_set(self):
        backend = MongoBackend(app=self.app, url=self.replica_set_url)
        assert backend.as_uri(True) == self.replica_set_url

    def test_as_uri_exclude_password_replica_set(self):
        backend = MongoBackend(app=self.app, url=self.replica_set_url)
        assert backend.as_uri() == self.sanitized_replica_set_url

    def test_regression_worker_startup_info(self):
        self.app.conf.result_backend = (
            'mongodb://user:password@host0.com:43437,host1.com:43437'
            '/work4us?replicaSet=rs&ssl=true'
        )
        worker = self.app.Worker()
        with conftest.stdouts():
            worker.on_start()
            assert worker.startup_info()


@pytest.fixture(scope="function")
def mongo_backend_factory(app):
    """Return a factory that creates MongoBackend instance with given serializer, including BSON."""

    def create_mongo_backend(serializer):
        # NOTE: `bson` is a only mongodb-specific type and can be set only directly on MongoBackend instance.
        if serializer == "bson":
            beckend = MongoBackend(app=app)
            beckend.serializer = serializer
        else:
            app.conf.accept_content = ['json', 'pickle', 'msgpack', 'yaml']
            app.conf.result_serializer = serializer
            beckend = MongoBackend(app=app)
        return beckend

    yield create_mongo_backend


@pytest.mark.parametrize("serializer,encoded_into", [
    ('bson', int),
    ('json', str),
    ('pickle', Binary),
    ('msgpack', Binary),
    ('yaml', str),
])
class test_MongoBackend_no_mock:

    def test_encode(self, mongo_backend_factory, serializer, encoded_into):
        backend = mongo_backend_factory(serializer=serializer)
        assert isinstance(backend.encode(10), encoded_into)

    def test_encode_decode(self, mongo_backend_factory, serializer,
                           encoded_into):
        backend = mongo_backend_factory(serializer=serializer)
        decoded = backend.decode(backend.encode(12))
        assert decoded == 12


class _MyTestClass:

    def __init__(self, a):
        self.a = a

    def __eq__(self, other):
        assert self.__class__ == type(other)
        return self.a == other.a


SUCCESS_RESULT_TEST_DATA = [
    # json types
    {
        "result": "A simple string",
        "serializers": ["bson", "pickle", "yaml", "json", "msgpack"],
    },
    {
        "result": 100,
        "serializers": ["bson", "pickle", "yaml", "json", "msgpack"],
    },
    {
        "result": 9.1999999999999999,
        "serializers": ["bson", "pickle", "yaml", "json", "msgpack"],
    },
    {
        "result": {"foo": "simple result"},
        "serializers": ["bson", "pickle", "yaml", "json", "msgpack"],
    },
    {
        "result": ["a", "b"],
        "serializers": ["bson", "pickle", "yaml", "json", "msgpack"],
    },
    {
        "result": False,
        "serializers": ["bson", "pickle", "yaml", "json", "msgpack"],
    },
    {
        "result": None,
        "serializers": ["bson", "pickle", "yaml", "json", "msgpack"],
    },
    # advanced essential types
    {
        "result": datetime.datetime(2000, 1, 1, 0, 0, 0, 0),
        "serializers": ["bson", "pickle", "yaml"],
    },
    {
        "result": datetime.datetime(2000, 1, 1, 0, 0, 0, 0, tzinfo=ZoneInfo("UTC")),
        "serializers": ["pickle", "yaml"],
    },
    # custom types
    {
        "result": _MyTestClass("Hi!"),
        "serializers": ["pickle"],
    },
]


class test_MongoBackend_store_get_result:

    @pytest.fixture(scope="function", autouse=True)
    def fake_mongo_collection_patch(self, monkeypatch):
        """A fake collection with serialization experience close to MongoDB."""
        bson = pytest.importorskip("bson")

        class FakeMongoCollection:
            def __init__(self):
                self.data = {}

            def replace_one(self, filter, meta, upsert=True):
                existing = self.data.get(filter['_id'])
                if existing is not None:
                    status_ne = filter.get('status', {}).get('$ne')
                    if status_ne is not None and \
                            bson.decode(existing).get('status') == status_ne:
                        # The filter does not match, so an upsert tries
                        # to insert a document with the same _id.
                        raise DuplicateKeyError('dup')
                self.data[filter['_id']] = bson.encode(meta)

            def find_one(self, task_id):
                doc = self.data.get(task_id['_id'])
                return bson.decode(doc) if doc is not None else None

        monkeypatch.setattr(MongoBackend, "collection", FakeMongoCollection())

    @pytest.mark.parametrize("serializer,result_type,result", [
        (s, type(i['result']), i['result']) for i in SUCCESS_RESULT_TEST_DATA
        for s in i['serializers']]
    )
    def test_encode_success_results(self, mongo_backend_factory, serializer,
                                    result_type, result):
        backend = mongo_backend_factory(serializer=serializer)
        backend.store_result(TASK_ID, result, 'SUCCESS')
        recovered = backend.get_result(TASK_ID)
        assert isinstance(recovered, result_type)
        assert recovered == result

    def test_store_result_keeps_first_success(self, mongo_backend_factory):
        backend = mongo_backend_factory(serializer='pickle')
        backend.store_result(TASK_ID, 'first', 'SUCCESS')
        backend.store_result(TASK_ID, 'second', 'STARTED')
        assert backend.get_status(TASK_ID) == 'SUCCESS'
        assert backend.get_result(TASK_ID) == 'first'

    @pytest.mark.parametrize("serializer",
                             ["bson", "pickle", "yaml", "json", "msgpack"])
    def test_encode_chain_results(self, mongo_backend_factory, serializer):
        backend = mongo_backend_factory(serializer=serializer)
        mock_request = MagicMock(spec=['children'])
        children = [self.app.AsyncResult(uuid()) for i in range(10)]
        mock_request.children = children
        backend.store_result(TASK_ID, 0, 'SUCCESS', request=mock_request)
        recovered = backend.get_children(TASK_ID)
        def tuple_to_list(t): return [list(t[0]), t[1]]
        assert recovered == [tuple_to_list(c.as_tuple()) for c in children]

    @pytest.mark.parametrize("serializer",
                             ["bson", "pickle", "yaml", "json", "msgpack"])
    def test_encode_exception_error_results(self, mongo_backend_factory,
                                            serializer):
        backend = mongo_backend_factory(serializer=serializer)
        exception = Exception("Basic Exception")
        traceback = 'Traceback:\n  Exception: Basic Exception\n'
        backend.store_result(TASK_ID, exception, 'FAILURE', traceback)
        recovered = backend.get_result(TASK_ID)
        assert isinstance(recovered, type(exception))
        assert recovered.args == exception.args
