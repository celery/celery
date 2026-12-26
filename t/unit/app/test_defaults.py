import sys
from importlib import import_module

from celery.app.defaults import (_OLD_DEFAULTS, _OLD_SETTING_KEYS, _TO_NEW_KEY, _TO_OLD_KEY, DEFAULTS, NAMESPACES,
                                 SETTING_KEYS)


class test_defaults:

    def setup_method(self):
        self._prev = sys.modules.pop('celery.app.defaults', None)

    def teardown_method(self):
        if self._prev:
            sys.modules['celery.app.defaults'] = self._prev

    def test_option_repr(self):
        assert repr(NAMESPACES['broker']['url'])

    def test_any(self):
        val = object()
        assert self.defaults.Option.typemap['any'](val) is val

    def test_list_and_bytes_options_to_python(self):
        ns = self.defaults.NAMESPACES
        assert ns['accept_content'].to_python('json,msgpack') == ['json', 'msgpack']
        assert ns['result_accept_content'].to_python('json') == ['json']
        assert ns['cassandra']['servers'].to_python('host1, host2') == ['host1', 'host2']
        assert ns['security']['key_password'].to_python('secret') == b'secret'
        assert ns['security']['key_password'].to_python(b'secret') == b'secret'

    def test_compat_indices(self):
        assert not any(key.isupper() for key in DEFAULTS)
        assert not any(key.islower() for key in _OLD_DEFAULTS)
        assert not any(key.isupper() for key in _TO_OLD_KEY)
        assert not any(key.islower() for key in _TO_NEW_KEY)
        assert not any(key.isupper() for key in SETTING_KEYS)
        assert not any(key.islower() for key in _OLD_SETTING_KEYS)
        assert not any(value.isupper() for value in _TO_NEW_KEY.values())
        assert not any(value.islower() for value in _TO_OLD_KEY.values())

        for key in _TO_NEW_KEY:
            assert key in _OLD_SETTING_KEYS
        for key in _TO_OLD_KEY:
            assert key in SETTING_KEYS

    def test_find(self):
        find = self.defaults.find

        assert find('default_queue')[2].default == 'celery'
        assert find('task_default_exchange')[2].default is None

    def test_worker_pool_start_method_default(self):
        assert self.defaults.NAMESPACES['worker']['pool_start_method'].default == 'fork'
        assert self.defaults.DEFAULTS['worker_pool_start_method'] == 'fork'

    @property
    def defaults(self):
        return import_module('celery.app.defaults')
