from unittest.mock import Mock, patch

import pytest

from celery.fixups.django import DjangoWorkerFixup


def test_django_fixup_surfaces_import_error_during_cache_close():
    # A misconfigured cache parser (for example a redis-py 5 setting that
    # still references redis.connection.HiredisParser) must not be hidden by
    # the Django fixup: close_caches only suppresses TypeError/AttributeError.
    cache_module = Mock()
    cache_module.close_caches.side_effect = ImportError(
        'Module "redis.connection" does not define a '
        '"HiredisParser" attribute/class'
    )

    db_module = Mock()
    db_module.connections.all.return_value = []

    app = Mock()
    app.conf.get.return_value = None

    def import_module(name):
        if name == 'django.db':
            return db_module
        if name == 'django.core.cache':
            return cache_module
        raise AssertionError(f'Unexpected module import: {name}')

    with patch('celery.fixups.django.import_module', side_effect=import_module), \
            patch('celery.fixups.django.symbol_by_name', return_value=Mock()), \
            patch('celery.fixups.django.signals'):
        fixup = DjangoWorkerFixup(app)
        with pytest.raises(ImportError, match='HiredisParser'):
            fixup.install()

    cache_module.close_caches.assert_called_once_with()
