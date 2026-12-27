from types import SimpleNamespace
from unittest.mock import Mock, patch

from celery.fixups.django import DjangoWorkerFixup


def test_django_fixup_ignores_missing_hiredis_parser_during_cache_close():
    # Simulate a redis.connection module from redis-py 5.x where the
    # HiredisParser attribute requested by django-redis is unavailable.
    redis_connection = SimpleNamespace()
    assert not hasattr(redis_connection, "HiredisParser")

    cache_module = Mock()

    def close_caches():
        try:
            getattr(redis_connection, "HiredisParser")
        except AttributeError as exc:
            raise ImportError(
                'Module "redis.connection" does not define a '
                '"HiredisParser" attribute/class'
            ) from exc

    cache_module.close_caches.side_effect = close_caches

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
        installed = fixup.install()

    assert installed is fixup
    assert not hasattr(redis_connection, "HiredisParser")
