from unittest.mock import Mock, patch

import pytest

from celery import Celery, _state, shared_task


@pytest.mark.patched_module(
    'django',
    'django.db',
    'django.db.transaction',
)
@pytest.mark.usefixtures('module')
def test_django_fixup_binds_shared_task_to_configured_app(monkeypatch):
    import django

    django.VERSION = (4, 2, 0)
    monkeypatch.setenv('DJANGO_SETTINGS_MODULE', 'tests.settings')

    previous_default_app = _state.default_app
    previous_current_app = _state._tls.current_app
    previous_finalizers = set(_state._on_app_finalizers)

    fallback = configured = None
    try:
        # Something, such as a Django Channels startup path, resolved the
        # current app before the Django-configured Celery app was created.
        _state.default_app = None
        _state._tls.current_app = None
        fallback = _state._get_current_app()
        assert _state.default_app is fallback

        published = []

        def record_send_task(name, args, kwargs, **options):
            published.append((name, args, kwargs))
            return Mock(name='result')

        with patch('celery.fixups.django.symbol_by_name') as symbol_by_name, \
                patch('celery.fixups.django.signals'):
            symbol_by_name.return_value = Mock(name='settings')
            configured = Celery('configured', broker='memory://')
        configured.send_task = Mock(side_effect=record_send_task)

        # In another thread (such as a Channels sync view thread), current_app
        # is thread-local, so shared_task resolves the default app there.
        _state._tls.current_app = None

        assert _state.default_app is configured

        @shared_task
        def process_event(event):
            return event['id']

        assert process_event.app is configured
        assert hasattr(process_event, 'delay_on_commit')

        callbacks = []
        with patch('celery.contrib.django.task.transaction') as transaction:
            transaction.on_commit.side_effect = callbacks.append
            process_event.delay_on_commit({'id': 42})

        assert len(callbacks) == 1
        assert not published

        callbacks[0]()
        assert published == [
            (process_event.name, ({'id': 42},), {}),
        ]
    finally:
        _state.default_app = previous_default_app
        _state._tls.current_app = previous_current_app
        _state._on_app_finalizers.clear()
        _state._on_app_finalizers.update(previous_finalizers)
        for app in (configured, fallback):
            if app is not None:
                app.close()
