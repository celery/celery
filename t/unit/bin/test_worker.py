import os
import signal
from unittest.mock import Mock, call, patch

import click
import pytest
from click.testing import CliRunner

from celery.app.log import Logging
from celery.app.utils import find_app
from celery.bin.celery import (
    _exit_on_early_sigterm,
    _install_early_sigterm_handler,
    celery,
)
from celery.bin.worker import AUTOSCALE, _concurrency_value
from celery.platforms import EX_OK
from celery.worker.consumer.tasks import Tasks


@pytest.fixture(scope='session')
def use_celery_app_trap():
    return False


@pytest.fixture
def mock_app():
    app = Mock()
    app.conf = Mock()
    app.conf.worker_disable_prefetch = False
    app.conf.worker_detect_quorum_queues = False
    return app


@pytest.fixture
def mock_consumer(mock_app):
    consumer = Mock()
    consumer.app = mock_app
    consumer.pool = Mock()
    consumer.pool.num_processes = 4
    consumer.controller = Mock()
    consumer.controller.max_concurrency = None
    consumer.initial_prefetch_count = 16
    consumer.task_consumer = Mock()
    consumer.task_consumer.channel = Mock()
    consumer.task_consumer.channel.qos = Mock()
    original_can_consume = Mock(return_value=True)
    consumer.task_consumer.channel.qos.can_consume = original_can_consume
    consumer.connection = Mock()
    consumer.connection.transport = Mock()
    consumer.connection.transport.driver_type = 'redis'  # Default to Redis for existing tests
    consumer.connection.qos_semantics_matches_spec = True
    consumer.update_strategies = Mock()
    consumer.on_decode_error = Mock()
    consumer.app.amqp = Mock()
    consumer.app.amqp.TaskConsumer = Mock(return_value=consumer.task_consumer)
    consumer.app.amqp.queues = {}  # Empty dict for quorum queue detection
    return consumer


def test_cli(isolated_cli_runner: CliRunner):
    Logging._setup = True  # To avoid hitting the logging sanity checks
    res = isolated_cli_runner.invoke(
        celery,
        ["-A", "t.unit.bin.proj.app", "worker", "--pool", "solo"],
        catch_exceptions=False
    )
    assert res.exit_code == 1, (res, res.stdout)


def test_cli_skip_checks(isolated_cli_runner: CliRunner):
    Logging._setup = True  # To avoid hitting the logging sanity checks
    with patch.dict(os.environ, clear=True):
        res = isolated_cli_runner.invoke(
            celery,
            ["-A", "t.unit.bin.proj.app", "--skip-checks", "worker", "--pool", "solo"],
            catch_exceptions=False,
        )
        assert res.exit_code == 1, (res, res.stdout)
        assert os.environ["CELERY_SKIP_CHECKS"] == "true", "should set CELERY_SKIP_CHECKS"


def test_cli_disable_prefetch_flag(isolated_cli_runner: CliRunner):
    Logging._setup = True
    with patch('celery.bin.worker.worker.callback') as worker_callback_mock:
        res = isolated_cli_runner.invoke(
            celery,
            ["-A", "t.unit.bin.proj.app", "worker", "--pool", "solo", "--disable-prefetch"],
            catch_exceptions=False,
        )
        assert res.exit_code == 0
        _, kwargs = worker_callback_mock.call_args
        assert kwargs['disable_prefetch'] is True


def test_disable_prefetch_affects_qos_behavior(mock_app, mock_consumer):
    mock_app.conf.worker_disable_prefetch = True
    original_can_consume = mock_consumer.task_consumer.channel.qos.can_consume
    with patch('celery.worker.state.reserved_requests', []):
        tasks_instance = Tasks(mock_consumer)
        tasks_instance.start(mock_consumer)
        assert mock_consumer.task_consumer.channel.qos.can_consume != original_can_consume
        modified_can_consume = mock_consumer.task_consumer.channel.qos.can_consume
        with patch('celery.worker.state.reserved_requests', list(range(4))):
            assert not modified_can_consume()
        with patch('celery.worker.state.reserved_requests', list(range(2))):
            original_can_consume.return_value = True
            assert modified_can_consume()
            original_can_consume.return_value = False
            assert not modified_can_consume()


def test_disable_prefetch_none_preserves_behavior(mock_app, mock_consumer):
    mock_app.conf.worker_disable_prefetch = False
    kwargs_with_none = {'disable_prefetch': None}
    if 'disable_prefetch' in kwargs_with_none and kwargs_with_none['disable_prefetch'] is not None:
        mock_app.conf.worker_disable_prefetch = kwargs_with_none.pop('disable_prefetch')
    assert mock_app.conf.worker_disable_prefetch is False
    assert 'disable_prefetch' in kwargs_with_none
    original_can_consume = mock_consumer.task_consumer.channel.qos.can_consume
    tasks_instance = Tasks(mock_consumer)
    tasks_instance.start(mock_consumer)
    assert mock_consumer.task_consumer.channel.qos.can_consume == original_can_consume


def test_disable_prefetch_ignored_for_non_redis_brokers(mock_app, mock_consumer):
    """Test that disable_prefetch is ignored for non-Redis brokers."""
    mock_app.conf.worker_disable_prefetch = True
    mock_consumer.connection.transport.driver_type = 'amqp'  # RabbitMQ
    original_can_consume = mock_consumer.task_consumer.channel.qos.can_consume

    tasks_instance = Tasks(mock_consumer)
    tasks_instance.start(mock_consumer)

    # Should not modify can_consume method for non-Redis brokers
    assert mock_consumer.task_consumer.channel.qos.can_consume == original_can_consume


def _mk_ctx(config_concurrency):
    """Build a minimal click context for _concurrency_value callback tests."""
    ctx = Mock()
    ctx.obj.app.conf.worker_concurrency = config_concurrency
    return ctx


class test_concurrency_value_callback:

    def test_explicit_integer_string_parses(self):
        assert _concurrency_value(_mk_ctx(None), None, '4') == 4

    def test_auto_sentinel_normalized(self):
        assert _concurrency_value(_mk_ctx(None), None, 'auto') == 'auto'

    @pytest.mark.parametrize('raw', ['AUTO', 'Auto', ' auto ', '\tauto\n'])
    def test_auto_sentinel_case_and_whitespace_insensitive(self, raw):
        assert _concurrency_value(_mk_ctx(None), None, raw) == 'auto'

    def test_empty_string_falls_back_to_config(self):
        ctx = _mk_ctx(config_concurrency=8)
        assert _concurrency_value(ctx, None, '') == 8

    def test_none_falls_back_to_config(self):
        ctx = _mk_ctx(config_concurrency='auto')
        assert _concurrency_value(ctx, None, None) == 'auto'

    def test_zero_falls_back_to_config(self):
        # Existing behavior: ``--concurrency=0`` falls through to config,
        # matching what ``value or fallback`` did with type=int.
        ctx = _mk_ctx(config_concurrency=4)
        assert _concurrency_value(ctx, None, '0') == 4

    def test_invalid_string_raises_bad_parameter(self):
        with pytest.raises(click.BadParameter):
            _concurrency_value(_mk_ctx(None), None, 'garbage')

    @pytest.mark.parametrize('raw', ['-1', '-8'])
    def test_negative_integer_raises_bad_parameter(self, raw):
        with pytest.raises(click.BadParameter):
            _concurrency_value(_mk_ctx(None), None, raw)

    def test_invalid_string_mentions_auto_in_message(self):
        with pytest.raises(click.BadParameter) as exc_info:
            _concurrency_value(_mk_ctx(None), None, 'bogus')
        assert 'auto' in str(exc_info.value).lower()


class test_autoscale_param:

    def test_two_integers(self):
        assert AUTOSCALE.convert('10,3', None, None) == (10, 3)

    def test_single_integer(self):
        assert AUTOSCALE.convert('5', None, None) == (5, 0)

    def test_non_integer_value_reports_the_value(self):
        with pytest.raises(click.UsageError) as exc_info:
            AUTOSCALE.convert('1,x', None, None)
        assert 'Expected two comma separated integers. Got 1,x instead.' in str(exc_info.value)

    def test_too_many_values(self):
        with pytest.raises(click.UsageError) as exc_info:
            AUTOSCALE.convert('1,2,3', None, None)
        assert 'or one integer. Got 3 instead.' in str(exc_info.value)


def test_cli_autoscale_non_integer_is_a_usage_error(isolated_cli_runner: CliRunner):
    res = isolated_cli_runner.invoke(
        celery,
        ["-A", "t.unit.bin.proj.app", "worker", "--autoscale", "1,x"],
    )
    assert res.exit_code == 2, (res, res.stdout)
    assert "Got 1,x instead." in res.output


def test_early_sigterm_handler_installed_when_sig_dfl(monkeypatch):
    if not hasattr(signal, "SIGTERM"):
        pytest.skip("SIGTERM not available on this platform")

    monkeypatch.setattr(signal, "getsignal", lambda sig: signal.SIG_DFL)
    with patch('celery.bin.celery.platforms.signals') as signals:
        _install_early_sigterm_handler()

    signals.__setitem__.assert_called_once_with('TERM', _exit_on_early_sigterm)


def test_early_sigterm_handler_preserves_custom_handler(monkeypatch):
    if not hasattr(signal, "SIGTERM"):
        pytest.skip("SIGTERM not available on this platform")

    def custom(signum, frame):
        return None

    monkeypatch.setattr(signal, "getsignal", lambda sig: custom)
    with patch('celery.bin.celery.platforms.signals') as signals:
        _install_early_sigterm_handler()

    signals.__setitem__.assert_not_called()


def test_exit_on_early_sigterm_is_a_clean_exit():
    with pytest.raises(SystemExit) as exc_info:
        _exit_on_early_sigterm(signal.SIGTERM, None)
    assert exc_info.value.code == EX_OK


def test_cli_worker_handles_sigterm_while_loading_app(isolated_cli_runner: CliRunner, monkeypatch):
    if not hasattr(signal, "SIGTERM"):
        pytest.skip("SIGTERM not available on this platform")

    Logging._setup = True
    handlers_at_app_load = []
    monkeypatch.setattr(signal, "getsignal", lambda sig: signal.SIG_DFL)

    with patch('celery.bin.celery.platforms.signals') as signals:
        def recording_find_app(name):
            handlers_at_app_load.extend(signals.__setitem__.call_args_list)
            return find_app(name)

        with patch('celery.bin.celery.find_app', side_effect=recording_find_app), \
                patch('celery.bin.worker.worker.callback'):
            res = isolated_cli_runner.invoke(
                celery,
                ["-A", "t.unit.bin.proj.app", "worker", "--pool", "solo"],
                catch_exceptions=False,
            )
    assert res.exit_code == 0, (res, res.stdout)
    assert handlers_at_app_load == [call('TERM', _exit_on_early_sigterm)]


def test_cli_other_commands_keep_default_sigterm(isolated_cli_runner: CliRunner, monkeypatch):
    if not hasattr(signal, "SIGTERM"):
        pytest.skip("SIGTERM not available on this platform")

    monkeypatch.setattr(signal, "getsignal", lambda sig: signal.SIG_DFL)
    with patch('celery.bin.celery.platforms.signals') as signals, \
            patch('celery.bin.events.events.callback'):
        res = isolated_cli_runner.invoke(
            celery,
            ["-A", "t.unit.bin.proj.app", "events"],
            catch_exceptions=False,
        )
    assert res.exit_code == 0, (res, res.stdout)
    signals.__setitem__.assert_not_called()
