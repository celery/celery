import json
import os
import re
from unittest.mock import patch

import pytest
from click.testing import CliRunner
from kombu.exceptions import OperationalError

from celery.bin.celery import celery
from celery.platforms import EX_UNAVAILABLE

_GLOBAL_OPTIONS = ['-A', 't.unit.bin.proj.app_with_custom_cmds', '--broker', 'memory://']
_INSPECT_OPTIONS = ['--timeout', '0']  # Avoid waiting for the zero workers to reply


@pytest.fixture(autouse=True)
def clean_os_environ():
    # Celery modifies os.environ when given the CLI option --broker memory://
    # This interferes with other tests, so we need to reset os.environ
    with patch.dict(os.environ, clear=True):
        yield


@pytest.mark.parametrize(
    ('celery_cmd', 'custom_cmd'),
    [
        ('inspect', ('custom_inspect_cmd', '123')),
        ('control', ('custom_control_cmd', '123', '456')),
    ],
)
def test_custom_remote_command(celery_cmd, custom_cmd, isolated_cli_runner: CliRunner):
    res = isolated_cli_runner.invoke(
        celery,
        [*_GLOBAL_OPTIONS, celery_cmd, *_INSPECT_OPTIONS, *custom_cmd],
        catch_exceptions=False,
    )
    assert res.exit_code == EX_UNAVAILABLE, (res, res.output)
    assert res.output.strip() == 'Error: No nodes replied within time constraint'


@pytest.mark.parametrize(
    ('celery_cmd', 'remote_cmd'),
    [
        # Test nonexistent commands
        ('inspect', 'this_command_does_not_exist'),
        ('control', 'this_command_does_not_exist'),
        # Test commands that exist, but are of the wrong type
        ('inspect', 'custom_control_cmd'),
        ('control', 'custom_inspect_cmd'),
    ],
)
def test_unrecognized_remote_command(celery_cmd, remote_cmd, isolated_cli_runner: CliRunner):
    res = isolated_cli_runner.invoke(
        celery,
        [*_GLOBAL_OPTIONS, celery_cmd, *_INSPECT_OPTIONS, remote_cmd],
        catch_exceptions=False,
    )
    assert res.exit_code == 2, (res, res.output)
    assert f'Error: Command {remote_cmd} not recognized. Available {celery_cmd} commands: ' in res.output


_expected_inspect_regex = (
    '\n  custom_inspect_cmd x\\s+Ask the workers to reply with x\\.\n'
)
_expected_control_regex = (
    '\n  custom_control_cmd a b\\s+Ask the workers to reply with a and b\\.\n'
)


@pytest.mark.parametrize(
    ('celery_cmd', 'expected_regex'),
    [
        ('inspect', re.compile(_expected_inspect_regex, re.MULTILINE)),
        ('control', re.compile(_expected_control_regex, re.MULTILINE)),
    ],
)
def test_listing_remote_commands(celery_cmd, expected_regex, isolated_cli_runner: CliRunner):
    res = isolated_cli_runner.invoke(
        celery,
        [*_GLOBAL_OPTIONS, celery_cmd, '--list'],
    )
    assert res.exit_code == 0, (res, res.stdout)
    assert expected_regex.search(res.stdout)


def test_status_shows_friendly_error_when_broker_unreachable(cli_runner: CliRunner):
    with patch('celery.app.control.Inspect.ping',
               side_effect=OperationalError('[Errno 61] Connection refused')):
        res = cli_runner.invoke(
            celery,
            [*_GLOBAL_OPTIONS, 'status'],
            catch_exceptions=False,
        )
    assert res.exit_code == EX_UNAVAILABLE, (res, res.output)
    assert 'Error: Could not connect to the message broker.' in res.output
    assert 'Reason: [Errno 61] Connection refused' in res.output
    assert 'Traceback' not in res.output


def test_status_unexpected_error_is_summarized(cli_runner: CliRunner):
    with patch('celery.app.control.Inspect.ping',
               side_effect=RuntimeError('boom')):
        res = cli_runner.invoke(
            celery,
            [*_GLOBAL_OPTIONS, 'status'],
            catch_exceptions=False,
        )
    assert res.exit_code == EX_UNAVAILABLE, (res, res.output)
    assert 'Error: Unable to run the `status` command. Reason: boom' in res.output
    assert 'Traceback' not in res.output


def test_graph_workers_shows_friendly_error_when_broker_unreachable(
    cli_runner: CliRunner,
):
    with patch('celery.app.control.Inspect.stats',
               side_effect=OperationalError('connection failed')):
        res = cli_runner.invoke(
            celery,
            [*_GLOBAL_OPTIONS, 'graph', 'workers'],
            catch_exceptions=False,
        )
    assert res.exit_code == EX_UNAVAILABLE, (res, res.output)
    assert 'Error: Could not connect to the message broker.' in res.output
    assert 'Reason: connection failed' in res.output


def test_events_dump_shows_friendly_error_when_broker_unreachable(
    cli_runner: CliRunner,
):
    with patch('celery.bin.events._run_evdump',
               side_effect=OperationalError('connection failed')):
        res = cli_runner.invoke(
            celery,
            [*_GLOBAL_OPTIONS, 'events', '--dump'],
            catch_exceptions=False,
        )
    assert res.exit_code == EX_UNAVAILABLE, (res, res.output)
    assert 'Error: Could not connect to the message broker.' in res.output
    assert 'Reason: connection failed' in res.output


def test_handle_remote_command_error_reraises_click_exception():
    """base.py: bare ``raise`` inside the ClickException branch must be covered."""
    import click

    from celery.bin.base import handle_remote_command_error

    original = click.ClickException('original click error')
    with pytest.raises(click.ClickException) as exc_info:
        try:
            raise original
        except Exception as exc:
            handle_remote_command_error('any', exc)
    assert exc_info.value is original


def test_inspect_shows_friendly_error_when_broker_unreachable(cli_runner: CliRunner):
    with patch('celery.app.control.Inspect._request',
               side_effect=OperationalError('connection refused')):
        res = cli_runner.invoke(
            celery,
            [*_GLOBAL_OPTIONS, 'inspect', *_INSPECT_OPTIONS, 'custom_inspect_cmd', '1'],
            catch_exceptions=False,
        )
    assert res.exit_code == EX_UNAVAILABLE, (res, res.output)
    assert 'Error: Could not connect to the message broker.' in res.output
    assert 'Reason: connection refused' in res.output
    assert 'Traceback' not in res.output


def test_inspect_unexpected_error_is_summarized(cli_runner: CliRunner):
    with patch('celery.app.control.Inspect._request',
               side_effect=RuntimeError('inspect boom')):
        res = cli_runner.invoke(
            celery,
            [*_GLOBAL_OPTIONS, 'inspect', *_INSPECT_OPTIONS, 'custom_inspect_cmd', '1'],
            catch_exceptions=False,
        )
    assert res.exit_code == EX_UNAVAILABLE, (res, res.output)
    assert 'Error: Unable to run the `inspect custom_inspect_cmd` command. Reason: inspect boom' in res.output
    assert 'Traceback' not in res.output


def test_control_shows_friendly_error_when_broker_unreachable(cli_runner: CliRunner):
    with patch('celery.app.control.Control.broadcast',
               side_effect=OperationalError('connection refused')):
        res = cli_runner.invoke(
            celery,
            [*_GLOBAL_OPTIONS, 'control', *_INSPECT_OPTIONS, 'custom_control_cmd', '1', '2'],
            catch_exceptions=False,
        )
    assert res.exit_code == EX_UNAVAILABLE, (res, res.output)
    assert 'Error: Could not connect to the message broker.' in res.output
    assert 'Reason: connection refused' in res.output
    assert 'Traceback' not in res.output


def test_control_unexpected_error_is_summarized(cli_runner: CliRunner):
    with patch('celery.app.control.Control.broadcast',
               side_effect=RuntimeError('control boom')):
        res = cli_runner.invoke(
            celery,
            [*_GLOBAL_OPTIONS, 'control', *_INSPECT_OPTIONS, 'custom_control_cmd', '1', '2'],
            catch_exceptions=False,
        )
    assert res.exit_code == EX_UNAVAILABLE, (res, res.output)
    assert 'Error: Unable to run the `control custom_control_cmd` command. Reason: control boom' in res.output
    assert 'Traceback' not in res.output


def test_events_camera_shows_friendly_error_when_broker_unreachable(cli_runner: CliRunner):
    with patch('celery.bin.events._run_evcam',
               side_effect=OperationalError('connection failed')):
        res = cli_runner.invoke(
            celery,
            [*_GLOBAL_OPTIONS, 'events', '--camera', 'myapp.MyCameraClass'],
            catch_exceptions=False,
        )
    assert res.exit_code == EX_UNAVAILABLE, (res, res.output)
    assert 'Error: Could not connect to the message broker.' in res.output
    assert 'Reason: connection failed' in res.output
    assert 'Traceback' not in res.output


def test_events_evtop_shows_friendly_error_when_broker_unreachable(cli_runner: CliRunner):
    with patch('celery.bin.events._run_evtop',
               side_effect=OperationalError('connection failed')):
        res = cli_runner.invoke(
            celery,
            [*_GLOBAL_OPTIONS, 'events'],
            catch_exceptions=False,
        )
    assert res.exit_code == EX_UNAVAILABLE, (res, res.output)
    assert 'Error: Could not connect to the message broker.' in res.output
    assert 'Reason: connection failed' in res.output
    assert 'Traceback' not in res.output


def test_events_dash_d_runs_dump_mode(cli_runner: CliRunner):
    """``-d`` is the short form of ``--dump`` and must reach dump mode.

    Both the ``--dump`` and the ``--detach`` options declared the ``-d``
    short flag, so with click >= 8.5 ``-d`` resolves to ``--detach`` and the
    documented dump mode is unreachable from the short flag.
    """
    with patch('celery.bin.events._run_evdump',
               side_effect=OperationalError('connection failed')) as evdump, \
         patch('celery.bin.events._run_evtop',
               side_effect=OperationalError('connection failed')):
        res = cli_runner.invoke(
            celery,
            [*_GLOBAL_OPTIONS, 'events', '-d'],
            catch_exceptions=False,
        )
    evdump.assert_called_once()  # '-d' must enter dump mode, not detach/evtop
    assert res.exit_code == EX_UNAVAILABLE, (res, res.output)
    assert 'Error: Could not connect to the message broker.' in res.output
    assert 'Reason: connection failed' in res.output


def test_events_short_options_are_unique(cli_runner: CliRunner):
    """The ``events`` command must not declare the same short flag twice."""
    res = cli_runner.invoke(
        celery,
        [*_GLOBAL_OPTIONS, 'events', '--help'],
        catch_exceptions=False,
    )
    assert res.exit_code == 0, (res, res.output)
    assert '-d, --dump' in res.output
    assert '-D, --detach' in res.output
    assert '-d, --detach' not in res.output


def test_control_with_preload_option(isolated_cli_runner: CliRunner):
    res = isolated_cli_runner.invoke(
        celery,
        [
            *_GLOBAL_OPTIONS,
            # --workdir is a preload option handled by handle_preload_options.
            '--workdir', '.',
            'control',
            *_INSPECT_OPTIONS,
            'custom_control_cmd',
            '123',
            '456',
        ],
        catch_exceptions=False,
    )

    assert res.exit_code == EX_UNAVAILABLE, (res, res.output)
    assert res.output.strip() == 'Error: No nodes replied within time constraint'


def test_cli_report_with_multiserver_result_backend(isolated_cli_runner: CliRunner):
    from t.unit.bin.proj.app import app

    orig_backend = app.conf.result_backend
    try:
        app.conf.result_backend = (
            'cache+memcached://172.19.26.240:11211;172.19.26.242:11211/'
        )
        res = isolated_cli_runner.invoke(
            celery,
            ['-A', 't.unit.bin.proj.app', 'report'],
            catch_exceptions=False,
        )
        assert res.exit_code == 0
        assert 'cache+memcached://172.19.26.240:11211;172.19.26.242:11211/' in res.output

        app.conf.result_backend = (
            'sentinel://:secret1@h1:26379;sentinel://:secret2@h2:26379/0'
        )
        res = isolated_cli_runner.invoke(
            celery,
            ['-A', 't.unit.bin.proj.app', 'report'],
            catch_exceptions=False,
        )
        assert res.exit_code == 0
        assert 'secret1' not in res.output
        assert 'secret2' not in res.output
        assert 'sentinel://:********@h1:26379;sentinel://:********@h2:26379/0' in res.output

        app.conf.result_backend = 'redis://:p,ass@word@localhost:6379/0'
        res = isolated_cli_runner.invoke(
            celery,
            ['-A', 't.unit.bin.proj.app', 'report'],
            catch_exceptions=False,
        )
        assert res.exit_code == 0
        assert 'p,ass@word' not in res.output
        assert 'redis://:********@localhost:6379/0' in res.output

        app.conf.result_backend = 'redis://user:p,a@ss@localhost:6379/0'
        res = isolated_cli_runner.invoke(
            celery,
            ['-A', 't.unit.bin.proj.app', 'report'],
            catch_exceptions=False,
        )
        assert res.exit_code == 0
        assert 'p,a@ss' not in res.output
        assert 'redis://user:********@localhost:6379/0' in res.output
    finally:
        app.conf.result_backend = orig_backend


@pytest.mark.parametrize('flag', ['--json', '-j'])
def test_status_json_outputs_valid_json(flag: str, cli_runner: CliRunner):
    replies = {'celery@node1': {'ok': 'pong'}}
    with patch('celery.app.control.Inspect.ping', return_value=replies):
        res = cli_runner.invoke(
            celery,
            [*_GLOBAL_OPTIONS, 'status', flag],
            catch_exceptions=False,
        )
    assert res.exit_code == 0, (res, res.output)
    assert json.loads(res.output) == replies


@pytest.mark.parametrize('flag', ['--quiet', '-q'])
def test_status_quiet_suppresses_online_summary(flag: str, cli_runner: CliRunner):
    replies = {'celery@node1': {'ok': 'pong'}}
    with patch('celery.app.control.Inspect.ping', return_value=replies):
        normal = cli_runner.invoke(
            celery,
            [*_GLOBAL_OPTIONS, 'status'],
            catch_exceptions=False,
        )
        quiet = cli_runner.invoke(
            celery,
            [*_GLOBAL_OPTIONS, flag, 'status'],
            catch_exceptions=False,
        )
    assert normal.exit_code == 0, (normal, normal.output)
    assert '1 node online.' in normal.output
    assert quiet.exit_code == 0, (quiet, quiet.output)
    assert 'online.' not in quiet.output
