import os
from unittest.mock import patch

import pytest
from click.testing import CliRunner

from celery.bin.celery import celery
from celery.bin.logtool import Audit

ID1 = '6f1c3b2e-1111-2222-3333-444455556666'
ID2 = '7f1c3b2e-1111-2222-3333-444455556666'
ID3 = '8f1c3b2e-1111-2222-3333-444455556666'

CURRENT_FORMAT_LOG = f"""\
[2026-12-16 12:00:00,001: INFO/MainProcess] Task proj.add[{ID1}] received
[2026-12-16 12:00:00,050: INFO/ForkPoolWorker-1] Task proj.add[{ID1}] succeeded in 0.01s: 4
[2026-12-16 12:00:01,001: INFO/MainProcess] Task proj.div[{ID2}] received
[2026-12-16 12:00:01,050: ERROR/ForkPoolWorker-1] Task proj.div[{ID2}] raised unexpected: ZeroDivisionError()
Traceback (most recent call last):
[2026-12-16 12:00:02,001: INFO/MainProcess] Task proj.add[{ID3}] received
"""

LEGACY_FORMAT_LOG = f"""\
[2020-08-04 16:14:17,553: INFO/MainProcess] Received task: proj.add[{ID1}]
[2020-08-04 16:14:17,600: INFO/ForkPoolWorker-1] Task proj.add[{ID1}] succeeded in 0.01s: 4
[2020-08-04 16:14:18,553: INFO/MainProcess] Received task: proj.div[{ID2}]
[2020-08-04 16:14:18,600: ERROR/ForkPoolWorker-1] Task proj.div[{ID2}] raised unexpected: ZeroDivisionError()
Traceback (most recent call last):
[2020-08-04 16:14:19,553: INFO/MainProcess] Received task: proj.add[{ID3}]
"""


@pytest.fixture(params=[CURRENT_FORMAT_LOG, LEGACY_FORMAT_LOG],
                ids=['current_format', 'legacy_format'])
def logfile(request, tmp_path):
    path = tmp_path / 'worker.log'
    path.write_text(request.param)
    return str(path)


@pytest.fixture(autouse=True)
def clean_os_environ():
    # Celery modifies os.environ when given the CLI option --broker memory://
    with patch.dict(os.environ, clear=True):
        yield


def _logtool(*args):
    return CliRunner().invoke(
        celery,
        ['-A', 't.unit.bin.proj.app', '--broker', 'memory://',
         'logtool', *args],
        catch_exceptions=False,
    )


class test_Audit:

    def test_report(self, logfile):
        report = Audit().run([logfile]).report()['task']
        assert report['total'] == 3
        assert report['completed'] == 2
        assert report['errors'] == 1
        assert report['succeeded'] == 1
        assert dict(report['types']) == {'proj.add': 2, 'proj.div': 1}

    def test_incomplete_tasks(self, logfile):
        assert Audit().run([logfile]).incomplete_tasks() == {ID3}

    def test_results(self, logfile):
        audit = Audit().run([logfile])
        assert audit.results[ID1].startswith('succeeded in')
        assert audit.results[ID2].startswith('raised unexpected')

    def test_on_task_error(self, logfile):
        errors = []
        Audit(on_task_error=lambda line, *args: errors.append(args)).run(
            [logfile])
        assert [(name, task_id) for name, task_id, _ in errors] == [
            ('proj.div', ID2),
        ]

    def test_on_trace(self, logfile):
        traces = []
        Audit(on_trace=traces.append).run([logfile])
        assert len(traces) == 1
        assert 'ZeroDivisionError' in traces[0]
        assert 'Traceback' in traces[0]

    def test_on_debug(self, tmp_path):
        path = tmp_path / 'worker.log'
        path.write_text(
            '[2026-12-16 12:00:00,001: INFO/MainProcess] Connected to redis\n')
        lines = []
        Audit(on_debug=lines.append).run([str(path)])
        assert len(lines) == 1
        assert 'Connected to redis' in lines[0]


class test_logtool_cli:

    def test_stats(self, logfile):
        res = _logtool('stats', logfile)
        assert res.exit_code == 0
        assert 'Task total: 3' in res.output
        assert 'Task errors: 1' in res.output
        assert 'Task success: 1' in res.output
        assert 'Task completed: 2' in res.output
        assert 'proj.add: 2' in res.output

    def test_errors(self, logfile):
        res = _logtool('errors', logfile)
        assert res.exit_code == 0
        assert ID2 in res.output
        assert ID1 not in res.output

    def test_incomplete(self, logfile):
        res = _logtool('incomplete', logfile)
        assert res.exit_code == 0
        assert res.output.strip() == f'Did not complete: {ID3}'

    def test_traces(self, logfile):
        res = _logtool('traces', logfile)
        assert res.exit_code == 0
        assert 'Traceback' in res.output

    def test_debug(self, tmp_path):
        path = tmp_path / 'worker.log'
        path.write_text(
            '[2026-12-16 12:00:00,001: INFO/MainProcess] Connected to redis\n')
        res = _logtool('debug', str(path))
        assert res.exit_code == 0
        assert 'Connected to redis' in res.output
