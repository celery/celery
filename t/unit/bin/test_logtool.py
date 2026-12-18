import pytest

from celery.bin.celery import celery
from celery.bin.logtool import Audit


@pytest.fixture(params=['current', 'legacy'])
def worker_log(request):
    task_ids = [
        '6f1c3b2e-1111-2222-3333-444455556666',
        '7f1c3b2e-1111-2222-3333-444455556666',
        '8f1c3b2e-1111-2222-3333-444455556666',
    ]

    def received(timestamp, name, task_id):
        message = (f'Task {name}[{task_id}] received'
                   if request.param == 'current'
                   else f'Received task: {name}[{task_id}]')
        return f'[2026-12-16 12:00:0{timestamp},001: INFO/MainProcess] {message}\n'

    lines = [
        received(0, 'proj.add', task_ids[0]),
        f'[2026-12-16 12:00:00,050: INFO/ForkPoolWorker-1] '
        f'Task proj.add[{task_ids[0]}] succeeded in 0.01s: received\n',
        received(1, 'proj.div', task_ids[1]),
        f'[2026-12-16 12:00:01,050: ERROR/ForkPoolWorker-1] '
        f"Task proj.div[{task_ids[1]}] raised unexpected: ZeroDivisionError('division by zero')\n",
        received(2, 'proj.add', task_ids[2]),
    ]
    return lines, task_ids


def test_audit_counts_received_and_completed_tasks(worker_log):
    lines, task_ids = worker_log
    errors = []
    audit = Audit(on_task_error=lambda line, *_: errors.append(line))
    for line in lines:
        audit.feed(line)

    report = audit.report()['task']
    assert report['total'] == 3
    assert report['errors'] == 1
    assert report['succeeded'] == 1
    assert report['completed'] == 2
    assert dict(report['types']) == {'proj.add': 2, 'proj.div': 1}
    assert audit.incomplete_tasks() == {task_ids[2]}
    assert errors == [lines[3]]


@pytest.mark.parametrize('command', ['stats', 'errors', 'incomplete'])
def test_logtool_commands(worker_log, command, tmp_path, cli_runner):
    lines, task_ids = worker_log
    logfile = tmp_path / 'worker.log'
    logfile.write_text(''.join(lines))
    result = cli_runner.invoke(celery, ['-A', 't.unit.bin.proj.app_with_custom_cmds',
                                        'logtool', command, str(logfile)],
                               catch_exceptions=False)
    assert result.exit_code == 0, result.output

    if command == 'stats':
        for expected in ('Task total: 3', 'Task errors: 1', 'Task success: 1',
                         'Task completed: 2', 'proj.add: 2', 'proj.div: 1'):
            assert expected in result.output
    elif command == 'errors':
        assert result.output.strip() == lines[3].strip()
    else:
        assert result.output.strip() == f'Did not complete: {task_ids[2]}'
