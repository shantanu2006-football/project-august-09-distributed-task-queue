import json

import pytest

from taskqueue import cli


@pytest.fixture(autouse=True)
def patch_redis_factory(monkeypatch, redis_client):
    monkeypatch.setattr(cli, "make_redis_client", lambda *a, **k: redis_client)


def test_submit_and_status(capsys):
    assert cli.main(["submit", "echo", "--payload", '{"x": 1}', "--priority", "2"]) == 0
    submitted_out = capsys.readouterr().out
    task_id = submitted_out.split()[2]

    assert cli.main(["status", task_id]) == 0
    status_out = capsys.readouterr().out
    payload = json.loads(status_out)
    assert payload["name"] == "echo"
    assert payload["payload"] == {"x": 1}
    assert payload["priority"] == 2
    assert payload["status"] == "pending"


def test_status_unknown_task_returns_error_code(capsys):
    assert cli.main(["status", "does-not-exist"]) == 1


def test_stats_reports_counts(capsys):
    cli.main(["submit", "a"])
    cli.main(["submit", "b"])
    capsys.readouterr()

    assert cli.main(["stats"]) == 0
    stats = json.loads(capsys.readouterr().out)
    assert stats["ready"] == 2


def test_workers_lists_alive_and_dead(capsys):
    assert cli.main(["workers"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload == {"alive": [], "dead": []}
