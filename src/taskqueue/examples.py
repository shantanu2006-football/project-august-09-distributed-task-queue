"""Example task handlers used by `taskqueue worker --demo` and in docs."""

import random

from taskqueue.models import Task


def echo(task: Task) -> dict:
    """Always succeeds; returns the task payload unchanged."""
    return {"echoed": task.payload}


def flaky(task: Task) -> dict:
    """Fails two-thirds of the time, to exercise retry/backoff in demos."""
    if random.random() < 0.66:
        raise RuntimeError("simulated transient failure")
    return {"payload": task.payload}


DEMO_HANDLERS = {
    "echo": echo,
    "flaky": flaky,
}
