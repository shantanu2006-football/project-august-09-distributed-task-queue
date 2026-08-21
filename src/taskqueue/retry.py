"""Exponential backoff with jitter for task retries."""

import random


def compute_backoff(
    attempt: int,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    jitter: float = 0.2,
    rand: random.Random | None = None,
) -> float:
    """Return the delay (seconds) to wait before retrying `attempt`.

    `attempt` is 1-indexed: the delay before the *first* retry uses attempt=1.
    The base delay doubles each attempt (1, 2, 4, 8, ...) up to `max_delay`,
    then a symmetric jitter of +/- (delay * jitter) is applied so that many
    workers retrying at once don't all hammer the backend in lockstep
    ("thundering herd"). The result is never negative.

    `rand` may be supplied for deterministic testing; otherwise the module-level
    random generator is used.
    """
    if attempt < 1:
        raise ValueError("attempt must be >= 1")
    if base_delay < 0 or max_delay < 0:
        raise ValueError("base_delay and max_delay must be >= 0")
    if jitter < 0:
        raise ValueError("jitter must be >= 0")

    r = rand if rand is not None else random

    uncapped = base_delay * (2 ** (attempt - 1))
    delay = min(uncapped, max_delay)

    jitter_amount = delay * jitter
    delay += r.uniform(-jitter_amount, jitter_amount)

    return max(delay, 0.0)


def should_retry(attempts: int, max_retries: int) -> bool:
    """Whether a task that has failed `attempts` times should be retried again."""
    return attempts < max_retries
