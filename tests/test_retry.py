import random

import pytest

from taskqueue.retry import compute_backoff, should_retry


class TestComputeBackoff:
    def test_grows_exponentially_without_jitter(self):
        delays = [compute_backoff(a, base_delay=1.0, max_delay=1000.0, jitter=0.0) for a in range(1, 6)]
        assert delays == [1.0, 2.0, 4.0, 8.0, 16.0]

    def test_capped_at_max_delay(self):
        delay = compute_backoff(20, base_delay=1.0, max_delay=30.0, jitter=0.0)
        assert delay == 30.0

    def test_jitter_stays_within_bounds(self):
        rand = random.Random(42)
        base, max_delay, jitter = 2.0, 100.0, 0.5
        for attempt in range(1, 8):
            uncapped = base * (2 ** (attempt - 1))
            expected_center = min(uncapped, max_delay)
            delay = compute_backoff(attempt, base_delay=base, max_delay=max_delay, jitter=jitter, rand=rand)
            lower = expected_center * (1 - jitter)
            upper = expected_center * (1 + jitter)
            assert lower <= delay <= upper

    def test_never_negative(self):
        rand = random.Random(0)
        for attempt in range(1, 30):
            delay = compute_backoff(attempt, base_delay=0.01, max_delay=1.0, jitter=1.0, rand=rand)
            assert delay >= 0.0

    def test_deterministic_with_seeded_random(self):
        d1 = compute_backoff(3, base_delay=1.0, max_delay=60.0, jitter=0.3, rand=random.Random(7))
        d2 = compute_backoff(3, base_delay=1.0, max_delay=60.0, jitter=0.3, rand=random.Random(7))
        assert d1 == d2

    def test_rejects_attempt_below_one(self):
        with pytest.raises(ValueError):
            compute_backoff(0)

    def test_rejects_negative_base_delay(self):
        with pytest.raises(ValueError):
            compute_backoff(1, base_delay=-1.0)

    def test_rejects_negative_jitter(self):
        with pytest.raises(ValueError):
            compute_backoff(1, jitter=-0.1)


class TestShouldRetry:
    def test_retries_while_under_limit(self):
        assert should_retry(attempts=0, max_retries=3) is True
        assert should_retry(attempts=2, max_retries=3) is True

    def test_stops_once_limit_reached(self):
        assert should_retry(attempts=3, max_retries=3) is False
        assert should_retry(attempts=4, max_retries=3) is False

    def test_zero_max_retries_never_retries(self):
        assert should_retry(attempts=0, max_retries=0) is False
