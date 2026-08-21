"""Runtime configuration for the task queue, sourced from environment variables."""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Config:
    redis_url: str = os.environ.get("TASKQUEUE_REDIS_URL", "redis://localhost:6379/0")
    key_prefix: str = os.environ.get("TASKQUEUE_KEY_PREFIX", "tq")

    # Retry / backoff
    base_delay: float = float(os.environ.get("TASKQUEUE_BASE_DELAY", "1.0"))
    max_delay: float = float(os.environ.get("TASKQUEUE_MAX_DELAY", "60.0"))
    jitter: float = float(os.environ.get("TASKQUEUE_JITTER", "0.2"))

    # Worker heartbeat / liveness
    heartbeat_interval: float = float(os.environ.get("TASKQUEUE_HEARTBEAT_INTERVAL", "5.0"))
    heartbeat_ttl: float = float(os.environ.get("TASKQUEUE_HEARTBEAT_TTL", "15.0"))

    # Worker poll loop
    poll_interval: float = float(os.environ.get("TASKQUEUE_POLL_INTERVAL", "0.5"))


DEFAULT_CONFIG = Config()
