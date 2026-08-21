"""Helpers for wiring up a real Redis connection from configuration."""

import redis

from taskqueue.broker import TaskQueue
from taskqueue.config import Config, DEFAULT_CONFIG
from taskqueue.registry import WorkerRegistry


def make_redis_client(config: Config = DEFAULT_CONFIG) -> redis.Redis:
    return redis.Redis.from_url(config.redis_url, decode_responses=True)


def make_queue(redis_client=None, config: Config = DEFAULT_CONFIG) -> TaskQueue:
    redis_client = redis_client or make_redis_client(config)
    return TaskQueue(
        redis_client,
        key_prefix=config.key_prefix,
        base_delay=config.base_delay,
        max_delay=config.max_delay,
        jitter=config.jitter,
    )


def make_registry(redis_client=None, config: Config = DEFAULT_CONFIG) -> WorkerRegistry:
    redis_client = redis_client or make_redis_client(config)
    return WorkerRegistry(redis_client, key_prefix=config.key_prefix, heartbeat_ttl=config.heartbeat_ttl)
