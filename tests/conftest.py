import fakeredis
import pytest

from taskqueue.broker import TaskQueue
from taskqueue.registry import WorkerRegistry


@pytest.fixture
def redis_client():
    return fakeredis.FakeRedis(decode_responses=True)


@pytest.fixture
def queue(redis_client):
    return TaskQueue(redis_client, key_prefix="test", base_delay=1.0, max_delay=60.0, jitter=0.0)


@pytest.fixture
def registry(redis_client):
    return WorkerRegistry(redis_client, key_prefix="test", heartbeat_ttl=15.0)
