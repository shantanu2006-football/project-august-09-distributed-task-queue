"""Worker liveness tracking and dead-worker detection.

Workers periodically call `heartbeat()`, which records their last-seen time
in a Redis sorted set keyed by worker id. A worker is considered dead once
`heartbeat_ttl` seconds pass without a fresh heartbeat. `Reaper.reap()` finds
dead workers, requeues any tasks they had claimed (so no work is silently
lost), and removes them from the registry.
"""

import time
from typing import Optional

from taskqueue.broker import TaskQueue


class WorkerRegistry:
    def __init__(self, redis_client, key_prefix: str = "tq", heartbeat_ttl: float = 15.0):
        self.r = redis_client
        self.heartbeat_ttl = heartbeat_ttl
        self._workers_key = f"{key_prefix}:workers"

    def heartbeat(self, worker_id: str, now: Optional[float] = None) -> None:
        now = now if now is not None else time.time()
        self.r.zadd(self._workers_key, {worker_id: now})

    def unregister(self, worker_id: str) -> None:
        self.r.zrem(self._workers_key, worker_id)

    def last_heartbeat(self, worker_id: str) -> Optional[float]:
        score = self.r.zscore(self._workers_key, worker_id)
        return float(score) if score is not None else None

    def _decode(self, ids) -> set[str]:
        return {i.decode("utf-8") if isinstance(i, bytes) else i for i in ids}

    def alive_workers(self, now: Optional[float] = None) -> set[str]:
        now = now if now is not None else time.time()
        cutoff = now - self.heartbeat_ttl
        return self._decode(self.r.zrangebyscore(self._workers_key, cutoff, "+inf"))

    def dead_workers(self, now: Optional[float] = None) -> set[str]:
        """Workers registered but whose last heartbeat is older than the TTL."""
        now = now if now is not None else time.time()
        cutoff = now - self.heartbeat_ttl
        return self._decode(self.r.zrangebyscore(self._workers_key, "-inf", f"({cutoff}"))

    def all_workers(self) -> set[str]:
        return self._decode(self.r.zrange(self._workers_key, 0, -1))


class Reaper:
    """Detects dead workers and redelivers their in-flight tasks."""

    def __init__(self, queue: TaskQueue, registry: WorkerRegistry):
        self.queue = queue
        self.registry = registry

    def reap(self, now: Optional[float] = None) -> dict[str, list[str]]:
        """Find dead workers, requeue whatever tasks they held, and drop them
        from the registry. Returns {worker_id: [reclaimed_task_ids]}."""
        now = now if now is not None else time.time()
        reclaimed: dict[str, list[str]] = {}
        for worker_id in self.registry.dead_workers(now):
            task_ids = self.queue.active_task_ids(worker_id)
            reclaimed_ids = []
            for task_id in task_ids:
                self.queue.requeue(task_id, worker_id=worker_id)
                reclaimed_ids.append(task_id)
            self.queue.drop_worker_activity(worker_id)
            self.registry.unregister(worker_id)
            reclaimed[worker_id] = reclaimed_ids
        return reclaimed
