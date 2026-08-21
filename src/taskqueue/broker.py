"""Redis-backed priority queue with delayed (retry) scheduling.

Data layout (all keys prefixed with `key_prefix`, default "tq"):

  {prefix}:task:{id}          STRING   JSON-encoded Task
  {prefix}:ready              ZSET     score = priority * 1e13 + created_at_ms
                                        (lower score dequeues first -> lower
                                        priority number AND older tasks win)
  {prefix}:delayed            ZSET     score = unix timestamp the task becomes
                                        ready (used for retry backoff)
  {prefix}:failed             SET      task ids that exhausted all retries
  {prefix}:worker:{id}:active SET      task ids currently claimed by worker `id`

A task moves: ready -> (claimed by worker, removed from ready) -> ack (deleted
from the worker's active set) OR fail (either rescheduled into `delayed` with
a backoff score, or moved into `failed`).
"""

import time
from typing import Optional

from taskqueue.models import Task, TaskStatus
from taskqueue.retry import compute_backoff, should_retry

# Large enough that priority dominates the score while still leaving room for
# a millisecond timestamp (~1.7e12 for the current epoch) as the tiebreaker.
_PRIORITY_MULTIPLIER = 1e13


class TaskQueue:
    def __init__(self, redis_client, key_prefix: str = "tq",
                 base_delay: float = 1.0, max_delay: float = 60.0, jitter: float = 0.2):
        self.r = redis_client
        self.prefix = key_prefix
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.jitter = jitter

    # -- key helpers ---------------------------------------------------
    def _task_key(self, task_id: str) -> str:
        return f"{self.prefix}:task:{task_id}"

    @property
    def _ready_key(self) -> str:
        return f"{self.prefix}:ready"

    @property
    def _delayed_key(self) -> str:
        return f"{self.prefix}:delayed"

    @property
    def _failed_key(self) -> str:
        return f"{self.prefix}:failed"

    def _active_key(self, worker_id: str) -> str:
        return f"{self.prefix}:worker:{worker_id}:active"

    @staticmethod
    def _ready_score(priority: int, created_at: float) -> float:
        return priority * _PRIORITY_MULTIPLIER + created_at * 1000

    # -- persistence -----------------------------------------------------
    def _save(self, task: Task) -> None:
        self.r.set(self._task_key(task.id), task.to_json())

    def get_task(self, task_id: str) -> Optional[Task]:
        raw = self.r.get(self._task_key(task_id))
        if raw is None:
            return None
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        return Task.from_json(raw)

    # -- producer API ------------------------------------------------------
    def enqueue(self, task: Task) -> Task:
        """Add a new task to the ready queue."""
        task.status = TaskStatus.PENDING
        task.updated_at = time.time()
        self._save(task)
        self.r.zadd(self._ready_key, {task.id: self._ready_score(task.priority, task.created_at)})
        return task

    def submit(self, name: str, payload: Optional[dict] = None, priority: int = 5, max_retries: int = 3) -> Task:
        """Convenience wrapper: build a Task and enqueue it."""
        return self.enqueue(Task.create(name, payload=payload, priority=priority, max_retries=max_retries))

    # -- consumer API ------------------------------------------------------
    def dequeue(self, worker_id: str) -> Optional[Task]:
        """Atomically claim the highest-priority ready task, if any."""
        popped = self.r.zpopmin(self._ready_key, 1)
        if not popped:
            return None
        task_id, _score = popped[0]
        if isinstance(task_id, bytes):
            task_id = task_id.decode("utf-8")

        task = self.get_task(task_id)
        if task is None:
            # Task record vanished (shouldn't happen in normal operation); skip it.
            return None

        task.status = TaskStatus.PROCESSING
        task.worker_id = worker_id
        task.updated_at = time.time()
        self._save(task)
        self.r.sadd(self._active_key(worker_id), task_id)
        return task

    def ack(self, task_id: str, worker_id: str, result=None) -> Task:
        """Mark a task as successfully completed."""
        task = self._require_task(task_id)
        task.status = TaskStatus.SUCCEEDED
        task.result = result
        task.updated_at = time.time()
        self._save(task)
        self.r.srem(self._active_key(worker_id), task_id)
        return task

    def fail(self, task_id: str, worker_id: str, error: str, now: Optional[float] = None) -> Task:
        """Record a task failure. Reschedules with exponential backoff if
        retries remain, otherwise moves the task to the failed set."""
        now = now if now is not None else time.time()
        task = self._require_task(task_id)
        task.attempts += 1
        task.last_error = error
        task.updated_at = now
        self.r.srem(self._active_key(worker_id), task_id)

        if should_retry(task.attempts, task.max_retries):
            delay = compute_backoff(task.attempts, self.base_delay, self.max_delay, self.jitter)
            task.status = TaskStatus.SCHEDULED
            self._save(task)
            self.r.zadd(self._delayed_key, {task_id: now + delay})
        else:
            task.status = TaskStatus.FAILED
            self._save(task)
            self.r.sadd(self._failed_key, task_id)

        return task

    def _require_task(self, task_id: str) -> Task:
        task = self.get_task(task_id)
        if task is None:
            raise KeyError(f"unknown task id: {task_id}")
        return task

    # -- scheduling --------------------------------------------------------
    def promote_due_tasks(self, now: Optional[float] = None) -> list[str]:
        """Move delayed tasks whose backoff has elapsed back into the ready
        queue. Should be called periodically (the worker loop does this on
        every iteration). Returns the ids promoted."""
        now = now if now is not None else time.time()
        due = self.r.zrangebyscore(self._delayed_key, "-inf", now)
        promoted = []
        for task_id in due:
            if isinstance(task_id, bytes):
                task_id = task_id.decode("utf-8")
            task = self.get_task(task_id)
            if task is None:
                self.r.zrem(self._delayed_key, task_id)
                continue
            task.status = TaskStatus.PENDING
            task.updated_at = now
            self._save(task)
            # Use a fresh score based on current time so retried tasks don't
            # perpetually jump the line ahead of freshly submitted same-priority work.
            self.r.zadd(self._ready_key, {task_id: self._ready_score(task.priority, now)})
            self.r.zrem(self._delayed_key, task_id)
            promoted.append(task_id)
        return promoted

    def requeue(self, task_id: str, worker_id: Optional[str] = None) -> Task:
        """Put a claimed task straight back on the ready queue, unchanged,
        without counting it as a failed attempt. Used to redeliver work
        orphaned by a dead worker."""
        task = self._require_task(task_id)
        if worker_id:
            self.r.srem(self._active_key(worker_id), task_id)
        task.status = TaskStatus.PENDING
        task.worker_id = None
        task.updated_at = time.time()
        self._save(task)
        self.r.zadd(self._ready_key, {task_id: self._ready_score(task.priority, task.created_at)})
        return task

    def active_task_ids(self, worker_id: str) -> set[str]:
        ids = self.r.smembers(self._active_key(worker_id))
        return {i.decode("utf-8") if isinstance(i, bytes) else i for i in ids}

    def drop_worker_activity(self, worker_id: str) -> None:
        self.r.delete(self._active_key(worker_id))

    # -- introspection -------------------------------------------------
    def stats(self) -> dict:
        return {
            "ready": self.r.zcard(self._ready_key),
            "delayed": self.r.zcard(self._delayed_key),
            "failed": self.r.scard(self._failed_key),
        }
