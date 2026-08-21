"""Worker process: claims tasks, executes a registered handler, and reports
success/failure back to the queue while sending periodic heartbeats."""

import logging
import threading
import time
import traceback
import uuid
from typing import Callable, Optional

from taskqueue.broker import TaskQueue
from taskqueue.models import Task
from taskqueue.registry import Reaper, WorkerRegistry

logger = logging.getLogger(__name__)

Handler = Callable[[Task], object]


class Worker:
    def __init__(
        self,
        queue: TaskQueue,
        registry: WorkerRegistry,
        handlers: dict[str, Handler],
        worker_id: Optional[str] = None,
        heartbeat_interval: float = 5.0,
        poll_interval: float = 0.5,
        reap_dead_workers: bool = True,
    ):
        self.queue = queue
        self.registry = registry
        self.handlers = handlers
        self.worker_id = worker_id or f"worker-{uuid.uuid4().hex[:8]}"
        self.heartbeat_interval = heartbeat_interval
        self.poll_interval = poll_interval
        self.reap_dead_workers = reap_dead_workers
        self._reaper = Reaper(queue, registry)
        self._stop = threading.Event()
        self._heartbeat_thread: Optional[threading.Thread] = None

    def _run_heartbeat_loop(self) -> None:
        while not self._stop.is_set():
            self.registry.heartbeat(self.worker_id)
            self._stop.wait(self.heartbeat_interval)

    def start_heartbeat(self) -> None:
        self.registry.heartbeat(self.worker_id)
        self._heartbeat_thread = threading.Thread(target=self._run_heartbeat_loop, daemon=True)
        self._heartbeat_thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._heartbeat_thread is not None:
            self._heartbeat_thread.join(timeout=self.heartbeat_interval + 1)
        self.registry.unregister(self.worker_id)

    def process_one(self) -> Optional[Task]:
        """Claim and run a single task, if one is ready. Returns the
        completed task, or None if the queue was empty."""
        self.queue.promote_due_tasks()
        task = self.queue.dequeue(self.worker_id)
        if task is None:
            return None

        handler = self.handlers.get(task.name)
        if handler is None:
            self.queue.fail(task.id, self.worker_id, f"no handler registered for task '{task.name}'")
            return self.queue.get_task(task.id)

        try:
            result = handler(task)
        except Exception as exc:  # noqa: BLE001 - task handlers are arbitrary user code
            error = f"{exc}\n{traceback.format_exc()}"
            self.queue.fail(task.id, self.worker_id, error)
            logger.warning("task %s (%s) failed: %s", task.id, task.name, exc)
        else:
            self.queue.ack(task.id, self.worker_id, result=result)

        return self.queue.get_task(task.id)

    def run_forever(self, max_iterations: Optional[int] = None) -> None:
        """Blocking loop: heartbeat, reap dead peers, and process tasks until
        stopped. `max_iterations` is mainly useful for tests/demos."""
        self.start_heartbeat()
        iterations = 0
        try:
            while not self._stop.is_set():
                if self.reap_dead_workers:
                    self._reaper.reap()
                processed = self.process_one()
                if processed is None:
                    self._stop.wait(self.poll_interval)
                iterations += 1
                if max_iterations is not None and iterations >= max_iterations:
                    break
        finally:
            self.stop()
