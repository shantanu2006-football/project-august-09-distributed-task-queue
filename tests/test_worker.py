from taskqueue.models import TaskStatus
from taskqueue.registry import WorkerRegistry
from taskqueue.worker import Worker


def make_worker(queue, registry, handlers, worker_id="w1"):
    return Worker(queue, registry, handlers, worker_id=worker_id, heartbeat_interval=5.0, poll_interval=0.01)


class TestProcessOne:
    def test_successful_handler_acks_task(self, queue, registry):
        calls = []

        def handler(task):
            calls.append(task.payload)
            return {"doubled": task.payload["n"] * 2}

        queue.submit("double", payload={"n": 21})
        worker = make_worker(queue, registry, {"double": handler})

        result = worker.process_one()

        assert calls == [{"n": 21}]
        assert result.status == TaskStatus.SUCCEEDED
        assert result.result == {"doubled": 42}

    def test_raising_handler_fails_task_and_schedules_retry(self, queue, registry):
        def handler(task):
            raise ValueError("nope")

        queue.submit("boom", max_retries=3)
        worker = make_worker(queue, registry, {"boom": handler})

        result = worker.process_one()

        assert result.status == TaskStatus.SCHEDULED
        assert result.attempts == 1
        assert "nope" in result.last_error

    def test_missing_handler_fails_the_task(self, queue, registry):
        queue.submit("unregistered", max_retries=0)
        worker = make_worker(queue, registry, {})

        result = worker.process_one()

        assert result.status == TaskStatus.FAILED
        assert "no handler registered" in result.last_error

    def test_empty_queue_returns_none_without_error(self, queue, registry):
        worker = make_worker(queue, registry, {})
        assert worker.process_one() is None

    def test_process_one_promotes_due_delayed_tasks_first(self, queue, registry):
        attempts = {"count": 0}

        def flaky(task):
            attempts["count"] += 1
            if attempts["count"] == 1:
                raise RuntimeError("fail once")
            return "ok"

        task = queue.submit("flaky", max_retries=3)
        worker = make_worker(queue, registry, {"flaky": flaky})

        first = worker.process_one()
        assert first.status == TaskStatus.SCHEDULED

        # Manually expire the backoff window so the next process_one() call's
        # internal promote_due_tasks() picks the task back up.
        due_at = queue.r.zscore(queue._delayed_key, task.id)
        queue.r.zadd(queue._delayed_key, {task.id: due_at - 1000})

        second = worker.process_one()
        assert second.id == task.id
        assert second.status == TaskStatus.SUCCEEDED


class TestHeartbeatLifecycle:
    def test_start_and_stop_registers_and_unregisters(self, redis_client, queue):
        registry = WorkerRegistry(redis_client, key_prefix="test", heartbeat_ttl=15.0)
        worker = make_worker(queue, registry, {}, worker_id="w-hb")

        worker.start_heartbeat()
        try:
            assert "w-hb" in registry.all_workers()
        finally:
            worker.stop()

        assert "w-hb" not in registry.all_workers()
