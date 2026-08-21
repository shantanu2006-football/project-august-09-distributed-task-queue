from taskqueue.models import TaskStatus


class TestPriorityOrdering:
    def test_lower_priority_number_dequeues_first(self, queue):
        low = queue.submit("job", priority=9)
        high = queue.submit("job", priority=1)
        mid = queue.submit("job", priority=5)

        order = [queue.dequeue("w1").id for _ in range(3)]
        assert order == [high.id, mid.id, low.id]

    def test_same_priority_is_fifo(self, queue):
        first = queue.submit("job", priority=5)
        second = queue.submit("job", priority=5)
        third = queue.submit("job", priority=5)

        order = [queue.dequeue("w1").id for _ in range(3)]
        assert order == [first.id, second.id, third.id]

    def test_dequeue_on_empty_queue_returns_none(self, queue):
        assert queue.dequeue("w1") is None


class TestSubmitAndAck:
    def test_submit_persists_task_as_pending(self, queue):
        task = queue.submit("echo", payload={"a": 1}, priority=4, max_retries=2)
        stored = queue.get_task(task.id)
        assert stored.status == TaskStatus.PENDING
        assert stored.payload == {"a": 1}
        assert stored.priority == 4
        assert stored.max_retries == 2

    def test_dequeue_marks_processing_and_assigns_worker(self, queue):
        task = queue.submit("echo")
        claimed = queue.dequeue("worker-A")
        assert claimed.status == TaskStatus.PROCESSING
        assert claimed.worker_id == "worker-A"
        assert claimed.id in queue.active_task_ids("worker-A")

    def test_ack_marks_succeeded_and_clears_active_set(self, queue):
        task = queue.submit("echo")
        queue.dequeue("worker-A")
        queue.ack(task.id, "worker-A", result={"ok": True})

        stored = queue.get_task(task.id)
        assert stored.status == TaskStatus.SUCCEEDED
        assert stored.result == {"ok": True}
        assert task.id not in queue.active_task_ids("worker-A")


class TestRetryBackoffScheduling:
    def test_first_failure_schedules_retry_with_backoff(self, queue):
        task = queue.submit("job", max_retries=3)
        queue.dequeue("w1")

        now = 1_000.0
        failed = queue.fail(task.id, "w1", "boom", now=now)

        assert failed.status == TaskStatus.SCHEDULED
        assert failed.attempts == 1
        assert failed.last_error == "boom"
        assert task.id not in queue.active_task_ids("w1")
        # base_delay=1.0, jitter=0.0 in the fixture -> exactly base_delay for attempt 1
        assert queue.r.zscore(queue._delayed_key, task.id) == now + 1.0

    def test_backoff_delay_grows_with_each_attempt(self, queue):
        task = queue.submit("job", max_retries=5)
        now = 1_000.0

        queue.dequeue("w1")
        queue.fail(task.id, "w1", "e1", now=now)
        first_delay = queue.r.zscore(queue._delayed_key, task.id) - now

        queue.promote_due_tasks(now=now + first_delay)
        queue.dequeue("w1")
        queue.fail(task.id, "w1", "e2", now=now + first_delay)
        second_delay = queue.r.zscore(queue._delayed_key, task.id) - (now + first_delay)

        assert second_delay > first_delay

    def test_promote_due_tasks_moves_elapsed_delayed_tasks_to_ready(self, queue):
        task = queue.submit("job", max_retries=3)
        queue.dequeue("w1")
        now = 1_000.0
        queue.fail(task.id, "w1", "boom", now=now)

        # Not due yet.
        assert queue.promote_due_tasks(now=now + 0.5) == []
        assert queue.get_task(task.id).status == TaskStatus.SCHEDULED

        # Due now.
        promoted = queue.promote_due_tasks(now=now + 1.0)
        assert promoted == [task.id]
        assert queue.get_task(task.id).status == TaskStatus.PENDING
        assert queue.dequeue("w1").id == task.id

    def test_exhausting_retries_moves_task_to_failed(self, queue):
        task = queue.submit("job", max_retries=2)

        queue.dequeue("w1")
        queue.fail(task.id, "w1", "e1")
        assert queue.get_task(task.id).status == TaskStatus.SCHEDULED

        queue.promote_due_tasks(now=queue.r.zscore(queue._delayed_key, task.id))
        queue.dequeue("w1")
        result = queue.fail(task.id, "w1", "e2")

        assert result.status == TaskStatus.FAILED
        assert result.attempts == 2
        assert queue.r.sismember(queue._failed_key, task.id)
        assert queue.stats()["failed"] == 1

    def test_fail_on_unknown_task_raises(self, queue):
        import pytest
        with pytest.raises(KeyError):
            queue.fail("does-not-exist", "w1", "boom")


class TestRequeue:
    def test_requeue_returns_task_to_ready_without_counting_as_failure(self, queue):
        task = queue.submit("job", max_retries=3)
        queue.dequeue("w1")

        requeued = queue.requeue(task.id, worker_id="w1")

        assert requeued.status == TaskStatus.PENDING
        assert requeued.attempts == 0
        assert task.id not in queue.active_task_ids("w1")
        assert queue.dequeue("w2").id == task.id


class TestStats:
    def test_stats_reflects_queue_depths(self, queue):
        queue.submit("a")
        queue.submit("b")
        c = queue.submit("c", max_retries=1)

        assert queue.stats() == {"ready": 3, "delayed": 0, "failed": 0}

        queue.dequeue("w1")  # claims "a" (FIFO among equal priority)
        queue.dequeue("w1")  # claims "b"
        claimed_c = queue.dequeue("w1")
        assert claimed_c.id == c.id
        queue.fail(c.id, "w1", "boom")  # max_retries=1 -> exhausted immediately

        assert queue.stats() == {"ready": 0, "delayed": 0, "failed": 1}
