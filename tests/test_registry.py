from taskqueue.models import TaskStatus
from taskqueue.registry import Reaper


class TestHeartbeat:
    def test_freshly_registered_worker_is_alive(self, registry):
        registry.heartbeat("w1", now=1000.0)
        assert "w1" in registry.alive_workers(now=1000.0)
        assert "w1" not in registry.dead_workers(now=1000.0)

    def test_worker_becomes_dead_after_ttl_elapses(self, registry):
        registry.heartbeat("w1", now=1000.0)
        # heartbeat_ttl=15 in the fixture
        assert "w1" in registry.alive_workers(now=1000.0 + 14.9)
        assert "w1" in registry.dead_workers(now=1000.0 + 15.1)
        assert "w1" not in registry.alive_workers(now=1000.0 + 15.1)

    def test_repeated_heartbeat_extends_liveness(self, registry):
        registry.heartbeat("w1", now=1000.0)
        registry.heartbeat("w1", now=1010.0)
        # Without the second heartbeat this would be dead (10s < 15s ttl, but from the
        # original beat 20s have passed); the refreshed beat keeps it alive.
        assert "w1" in registry.alive_workers(now=1020.0)

    def test_unregister_removes_worker_from_both_sets(self, registry):
        registry.heartbeat("w1", now=1000.0)
        registry.unregister("w1")
        assert "w1" not in registry.alive_workers(now=1000.0)
        assert "w1" not in registry.dead_workers(now=1000.0)
        assert "w1" not in registry.all_workers()

    def test_last_heartbeat_returns_none_for_unknown_worker(self, registry):
        assert registry.last_heartbeat("nope") is None


class TestReaper:
    def test_reap_ignores_alive_workers(self, queue, registry):
        registry.heartbeat("w1", now=1000.0)
        task = queue.submit("job")
        queue.dequeue("w1")

        reclaimed = Reaper(queue, registry).reap(now=1000.0 + 1.0)

        assert reclaimed == {}
        assert queue.get_task(task.id).status == TaskStatus.PROCESSING
        assert "w1" in registry.alive_workers(now=1000.0 + 1.0)

    def test_reap_requeues_tasks_held_by_dead_worker(self, queue, registry):
        registry.heartbeat("w1", now=1000.0)
        task = queue.submit("job", priority=5)
        queue.dequeue("w1")
        assert queue.get_task(task.id).status == TaskStatus.PROCESSING

        # 20s later, past the 15s ttl, with no further heartbeats from w1.
        reclaimed = Reaper(queue, registry).reap(now=1020.0)

        assert reclaimed == {"w1": [task.id]}
        requeued = queue.get_task(task.id)
        assert requeued.status == TaskStatus.PENDING
        assert requeued.attempts == 0  # not counted as a retry-worthy failure
        assert requeued.worker_id is None

    def test_reap_unregisters_dead_worker(self, queue, registry):
        registry.heartbeat("w1", now=1000.0)
        Reaper(queue, registry).reap(now=1020.0)
        assert "w1" not in registry.all_workers()

    def test_reclaimed_task_is_immediately_claimable_by_another_worker(self, queue, registry):
        registry.heartbeat("w1", now=1000.0)
        task = queue.submit("job")
        queue.dequeue("w1")

        Reaper(queue, registry).reap(now=1020.0)

        claimed = queue.dequeue("w2")
        assert claimed.id == task.id
        assert claimed.worker_id == "w2"

    def test_reap_handles_multiple_dead_workers_independently(self, queue, registry):
        registry.heartbeat("w1", now=1000.0)
        registry.heartbeat("w2", now=1000.0)
        t1 = queue.submit("job")
        t2 = queue.submit("job")
        queue.dequeue("w1")
        queue.dequeue("w2")

        reclaimed = Reaper(queue, registry).reap(now=1020.0)

        assert set(reclaimed.keys()) == {"w1", "w2"}
        assert reclaimed["w1"] == [t1.id]
        assert reclaimed["w2"] == [t2.id]

    def test_reap_with_no_registered_workers_is_a_noop(self, queue, registry):
        assert Reaper(queue, registry).reap(now=1000.0) == {}
