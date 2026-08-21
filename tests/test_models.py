from taskqueue.models import Task, TaskStatus


class TestTaskSerialization:
    def test_round_trips_through_json(self):
        task = Task.create("echo", payload={"a": [1, 2, 3]}, priority=2, max_retries=5)
        restored = Task.from_json(task.to_json())

        assert restored == task
        assert restored.status == TaskStatus.PENDING

    def test_create_assigns_unique_ids(self):
        a = Task.create("job")
        b = Task.create("job")
        assert a.id != b.id

    def test_create_defaults(self):
        task = Task.create("job")
        assert task.payload == {}
        assert task.priority == 5
        assert task.max_retries == 3
        assert task.attempts == 0
        assert task.status == TaskStatus.PENDING

    def test_to_dict_serializes_status_as_plain_string(self):
        task = Task.create("job")
        d = task.to_dict()
        assert d["status"] == "pending"
