"""Task data model and (de)serialization."""

import json
import time
import uuid
from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Any, Optional


class TaskStatus(str, Enum):
    PENDING = "pending"        # sitting in the ready queue
    SCHEDULED = "scheduled"    # waiting for a retry backoff delay to elapse
    PROCESSING = "processing"  # claimed by a worker
    SUCCEEDED = "succeeded"
    FAILED = "failed"          # exhausted all retries


@dataclass
class Task:
    id: str
    name: str
    payload: dict
    priority: int = 5
    max_retries: int = 3
    attempts: int = 0
    status: TaskStatus = TaskStatus.PENDING
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)
    last_error: Optional[str] = None
    result: Optional[Any] = None
    worker_id: Optional[str] = None

    @classmethod
    def create(cls, name: str, payload: Optional[dict] = None, priority: int = 5, max_retries: int = 3) -> "Task":
        """Build a new task with a fresh id. Lower `priority` values run first."""
        return cls(
            id=str(uuid.uuid4()),
            name=name,
            payload=payload or {},
            priority=priority,
            max_retries=max_retries,
        )

    def to_dict(self) -> dict:
        d = asdict(self)
        d["status"] = self.status.value if isinstance(self.status, TaskStatus) else self.status
        return d

    def to_json(self) -> str:
        return json.dumps(self.to_dict())

    @classmethod
    def from_dict(cls, d: dict) -> "Task":
        d = dict(d)
        d["status"] = TaskStatus(d["status"])
        return cls(**d)

    @classmethod
    def from_json(cls, s: str) -> "Task":
        return cls.from_dict(json.loads(s))
