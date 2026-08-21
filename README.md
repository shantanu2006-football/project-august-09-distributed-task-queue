# Distributed Task Queue

A lightweight, Redis-backed distributed task queue implemented in Python: task
submission, priority scheduling, retries with exponential backoff, and worker
heartbeat / dead-worker detection with automatic task redelivery — plus a CLI
to submit and inspect jobs.

## Problem statement

Background job systems need to solve a handful of recurring problems no
matter how simple the workload is:

1. **Ordering under load.** Not all jobs are equal — some need to jump the
   queue.
2. **Transient failures.** A job hitting a flaky dependency shouldn't be
   dropped, but retrying it instantly (and in lockstep across a fleet of
   workers) just amplifies the outage.
3. **Worker death.** A worker can crash, get OOM-killed, or lose its network
   mid-task. The job it was holding must not silently vanish.

This project implements those three pieces directly on top of Redis's data
structures, without pulling in a full broker like Celery/RabbitMQ, so the
mechanics are easy to read end-to-end in ~500 lines of application code.

## Architecture / design decisions

### Storage layout

Everything lives in Redis under a configurable key prefix (`tq` by default):

| Key | Type | Purpose |
|---|---|---|
| `tq:task:{id}` | STRING (JSON) | The task record: payload, status, attempts, timestamps, result/error |
| `tq:ready` | ZSET | Tasks eligible to run now, scored for priority + arrival order |
| `tq:delayed` | ZSET | Tasks waiting out a retry backoff, scored by the unix time they become ready |
| `tq:failed` | SET | Task ids that exhausted `max_retries` |
| `tq:worker:{id}:active` | SET | Task ids currently claimed by worker `{id}` |
| `tq:workers` | ZSET | Worker id -> last heartbeat timestamp |

### Priority scheduling

`tq:ready` is a single sorted set. Each task's score is
`priority * 1e13 + created_at_ms`. Because the priority term dominates, a
lower `priority` number always sorts first (priority 1 beats priority 9,
matching the "lower is more urgent" convention used by `nice`/`renice`); the
millisecond timestamp is the tiebreaker, giving FIFO order within a priority
tier. `ZPOPMIN` is used to atomically claim the next task, so two workers can
never claim the same one under fakeredis or real Redis (single-threaded
command execution).

**Tradeoff:** a single ZSET is simple and gives correct global ordering, but
every dequeue is `O(log N)` over the whole ready set rather than `O(1)` per
priority bucket. For the scale this is meant for (a small/medium worker
fleet, not a multi-million-job-per-second system) that's the right call —
per-priority queues would add real complexity for a difference nobody would
observe here.

### Retries with exponential backoff

On failure, `TaskQueue.fail()` computes a delay via
`compute_backoff(attempt, base_delay, max_delay, jitter)`
(`src/taskqueue/retry.py`): the delay doubles each attempt
(`base_delay * 2**(attempt-1)`), is capped at `max_delay`, and then has a
symmetric random jitter of `± delay * jitter` applied. Jitter matters even at
small scale — without it, every worker retrying the same failing dependency
wakes up at exactly the same instant and re-hammers it. The task is pushed
into `tq:delayed` scored by `now + delay` and moves to `SCHEDULED` status.
Workers call `promote_due_tasks()` before every dequeue attempt, which
sweeps `tq:delayed` for anything past its due time and moves it back onto
`tq:ready`. Once `attempts >= max_retries`, the task is moved to `tq:failed`
and marked `FAILED` instead of being rescheduled.

### Worker heartbeat & dead-worker detection

Each running `Worker` spawns a background thread that writes its current
timestamp into the `tq:workers` ZSET every `heartbeat_interval` seconds. A
worker is "dead" once `now - last_heartbeat > heartbeat_ttl`. Before every
poll, a worker runs `Reaper.reap()`, which:

1. Finds dead worker ids in `tq:workers`.
2. Reads each dead worker's `tq:worker:{id}:active` set — the tasks it had
   claimed but never acked/failed.
3. Puts those tasks straight back on `tq:ready` (via `requeue()`, which does
   **not** increment `attempts` — a crash isn't the task's fault) so another
   worker picks them up.
4. Removes the dead worker from the registry.

**Tradeoff:** this is heartbeat-based liveness with a fixed TTL, not a
consensus protocol — a worker that's merely slow (e.g. stuck on a long task
past `heartbeat_ttl` because its heartbeat thread got starved) can have its
in-flight task redelivered to someone else, causing at-least-once (not
exactly-once) execution. Handlers are expected to be idempotent, which is
the standard assumption for this class of system and is explicitly called
out as a constraint rather than hidden.

### Package layout

```
src/taskqueue/
  models.py     Task dataclass + JSON (de)serialization
  retry.py      compute_backoff() / should_retry() — pure functions, no I/O
  broker.py     TaskQueue: enqueue/dequeue/ack/fail/promote_due_tasks/requeue
  registry.py   WorkerRegistry (heartbeats) + Reaper (dead-worker detection)
  worker.py     Worker: heartbeat thread + poll loop that runs handlers
  client.py     wires real redis.Redis connections from Config
  config.py     environment-variable configuration
  examples.py   demo task handlers (echo, flaky) used by `worker --demo`
  cli.py        argparse-based CLI
tests/          pytest suite against fakeredis (no live Redis required)
```

`retry.py` and most of `broker.py`/`registry.py` are pure logic over an
injected Redis client, which is what makes them fully unit-testable with
[`fakeredis`](https://github.com/cunla/fakeredis-py) instead of requiring a
live server in CI.

## Setup & run

Requires Python 3.10+ and a Redis server (for actually running it — the test
suite does not need one).

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"     # runtime + test dependencies
```

Start Redis (skip if you already have one):

```bash
redis-server --daemonize yes
```

Submit a task and inspect it:

```bash
$ python -m taskqueue.cli submit echo --payload '{"greeting": "hello"}' --priority 2
submitted task 7b79e113-d830-4c01-9c7a-ca325bd0604b (name=echo, priority=2)

$ python -m taskqueue.cli status 7b79e113-d830-4c01-9c7a-ca325bd0604b
{
  "id": "7b79e113-d830-4c01-9c7a-ca325bd0604b",
  "name": "echo",
  "payload": {
    "greeting": "hello"
  },
  "priority": 2,
  "max_retries": 3,
  "attempts": 0,
  "status": "pending",
  ...
}
```

Run a worker with the built-in demo handlers (`echo` always succeeds,
`flaky` fails ~2/3 of the time to exercise retry/backoff):

```bash
$ python -m taskqueue.cli submit flaky --payload '{"attempt": "test"}' --max-retries 4
submitted task 16630800-... (name=flaky, priority=5)

$ python -m taskqueue.cli worker --demo --worker-id demo-worker-1 --iterations 30
starting worker demo-worker-1 (demo handlers: True)
task 16630800-... (flaky) failed: simulated transient failure
task 16630800-... (flaky) failed: simulated transient failure
# (no further output for the eventual success -- check via `status`/`stats`)

$ python -m taskqueue.cli stats
{
  "ready": 0,
  "delayed": 0,
  "failed": 0
}
```

The task above got retried twice with growing backoff and then succeeded, so
it no longer shows up in any queue depth.

To run your own task logic instead of the demo handlers, register handlers
programmatically:

```python
from taskqueue.client import make_queue, make_registry
from taskqueue.worker import Worker

def send_email(task):
    ...  # task.payload has whatever you submitted

queue = make_queue()
registry = make_registry()
worker = Worker(queue, registry, handlers={"send_email": send_email})
worker.run_forever()
```

### Dead-worker detection in action

```bash
$ python -m taskqueue.cli workers
{
  "alive": [],
  "dead": [
    "crashed-worker"
  ]
}

$ python -m taskqueue.cli reap
{
  "crashed-worker": [
    "33fd0333-52d8-4740-8fd3-004ac1965570"
  ]
}

$ python -m taskqueue.cli stats
{
  "ready": 1,
  "delayed": 0,
  "failed": 0
}
```

The task the crashed worker was holding is back on the ready queue,
unretried and unmodified, for the next worker to pick up. (A running
`Worker.run_forever()` calls this reaping step automatically on every loop
iteration — the `reap` CLI command exists for manual inspection/ops use.)

### Running the tests

```bash
pytest -v --cov=taskqueue --cov-report=term-missing
```

49 tests cover: exponential backoff math (growth, capping, jitter bounds,
determinism with a seeded RNG, input validation), priority ordering and
FIFO-within-priority, the full retry/backoff lifecycle against a fake Redis
clock (`now=` is threaded through instead of relying on wall-clock sleeps),
retry exhaustion into the failed set, worker heartbeat liveness/expiry, dead
worker task reclamation (single and multiple dead workers), the `Worker`
processing loop against handlers that succeed/raise/are missing, and the CLI
commands end-to-end against `fakeredis`.

## Configuration

All configuration is via environment variables (see `src/taskqueue/config.py`):

| Variable | Default | Meaning |
|---|---|---|
| `TASKQUEUE_REDIS_URL` | `redis://localhost:6379/0` | Redis connection string |
| `TASKQUEUE_KEY_PREFIX` | `tq` | Redis key namespace |
| `TASKQUEUE_BASE_DELAY` | `1.0` | Backoff base delay (seconds) |
| `TASKQUEUE_MAX_DELAY` | `60.0` | Backoff cap (seconds) |
| `TASKQUEUE_JITTER` | `0.2` | Backoff jitter fraction (± of the delay) |
| `TASKQUEUE_HEARTBEAT_INTERVAL` | `5.0` | How often a worker heartbeats |
| `TASKQUEUE_HEARTBEAT_TTL` | `15.0` | How long since the last heartbeat before a worker is "dead" |
| `TASKQUEUE_POLL_INTERVAL` | `0.5` | Idle poll delay when the ready queue is empty |

## Future work

Scoped out to keep this buildable and correct in one session rather than
broad and half-finished:

- **Task cancellation / TTL expiry** — no way to cancel a pending task or
  expire one that's been sitting too long.
- **Result backend / blocking `get_result()`** — results are stored on the
  task record but there's no pub/sub or polling helper for "wait for this
  task to finish."
- **Multi-queue / named queues** — everything currently shares one
  `tq:ready`; routing task types to dedicated queues would need a
  `queue_name` dimension threaded through the keys.
- **Rate limiting per task type** — nothing stops a burst of one task type
  from starving others beyond what priority already provides.
- **Structured metrics/export** (Prometheus, etc.) beyond the `stats`/
  `workers` CLI commands.
- **Distributed tracing across retries** — `last_error` keeps only the most
  recent failure, not a full history of every attempt.

## License

MIT — see [LICENSE](LICENSE).
