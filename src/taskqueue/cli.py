"""Command-line interface for submitting and inspecting tasks."""

import argparse
import json
import sys

from taskqueue.client import make_queue, make_redis_client, make_registry
from taskqueue.config import DEFAULT_CONFIG
from taskqueue.examples import DEMO_HANDLERS
from taskqueue.registry import Reaper
from taskqueue.worker import Worker


def _print_task(task) -> None:
    print(json.dumps(task.to_dict(), indent=2, default=str))


def cmd_submit(args, queue) -> int:
    payload = json.loads(args.payload) if args.payload else {}
    task = queue.submit(args.name, payload=payload, priority=args.priority, max_retries=args.max_retries)
    print(f"submitted task {task.id} (name={task.name}, priority={task.priority})")
    return 0


def cmd_status(args, queue) -> int:
    task = queue.get_task(args.task_id)
    if task is None:
        print(f"no such task: {args.task_id}", file=sys.stderr)
        return 1
    _print_task(task)
    return 0


def cmd_stats(args, queue) -> int:
    print(json.dumps(queue.stats(), indent=2))
    return 0


def cmd_promote(args, queue) -> int:
    promoted = queue.promote_due_tasks()
    print(json.dumps({"promoted": promoted}, indent=2))
    return 0


def cmd_workers(args, registry) -> int:
    alive = sorted(registry.alive_workers())
    dead = sorted(registry.dead_workers())
    print(json.dumps({"alive": alive, "dead": dead}, indent=2))
    return 0


def cmd_reap(args, queue, registry) -> int:
    reaper = Reaper(queue, registry)
    reclaimed = reaper.reap()
    print(json.dumps(reclaimed, indent=2))
    return 0


def cmd_worker(args, queue, registry) -> int:
    handlers = DEMO_HANDLERS if args.demo else {}
    worker = Worker(
        queue,
        registry,
        handlers,
        worker_id=args.worker_id,
        heartbeat_interval=DEFAULT_CONFIG.heartbeat_interval,
        poll_interval=DEFAULT_CONFIG.poll_interval,
    )
    print(f"starting worker {worker.worker_id} (demo handlers: {args.demo})")
    worker.run_forever(max_iterations=args.iterations)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="taskqueue", description="Distributed task queue CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    p_submit = sub.add_parser("submit", help="submit a new task")
    p_submit.add_argument("name", help="task/handler name")
    p_submit.add_argument("--payload", default=None, help="JSON payload")
    p_submit.add_argument("--priority", type=int, default=5, help="lower runs first (default: 5)")
    p_submit.add_argument("--max-retries", type=int, default=3)

    p_status = sub.add_parser("status", help="show a task's current state")
    p_status.add_argument("task_id")

    sub.add_parser("stats", help="show queue depth counters")

    sub.add_parser("promote", help="move any due delayed (retry) tasks into the ready queue")

    sub.add_parser("workers", help="list alive/dead workers by heartbeat")

    sub.add_parser("reap", help="reclaim tasks held by dead workers")

    p_worker = sub.add_parser("worker", help="run a worker process")
    p_worker.add_argument("--worker-id", default=None)
    p_worker.add_argument("--demo", action="store_true", help="use built-in example handlers (echo, flaky)")
    p_worker.add_argument("--iterations", type=int, default=None, help="stop after N loop iterations (for demos)")

    return parser


def main(argv=None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    redis_client = make_redis_client()
    queue = make_queue(redis_client)
    registry = make_registry(redis_client)

    if args.command == "submit":
        return cmd_submit(args, queue)
    if args.command == "status":
        return cmd_status(args, queue)
    if args.command == "stats":
        return cmd_stats(args, queue)
    if args.command == "promote":
        return cmd_promote(args, queue)
    if args.command == "workers":
        return cmd_workers(args, registry)
    if args.command == "reap":
        return cmd_reap(args, queue, registry)
    if args.command == "worker":
        return cmd_worker(args, queue, registry)

    parser.error(f"unknown command: {args.command}")
    return 2


if __name__ == "__main__":
    sys.exit(main())
