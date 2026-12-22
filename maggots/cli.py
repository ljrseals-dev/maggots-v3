"""Diagnostics and job control."""

from __future__ import annotations

import argparse
import json
import runpy
from dataclasses import asdict
from pathlib import Path

from . import distributed
from .errors import MaggotsError
from .jobs import JobQueue, Worker
from .resources import runtime_report
from .store import Store


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(prog="maggots")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("doctor", help="runtime diagnostics")
    sub.add_parser("distributed", help="process-group status")
    default = str(Path.home() / ".maggots" / "state.sqlite")
    worker = sub.add_parser("worker", help="run queued jobs")
    worker.add_argument("handlers", help="Python file defining HANDLERS; it is executed")
    worker.add_argument("--database", default=default)
    worker.add_argument("--drain", action="store_true", help="exit when the queue is empty")
    jobs = sub.add_parser("jobs")
    jobs.add_argument("--database", default=default)
    actions = jobs.add_subparsers(dest="action", required=True)
    actions.add_parser("list")
    submit = actions.add_parser("submit")
    submit.add_argument("kind")
    submit.add_argument("payload", nargs="?", default="{}", help="JSON object")
    submit.add_argument("--priority", type=int, default=0)
    for name in ("inspect", "logs", "cancel", "retry"):
        actions.add_parser(name).add_argument("job_id")
    args = parser.parse_args(argv)

    if args.command == "worker":
        _work(args)
        return
    if args.command == "doctor":
        output = runtime_report()
    elif args.command == "distributed":
        output = distributed.status()
    else:
        try:
            queue = JobQueue(Store(args.database))
            if args.action == "list":
                output = [asdict(job) for job in queue.list()]
            elif args.action == "submit":
                payload = json.loads(args.payload)
                output = asdict(queue.submit(args.kind, payload, args.priority))
            elif args.action == "logs":
                for stamp, message in queue.logs(args.job_id):
                    print(f"{stamp}  {message}")
                return
            else:
                call = {"inspect": queue.get, "cancel": queue.cancel, "retry": queue.retry}
                output = asdict(call[args.action](args.job_id))
        except (MaggotsError, RuntimeError, TypeError, ValueError) as exc:
            raise SystemExit(f"error: {exc}") from None
    print(json.dumps(output, indent=2))


def _work(args) -> None:
    handlers = runpy.run_path(args.handlers).get("HANDLERS")
    if not isinstance(handlers, dict) or not handlers:
        raise SystemExit("error: handlers file must define a non-empty HANDLERS dict")
    worker = Worker(JobQueue(Store(args.database)), handlers)
    if args.drain:
        print(f"ran {worker.drain()} job(s)")
        return
    print(f"waiting for jobs: {', '.join(sorted(handlers))} (Ctrl+C to stop)")
    try:
        worker.serve()
    except KeyboardInterrupt:
        print("stopped")


if __name__ == "__main__":
    main()
