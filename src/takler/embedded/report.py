"""Report one job event from a shell script with python -m takler.embedded.report."""

from argparse import ArgumentParser

from .shell import child


def main():
    parser = ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("init").add_argument("task_id", nargs="?")
    commands.add_parser("complete")
    commands.add_parser("abort").add_argument("reason")
    event = commands.add_parser("event")
    event.add_argument("name")
    event.add_argument("--clear", action="store_true")
    meter = commands.add_parser("meter")
    meter.add_argument("name")
    meter.add_argument("value", type=int)
    args = parser.parse_args()
    job = child()
    if args.command == "init":
        job.init(args.task_id)
    elif args.command == "complete":
        job.complete()
    elif args.command == "abort":
        job.abort(args.reason)
    elif args.command == "event":
        job.event(args.name, not args.clear)
    else:
        job.meter(args.name, args.value)


if __name__ == "__main__":
    main()
