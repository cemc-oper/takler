"""Recover a lost terminal report from an independent delivery receipt."""

import argparse
from contextlib import nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory

import takler as tk


def run(root, empty):
    journal = root / "owner"
    journal.mkdir(mode=0o700)
    delivered = root / "delivered"
    template = tk.Shell(
        type_id="demo.publish",
        script="""#!/bin/sh
set -euC
printf '%s\\n' "$TAKLER_ATTEMPT_ID" > "$DELIVERED"
""",
        environment={"DELIVERED": str(delivered)},
        job_cmd='"$TAKLER_JOB" && exit 42',
    )

    with tk.Server(journal=journal) as service:
        service.register(template)
        flow = tk.Flow("forecast").limit("jobs", 1)
        flow.shell("publish", template).needs("jobs")
        with service.connect() if empty else nullcontext(service) as api:
            job = api.begin(api.load(flow))
            if job.wait(10).state != "uncertain":
                raise RuntimeError("expected a lost terminal report")
            api.halt()
        service.park()

    with tk.Server(journal=journal, recover=True) as service:
        service.register(template)
        recovery = service.recovery
        (item,) = recovery.inspect()["items"]
        if delivered.read_text().splitlines() != [item["target"]["attempt_id"]]:
            service.park()
            raise RuntimeError("unverified delivery")
        recovery.resolve(
            item,
            operation="review-1",
            evidence=delivered.name,
            result={"published": True},
        )
        if not recovery.operation("review-1")["completed"]:
            raise RuntimeError("unexpected result")
        recovery.confirm(recovery.inspect(), operation="confirm-1")
        service.finish_recovery(confirmation="confirm-1")
        service.restart()
        result = service.attach(job.handle).wait(5)
        result.raise_for_status()
        print(result.outputs["/forecast/publish"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--empty", action="store_true")
    args = parser.parse_args()
    with TemporaryDirectory() as directory:
        run(Path(directory), args.empty)
