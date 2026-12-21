"""Submits a scenario to a multi-run controller, waits for its verdict and
exits with the verdict's code, like ``typhon controller submit --wait``.
Start the workers with the join token it prints.

    TYPHON_ADMIN_TOKEN=... python examples/submit_run.py plans/checkout.yaml plans/users.csv
"""

from __future__ import annotations

import os
import sys

from typhon_sdk.client import RunRequest, RunSummary, TyphonClient, phase_name, verdict_of


def main(files: list[str]) -> int:
    request = RunRequest.from_files(files).workers(2).team("checkout").register_timeout("2m")
    with TyphonClient(
        os.environ.get("TYPHON_CONTROLLER", "127.0.0.1:9090"), token=os.environ.get("TYPHON_ADMIN_TOKEN")
    ) as typhon:
        run = typhon.create_run(request)
        print(f"run {run.run_id}: start workers with --token {run.join_token}")

        def progress(s: RunSummary) -> None:
            print(f"{s.run_id} {phase_name(s.phase)} registered={s.registered_count}/{s.worker_count}", file=sys.stderr)

        done = typhon.with_token(run.operator_token).wait_for_run(run.run_id, on_update=progress)
    print(f"{done.run_id}: {verdict_of(done.exit_code)} (exit {done.exit_code})")
    return done.exit_code


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
