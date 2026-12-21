"""Drive runs on a Typhon multi-run controller (``typhon controller serve``).

Example::

    from typhon_sdk.client import RunRequest, TyphonClient, verdict_of

    with TyphonClient("127.0.0.1:9090", token=admin_token) as typhon:
        run = typhon.create_run(RunRequest.from_files(["plans/checkout.yaml"]).workers(2))
        done = typhon.with_token(run.operator_token).wait_for_run(run.run_id)
        print(verdict_of(done.exit_code))
"""

from typhon_sdk._proto.typhon.worker.v1.run_admin_pb2 import CreateRunRequest, CreateRunResponse, RunSummary
from typhon_sdk._proto.typhon.worker.v1.run_status_pb2 import RunPhase, RunStatus
from typhon_sdk.client._client import (
    TLS,
    AsyncTyphonClient,
    RunEndedError,
    TyphonClient,
    Verdict,
    controller_target,
    phase_name,
    verdict_of,
)
from typhon_sdk.client._duration import duration_nanos, to_duration
from typhon_sdk.client._request import RunRequest, check_plan_path

__all__ = [
    "TLS",
    "AsyncTyphonClient",
    "CreateRunRequest",
    "CreateRunResponse",
    "RunEndedError",
    "RunPhase",
    "RunRequest",
    "RunStatus",
    "RunSummary",
    "TyphonClient",
    "Verdict",
    "check_plan_path",
    "controller_target",
    "duration_nanos",
    "phase_name",
    "to_duration",
    "verdict_of",
]
