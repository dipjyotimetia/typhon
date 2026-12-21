"""The generated protobuf modules of every Typhon v1 contract.

Example::

    from typhon_sdk.proto import adapter_pb2, run_admin_pb2

    op = adapter_pb2.Operation(op_id=1, kind="get")
"""

from typhon_sdk._proto.typhon.adapter.v1 import adapter_pb2, adapter_pb2_grpc
from typhon_sdk._proto.typhon.evidence.v1 import evidence_pb2
from typhon_sdk._proto.typhon.plan.v1 import plan_pb2
from typhon_sdk._proto.typhon.worker.v1 import (
    run_admin_pb2,
    run_admin_pb2_grpc,
    run_status_pb2,
    worker_control_pb2,
    worker_control_pb2_grpc,
)

__all__ = [
    "adapter_pb2",
    "adapter_pb2_grpc",
    "evidence_pb2",
    "plan_pb2",
    "run_admin_pb2",
    "run_admin_pb2_grpc",
    "run_status_pb2",
    "worker_control_pb2",
    "worker_control_pb2_grpc",
]
