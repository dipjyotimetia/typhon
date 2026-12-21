"""Write a Typhon sidecar adapter (typhon.adapter.v1) for any protocol the
engine does not run itself.

Example::

    from typhon_sdk.adapter import AdapterBuilder, Outcome, encode_json, run

    echo = AdapterBuilder("echo")

    @echo.kind("echo")
    async def say(op, ctx):
        return Outcome(captures_json=encode_json({"echo": op.payload.decode()}))

    if __name__ == "__main__":
        run(echo.build())  # serves on the -socket path the engine passes
"""

from typhon_sdk._proto.typhon.adapter.v1.adapter_pb2 import (
    AdapterDescriptor,
    CaptureRule,
    InteractionShape,
    Operation,
    OperationKind,
    Outcome,
    OutcomeStatus,
    PrepareRequest,
    SessionOpen,
    ShutdownRequest,
    SubscribeRequest,
    ValidateRequest,
)
from typhon_sdk.adapter._builder import AdapterBuilder, KindHandler, Shape, encode_json
from typhon_sdk.adapter._exec import ExecLoop, materialize
from typhon_sdk.adapter._handler import (
    RESERVED_KIND,
    Adapter,
    OperationContext,
    OutcomeError,
    SessionError,
    SubscribeEvent,
)
from typhon_sdk.adapter._server import add_to_server, check_descriptor, run, serve, socket_from_args

__all__ = [
    "RESERVED_KIND",
    "Adapter",
    "AdapterBuilder",
    "AdapterDescriptor",
    "CaptureRule",
    "ExecLoop",
    "InteractionShape",
    "KindHandler",
    "Operation",
    "OperationContext",
    "OperationKind",
    "Outcome",
    "OutcomeError",
    "OutcomeStatus",
    "PrepareRequest",
    "SessionError",
    "SessionOpen",
    "Shape",
    "ShutdownRequest",
    "SubscribeEvent",
    "SubscribeRequest",
    "ValidateRequest",
    "add_to_server",
    "check_descriptor",
    "encode_json",
    "materialize",
    "run",
    "serve",
    "socket_from_args",
]
