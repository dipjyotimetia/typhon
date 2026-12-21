"""The echo adapter, the reference sidecar the conformance host certifies,
written with typhon-sdk. Kind "echo" answers OK with the payload in its
captures, base64-encoded; the payload "slow" takes a second unless the host
cancels it first.

    python examples/echo_adapter.py -socket /tmp/echo.sock

A plan uses it as::

    adapters:
      echo:
        sidecar: {socket: /tmp/echo.sock}
        kinds: [echo]
"""

from __future__ import annotations

import asyncio
import base64

from typhon_sdk.adapter import AdapterBuilder, Operation, OperationContext, Outcome, encode_json, run

echo = AdapterBuilder("typhon-echo-python")


@echo.kind("echo", schema={"type": "object"})
async def say(op: Operation, ctx: OperationContext) -> Outcome:
    if op.payload == b"slow":
        await asyncio.sleep(1)
    return Outcome(
        captures_json=encode_json({"echo": base64.b64encode(op.payload).decode()}),
        bytes_sent=len(op.payload),
        bytes_received=len(op.payload),
    )


if __name__ == "__main__":
    run(echo.build())
