#!/usr/bin/env python3
"""Typhon echo adapter (typhon.adapter.v1) over Unix domain socket."""

from __future__ import annotations

import argparse
import base64
import json
import os
import queue
import threading
import time
from concurrent import futures
from typing import Iterator

import grpc

from gen.typhon.adapter.v1 import adapter_pb2 as pb
from gen.typhon.adapter.v1 import adapter_pb2_grpc as pb_grpc

CONTRACT_VERSION = "1.0.0"
_STATS_INTERVAL_SEC = 1.0
_ORIGIN = time.perf_counter()


def local_clock_nano() -> int:
    """Process-local monotonic nanoseconds; the host rebases outcome times
    onto its own clock."""
    return int((time.perf_counter() - _ORIGIN) * 1_000_000_000)


def _cancel_matches(c: pb.Cancel, op_id: int) -> bool:
    """Whether a Cancel targets op_id: target op_id names one operation,
    target up_to_op_id every operation at or below it."""
    which = c.WhichOneof("target")
    if which == "op_id":
        return c.op_id != 0 and op_id == c.op_id
    if which == "up_to_op_id":
        return c.up_to_op_id != 0 and op_id <= c.up_to_op_id
    return False


class EchoAdapter(pb_grpc.AdapterServiceServicer):
    def Describe(self, request: pb.DescribeRequest, context: grpc.ServicerContext) -> pb.DescribeResponse:
        return pb.DescribeResponse(
            adapter=pb.AdapterDescriptor(
                name="typhon-echo-python",
                contract_version=CONTRACT_VERSION,
                session_model=pb.SESSION_MODEL_NONE,
                kinds=[
                    pb.OperationKind(
                        name="echo",
                        interaction_shape=pb.INTERACTION_SHAPE_CALL,
                        json_schema='{"type":"object"}',
                    )
                ],
            )
        )

    def Validate(self, request: pb.ValidateRequest, context: grpc.ServicerContext) -> pb.ValidateResponse:
        for k in request.kinds:
            if k.name == "step":
                return pb.ValidateResponse(problems=["reserved kind step"])
        return pb.ValidateResponse()

    def Prepare(self, request: pb.PrepareRequest, context: grpc.ServicerContext) -> pb.PrepareResponse:
        if not request.config:
            # A refused configuration is a FAILED_PRECONDITION status.
            context.abort(grpc.StatusCode.FAILED_PRECONDITION, "config required")
        return pb.PrepareResponse()

    def ManageSessions(
        self,
        request_iterator: Iterator[pb.ManageSessionsRequest],
        context: grpc.ServicerContext,
    ) -> Iterator[pb.ManageSessionsResponse]:
        for cmd in request_iterator:
            which = cmd.WhichOneof("command")
            if which == "open":
                yield pb.ManageSessionsResponse(ready=pb.SessionReady(session_key=cmd.open.session_key))
            elif which == "ping":
                yield pb.ManageSessionsResponse(
                    pong=pb.SessionPong(ping_send_time_unix_nano=cmd.ping.send_time_unix_nano)
                )
            elif which == "close":
                return

    def Execute(
        self,
        request_iterator: Iterator[pb.ExecuteRequest],
        context: grpc.ServicerContext,
    ) -> Iterator[pb.ExecuteResponse]:
        credits = 0
        pending: list[pb.Operation] = []
        active: dict[int, threading.Event] = {}
        lock = threading.Lock()
        stop = threading.Event()
        errors = 0
        out_q: queue.SimpleQueue[pb.ExecuteResponse] = queue.SimpleQueue()

        def stats_frame() -> pb.ExecuteResponse:
            with lock:
                return pb.ExecuteResponse(
                    stats=pb.AdapterStats(
                        queue_depth=len(pending),
                        in_flight=len(active),
                        errors=errors,
                    )
                )

        def dispatch_pending() -> None:
            nonlocal credits
            while True:
                with lock:
                    if credits == 0 or not pending:
                        op = None
                    else:
                        credits -= 1
                        op = pending.pop(0)
                        cancel_evt = threading.Event()
                        active[op.op_id] = cancel_evt
                if op is None:
                    if stop.is_set():
                        return
                    time.sleep(0.002)
                    continue

                dispatched = local_clock_nano()
                status = pb.OUTCOME_STATUS_OK
                first = local_clock_nano()
                completed = local_clock_nano()
                captures = b""
                if op.kind != "echo":
                    status = pb.OUTCOME_STATUS_REJECTED
                else:
                    if op.payload == b"slow" and cancel_evt.wait(0.2):
                        status = pb.OUTCOME_STATUS_CANCELLED
                    elif cancel_evt.is_set():
                        status = pb.OUTCOME_STATUS_CANCELLED
                    else:
                        captures = json.dumps(
                            {"echo": base64.b64encode(op.payload).decode("ascii")}
                        ).encode("utf-8")
                        completed = local_clock_nano()
                out_q.put(
                    pb.ExecuteResponse(
                        outcome=pb.Outcome(
                            op_id=op.op_id,
                            status=status,
                            captures_json=captures,
                            dispatch_time_unix_nano=dispatched,
                            first_byte_time_unix_nano=first,
                            complete_time_unix_nano=completed,
                        )
                    )
                )
                with lock:
                    active.pop(op.op_id, None)

        def recv_loop() -> None:
            nonlocal credits
            try:
                for frame in request_iterator:
                    which = frame.WhichOneof("frame")
                    if which == "credit":
                        with lock:
                            credits += frame.credit.window_ops
                    elif which == "cancel":
                        with lock:
                            for op_id, evt in list(active.items()):
                                if _cancel_matches(frame.cancel, op_id):
                                    evt.set()
                    elif which == "operation":
                        with lock:
                            pending.append(frame.operation)
            finally:
                stop.set()

        def stats_loop() -> None:
            while not stop.wait(_STATS_INTERVAL_SEC):
                out_q.put(stats_frame())

        threading.Thread(target=recv_loop, daemon=True).start()
        threading.Thread(target=dispatch_pending, daemon=True).start()
        threading.Thread(target=stats_loop, daemon=True).start()

        while not (stop.is_set() and out_q.empty()):
            try:
                yield out_q.get(timeout=0.1)
            except queue.Empty:
                continue

    def Subscribe(self, request: pb.SubscribeRequest, context: grpc.ServicerContext):
        return iter(())

    def Shutdown(self, request: pb.ShutdownRequest, context: grpc.ServicerContext) -> pb.ShutdownResponse:
        return pb.ShutdownResponse()


def serve(socket_path: str) -> None:
    try:
        os.unlink(socket_path)
    except FileNotFoundError:
        pass
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=8))
    pb_grpc.add_AdapterServiceServicer_to_server(EchoAdapter(), server)
    server.add_insecure_port(f"unix://{socket_path}")
    server.start()
    server.wait_for_termination()


def main() -> None:
    parser = argparse.ArgumentParser(description="Typhon Python echo adapter")
    parser.add_argument("--socket", default="/tmp/typhon-echo-python.sock")
    args = parser.parse_args()
    serve(args.socket)


if __name__ == "__main__":
    main()