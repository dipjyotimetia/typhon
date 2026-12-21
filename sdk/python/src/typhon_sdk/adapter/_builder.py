"""Building an adapter from one function per operation kind."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Literal, TypeVar, overload

from typhon_sdk._proto.typhon.adapter.v1 import adapter_pb2 as pb
from typhon_sdk.adapter._exec import maybe_await
from typhon_sdk.adapter._handler import RESERVED_KIND, Adapter, OperationContext, OutcomeError, SubscribeEvent

Shape = Literal["call", "send", "subscribe", "stream"]

_SHAPES: dict[str, pb.InteractionShape] = {
    "call": pb.INTERACTION_SHAPE_CALL,
    "send": pb.INTERACTION_SHAPE_SEND,
    "subscribe": pb.INTERACTION_SHAPE_SUBSCRIBE,
    "stream": pb.INTERACTION_SHAPE_STREAM,
}

KindHandler = Callable[[pb.Operation, OperationContext], "Awaitable[pb.Outcome | None] | pb.Outcome | None"]
F = TypeVar("F", bound=KindHandler)


@dataclass
class _Kind:
    name: str
    shape: pb.InteractionShape
    schema: str
    run: KindHandler | None


class AdapterBuilder:
    """Builds an :class:`Adapter` from one function per operation kind.
    Operations of a kind the adapter does not offer are answered REJECTED
    with error class ``unknown_kind``.

    Example::

        kv = AdapterBuilder("kv")

        @kv.kind("get")
        async def get(op, ctx):
            value = await store.get(ctx.json()["key"])
            return Outcome(captures_json=encode_json({"value": value}))

        @kv.prepare
        async def prepare(request):
            await store.connect(request.config["url"], request.secrets["password"])

        run(kv.build())
    """

    def __init__(self, name: str) -> None:
        if not name:
            raise ValueError("an adapter needs a name")
        self._name = name
        self._kinds: dict[str, _Kind] = {}
        self._prepare: Callable[[pb.PrepareRequest], Any] | None = None
        self._shutdown: Callable[[pb.ShutdownRequest], Any] | None = None
        self._open: Callable[[pb.SessionOpen], Any] | None = None
        self._close: Callable[[str], Any] | None = None
        self._subscribe: Callable[[pb.SubscribeRequest], AsyncIterator[SubscribeEvent]] | None = None
        self._contract = ""

    @overload
    def kind(
        self, name: str, fn: KindHandler, *, shape: Shape = "call", schema: dict[str, Any] | str | None = None
    ) -> AdapterBuilder: ...

    @overload
    def kind(
        self, name: str, fn: None = None, *, shape: Shape = "call", schema: dict[str, Any] | str | None = None
    ) -> Callable[[F], F]: ...

    def kind(
        self,
        name: str,
        fn: KindHandler | None = None,
        *,
        shape: Shape = "call",
        schema: dict[str, Any] | str | None = None,
    ) -> AdapterBuilder | Callable[[F], F]:
        """Adds an operation kind. With ``fn``, returns the builder (for
        chaining); without it, returns a decorator that sets the kind's
        function. A subscribe kind served by :meth:`subscribe` needs none."""
        if not name or name == RESERVED_KIND:
            raise ValueError(f"kind {name!r} is not allowed")
        if name in self._kinds:
            raise ValueError(f"kind {name!r} is already defined")
        if shape not in _SHAPES:
            raise ValueError(f"shape {shape!r} must be one of {sorted(_SHAPES)}")
        text = "" if schema is None else schema if isinstance(schema, str) else json.dumps(schema)
        entry = _Kind(name, _SHAPES[shape], text, fn)
        self._kinds[name] = entry
        if fn is not None:
            return self

        def decorate(f: F) -> F:
            entry.run = f
            return f

        return decorate

    def prepare(self, fn: Callable[[pb.PrepareRequest], Any]) -> Callable[[pb.PrepareRequest], Any]:
        """Sets the one-time setup (usable as a decorator); raise to refuse the configuration."""
        self._prepare = fn
        return fn

    def shutdown(self, fn: Callable[[pb.ShutdownRequest], Any]) -> Callable[[pb.ShutdownRequest], Any]:
        """Sets the teardown (usable as a decorator)."""
        self._shutdown = fn
        return fn

    def open_session(self, fn: Callable[[pb.SessionOpen], Any]) -> Callable[[pb.SessionOpen], Any]:
        """Sets the session open function (usable as a decorator)."""
        self._open = fn
        return fn

    def close_session(self, fn: Callable[[str], Any]) -> Callable[[str], Any]:
        """Sets the session close function (usable as a decorator)."""
        self._close = fn
        return fn

    def subscribe(
        self, fn: Callable[[pb.SubscribeRequest], AsyncIterator[SubscribeEvent]]
    ) -> Callable[[pb.SubscribeRequest], AsyncIterator[SubscribeEvent]]:
        """Sets the Subscribe stream, an async generator (usable as a decorator)."""
        self._subscribe = fn
        return fn

    def contract(self, version: str) -> AdapterBuilder:
        """Reports another 1.x contract version than this SDK's."""
        self._contract = version
        return self

    def build(self) -> Adapter:
        """Returns the adapter. Raises when no kind was added or a call kind has no function."""
        if not self._kinds:
            raise ValueError(f"adapter {self._name} has no kinds")
        for k in self._kinds.values():
            if k.run is None and k.shape != pb.INTERACTION_SHAPE_SUBSCRIBE:
                raise ValueError(f"kind {k.name!r} has no function")
        return _Built(self)


class _Built(Adapter):
    def __init__(self, b: AdapterBuilder) -> None:
        self._b = b
        self._kinds = dict(b._kinds)
        self._descriptor = pb.AdapterDescriptor(
            name=b._name,
            contract_version=b._contract,
            kinds=[
                pb.OperationKind(name=k.name, interaction_shape=k.shape, json_schema=k.schema)
                for k in self._kinds.values()
            ],
        )

    def describe(self) -> pb.AdapterDescriptor:
        return self._descriptor

    async def prepare(self, request: pb.PrepareRequest) -> None:
        if self._b._prepare is not None:
            await maybe_await(self._b._prepare(request))

    def _typhon_route(self, operation: pb.Operation) -> Callable[[pb.Operation, OperationContext], Any]:
        # The SDK's exec loop calls this to run each kind's own function, so
        # a plain-def kind runs on a worker thread.
        kind = self._kinds.get(operation.kind)
        if kind is None or kind.run is None:
            return self.execute
        fn: Callable[[pb.Operation, OperationContext], Any] = kind.run
        return fn

    async def execute(self, operation: pb.Operation, context: OperationContext) -> pb.Outcome | None:
        kind = self._kinds.get(operation.kind)
        if kind is None or kind.run is None:
            raise OutcomeError(
                f"adapter {self._b._name} has no kind {operation.kind!r}",
                status=pb.OUTCOME_STATUS_REJECTED,
                error_class="unknown_kind",
            )
        result: pb.Outcome | None = await maybe_await(kind.run(operation, context))
        return result

    async def open_session(self, open: pb.SessionOpen) -> None:
        if self._b._open is not None:
            await maybe_await(self._b._open(open))

    async def close_session(self, session_key: str) -> None:
        if self._b._close is not None:
            await maybe_await(self._b._close(session_key))

    def subscribe(self, request: pb.SubscribeRequest) -> AsyncIterator[SubscribeEvent]:
        if self._b._subscribe is None:
            raise NotImplementedError
        return self._b._subscribe(request)

    async def shutdown(self, request: pb.ShutdownRequest) -> None:
        if self._b._shutdown is not None:
            await maybe_await(self._b._shutdown(request))


def encode_json(value: Any) -> bytes:
    """Encodes a value as compact JSON bytes, for Outcome.captures_json."""
    return json.dumps(value, separators=(",", ":")).encode()
