# refserver proto

The reference server's gRPC echo contract, `typhon.refserver.v1.EchoService`
(method path `/typhon.refserver.v1.EchoService/Echo`), lives with the other
contracts in
[`proto/typhon/refserver/v1/echo.proto`](../proto/typhon/refserver/v1/echo.proto).
Its generated Go package is `gen/go/typhon/refserver/v1` (`refserverv1`);
`internal/refserver` and `internal/mockserver` import it.

- The binary is [`cmd/refserver`](../cmd/refserver/README.md).
- The server code is `internal/refserver`.
