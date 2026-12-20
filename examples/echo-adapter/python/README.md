# Python echo adapter

Second-language reference implementation of `typhon.adapter.v1.AdapterService`
([proto/typhon/adapter/v1/adapter.proto](../../../proto/typhon/adapter/v1/adapter.proto),
contract 1.x).

## Generate stubs

From the repository root (needs network access to the Buf Schema Registry):

```bash
make proto-python
```

This runs `buf generate --template buf.gen.python.yaml` with pinned remote plugins.
The generated modules (`gen/typhon/adapter/v1`) import each other as
`typhon.adapter.v1`, so `gen`
must be on `PYTHONPATH` when the server runs. The stubs need protobuf 7.36.2
or later at run time (`requirements.txt`).

## Run

```bash
cd examples/echo-adapter/python
pip install -r requirements.txt
PYTHONPATH=gen python echo_server.py --socket /tmp/typhon-echo-python.sock
```

Monotonic timestamps use `time.perf_counter()` from a process-local origin (same approximation as the Go adapter).