"""Post-process the generated protobuf modules (run by `make sdk-proto`).

protoc writes absolute imports (`from typhon.worker.v1 import ...`, `from
buf.validate import ...`) that only resolve when the generated tree is on
sys.path as top-level packages. Installed that way, the SDK would claim the
`typhon` and `buf` packages of whatever environment installs it (`typhon` is
an unrelated project on PyPI). This rewrites them under typhon_sdk._proto,
adds the package __init__ files, and drops the empty *_pb2_grpc.py modules
of proto files that declare no service.
"""

from __future__ import annotations

import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent / "src" / "typhon_sdk" / "_proto"
PREFIXES = ("typhon", "buf")
IMPORT = re.compile(r"^(\s*)from (" + "|".join(PREFIXES) + r")(\.[\w.]+) import ", re.MULTILINE)


def main() -> int:
    if not ROOT.is_dir():
        print(f"{ROOT} does not exist: run buf generate first", file=sys.stderr)
        return 1
    for path in sorted(ROOT.rglob("*_pb2_grpc.py")):
        text = path.read_text()
        if "def add_" not in text and "Stub(" not in text:
            path.unlink()
    for path in sorted(list(ROOT.rglob("*.py")) + list(ROOT.rglob("*.pyi"))):
        text = path.read_text()
        fixed = IMPORT.sub(lambda m: f"{m.group(1)}from typhon_sdk._proto.{m.group(2)}{m.group(3)} import ", text)
        if fixed != text:
            path.write_text(fixed)
    for directory in [ROOT, *sorted(p for p in ROOT.rglob("*") if p.is_dir())]:
        init = directory / "__init__.py"
        if not init.exists():
            init.write_text("")
    return 0


if __name__ == "__main__":
    sys.exit(main())
