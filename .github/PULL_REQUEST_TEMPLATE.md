## What and why

<!-- What does this change, and what problem does it solve? Link the issue if there is one. -->

## How it was tested

<!-- Commands you ran (make test, a scenario against typhon mock-server, ...) and what you saw. -->

## Checklist

- [ ] Tests cover the change (a failing test first for a bug fix).
- [ ] `bash scripts/check.sh` passes locally.
- [ ] User-facing behaviour is documented (`docs/guide.md`, `--help`) and noted in `CHANGELOG.md` under Unreleased.
- [ ] A `.proto` change follows [contracts/README.md](../contracts/README.md) and the generated code is committed (`make proto`).
- [ ] A breaking `.proto` change (beta, before Typhon 1.0) has the `buf skip breaking` label, an upgrade note in `CHANGELOG.md` and, for the plan or adapter contract, an ADR.
