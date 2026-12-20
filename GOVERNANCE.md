# Governance

## License

Typhon is distributed under the **Apache License, Version 2.0**. See
[LICENSE](LICENSE). Contributions are accepted under the same license.

## Maintainers

Typhon is maintained by [@dipjyotimetia](https://github.com/dipjyotimetia).
Maintainers review and merge pull requests, cut releases and decide on
the roadmap in public issues and discussions. Regular contributors who
want to help maintain the project can ask in a discussion.

## Decisions

Most changes are decided in their pull request. Changes to the public
contracts (the plan and adapter protobuf packages, the canonical JSON rules
and [contracts/TIMING.md](contracts/TIMING.md)) are recorded first as an
[architecture decision record](docs/adr/), which states the context, the
decision, the rejected alternatives and the consequences. The text of an
accepted ADR is not rewritten. It changes only by a dated amendment note
that adds to it (*Amended YYYY-MM-DD:*, optionally with a reason in
parentheses before the colon, or *Note YYYY-MM-DD:*), or by a new ADR that
supersedes it. Amendments written before this rule in other forms, such as
ADR-027's undated slice 6 addendum, stand as history. The [ADR index](docs/adr/README.md) lists every ADR
with its status.

What is stable and what may change is in [STABILITY.md](STABILITY.md).

## Adapters outside core

Built-in adapters are maintained in this repository. Third-party sidecar
adapters belong to their authors. An adapter is listed in the documentation
once it implements `typhon.adapter.v1`
([proto/typhon/adapter/v1](proto/typhon/adapter/v1/adapter.proto)) and passes the adapter
conformance suite (`make conformance`).

## Design history

[docs/specs](docs/specs/INDEX.md) holds the specifications Typhon was
first built from. They are a record of the design, not a process
contributors must follow.

## Security reports

See [SECURITY.md](SECURITY.md).
