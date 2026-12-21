# Contributing to Typhon

Thanks for helping. Bug reports, docs fixes, examples, adapters and code
are all welcome. If you are planning something large, open an issue or a
discussion first so we can agree on the shape before you write it.

## Set up

You need Go (the version in [go.mod](go.mod)) and nothing else.

```bash
git clone https://github.com/dipjyotimetia/typhon.git
cd typhon
go build -o ./typhon ./cmd/typhon
./typhon mock-server &              # a local system under test
./typhon init demo && cd demo
../typhon run scenario.yaml --html report.html
```

## Make a change

```bash
go test ./internal/compiler/ -run TestNames   # one package, one test
make test                                    # everything
make lint                                    # go vet; CI also runs gofmt and staticcheck
bash scripts/check.sh                        # build, gofmt, vet, go fix, staticcheck, tests
```

`scripts/check.sh` is what CI's `check` job runs and what a change must pass
before it is done. Slower checks (race detector, govulncheck, buf breaking,
accuracy harness, image build) run in CI only. Run the race tests with
`make test-race`, not `go test -race ./...`: it runs the scheduler lag test
alone first, because that test has a 2 ms budget.

- Add a test with the change; for a bug, a test that fails before the fix.
- Keep a pull request to one topic. Small PRs get reviewed faster.
- Update [docs/guide.md](docs/guide.md) and the `--help` text when you
  change behaviour users see, and add a line to [CHANGELOG.md](CHANGELOG.md)
  under *Unreleased*.
- Write commit messages as plain sentences that say what changed and why.

## Releasing

Maintainers cut a release from `main`:

1. In CHANGELOG.md, rename `## Unreleased` to `## [X.Y.Z] - YYYY-MM-DD`
   and add a new empty `## Unreleased` above it. Merge that.
2. Tag the merge commit and push the tag: `git tag -s vX.Y.Z && git push
   origin vX.Y.Z`. A tag with a hyphen (`v0.3.0-rc.1`) is a pre-release
   and does not move the image's `latest`.
3. The Release workflow tests the tag, checks the CHANGELOG section and
   the GoReleaser config, pushes and signs the image, then publishes the
   archives, packages, SBOMs and signed checksums with the CHANGELOG
   section as the notes, and finally installs the release with
   `scripts/install.sh` and `go install` on Linux and macOS.

The Homebrew cask and Scoop manifest are pushed to
`dipjyotimetia/homebrew-tap` and `dipjyotimetia/scoop-bucket` when the
repository secret `TAP_GITHUB_TOKEN` (a token that can write to both) is
set; without it those two steps are skipped. Try the release config
locally with `goreleaser release --snapshot --clean --skip=sign,sbom`;
CI runs the same on every pull request.

## Where things are

| You want to change | Look in |
| --- | --- |
| The scenario YAML | `internal/compiler` (and `contracts/schemas/scenario.schema.json`) |
| How a run executes and is judged | `internal/engine/run`, `internal/engine/verdict` |
| A built-in protocol | `internal/adapters/<name>` |
| Reports and the summary | `internal/engine/report`, `internal/engine/summary` |
| Distributed runs | `internal/controller`, `internal/provisioner` |
| The CLI | `internal/cli` |

[docs/architecture.md](docs/architecture.md) explains how these fit
together.

## Working with Claude Code

[CLAUDE.md](CLAUDE.md) holds the project rules that are not visible in the
code. `.claude/settings.json` denies destructive git commands and merges, and
in cloud sessions a Stop hook keeps Claude working until `scripts/check.sh`
passes. The `verify` skill (`.claude/skills/verify/`) runs Typhon against the
mock server the way a user would. [REVIEW.md](REVIEW.md) says what a review
should treat as important. Put personal overrides in
`.claude/settings.local.json`, which git ignores.

## Adapters

A new protocol does not need to live in this repository. Write a sidecar
in any language against [the adapter contract](proto/typhon/adapter/v1/adapter.proto);
in Go, [`pkg/adaptersdk`](pkg/adaptersdk/doc.go) does the plumbing and
[`pkg/adapterkit`](pkg/adapterkit/kit.go) checks conformance. Adapters with
heavy dependencies that ship with Typhon live under [extensions/](extensions/).
`extensions/sql-adapter` is its own Go module, so `go test ./...` at the root
does not cover it: run its tests from that folder. The other extensions
(`pubsub`, `temporal`, `sidecar`) are part of the root module. See
[docs/adapters.md](docs/adapters.md).

## Protobuf contracts

`proto/typhon/<name>/v1/` holds the wire contracts, with the generated Go
code under `gen/go/`. Read [contracts/README.md](contracts/README.md) before
you edit a `.proto` file: comment every element, follow its naming
conventions, and run `make proto` to regenerate the Go code (and
`make proto-python` when `adapter.proto` changed). CI checks lint,
formatting, breaking changes and stale generated code. The contracts are
beta until Typhon 1.0: a breaking change needs the `buf skip breaking`
label on the pull request and an upgrade note in CHANGELOG.md. A change to
the plan or adapter contract also needs an [ADR](docs/adr/).

## Clean room

Do not copy code from other load testing tools, and do not read the source
of AGPL or source-available ones (such as k6) while working on Typhon
([ADR-020](docs/adr/ADR-020.md)). Comparing behaviour through their
published binaries is fine.

## Conduct and security

Follow the [code of conduct](CODE_OF_CONDUCT.md). Report security problems
privately as described in [SECURITY.md](SECURITY.md).
