// Package archtest holds no code: its test checks the dependency rules
// between Typhon's packages (docs/architecture.md, ADR-015) against the
// import graph that `go list` reports, so a forbidden edge fails
// `go test ./...` instead of waiting for a reviewer to notice it.
package archtest
