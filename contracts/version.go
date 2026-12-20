// Package contracts carries the version shared by the Typhon wire
// contracts under this directory (adapter, plan, evidence, worker).
package contracts

import (
	_ "embed"
	"strings"
)

//go:embed VERSION
var version string

// Version is contracts/VERSION: the contract_version an adapter reports
// from Describe and a plan carries in its header.
var Version = strings.TrimSpace(version)

// SameMajor reports whether v, a contract_version such as an adapter's
// Describe reports, has the same major version as Version. An empty v
// does not.
func SameMajor(v string) bool {
	major, _, _ := strings.Cut(v, ".")
	want, _, _ := strings.Cut(Version, ".")
	return v != "" && major == want
}
