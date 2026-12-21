package cli

import (
	"encoding/json"
	"fmt"
	"runtime"
	"runtime/debug"
	"strings"

	"github.com/spf13/cobra"
	"golang.org/x/mod/module"
	"golang.org/x/mod/semver"
)

// Version, Commit and Date are set by the release build with -ldflags -X.
// A build without them (go install, go build in a clone) falls back to what
// the Go toolchain recorded in the binary: the module version for
// go install pkg@version, and the VCS revision and time for a build in a
// git checkout.
var (
	Version = "dev"
	Commit  = ""
	Date    = ""
)

// shortCommitLen is how many hex digits of a commit hash the version shows,
// the same length GoReleaser's ShortCommit and git's default abbreviation
// use, so every install path names a commit the same way.
const shortCommitLen = 7

// buildInfo is what `typhon version` reports about this binary.
type buildInfo struct {
	Version   string `json:"version"`
	Commit    string `json:"commit,omitempty"`
	Date      string `json:"date,omitempty"`
	Modified  bool   `json:"modified,omitempty"`
	GoVersion string `json:"go_version"`
	Platform  string `json:"platform"`
}

// readBuildInfo is debug.ReadBuildInfo, replaceable in tests.
var readBuildInfo = debug.ReadBuildInfo

// currentBuild collects the version of this binary from the ldflags and,
// for what they leave empty, from the toolchain's build info.
func currentBuild() buildInfo {
	b := buildInfo{
		Version:   Version,
		Commit:    Commit,
		Date:      Date,
		GoVersion: runtime.Version(),
		Platform:  runtime.GOOS + "/" + runtime.GOARCH,
	}
	if bi, ok := readBuildInfo(); ok {
		if b.Version == "dev" && bi.Main.Version != "" && bi.Main.Version != "(devel)" {
			b.Version = bi.Main.Version
		}
		for _, s := range bi.Settings {
			switch s.Key {
			case "vcs.revision":
				if b.Commit == "" {
					b.Commit = s.Value
				}
			case "vcs.time":
				if b.Date == "" {
					b.Date = s.Value
				}
			case "vcs.modified":
				// Only trust the flag for a revision the toolchain stamped,
				// not for one a release build passed in.
				if Commit == "" {
					b.Modified = s.Value == "true"
				}
			}
		}
	}
	b.Version = normalizeVersion(b.Version)
	if len(b.Commit) > shortCommitLen {
		b.Commit = b.Commit[:shortCommitLen]
	}
	return b
}

// normalizeVersion drops the leading "v" of a semantic version, so a
// release archive (GoReleaser passes 0.2.0), the container image (built
// from the tag v0.2.0) and go install (module version v0.2.0) all report
// 0.2.0.
func normalizeVersion(v string) string {
	if len(v) > 1 && v[0] == 'v' && v[1] >= '0' && v[1] <= '9' {
		return v[1:]
	}
	return v
}

func version() string { return currentBuild().Version }

// isRelease reports whether v names a tagged release: a valid semantic
// version in full (a pre-release such as 0.2.0-rc.1 counts) that is not a Go
// pseudo-version, a GoReleaser snapshot or a version with build metadata.
// A binary built from a release tag has the same code whichever way it was
// installed, so its commit need not be compared. A build given a release
// version by ldflags (-X ...Version=0.2.0, or the image's VERSION build
// argument) counts as that release whatever its commit.
func isRelease(v string) bool {
	sv := "v" + v
	// Canonical also rejects shorthand such as 0.2 and build metadata.
	return semver.Canonical(sv) == sv &&
		!module.IsPseudoVersion(sv) &&
		!strings.Contains(semver.Prerelease(sv), "SNAPSHOT")
}

// engineVersion names this build for the controller's fleet check, so
// workers from different builds cannot share one run, and for the merged
// evidence. A release is named by its version alone, so a worker from the
// container image and a controller from a release archive or go install
// of the same tag agree. Any other build is also named by its commit, and
// "dirty" when the checkout had local changes, unless the version already
// says so (Go stamps a build in a clone as a pseudo-version such as
// 0.0.0-20261221041630-cbac1eea47f2+dirty).
func engineVersion() string {
	b := currentBuild()
	v := b.Version
	if isRelease(v) || b.Commit == "" {
		return v
	}
	// A dirty build at a tag is stamped 0.2.0+dirty, without the commit.
	base := strings.TrimSuffix(v, "+dirty")
	if strings.Contains(base, b.Commit) {
		return v
	}
	base += "+" + b.Commit
	if b.Modified {
		base += ".dirty"
	}
	return base
}

func newVersion() *cobra.Command {
	var asJSON, short bool
	c := &cobra.Command{
		Use:   "version",
		Short: "Print the Typhon version",
		Long: `Print the Typhon version, the commit and commit date it was built from,
the Go version and the platform.

A release binary, the container image and go install of the same tag all
report the same version, without a leading "v". A build from a git
checkout reports the commit it was built from.`,
		Example: `  typhon version
  typhon version --short
  typhon version --json`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if asJSON && short {
				return &ExitError{Code: 3, Err: fmt.Errorf("version: --json and --short cannot be used together")}
			}
			b := currentBuild()
			w := cmd.OutOrStdout()
			switch {
			case asJSON:
				enc := json.NewEncoder(w)
				enc.SetIndent("", "  ")
				return enc.Encode(b)
			case short:
				_, err := fmt.Fprintln(w, b.Version)
				return err
			}
			fmt.Fprintf(w, "typhon %s", b.Version)
			if b.Commit != "" {
				commit := b.Commit
				if b.Modified {
					commit += ", modified"
				}
				fmt.Fprintf(w, " (%s", commit)
				if b.Date != "" {
					fmt.Fprintf(w, ", %s", b.Date)
				}
				fmt.Fprint(w, ")")
			}
			_, err := fmt.Fprintf(w, " %s %s\n", b.Platform, b.GoVersion)
			return err
		},
	}
	c.Flags().BoolVar(&asJSON, "json", false, "print the version, commit, date, Go version and platform as JSON")
	c.Flags().BoolVar(&short, "short", false, "print only the version number")
	return c
}
