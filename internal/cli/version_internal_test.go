package cli

import (
	"bytes"
	"encoding/json"
	"runtime/debug"
	"strings"
	"testing"
)

// setBuild sets the ldflags variables and the toolchain build info for one
// test and restores them after it.
func setBuild(t *testing.T, version, commit, date string, bi *debug.BuildInfo) {
	t.Helper()
	oldV, oldC, oldD, oldRead := Version, Commit, Date, readBuildInfo
	t.Cleanup(func() { Version, Commit, Date, readBuildInfo = oldV, oldC, oldD, oldRead })
	Version, Commit, Date = version, commit, date
	readBuildInfo = func() (*debug.BuildInfo, bool) { return bi, bi != nil }
}

func vcs(rev, time, modified string) *debug.BuildInfo {
	return &debug.BuildInfo{
		Main: debug.Module{Version: "(devel)"},
		Settings: []debug.BuildSetting{
			{Key: "vcs.revision", Value: rev},
			{Key: "vcs.time", Value: time},
			{Key: "vcs.modified", Value: modified},
		},
	}
}

// The same release must name itself the same way however it was installed,
// or the controller's fleet check rejects workers from another install path.
func TestEngineVersionSameAcrossInstallPaths(t *testing.T) {
	const fullRev = "abc1234def5678abc1234def5678abc1234def56"
	tests := []struct {
		name           string
		version        string
		commit, date   string
		bi             *debug.BuildInfo
		wantVersion    string
		wantEngine     string
		wantCommit     string
		wantModified   bool
		wantDatePrefix string
	}{
		{
			name: "release archive", version: "0.2.0", commit: "abc1234", date: "2026-12-21T10:00:00Z",
			bi:          &debug.BuildInfo{Main: debug.Module{Version: "v0.2.0"}},
			wantVersion: "0.2.0", wantEngine: "0.2.0", wantCommit: "abc1234", wantDatePrefix: "2026-12-21",
		},
		{
			name: "container image", version: "v0.2.0", commit: "abc1234", date: "2026-12-21T10:00:00Z",
			bi:          &debug.BuildInfo{Main: debug.Module{Version: "(devel)"}},
			wantVersion: "0.2.0", wantEngine: "0.2.0", wantCommit: "abc1234", wantDatePrefix: "2026-12-21",
		},
		{
			name: "go install", version: "dev",
			bi:          &debug.BuildInfo{Main: debug.Module{Version: "v0.2.0"}},
			wantVersion: "0.2.0", wantEngine: "0.2.0",
		},
		{
			name: "pre-release", version: "0.2.0-rc.1", commit: "abc1234",
			wantVersion: "0.2.0-rc.1", wantEngine: "0.2.0-rc.1", wantCommit: "abc1234",
		},
		{
			name: "git checkout", version: "dev", bi: vcs(fullRev, "2026-12-21T09:00:00Z", "false"),
			wantVersion: "dev", wantEngine: "dev+abc1234", wantCommit: "abc1234", wantDatePrefix: "2026-12-21",
		},
		{
			name: "dirty checkout", version: "dev", bi: vcs(fullRev, "2026-12-21T09:00:00Z", "true"),
			wantVersion: "dev", wantEngine: "dev+abc1234.dirty", wantCommit: "abc1234", wantModified: true, wantDatePrefix: "2026-12-21",
		},
		{
			name: "go install of a commit", version: "dev",
			bi:          &debug.BuildInfo{Main: debug.Module{Version: "v0.2.1-0.20261221113106-abcdef123456"}},
			wantVersion: "0.2.1-0.20261221113106-abcdef123456", wantEngine: "0.2.1-0.20261221113106-abcdef123456",
		},
		{
			name: "snapshot", version: "0.2.1-SNAPSHOT-abc1234", commit: "abc1234",
			wantVersion: "0.2.1-SNAPSHOT-abc1234", wantEngine: "0.2.1-SNAPSHOT-abc1234", wantCommit: "abc1234",
		},
		{
			name: "go build in a clone", version: "dev",
			bi: &debug.BuildInfo{
				Main: debug.Module{Version: "v0.0.0-20261221041630-abc1234def56+dirty"},
				Settings: []debug.BuildSetting{
					{Key: "vcs.revision", Value: fullRev},
					{Key: "vcs.modified", Value: "true"},
				},
			},
			wantVersion: "0.0.0-20261221041630-abc1234def56+dirty", wantEngine: "0.0.0-20261221041630-abc1234def56+dirty",
			wantCommit: "abc1234", wantModified: true,
		},
		{
			name: "dirty build at a tag", version: "dev",
			bi: &debug.BuildInfo{
				Main:     debug.Module{Version: "v0.2.0+dirty"},
				Settings: []debug.BuildSetting{{Key: "vcs.revision", Value: fullRev}, {Key: "vcs.modified", Value: "true"}},
			},
			wantVersion: "0.2.0+dirty", wantEngine: "0.2.0+abc1234.dirty", wantCommit: "abc1234", wantModified: true,
		},
		{
			name: "no build info", version: "dev",
			wantVersion: "dev", wantEngine: "dev",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setBuild(t, tt.version, tt.commit, tt.date, tt.bi)
			b := currentBuild()
			if b.Version != tt.wantVersion || b.Commit != tt.wantCommit || b.Modified != tt.wantModified || !strings.HasPrefix(b.Date, tt.wantDatePrefix) {
				t.Errorf("currentBuild() = %+v, want version %q commit %q modified %v date %q...", b, tt.wantVersion, tt.wantCommit, tt.wantModified, tt.wantDatePrefix)
			}
			if got := engineVersion(); got != tt.wantEngine {
				t.Errorf("engineVersion() = %q, want %q", got, tt.wantEngine)
			}
		})
	}
}

func TestIsRelease(t *testing.T) {
	tests := map[string]bool{
		"0.2.0":                               true,
		"1.0.0-rc.1":                          true,
		"dev":                                 false,
		"":                                    false,
		"v0.2.0":                              false, // callers normalize first
		"0.2.0+abc":                           false,
		"0.2":                                 false,
		"0.2.1-0.20261221113106-abcdef123456": false,
		"0.2.1-SNAPSHOT-abc1234":              false,
	}
	for v, want := range tests {
		if got := isRelease(v); got != want {
			t.Errorf("isRelease(%q) = %v, want %v", v, got, want)
		}
	}
}

func TestVersionCommandFormats(t *testing.T) {
	setBuild(t, "0.2.0", "abc1234", "2026-12-21T10:00:00Z", nil)

	run := func(args ...string) (string, int) {
		var out, errb bytes.Buffer
		code := execute(t.Context(), append([]string{"version"}, args...), &out, &errb)
		return out.String() + errb.String(), code
	}

	if out, code := run("--short"); code != 0 || out != "0.2.0\n" {
		t.Errorf("version --short = %q (exit %d), want %q", out, code, "0.2.0\n")
	}

	out, code := run("--json")
	if code != 0 {
		t.Fatalf("version --json exit %d: %s", code, out)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatalf("version --json is not JSON: %v\n%s", err, out)
	}
	for k, want := range map[string]string{"version": "0.2.0", "commit": "abc1234", "date": "2026-12-21T10:00:00Z"} {
		if got[k] != want {
			t.Errorf("version --json %s = %v, want %q", k, got[k], want)
		}
	}
	for _, k := range []string{"go_version", "platform"} {
		if s, _ := got[k].(string); s == "" {
			t.Errorf("version --json has no %s: %s", k, out)
		}
	}

	if out, code := run("--json", "--short"); code != 3 || !strings.Contains(out, "cannot be used together") {
		t.Errorf("version --json --short = %q (exit %d), want a usage error", out, code)
	}
}
