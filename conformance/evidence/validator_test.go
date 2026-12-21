package evidence_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	ce "github.com/dipjyotimetia/typhon/conformance/evidence"
	evidencev1 "github.com/dipjyotimetia/typhon/gen/go/typhon/evidence/v1"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
	"google.golang.org/protobuf/proto"
)

func TestSampleBundleValid(t *testing.T) {
	dir := filepath.Join("sample_bundle")
	if err := ce.ValidateBundleDir(dir); err != nil {
		t.Fatal(err)
	}
}

func TestTamperedCounterRejected(t *testing.T) {
	src := filepath.Join("sample_bundle")
	dst := t.TempDir()
	copyDir(t, src, dst)

	pbPath := filepath.Join(dst, "counters.pb")
	data, err := os.ReadFile(pbPath)
	if err != nil {
		t.Fatal(err)
	}
	var c evidencev1.Counters
	if err := proto.Unmarshal(data, &c); err != nil {
		t.Fatal(err)
	}
	c.Values["ops.completed"] = 999
	tampered, _ := proto.Marshal(&c)
	if err := os.WriteFile(pbPath, tampered, 0o644); err != nil {
		t.Fatal(err)
	}

	err = ce.ValidateBundleDir(dst)
	if err == nil {
		t.Fatal("expected validation failure")
	}
	if !ce.IsTampered(err) {
		t.Fatalf("expected tamper signal, got %v", err)
	}
}

func copyDir(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, path)
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, info.Mode())
	})
	if err != nil {
		t.Fatal(err)
	}
}

// The sample bundle's JSON members match the typhon.evidence.v1 schema
// exactly: no member the schema does not declare.
func TestSampleBundleJSONSchema(t *testing.T) {
	if err := ce.CheckJSONSchema("sample_bundle"); err != nil {
		t.Fatal(err)
	}
}

// An undeclared key in any checked JSON member is refused.
func TestJSONSchemaRefusesUnknownKeys(t *testing.T) {
	for _, tc := range []struct{ name, body string }{
		{"manifest.json", `{"contract_version":"1.0.0","extra":1}`},
		{"validity.json", `[{"signal":"s","observed":1,"limit":1,"comparison":"lte","passd":true}]`},
		{"objectives.json", `[{"threshold_id":0,"metric":"x"}]`},
	} {
		dst := t.TempDir()
		copyDir(t, "sample_bundle", dst)
		if err := os.WriteFile(filepath.Join(dst, tc.name), []byte(tc.body), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := ce.CheckJSONSchema(dst); err == nil {
			t.Errorf("%s: unknown key accepted", tc.name)
		}
	}
}

// A bundle written under another contract major version is refused.
func TestOtherContractMajorRefused(t *testing.T) {
	dst := t.TempDir()
	copyDir(t, "sample_bundle", dst)
	path := filepath.Join(dst, "manifest.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	m["contract_version"] = "99.0.0"
	if raw, err = json.Marshal(m); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	err = ce.ValidateBundleDir(dst)
	if err == nil || !strings.Contains(err.Error(), "bundle was written with contract 99.0.0") {
		t.Fatalf("err %v", err)
	}
}

// p99_wake_delay without wake_delay_nano samples (no probe on the
// platform) is recorded as not measured, observed -1, whether the gate
// passed (a default gate) or failed (one set with --gate). Recorded as 0
// it is a mismatch: 0 is a value the run never measured.
func TestWakeDelayNotMeasured(t *testing.T) {
	for _, tc := range []struct {
		records string
		ok      bool
	}{
		{`{"signal":"p99_wake_delay","observed":-1,"limit":5000000,"comparison":"lte","passed":true}`, true},
		{`{"signal":"p99_wake_delay","observed":-1,"limit":5000000,"comparison":"lte","passed":false}`, true},
		{`{"signal":"p99_wake_delay","observed":0,"limit":5000000,"comparison":"lte","passed":true}`, false},
		// Bundles written before the -1 value: an explicit gate failed
		// with observed 0. Read as not measured.
		{`{"signal":"p99_wake_delay","observed":0,"limit":5000000,"comparison":"lte","passed":false}`, true},
	} {
		dst := t.TempDir()
		copyDir(t, "sample_bundle", dst)
		raw, err := os.ReadFile(filepath.Join(dst, "validity.json"))
		if err != nil {
			t.Fatal(err)
		}
		edited := strings.Replace(string(raw), "[", "["+tc.records+",", 1)
		if err := os.WriteFile(filepath.Join(dst, "validity.json"), []byte(edited), 0o644); err != nil {
			t.Fatal(err)
		}
		resealManifest(t, dst)
		err = ce.ValidateBundleDir(dst)
		if (err == nil) != tc.ok {
			t.Fatalf("%s: err %v", tc.records, err)
		}
	}
}

// resealManifest recomputes the manifest's digests after a test edited a
// member.
func resealManifest(t *testing.T, dir string) {
	t.Helper()
	path := filepath.Join(dir, "manifest.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	digests := map[string][]byte{}
	for _, f := range m["files"].([]any) {
		f := f.(map[string]any)
		p := f["path"].(string)
		if p == "manifest.json" {
			continue
		}
		d, size, err := iev.FileDigest(filepath.Join(dir, filepath.FromSlash(p)))
		if err != nil {
			t.Fatal(err)
		}
		f["content_digest"], f["size_bytes"] = iev.HexDigest(d), size
		digests[p] = d
	}
	m["bundle_digest"] = iev.HexDigest(iev.BundleDigest(digests))
	out, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, out, 0o644); err != nil {
		t.Fatal(err)
	}
}
