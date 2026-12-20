package evidence

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dipjyotimetia/typhon/contracts"
)

func TestCheckContractVersion(t *testing.T) {
	major, _, _ := strings.Cut(contracts.Version, ".")
	for v, wantOK := range map[string]bool{
		contracts.Version:    true,
		major + ".99.7":      true,
		"":                   false,
		"99.0.0":             false,
		major + "0.0.0":      false,
		"x" + major + ".1.0": false,
	} {
		err := CheckContractVersion(v)
		if (err == nil) != wantOK {
			t.Errorf("CheckContractVersion(%q) = %v, want ok=%v", v, err, wantOK)
		}
		if err != nil && !strings.Contains(err.Error(), "read it with the Typhon release that wrote it") {
			t.Errorf("CheckContractVersion(%q) message %q", v, err)
		}
	}
}

func TestCheckBundleContract(t *testing.T) {
	dir := t.TempDir()
	if err := CheckBundleContract(dir); err != nil {
		t.Fatalf("no manifest: %v", err)
	}
	write := func(body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, "manifest.json"), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(`{"contract_version":"` + contracts.Version + `"}`)
	if err := CheckBundleContract(dir); err != nil {
		t.Fatalf("current contract: %v", err)
	}
	write(`{"contract_version":"99.0.0"}`)
	if err := CheckBundleContract(dir); err == nil || !strings.Contains(err.Error(), "contract 99.0.0") {
		t.Fatalf("other major: %v", err)
	}
	write(`not json`)
	if err := CheckBundleContract(dir); err == nil {
		t.Fatal("malformed manifest accepted")
	}
}
