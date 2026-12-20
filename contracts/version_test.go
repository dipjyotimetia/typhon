package contracts

import (
	"regexp"
	"testing"
)

func TestVersion(t *testing.T) {
	if !regexp.MustCompile(`^\d+\.\d+\.\d+$`).MatchString(Version) {
		t.Fatalf("contracts/VERSION %q is not MAJOR.MINOR.PATCH", Version)
	}
}

func TestSameMajor(t *testing.T) {
	for v, want := range map[string]bool{
		Version: true,
		"1.0.0": true,
		"1.7.3": true,
		"1":     true,
		"0.9.0": false,
		"2.0.0": false,
		"":      false,
		"10.0":  false,
	} {
		if got := SameMajor(v); got != want {
			t.Errorf("SameMajor(%q) = %v, want %v", v, got, want)
		}
	}
}
