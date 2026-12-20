// Package evidence holds the evidence format helpers shared by everything
// that writes or reads a bundle: the latency histogram configuration and
// its compressed encoding, histogram merging and percentiles, interval
// series, member and bundle digests, and the evidence contract version
// check. It does no I/O beyond reading bundle members.
package evidence

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/dipjyotimetia/typhon/contracts"
)

// CheckContractVersion refuses a bundle whose manifest.json records an
// evidence contract with a different major version than this binary's
// contracts.Version: its members may use another schema, so reading them
// could produce wrong numbers.
func CheckContractVersion(v string) error {
	if v != "" && contractMajor(v) == contractMajor(contracts.Version) {
		return nil
	}
	shown := v
	if shown == "" {
		shown = "(none)"
	}
	return fmt.Errorf("bundle was written with contract %s; read it with the Typhon release that wrote it", shown)
}

// CheckManifestContract applies CheckContractVersion to the raw bytes of
// a manifest.json. A manifest that is not JSON is refused.
func CheckManifestContract(raw []byte) error {
	var m struct {
		ContractVersion string `json:"contract_version"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return fmt.Errorf("manifest.json: %w", err)
	}
	return CheckContractVersion(m.ContractVersion)
}

// CheckBundleContract reads dir/manifest.json, if there is one, and
// refuses the directory when it was written under another contract major
// version. A directory without a manifest (a controller's merged output)
// is not checked.
func CheckBundleContract(dir string) error {
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return CheckManifestContract(raw)
}

// contractMajor is the part of a semantic version before the first dot.
func contractMajor(v string) string {
	major, _, _ := strings.Cut(v, ".")
	return major
}
