package compiler

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// Load returns the plan for paths: a compiled plan (the protobuf that
// `typhon compile` writes) when paths is that one file, otherwise the compiled scenario YAML. Static
// findings in YAML return a nil plan, the diagnostics and a non-nil error,
// as Compile does.
func Load(paths []string, opt Options) (*planv1.Plan, []Diagnostic, error) {
	if len(paths) == 1 {
		path := paths[0]
		if opt.BaseDir != "" && !filepath.IsAbs(path) {
			path = filepath.Join(opt.BaseDir, path)
		}
		kind, data, err := sniffPlanFile(path)
		if err != nil {
			return nil, nil, err
		}
		switch kind {
		case planProto:
			plan, err := LoadPlanProto(data)
			if err != nil {
				return nil, nil, fmt.Errorf("compiler: %s: %w", path, err)
			}
			return plan, nil, nil
		}
	} else {
		for _, p := range paths {
			if IsCompiledPlanPath(p) {
				return nil, nil, fmt.Errorf("compiler: %s is a compiled plan; run it on its own, not merged with other files", p)
			}
		}
	}
	return Compile(paths, opt)
}

// IsCompiledPlan reports whether Load reads path as a compiled plan
// rather than as scenario YAML.
func IsCompiledPlan(path string) bool {
	kind, _, err := sniffPlanFile(path)
	return err == nil && kind != planYAML
}

// IsCompiledPlanPath reports whether path names a compiled plan by its
// extension (.pb or .binpb).
func IsCompiledPlanPath(path string) bool {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".pb", ".binpb":
		return true
	}
	return false
}

type planKind int

const (
	planYAML planKind = iota
	planProto
)

// sniffPlanFile decides how to read path: by extension for .pb/.binpb,
// else by content, since YAML is text and a protobuf plan is not
// (its content digest is 32 raw bytes).
func sniffPlanFile(path string) (planKind, []byte, error) {
	if IsCompiledPlanPath(path) {
		data, err := readPlanFile(path)
		return planProto, data, err
	}
	f, err := os.Open(path)
	if err != nil {
		// Let the YAML path report a missing file the way it always has.
		return planYAML, nil, nil
	}
	head := make([]byte, 512)
	n, _ := f.Read(head)
	f.Close()
	head = head[:n]
	if n > 0 && (bytes.IndexByte(head, 0) >= 0 || !utf8.Valid(trimPartialRune(head))) {
		data, err := readPlanFile(path)
		return planProto, data, err
	}
	return planYAML, nil, nil
}

func trimPartialRune(b []byte) []byte {
	// A read can stop inside a multi-byte rune; drop up to 3 trailing bytes
	// so valid UTF-8 text is not mistaken for binary.
	for i := 0; i < 3 && len(b) > 0 && !utf8.Valid(b); i++ {
		b = b[:len(b)-1]
	}
	return b
}

func readPlanFile(path string) ([]byte, error) {
	if fi, err := os.Stat(path); err == nil && fi.Size() > MaxPlanBytes {
		return nil, fmt.Errorf("compiler: %s is %d bytes, over the %d byte limit for a plan", path, fi.Size(), MaxPlanBytes)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("compiler: read %s: %w", path, err)
	}
	return data, nil
}

// MaxPlanBytes bounds a compiled plan file.
const MaxPlanBytes = 64 << 20

// LoadPlanProto unmarshals a binary plan and checks it is one this build
// can run: a 1.x contract, no fields it does not know, every step with an
// opcode, and, when the plan carries a content digest, a digest that
// matches its content.
func LoadPlanProto(data []byte) (*planv1.Plan, error) {
	// The contract is checked first, from the header alone: a plan of
	// another contract need not parse as this one.
	if v, ok := planContractVersion(data); ok {
		if err := CheckContractVersion(v); err != nil {
			return nil, err
		}
	}
	plan := &planv1.Plan{}
	if err := proto.Unmarshal(data, plan); err != nil {
		return nil, fmt.Errorf("not a typhon plan: %w", err)
	}
	known := &planv1.Plan{}
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, known); err != nil {
		return nil, fmt.Errorf("not a typhon plan: %w", err)
	}
	if proto.Size(known) != proto.Size(plan) {
		return nil, errors.New("plan has fields this build does not know; compile it with the same typhon version")
	}
	if plan.Header == nil {
		plan.Header = &planv1.Header{}
	}
	if err := CheckContractVersion(plan.Header.GetContractVersion()); err != nil {
		return nil, err
	}
	for i, st := range plan.GetSteps() {
		if st.GetOpcode() == planv1.Opcode_OPCODE_UNSPECIFIED {
			return nil, fmt.Errorf("plan step %d has no opcode", i)
		}
	}
	if len(plan.GetScenarios()) == 0 {
		return nil, errors.New("plan has no scenarios")
	}
	if err := checkPlanName(plan.Header.GetName()); err != nil {
		return nil, err
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		return nil, err
	}
	if have := plan.Header.GetContentDigest(); len(have) > 0 && !bytes.Equal(have, sum[:]) {
		return nil, fmt.Errorf("plan content digest %x does not match its content %x; the file was changed after compiling", have, sum[:])
	}
	plan.Header.ContentDigest = append([]byte(nil), sum[:]...)
	return plan, nil
}

// CheckContractVersion refuses a plan whose contract is not 1.x, an empty
// version included: such a plan was compiled by another Typhon release.
func CheckContractVersion(v string) error {
	if !strings.HasPrefix(v, "1.") {
		shown := v
		if shown == "" {
			shown = "(none)"
		}
		return fmt.Errorf("plan contract %s is not supported (want 1.x); recompile the scenario", shown)
	}
	return nil
}

// planContractVersion reads Header.contract_version from an encoded plan
// without parsing the rest, which may belong to another contract. ok is
// false when data has no readable header.
func planContractVersion(data []byte) (string, bool) {
	var header []byte
	found := false
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return "", false
		}
		data = data[n:]
		if num == 1 && typ == protowire.BytesType {
			v, m := protowire.ConsumeBytes(data)
			if m < 0 {
				return "", false
			}
			header = append(header, v...) // repeated occurrences merge
			found = true
			data = data[m:]
			continue
		}
		m := protowire.ConsumeFieldValue(num, typ, data)
		if m < 0 {
			return "", false
		}
		data = data[m:]
	}
	if !found {
		return "", false
	}
	h := &planv1.Header{}
	if err := proto.Unmarshal(header, h); err != nil {
		return "", false
	}
	return h.GetContractVersion(), true
}
