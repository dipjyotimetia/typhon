package evidence

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	evidencev1 "github.com/dipjyotimetia/typhon/gen/go/typhon/evidence/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// CheckJSONSchema checks the bundle's JSON members against
// typhon.evidence.v1: manifest.json must decode into Manifest, and each
// element of validity.json and objectives.json into ValidityRecord and
// ObjectiveRecord, with protojson refusing any member the schema does not
// declare. manifest.json is required; the other two are checked when
// present.
func CheckJSONSchema(dir string) error {
	strict := protojson.UnmarshalOptions{DiscardUnknown: false}
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return err
	}
	if err := strict.Unmarshal(raw, &evidencev1.Manifest{}); err != nil {
		return fmt.Errorf("manifest.json: %w", err)
	}
	for name, newMsg := range map[string]func() proto.Message{
		"validity.json":   func() proto.Message { return &evidencev1.ValidityRecord{} },
		"objectives.json": func() proto.Message { return &evidencev1.ObjectiveRecord{} },
	} {
		raw, err := os.ReadFile(filepath.Join(dir, name))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		var elems []json.RawMessage
		if err := json.Unmarshal(raw, &elems); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		for i, e := range elems {
			if err := strict.Unmarshal(e, newMsg()); err != nil {
				return fmt.Errorf("%s[%d]: %w", name, i, err)
			}
		}
	}
	return nil
}
