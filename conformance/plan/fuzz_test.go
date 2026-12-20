package plan_test

import (
	"testing"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"google.golang.org/protobuf/proto"
)

// FuzzPlanDecode fuzzes protobuf unmarshaling and digest computation.
func FuzzPlanDecode(f *testing.F) {
	seed, _ := canonical.CanonicalBytes(&planv1.Plan{
		Header: &planv1.Header{ContractVersion: "1.0.0", Name: "fuzz-seed"},
	})
	f.Add(seed)

	f.Fuzz(func(t *testing.T, data []byte) {
		var p planv1.Plan
		if err := proto.Unmarshal(data, &p); err != nil {
			return
		}
		if _, err := canonical.Digest(&p); err != nil {
			t.Fatalf("digest: %v", err)
		}
		if _, err := canonical.Digest(&p); err != nil {
			t.Fatalf("digest repeat: %v", err)
		}
	})
}
