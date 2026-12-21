// Package canonical defines deterministic protobuf encoding and SHA-256
// content digests for typhon.plan.v1 Plan messages (see the plan contract spec).
package canonical

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"google.golang.org/protobuf/proto"
)

var marshalOpts = proto.MarshalOptions{Deterministic: true}

// CanonicalBytes returns the deterministic protobuf encoding of plan with
// header.content_digest cleared.
func CanonicalBytes(plan *planv1.Plan) ([]byte, error) {
	if plan == nil {
		return nil, errors.New("canonical: nil plan")
	}
	cloned := proto.Clone(plan).(*planv1.Plan)
	if cloned.Header == nil {
		cloned.Header = &planv1.Header{}
	}
	cloned.Header.ContentDigest = nil
	return marshalOpts.Marshal(cloned)
}

// Digest computes SHA-256 over CanonicalBytes.
func Digest(plan *planv1.Plan) ([32]byte, error) {
	b, err := CanonicalBytes(plan)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(b), nil
}

// DigestHex returns the lowercase hex encoding of Digest.
func DigestHex(plan *planv1.Plan) (string, error) {
	d, err := Digest(plan)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(d[:]), nil
}
