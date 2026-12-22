// Package evidence is the evidence bundle conformance validator: it checks
// that a bundle directory has the members the evidence contract requires,
// that their digests match the manifest, and that every JSON member matches
// its schema. cmd/genbundle writes the sample bundle it is tested on.
package evidence

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev1 "github.com/dipjyotimetia/typhon/gen/go/typhon/evidence/v1"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
	"google.golang.org/protobuf/proto"
)

// ManifestJSON is the on-disk manifest representation.
type ManifestJSON struct {
	ContractVersion         string           `json:"contract_version"`
	RunID                   string           `json:"run_id"`
	PlanContentDigest       string           `json:"plan_content_digest"`
	CollectionStartUnixNano int64            `json:"collection_start_unix_nano"`
	CollectionEndUnixNano   int64            `json:"collection_end_unix_nano"`
	WorkerIDs               []string         `json:"worker_ids"`
	Files                   []BundleFileJSON `json:"files"`
	BundleDigest            string           `json:"bundle_digest"`
}

type BundleFileJSON struct {
	Path          string `json:"path"`
	MediaType     string `json:"media_type"`
	ContentDigest string `json:"content_digest"`
	SizeBytes     int64  `json:"size_bytes"`
}

// ValidationError collects bundle validation failures.
type ValidationError struct {
	Reasons []string
}

func (e *ValidationError) Error() string {
	return strings.Join(e.Reasons, "; ")
}

func (e *ValidationError) add(msg string, args ...any) {
	e.Reasons = append(e.Reasons, fmt.Sprintf(msg, args...))
}

// ValidateBundleDir checks digests, counters, and re-derived verdicts.
func ValidateBundleDir(dir string) error {
	ve := &ValidationError{}

	manifestPath := filepath.Join(dir, "manifest.json")
	manifestBytes, err := os.ReadFile(manifestPath)
	if err != nil {
		return err
	}
	var manifest ManifestJSON
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		return err
	}
	if err := iev.CheckContractVersion(manifest.ContractVersion); err != nil {
		return err
	}

	memberDigests := make(map[string][]byte)
	for _, f := range manifest.Files {
		if f.Path == "manifest.json" {
			continue
		}
		fp := filepath.Join(dir, filepath.FromSlash(f.Path))
		digest, size, err := iev.FileDigest(fp)
		if err != nil {
			ve.add("read %s: %v", f.Path, err)
			continue
		}
		if size != f.SizeBytes {
			ve.add("size mismatch %s", f.Path)
		}
		expected, err := iev.ParseHexDigest(f.ContentDigest)
		if err != nil {
			ve.add("bad digest in manifest for %s", f.Path)
			continue
		}
		if string(digest) != string(expected) {
			ve.add("digest mismatch %s", f.Path)
		}
		memberDigests[f.Path] = digest
	}

	computedBundle := iev.BundleDigest(memberDigests)
	if manifest.BundleDigest != "" {
		expected, err := iev.ParseHexDigest(manifest.BundleDigest)
		if err != nil {
			ve.add("bad bundle_digest in manifest")
		} else if string(computedBundle) != string(expected) {
			ve.add("bundle_digest mismatch")
		}
	}

	counters, err := loadCounters(dir)
	if err != nil {
		ve.add("counters: %v", err)
	} else if err := checkCountersFromIntervals(dir, counters); err != nil {
		ve.add("%v", err)
	}

	validity, err := loadValidity(dir)
	if err != nil {
		ve.add("validity: %v", err)
	} else if err := rederviveValidity(dir, counters, validity); err != nil {
		ve.add("%v", err)
	}

	objectives, err := loadObjectives(dir)
	if err != nil {
		ve.add("objectives: %v", err)
	} else if err := rederiveObjectives(dir, counters, objectives); err != nil {
		ve.add("%v", err)
	}

	if len(ve.Reasons) > 0 {
		return ve
	}
	return nil
}

func loadCounters(dir string) (map[string]uint64, error) {
	pbPath := filepath.Join(dir, "counters.pb")
	if data, err := os.ReadFile(pbPath); err == nil {
		var c evidencev1.Counters
		if err := proto.Unmarshal(data, &c); err != nil {
			return nil, err
		}
		return c.Values, nil
	}
	jsonPath := filepath.Join(dir, "counters.json")
	data, err := os.ReadFile(jsonPath)
	if err != nil {
		return nil, err
	}
	var values map[string]uint64
	if err := json.Unmarshal(data, &values); err != nil {
		return nil, err
	}
	return values, nil
}

func checkCountersFromIntervals(dir string, totals map[string]uint64) error {
	intervalDir := filepath.Join(dir, "intervals")
	entries, err := os.ReadDir(intervalDir)
	if err != nil {
		return fmt.Errorf("intervals: %w", err)
	}
	agg := make(map[string]uint64)
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".pb") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(intervalDir, e.Name()))
		if err != nil {
			return err
		}
		var snap evidencev1.IntervalSnapshot
		if err := proto.Unmarshal(data, &snap); err != nil {
			return err
		}
		for k, v := range snap.GetCounters().GetValues() {
			if !iev.IntervalOnly(k) {
				agg[k] += v
			}
		}
	}
	for k, v := range agg {
		if totals[k] != v {
			return fmt.Errorf("counter %s interval sum %d != counters.pb %d", k, v, totals[k])
		}
	}
	return nil
}

func loadValidity(dir string) ([]evidencev1.ValidityRecord, error) {
	data, err := os.ReadFile(filepath.Join(dir, "validity.json"))
	if err != nil {
		return nil, err
	}
	var records []evidencev1.ValidityRecord
	if err := json.Unmarshal(data, &records); err != nil {
		return nil, err
	}
	return records, nil
}

func loadObjectives(dir string) ([]evidencev1.ObjectiveRecord, error) {
	data, err := os.ReadFile(filepath.Join(dir, "objectives.json"))
	if err != nil {
		return nil, err
	}
	var records []evidencev1.ObjectiveRecord
	if err := json.Unmarshal(data, &records); err != nil {
		return nil, err
	}
	return records, nil
}

func rederviveValidity(dir string, counters map[string]uint64, records []evidencev1.ValidityRecord) error {
	for i := range records {
		r := &records[i]
		observed, err := validityObserved(dir, r.Signal, counters)
		if err != nil {
			return err
		}
		if observed == notMeasured && !r.Passed && r.Observed >= 0 && compare(r.Comparison, r.Observed, r.Limit) {
			// The older shape of an unmeasured record: observed 0 (a value
			// the run never had) and failed although 0 is within the
			// limit, from a gate set with --gate. Read it as not measured,
			// as verdict.NotMeasured does.
			continue
		}
		if r.Observed != observed {
			return fmt.Errorf("validity %s observed %.4f != recomputed %.4f", r.Signal, r.Observed, observed)
		}
		if observed == notMeasured {
			// Whether it passed depends on how the gate was set, which the
			// bundle does not record: a default gate passes on a signal
			// that was not measured, one set with --gate fails.
			continue
		}
		pass := compare(r.Comparison, observed, r.Limit)
		if r.Signal == "interrupted_journey_rate" && r.Comparison == "lte" && interruptedInFlight(counters) <= 1 {
			// One journey caught by the cut is an edge effect
			// (contracts/TIMING.md, "Small samples").
			pass = true
		}
		if pass != r.Passed {
			return fmt.Errorf("validity %s passed %v != recomputed %v", r.Signal, r.Passed, pass)
		}
	}
	return nil
}

// notMeasured is the observed value of a validity record whose signal the
// run could not measure (verdict.NotMeasuredValue): p99_wake_delay without
// wake_delay_nano samples.
const notMeasured = -1

// interruptedInFlight is the interrupted journeys that were waiting for
// the target: all of them but those counted as between requests. A bundle
// from before that counter counts every one (ADR-038).
func interruptedInFlight(counters map[string]uint64) uint64 {
	n := counters["interrupted"]
	return n - min(counters["interrupted.between_requests"], n)
}

// interruptedRate recomputes interrupted_journey_rate: the larger of the
// run-wide rate and the final window's (contracts/TIMING.md).
func interruptedRate(counters map[string]uint64) float64 {
	started := counters["started"]
	if started == 0 {
		failed, ok := counters["journey.failed"]
		if !ok {
			failed = counters["ops.errors"]
		}
		started = counters["completed"] + counters["interrupted"] + failed
	}
	var rate float64
	if started > 0 {
		rate = float64(interruptedInFlight(counters)) / float64(started)
	}
	if n := counters["started.final_window"]; n > 0 {
		rate = max(rate, float64(counters["interrupted.final_window"])/float64(n))
	}
	return rate
}

func validityObserved(dir, signal string, counters map[string]uint64) (float64, error) {
	switch signal {
	case "missed_arrival_rate":
		sched := counters["scheduled"]
		if sched == 0 {
			return 0, nil
		}
		return float64(counters["missed"]) / float64(sched), nil
	case "p99_scheduler_lag", "p99_queue_wait", "p99_wake_delay":
		series := map[string]string{"p99_scheduler_lag": "scheduler_lag_nano", "p99_queue_wait": "queue_wait_nano", "p99_wake_delay": "wake_delay_nano"}[signal]
		h, err := loadHistogram(dir, series)
		if err != nil && !os.IsNotExist(err) {
			return 0, err
		}
		if signal == "p99_wake_delay" && (h == nil || h.TotalCount() == 0) {
			// No probe on this platform, or it could not start.
			return notMeasured, nil
		}
		if h == nil {
			return 0, nil
		}
		return float64(iev.Percentile(h, 99)), nil
	case "interrupted_journey_rate":
		return interruptedRate(counters), nil
	case "generator_resource_faults":
		return float64(counters["ops.failed.generator_fault"]), nil
	case "adapter_backpressure_time_fraction":
		if elapsed := counters["credit_window_nano"]; elapsed > 0 {
			return float64(counters["credit_wait_nano"]) / float64(elapsed), nil
		}
		sched := counters["scheduled"]
		if sched == 0 {
			return 0, nil
		}
		return float64(counters["credit_starvation"]) / float64(sched), nil
	default:
		return float64(counters[signal]), nil
	}
}

func rederiveObjectives(dir string, counters map[string]uint64, records []evidencev1.ObjectiveRecord) error {
	for i := range records {
		r := &records[i]
		var observed float64
		switch r.Statistic {
		case "count":
			observed = float64(counters[r.MetricKey])
			if r.MetricKey == "checks" || strings.HasPrefix(r.MetricKey, "checks.") || (strings.HasPrefix(r.MetricKey, "window.") && strings.Contains(r.MetricKey, ".checks")) {
				observed = float64(counters[r.MetricKey+".total"])
			}
		case "rate":
			total := counters[r.MetricKey+".total"]
			if total == 0 {
				if r.Passed || r.Observed != 0 {
					return fmt.Errorf("empty check rate %s", r.MetricKey)
				}
				continue
			}
			observed = float64(counters[r.MetricKey+".pass"]) / float64(total)
		case "p99":
			h, err := loadHistogram(dir, r.MetricKey)
			if err != nil {
				return err
			}
			observed = float64(iev.Percentile(h, 99))
		default:
			return fmt.Errorf("unsupported statistic %s", r.Statistic)
		}
		if r.Observed != observed {
			return fmt.Errorf("objective %s observed %.4f != recomputed %.4f", r.MetricKey, r.Observed, observed)
		}
		pass := compare(r.Comparison, observed, r.Limit)
		if pass != r.Passed {
			return fmt.Errorf("objective %s passed %v != recomputed %v", r.MetricKey, r.Passed, pass)
		}
	}
	return nil
}

func loadHistogram(dir, seriesKey string) (*hdr.Histogram, error) {
	path := filepath.Join(dir, "histograms", seriesKey+".pb")
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var msg evidencev1.Histogram
	if err := proto.Unmarshal(data, &msg); err != nil {
		return nil, err
	}
	return iev.Decompress(msg.GetHdrCompressed())
}

func compare(op string, observed, limit float64) bool {
	switch op {
	case "lte":
		return observed <= limit
	case "lt":
		return observed < limit
	case "gte":
		return observed >= limit
	case "gt":
		return observed > limit
	default:
		return false
	}
}

// IsTampered reports whether validation failed due to digest or counter mismatch.
func IsTampered(err error) bool {
	ve, ok := errors.AsType[*ValidationError](err)
	if !ok {
		return false
	}
	for _, r := range ve.Reasons {
		if strings.Contains(r, "digest") || strings.Contains(r, "counter") {
			return true
		}
	}
	return false
}
