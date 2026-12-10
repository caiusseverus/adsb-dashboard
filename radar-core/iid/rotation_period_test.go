package iid

import (
	"encoding/json"
	"math"
	"math/rand"
	"os"
	"testing"
)

// The backend's tests read the same file. See backend/tests/rotation_period_cases.py.
func TestRotationPeriodMatchesSharedCases(t *testing.T) {
	data, err := os.ReadFile("../testdata/rotation_periods.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name       string   `json:"name"`
		PeriodS    float64  `json:"period_s"`
		PeriodStdS float64  `json:"period_std_s"`
		Residual   int      `json:"residual"`
		Bursts     [][2]any `json:"bursts"`
	}
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) != 8 {
		t.Fatalf("shared cases=%d want 8", len(cases))
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			var records []BurstRecord
			for _, b := range c.Bursts {
				for _, at := range b[1].([]any) {
					records = append(records, BurstRecord{ICAO: uint32(b[0].(float64)), CentroidUS: at.(float64), NReplies: 3})
				}
			}
			rng := rand.New(rand.NewSource(1))
			for range 5 {
				rng.Shuffle(len(records), func(i, j int) { records[i], records[j] = records[j], records[i] })
				model := AnalyseBurstRecords(records)
				if model.DominantPeriodS == nil {
					t.Fatal("no period")
				}
				if math.Abs(*model.DominantPeriodS-c.PeriodS) > 1e-6 {
					t.Fatalf("period=%v want %.6f", *model.DominantPeriodS, c.PeriodS)
				}
				if math.Abs(model.PeriodStdS-c.PeriodStdS) > 2e-6 || model.NResidual != c.Residual {
					t.Fatalf("std=%.6f residual=%d want %.6f, %d", model.PeriodStdS, model.NResidual, c.PeriodStdS, c.Residual)
				}
			}
		})
	}
}
