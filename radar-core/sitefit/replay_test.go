package sitefit

import (
	"bufio"
	"encoding/json"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// TestReplayCapture evaluates a local site-trace capture (frames.ndjson). It is
// skipped unless SITEFIT_REPLAY names one. Timings use the leading sweeps.
func TestReplayCapture(t *testing.T) {
	path := os.Getenv("SITEFIT_REPLAY")
	if path == "" {
		t.Skip("SITEFIT_REPLAY not set")
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	type timed struct {
		at    float64
		sweep Sweep
	}
	byIID := map[int][]timed{}
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 1<<20), 1<<22)
	for scanner.Scan() {
		var row struct {
			IID      int
			Frame    protocol.FrameReady
			Receiver struct{ Lat, Lon float64 }
		}
		if err := json.Unmarshal(scanner.Bytes(), &row); err != nil {
			t.Fatal(err)
		}
		if sweep, ok := NewSweep(&row.Frame, row.Receiver.Lat, row.Receiver.Lon); ok {
			byIID[row.IID] = append(byIID[row.IID], timed{row.Frame.RefArrivalUS, sweep})
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	var iids []int
	for iid := range byIID {
		iids = append(iids, iid)
	}
	slices.Sort(iids)
	for _, iid := range iids {
		rows := byIID[iid]
		slices.SortFunc(rows, func(a, b timed) int { return int(a.at - b.at) })
		sweeps := make([]Sweep, len(rows))
		for i, r := range rows {
			sweeps[i] = r.sweep
		}
		for _, n := range slices.Compact([]int{32, 128, 256, len(sweeps)}) {
			if n > len(sweeps) {
				continue
			}
			started := time.Now()
			r, _ := Evaluate(sweeps[:n])
			t.Logf("IID %d n=%d: %.4f %.4f dir %+d usable %v halves %.2f km share %.2f at_bound %v, %.1f s",
				iid, n, r.Fit.Lat, r.Fit.Lon, r.Fit.Dir, r.Usable, r.HalvesKM, r.TimingShare, r.Fit.AtBound,
				time.Since(started).Seconds())
		}
	}
}
