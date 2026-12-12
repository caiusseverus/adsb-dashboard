package sitefit

import (
	"bufio"
	"encoding/json"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// TestReplaySplit runs the worker's search, fit and phase split on exported
// positioned bursts (offline/export_obs.py), for the codes in SITEFIT_SPLIT_IIDS
// (comma separated) over the last 30 minutes, as the worker keeps, or
// SITEFIT_SPLIT_WINDOW_S, keeping SITEFIT_SPLIT_KEEP of the bursts. Skipped
// unless SITEFIT_SPLIT_REPLAY names an obs.ndjson.
func TestReplaySplit(t *testing.T) {
	path := os.Getenv("SITEFIT_SPLIT_REPLAY")
	if path == "" {
		t.Skip("SITEFIT_SPLIT_REPLAY not set")
	}
	want := map[int]bool{}
	for _, v := range strings.Split(os.Getenv("SITEFIT_SPLIT_IIDS"), ",") {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			want[n] = true
		}
	}
	window, keep := 1800.0, 1.0 // SITEFIT_SPLIT_WINDOW_S, SITEFIT_SPLIT_KEEP
	if v, err := strconv.ParseFloat(os.Getenv("SITEFIT_SPLIT_WINDOW_S"), 64); err == nil && v > 0 {
		window = v
	}
	if v, err := strconv.ParseFloat(os.Getenv("SITEFIT_SPLIT_KEEP"), 64); err == nil && v > 0 {
		keep = v
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 1<<20), 1<<22)
	scanner.Scan()
	var header struct{ RX [2]float64 }
	if err := json.Unmarshal(scanner.Bytes(), &header); err != nil {
		t.Fatal(err)
	}
	byIID := map[int][]Obs{}
	for scanner.Scan() {
		var row struct {
			IID, ICAO   int
			T, Lat, Lon float64
		}
		if err := json.Unmarshal(scanner.Bytes(), &row); err != nil {
			t.Fatal(err)
		}
		if want[row.IID] {
			byIID[row.IID] = append(byIID[row.IID], Obs{uint32(row.ICAO), row.T, row.Lat, row.Lon})
		}
	}
	var iids []int
	for iid := range byIID {
		iids = append(iids, iid)
	}
	slices.Sort(iids)
	times := func(obs []Obs) []BurstTime {
		out := make([]BurstTime, len(obs))
		for i, o := range obs {
			out[i] = BurstTime{o.ICAO, o.T}
		}
		return out
	}
	type job struct {
		obs   []Obs
		fam   Family
		split bool
	}
	for _, iid := range iids {
		obs := byIID[iid]
		slices.SortFunc(obs, func(a, b Obs) int { return cmpFloat(a.T, b.T) })
		end := obs[len(obs)-1].T
		start, _ := slices.BinarySearchFunc(obs, end-window, func(o Obs, t float64) int { return cmpFloat(o.T, t) })
		obs = obs[start:]
		if keep < 1 { // thin a busy code to look like a quiet one
			thin := obs[:0:0]
			for i, o := range obs {
				if float64(int(float64(i)*keep)) != float64(int(float64(i+1)*keep)) {
					thin = append(thin, o)
				}
			}
			obs = thin
		}
		t.Logf("code %d: %d bursts over %.0f s", iid, len(obs), window)
		var queue []job
		for _, f := range FindFamilies(times(obs), 3) {
			m := make([]Obs, len(f.Members))
			for i, idx := range f.Members {
				m[i] = obs[idx]
			}
			queue = append(queue, job{m, f, false})
		}
		for len(queue) > 0 {
			j := queue[0]
			queue = queue[1:]
			if len(j.fam.Members) < 200 {
				continue
			}
			sweeps, turns := BestSweeps(j.obs, j.fam.PeriodS, header.RX[0], header.RX[1])
			if len(sweeps) < 32 {
				t.Logf("code %d %.5f s (%d bursts, from split %v): few sweeps", iid, j.fam.PeriodS, len(j.obs), j.split)
				continue
			}
			if len(sweeps) > 256 {
				sweeps = sweeps[len(sweeps)-256:]
			}
			r, ok := Evaluate(sweeps)
			if !ok {
				continue
			}
			line := "code " + strconv.Itoa(iid)
			t.Logf("%s search %.5f s explained %.2f bursts %d from-split %v turns %d | fit %.3f %.3f loss %.1f ms halves %.1f km usable %v",
				line, j.fam.PeriodS, j.fam.Explained, len(j.obs), j.split, turns, r.Fit.Lat, r.Fit.Lon, r.Fit.LossS*1000, r.HalvesKM, r.Usable)
			if r.Fit.AtBound {
				continue
			}
			s, ok := SplitByPhase(j.obs, r.Fit, j.fam.PeriodS)
			if !ok || s.Share < SplitMinShare {
				t.Logf("%s   no split (share %.3f)", line, s.Share)
				continue
			}
			own := make([]Obs, len(s.On))
			for i, idx := range s.On {
				own[i] = j.obs[idx]
			}
			sw, _ := BestSweeps(own, s.PeriodS, header.RX[0], header.RX[1])
			if len(sw) < 32 {
				t.Logf("%s   split share %.3f but few own sweeps", line, s.Share)
				continue
			}
			if len(sw) > 256 {
				sw = sw[len(sw)-256:]
			}
			r2, _ := Evaluate(sw)
			t.Logf("%s   own %.5f s share %.3f on %d off %d -> refit %.3f %.3f loss %.1f ms halves %.1f km USABLE %v",
				line, s.PeriodS, s.Share, len(s.On), len(s.Off), r2.Fit.Lat, r2.Fit.Lon, r2.Fit.LossS*1000, r2.HalvesKM, r2.Usable)
			if j.split || !r2.Usable || len(s.Off) < 200 {
				continue
			}
			rest := make([]Obs, len(s.Off))
			for i, idx := range s.Off {
				rest[i] = j.obs[idx]
			}
			for _, f := range FindFamilies(times(rest), 3) {
				if math.Abs(f.PeriodS/s.PeriodS-1) < 0.001 {
					continue
				}
				m := make([]Obs, len(f.Members))
				for i, idx := range f.Members {
					m[i] = rest[idx]
				}
				queue = append(queue, job{m, f, true})
			}
		}
	}
}

func cmpFloat(a, b float64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}
