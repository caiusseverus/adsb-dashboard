package sitefit

import (
	"bufio"
	"encoding/json"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"
)

// TestReplayFamilies runs period discovery and the window fit on exported
// positioned bursts (offline/export_obs.py). It is skipped unless
// SITEFIT_FAMILY_REPLAY names an obs.ndjson; results go to SITEFIT_FAMILY_OUT.
// Like the live shadow it fits the latest 256 windows of each family;
// SITEFIT_FAMILY_SWEEPS changes that and SITEFIT_FAMILY_SEARCH_ONLY skips the fits.
func TestReplayFamilies(t *testing.T) {
	path, out := os.Getenv("SITEFIT_FAMILY_REPLAY"), os.Getenv("SITEFIT_FAMILY_OUT")
	if path == "" || out == "" {
		t.Skip("SITEFIT_FAMILY_REPLAY and SITEFIT_FAMILY_OUT not set")
	}
	limit := 256
	if v, err := strconv.Atoi(os.Getenv("SITEFIT_FAMILY_SWEEPS")); err == nil && v > 0 {
		limit = v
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
		byIID[row.IID] = append(byIID[row.IID], Obs{uint32(row.ICAO), row.T, row.Lat, row.Lon})
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	type record struct {
		IID       int     `json:"iid"`
		PeriodS   float64 `json:"period_s"`
		Explained float64 `json:"explained"`
		Bursts    int     `json:"bursts"`
		Sweeps    int     `json:"sweeps"`
		Seconds   float64 `json:"fit_seconds"`
		Result
	}
	var records []record
	var iids []int
	for iid := range byIID {
		iids = append(iids, iid)
	}
	slices.Sort(iids)
	for _, iid := range iids {
		obs := byIID[iid]
		slices.SortStableFunc(obs, func(a, b Obs) int {
			switch {
			case a.T < b.T:
				return -1
			case a.T > b.T:
				return 1
			}
			return 0
		})
		bursts := make([]BurstTime, len(obs))
		for i, o := range obs {
			bursts[i] = BurstTime{o.ICAO, o.T}
		}
		searched := time.Now()
		families := FindFamilies(bursts, 3)
		t.Logf("IID %d: %d bursts, search %.0f ms, %d families", iid, len(bursts),
			time.Since(searched).Seconds()*1000, len(families))
		if os.Getenv("SITEFIT_FAMILY_SEARCH_ONLY") != "" {
			continue
		}
		for _, family := range families {
			if len(family.Members) < 200 {
				continue
			}
			members := make([]Obs, len(family.Members))
			for i, idx := range family.Members {
				members[i] = obs[idx]
			}
			sweeps := WindowSweeps(members, family.PeriodS, header.RX[0], header.RX[1])
			if len(sweeps) < 32 {
				continue
			}
			if len(sweeps) > limit {
				sweeps = sweeps[len(sweeps)-limit:]
			}
			started := time.Now()
			result, _ := Evaluate(sweeps)
			records = append(records, record{iid, family.PeriodS, family.Explained, len(family.Members), len(sweeps),
				time.Since(started).Seconds(), result})
			t.Logf("IID %d %.4f s: %.3f %.3f usable %v halves %.2f km (%.1f s)", iid, family.PeriodS, result.Fit.Lat,
				result.Fit.Lon, result.Usable, result.HalvesKM, time.Since(started).Seconds())
		}
	}
	data, _ := json.Marshal(records)
	if err := os.WriteFile(out, data, 0o600); err != nil {
		t.Fatal(err)
	}
}
