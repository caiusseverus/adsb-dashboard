package main

import (
	"cmp"
	"math"
	"path/filepath"
	"slices"
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
	"github.com/caiusseverus/adsb-dashboard/radar-core/sitefit"
)

// A single placed source with a slow common phase drift. Distinct traffic
// corridors in the two halves make the period change's effect on the
// weakly constrained position different. The other source, if present, makes
// one reproducibly off-phase reply per sweep; it never determined the drift.
func failedPhaseRefitJob(other bool) familyJob {
	const lat, lon, period, drift = 50.1, 10.1, 4.0, 0.008
	var obs []sitefit.Obs
	for k := range 48 {
		for i := range 6 {
			iLat, iLon := lat+0.7+0.001*float64(i), lon+1+float64(i)*0.12
			if k >= 24 {
				iLat, iLon = lat+0.3+float64(i)*0.1, lon+0.7+float64(i)*0.001
			}
			delay := (sitefit.DistanceKM(lat, lon, iLat, iLon) + sitefit.DistanceKM(famRx[0], famRx[1], iLat, iLon)) / 299792.458
			ts := float64(k)*(period+drift) + period*fixtureTurn(lat, lon, iLat, iLon) + delay
			obs = append(obs, sitefit.Obs{ICAO: uint32(i + 1), T: ts, Lat: iLat, Lon: iLon})
		}
		if other {
			obs = append(obs, sitefit.Obs{ICAO: 7, T: float64(k)*(period+drift) + 2.5, Lat: 50.8, Lon: 11})
		}
	}
	slices.SortFunc(obs, func(a, b sitefit.Obs) int { return cmp.Compare(a.T, b.T) })
	sweeps, turns := sitefit.BestSweeps(obs, period, famRx[0], famRx[1])
	return familyJob{iid: 7, period: period, obs: obs, sweeps: sweeps, turns: turns, bursts: len(obs), rx: famRx}
}

// Project normalized ground ECEF coordinates directly into the local
// east/north axes, independently of the production site fit.
func fixtureTurn(lat, lon, toLat, toLon float64) float64 {
	const rad = math.Pi / 180
	const e2 = .0066943799901413165
	s1, c1 := math.Sincos(lat * rad)
	s2, c2 := math.Sincos(toLat * rad)
	sd, cd := math.Sincos((toLon - lon) * rad)
	n1, n2 := 1/math.Sqrt(1-e2*s1*s1), 1/math.Sqrt(1-e2*s2*s2)
	e := n2 * c2 * sd
	n := c1*(1-e2)*(n2*s2-n1*s1) - s1*(n2*c2*cd-n1*c1)
	return math.Atan2(e, n) / (2 * math.Pi)
}

func TestFailedPhaseRefitCanKeepOriginal(t *testing.T) {
	job := failedPhaseRefitJob(false)
	s := newFamilyShadow(filepath.Join(t.TempDir(), "fit.ndjson"), "1", nil)
	s.iids[job.iid] = &familyIID{}
	var sent []*protocol.SiteFit
	s.send = func(m *protocol.SiteFit) { sent = append(sent, m) }
	s.fit(job)
	_, records := readFamilyLog(t, s.path)
	if len(records) != 1 || records[0].Split == nil || !records[0].Split.FirstFit.Usable ||
		records[0].Split.On != len(job.obs) || records[0].Split.Off != 0 {
		t.Fatalf("fixture must reach an all-on refit of a usable fit: %+v", records)
	}
	if len(sent) != 1 {
		t.Fatalf("all-on failed refit suppressed usable original: %+v", records[0])
	}
	r := records[0]
	if r.Split.Refit == nil || r.Split.Refit.Usable || r.Split.Decision != retainOriginal || r.Result != r.Split.FirstFit {
		t.Fatalf("wanted rejected refit and retained original, logged %+v", r.Split)
	}
	got := sent[0]
	if got.PeriodS != job.period || int(got.Bursts) != len(job.obs) ||
		got.Lat != records[0].Split.FirstFit.Fit.Lat || got.Lon != records[0].Split.FirstFit.Fit.Lon {
		t.Fatalf("retained result mixed two fit bases: %+v", got)
	}
}

func TestFailedPhaseRefitDoesNotPublishExcludedEvidence(t *testing.T) {
	job := failedPhaseRefitJob(true)
	s := newFamilyShadow(filepath.Join(t.TempDir(), "fit.ndjson"), "1", nil)
	s.iids[job.iid] = &familyIID{}
	s.send = func(m *protocol.SiteFit) { t.Fatalf("published a failed refit or mixed original: %+v", m) }
	s.fit(job)
	_, records := readFamilyLog(t, s.path)
	if len(records) != 1 || records[0].Split == nil {
		t.Fatalf("expected a split candidate: %+v", records)
	}
	r := records[0]
	if r.Split.Decision != refuseWithExcludedEvidence || !r.Split.FirstFit.Usable ||
		r.Split.Refit == nil || r.Split.Refit.Usable || r.Usable || r.Split.On != 288 || r.Split.Off != 48 {
		t.Fatalf("fixture must split off a known off-phase source and keep both diagnoses: %+v", r.Split)
	}
	if r.Evidence == nil || r.Evidence.CohortDistinctAircraft != 7 ||
		r.Evidence.CohortBursts != len(job.obs) || r.Evidence.CohortSpanS <= 0 ||
		r.Evidence.Sweeps != len(job.sweeps) || r.Evidence.AircraftOccurrences != 336 ||
		r.Split.Evidence == nil || r.Split.Evidence.CohortDistinctAircraft != 6 ||
		r.Split.Evidence.CohortBursts != r.Split.On || r.Split.Evidence.CohortSpanS <= 0 ||
		r.Split.Evidence.AircraftOccurrences != 288 {
		t.Fatalf("first evidence %+v, refit evidence %+v", r.Evidence, r.Split.Evidence)
	}
}

func TestFamilyRefitSelection(t *testing.T) {
	for _, c := range []struct {
		name                            string
		first, evaluated, usable, allOn bool
		want                            familyRefitDecision
	}{
		{"refit unavailable", true, false, false, false, refitUnavailable},
		{"usable refit, original unusable", false, true, true, false, usePhaseRefit},
		{"usable refit, original usable", true, true, true, false, usePhaseRefit},
		{"both unusable", false, true, false, true, refuseBothFits},
		{"all bursts retained", true, true, false, true, retainOriginal},
		{"part of cohort excluded", true, true, false, false, refuseWithExcludedEvidence},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := decideFamilyRefit(c.first, c.evaluated, c.usable, c.allOn); got != c.want {
				t.Errorf("decision %q, want %q", got, c.want)
			}
		})
	}
}
