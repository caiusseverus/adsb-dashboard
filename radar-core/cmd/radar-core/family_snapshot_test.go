package main

import (
	"cmp"
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
	"github.com/caiusseverus/adsb-dashboard/radar-core/sitefit"
)

// The former critical section, retained as an output and contention control.
func referenceSnapshotLocked(s *familyShadow, iid uint8, rx [2]float64) (obs []sitefit.Obs, kept []famBurst, total int, generation uint64) {
	if s.rxSet && rx != s.rx {
		for code := range s.iids {
			s.clearLocked(code)
		}
	}
	s.rx, s.rxSet = rx, true
	state := s.iids[iid]
	if state == nil {
		return nil, nil, 0, 0
	}
	state.trim()
	total = len(state.bursts)
	obs = make([]sitefit.Obs, 0, total)
	kept = make([]famBurst, 0, total)
	ordered := slices.Clone(state.bursts)
	slices.SortStableFunc(ordered, func(a, b famBurst) int { return cmp.Compare(a.centroidUS, b.centroidUS) })
	for _, b := range ordered {
		if lat, lon, ok := b.position(s.fixes); ok {
			obs = append(obs, sitefit.Obs{ICAO: b.icao, T: b.centroidUS / 1e6, Lat: lat, Lon: lon})
			kept = append(kept, b)
		}
	}
	return obs, kept, total, state.generation
}

func TestFamilySnapshotPreservesTrimOrderAndPositionEvidence(t *testing.T) {
	s := newFamilyShadow("", "1", nil)
	s.fixes[1] = []famFix{{ts: 1000, lat: 20, lon: 30}, {ts: 1002, lat: 22, lon: 34}}
	s.fixes[2] = []famFix{{ts: 1000, lat: 20, lon: 30}, {ts: 1012, lat: 22, lon: 34}} // excessive gap
	s.fixes[4] = []famFix{{ts: 1000, lat: 20, lon: 30}, {ts: 1002, lat: 22, lon: 34}} // not needed for placed burst
	s.fixes[5] = []famFix{{ts: 1000, lat: 20, lon: 30}, {ts: 1002, lat: 22, lon: 34}} // other code only
	s.iids[7] = &familyIID{generation: 9, bursts: []famBurst{
		{icao: 1, centroidUS: 1e6, wall: -10000}, // trimmed despite low traffic fallback
		{icao: 1, centroidUS: 3e6, wall: 1001},   // bracketed
		{icao: 1, centroidUS: 1e6, wall: 1002},   // exact upper bracket
		{icao: 1, centroidUS: 3e6, wall: 1000},   // first fix is not bracketed
		{icao: 2, centroidUS: 1e6, wall: 1003},
		{icao: 3, centroidUS: 3e6, wall: 1003}, // missing history
		{icao: 4, centroidUS: 3e6, wall: 1003},
		{icao: 8, centroidUS: 3e6, wall: 1003},
	}}
	s.iids[7].bursts[6].setPosition(-4.25, 17, legacyFamilyWall)
	s.iids[7].bursts[7].setPosition(12, 18, legacyFamilyWall)
	s.iids[8] = &familyIID{bursts: []famBurst{{icao: 5, wall: 1001}}}
	wantObs, wantKept, wantTotal, wantGen := referenceSnapshotLocked(s, 7, famRx)
	input := s.captureSnapshotLocked(7, famRx)
	if wantTotal != 7 || wantGen != 9 || len(wantObs) != 4 || len(input.brackets) != 2 {
		t.Fatalf("bad fixture: want 7 retained, 4 positioned, only two usable brackets, input=%+v", input)
	}
	// Change storage the live producer actually mutates in place after the copy.
	s.fixes[1][1].lat = -42
	s.iids[7].bursts[0].centroidUS = 100e6
	s.clear(7)
	gotObs, gotKept, gotTotal, gotGen := input.resolve()
	if gotTotal != wantTotal || gotGen != wantGen || !reflect.DeepEqual(gotObs, wantObs) || !reflect.DeepEqual(gotKept, wantKept) {
		t.Fatalf("snapshot diverged: obs=%+v kept=%+v total=%d gen=%d", gotObs, gotKept, gotTotal, gotGen)
	}
	if s.current(familyJob{iid: 7, generation: gotGen}) {
		t.Fatal("old snapshot can publish after reset")
	}
	var calls int
	s.send = func(*protocol.SiteFit) { calls++ }
	s.publishFit(familyJob{iid: 7, generation: gotGen}, &protocol.SiteFit{}, nil)
	if calls != 0 {
		t.Fatal("old snapshot published")
	}
	if obs, kept, n, g := s.snapshot(7, famRx); obs == nil || kept == nil || n != 0 || g != 10 {
		t.Fatal("empty but known IID changed shape or generation")
	}
	if obs, kept, n, g := s.snapshot(19, famRx); obs != nil || kept != nil || n != 0 || g != 0 {
		t.Fatal("unknown IID changed shape")
	}
}

func TestFamilySnapshotMatchesReferenceAcrossManyPermutations(t *testing.T) {
	for _, n := range []int{20, 2000, 10000} {
		fixture := makeFamilySnapshotFixture(n, n/3, 50)
		for _, i := range []int{1, 3, 5, n - 1} {
			fixture.iids[7].bursts[i].centroidUS = fixture.iids[7].bursts[0].centroidUS
		}
		wantObs, wantKept, wantN, wantGen := referenceSnapshotLocked(fixture, 7, famRx)
		obs, kept, n, gen := fixture.snapshot(7, famRx)
		if n != wantN || gen != wantGen || !reflect.DeepEqual(obs, wantObs) || !reflect.DeepEqual(kept, wantKept) {
			t.Fatalf("snapshot order or observation changed for %d bursts", n)
		}
	}
}

func TestFamilySnapshotCanResolveDuringIngestionAndReset(t *testing.T) {
	s := newFamilyShadow("", "1", nil)
	// Drive actual trimming/settling and oscillator-generation changes while
	// holding older materialization inputs; race detector checks ownership.
	ready := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-ready
		for i := range 4000 {
			at := 1000 + float64(i)
			s.observePosition(1, 51, 2, at)
			s.observeBurst(7, 1, at*1e6, at*1e6, time.Unix(int64(at), 0), nil)
			if i%887 == 0 {
				s.clear(7)
			}
		}
	}()
	close(ready)
	for range 160 {
		obs, kept, _, _ := s.snapshot(7, famRx)
		if len(obs) != len(kept) {
			t.Fatal("observation/burst correspondence lost")
		}
		for i := range kept {
			if obs[i].T != kept[i].centroidUS/1e6 || obs[i].ICAO != kept[i].icao {
				t.Fatal("observation provenance mismatch")
			}
		}
	}
	wg.Wait()
}

func makeFamilySnapshotFixture(bursts, unplaced, aircraft int) *familyShadow {
	s := newFamilyShadow("", "1", nil)
	rng := rand.New(rand.NewSource(1234))
	const start = 2000.0
	state := &familyIID{bursts: make([]famBurst, bursts)}
	s.iids[7] = state
	for i := range state.bursts {
		// Locally disordered receiver timestamps, increasing wall arrival.
		wall := start + float64(i)*800/float64(bursts)
		rx := wall + float64(rng.Intn(240)-120)*0.01
		b := famBurst{icao: uint32(i%aircraft + 1), wall: wall, centroidUS: rx * 1e6}
		if i < bursts-unplaced {
			b.setPosition(51, 2, legacyFamilyWall)
		}
		state.bursts[i] = b
	}
	for a := 1; a <= aircraft; a++ {
		fixes := make([]famFix, 300)
		for i := range fixes {
			fixes[i] = famFix{ts: start + 500 + float64(i), lat: 51.0 + float64(i)/10000, lon: 2}
		}
		s.fixes[uint32(a)] = fixes
	}
	return s
}

// Reports snapshot cost plus the lock hold and wait of a scheduled goroutine
// competing for that mutex. Run with fixed -benchtime and GOMAXPROCS for
// comparisons; absolute times are synthetic host measurements only.
func BenchmarkFamilySnapshotContention(b *testing.B) {
	for _, tc := range []struct {
		name                       string
		bursts, unplaced, aircraft int
	}{
		{"quiet_mixed", 1000, 180, 60},
		{"busy_settled", 50000, 0, 300},
		{"busy_mixed", 50000, 5000, 300},
		{"busy_unplaced", 50000, 50000, 1000},
	} {
		for _, copyOnly := range []bool{false, true} {
			b.Run(fmt.Sprintf("%s/copy_only=%t", tc.name, copyOnly), func(b *testing.B) {
				s := makeFamilySnapshotFixture(tc.bursts, tc.unplaced, tc.aircraft)
				incoming := make(chan struct{})
				trying := make(chan struct{})
				waits := make(chan time.Duration)
				go func() {
					for range incoming {
						start := time.Now()
						trying <- struct{}{}
						s.mu.Lock()
						elapsed := time.Since(start)
						s.mu.Unlock()
						waits <- elapsed
					}
				}()
				var holdSamples, waitSamples []time.Duration
				for b.Loop() {
					s.mu.Lock()
					incoming <- struct{}{}
					<-trying
					start := time.Now()
					if copyOnly {
						snap := s.captureSnapshotLocked(7, famRx)
						holdSamples = append(holdSamples, time.Since(start))
						s.mu.Unlock()
						snap.resolve()
					} else {
						referenceSnapshotLocked(s, 7, famRx)
						holdSamples = append(holdSamples, time.Since(start))
						s.mu.Unlock()
					}
					waitSamples = append(waitSamples, <-waits)
				}
				close(incoming)
				for _, metric := range []struct {
					name string
					data []time.Duration
				}{{"hold", holdSamples}, {"wait", waitSamples}} {
					slices.Sort(metric.data)
					for _, pct := range []int{95, 99} {
						index := (len(metric.data)*pct+99)/100 - 1
						b.ReportMetric(float64(metric.data[index].Nanoseconds())/1000, fmt.Sprintf("%s_p%d_us", metric.name, pct))
					}
				}
				b.ReportAllocs()
			})
		}
	}
}
