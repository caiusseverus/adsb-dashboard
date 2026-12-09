package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/fm"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

func TestSiteTraceScopeAndReplay(t *testing.T) {
	if newSiteAcquisitionTrace("").enabledFor(26) {
		t.Fatal("trace is enabled by default")
	}
	path := filepath.Join(t.TempDir(), "trace.json")
	engine := newEngine()
	engine.siteTrace = newSiteAcquisitionTrace(path)
	if !engine.siteTrace.enabledFor(26) || !engine.siteTrace.enabledFor(60) || engine.siteTrace.enabledFor(27) {
		t.Fatal("unexpected IID selection")
	}

	solver := fm.NewState(51.4, -0.2, true)
	age := float32(1.25)
	for index := uint32(1); index <= siteTraceFrameLimit+2; index++ {
		input := &protocol.FrameReady{
			IID: 26, FrameIndex: index, PeriodS: 4.98,
			RefICAO: 10, RefLat: 51.5, RefLon: -0.1, RefPosAgeS: &age,
			RefArrivalUS: float64(index) * 5e6, Quality: "good",
		}
		input.Observations = []protocol.FrameObservation{
			{ICAO: 11, Lat: 51.3, Lon: -0.2, ArrivalUS: input.RefArrivalUS + 1e6, NReplies: 9, PosAgeS: 2.25},
			{ICAO: 12, Lat: 51.1, Lon: 0.05, ArrivalUS: input.RefArrivalUS + 2e6, NReplies: 5, PosAgeS: 1.5},
			{ICAO: 13, Lat: 51.6, Lon: 0.15, ArrivalUS: input.RefArrivalUS + 3e6, NReplies: 3, PosAgeS: 1.75},
		}
		var origin fm.ReceiverGeometry
		result, _ := solver.ProcessFrameWithReceiver(input, &origin)
		engine.siteTrace.record(input, result, origin)
	}
	oversized := &protocol.FrameReady{IID: 26, Observations: make([]protocol.FrameObservation, siteTraceMaxObservations+1)}
	engine.siteTrace.record(oversized, nil, fm.ReceiverGeometry{})

	if err := writeSiteTrace(path, engine.siteTraceSnapshot()); err != nil {
		t.Fatal(err)
	}
	bytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var snapshot siteTraceSnapshot
	if err := json.Unmarshal(bytes, &snapshot); err != nil {
		t.Fatal(err)
	}
	row := snapshot.IIDs[26]
	if snapshot.Version != 1 || len(row.Frames) != siteTraceFrameLimit || row.Frames[0].Frame.FrameIndex != 3 ||
		row.EvictedFrames != 2 || row.OversizedFrames != 1 || len(snapshot.IIDs[60].Frames) != 0 {
		t.Fatal("unexpected trace scope, retention or frame order")
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("trace file permissions: %v, %v", info, err)
	}
	for _, entry := range row.Frames {
		r := entry.Receiver
		if r != (fm.ReceiverGeometry{Lat: 51.4, Lon: -0.2, Present: true}) {
			t.Fatalf("unexpected solver receiver: %+v", r)
		}
		if entry.Frame.Observations[0].NReplies != 9 || entry.Frame.Observations[0].PosAgeS != 2.25 ||
			entry.Frame.RefPosAgeS == nil || *entry.Frame.RefPosAgeS != age {
			t.Fatal("solver input metadata lost in trace")
		}
		replay, _ := fm.NewState(r.Lat, r.Lon, r.Present).ProcessFrame(entry.Frame)
		replay.ProcessedAt = entry.Result.ProcessedAt
		if !reflect.DeepEqual(replay, entry.Result) {
			t.Fatalf("frame %d replay differs: %+v / %+v", entry.Frame.FrameIndex, replay, entry.Result)
		}
	}
}

func TestConfiguredSiteTraceSelection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trace.json")
	for _, test := range []struct {
		path, selection string
		want            []uint8
	}{
		{"", "61", nil},
		{path, "", []uint8{26, 60}},
		{path, "61", []uint8{61}},
		{path, " 61, 1 ", []uint8{61, 1}},
		{path, "61,61", nil},
		{path, "1,7,9,61", []uint8{1, 7, 9, 61}},
		{path, "1,7,9,61,26", nil},
		{path, "61,", nil},
		{path, "256", nil},
		{path, "-1", nil},
	} {
		t.Run(test.selection, func(t *testing.T) {
			trace := configuredSiteAcquisitionTrace(test.path, test.selection)
			if len(test.want) == 0 {
				if trace != nil {
					t.Fatal("trace should be disabled")
				}
				return
			}
			if trace == nil || len(trace.frames) != len(test.want) {
				t.Fatal("incorrect trace selection")
			}
			for _, iid := range test.want {
				if !trace.enabledFor(iid) {
					t.Fatalf("IID %d was not selected", iid)
				}
			}
		})
	}
}

func TestSiteTraceOptsOnlySelectedBuildersIntoRawReplies(t *testing.T) {
	worker := newEngine()
	worker.siteTrace = configuredSiteAcquisitionTrace(filepath.Join(t.TempDir(), "trace.json"), "61")
	signal := float32(-22)
	for _, iid := range []uint8{61, 26} {
		worker.onRadarEvent(&protocol.RadarEvent{IID: iid, ICAO: 1, ArrivalUS: 1e6, SignalDBFS: &signal})
		fired := worker.builders[iid].ExpireThrough(10e6)
		if len(fired) != 1 {
			t.Fatalf("IID %d: got %d bursts", iid, len(fired))
		}
		raw := fired[0].RawReplies
		if iid == 61 {
			if len(raw) != 1 || !raw[0].HasSignal || raw[0].SignalDBFS != -22 || raw[0].OffsetUS != 0 {
				t.Fatalf("selected IID missing raw reply: %+v", raw)
			}
		} else if len(raw) != 0 {
			t.Fatalf("unselected IID retained raw replies: %+v", raw)
		}
	}
}
