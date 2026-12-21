package main

import (
	"reflect"
	"testing"
)

func TestTheBackendsRadarListIsKeptPerCode(t *testing.T) {
	e := newEngine()
	t.Cleanup(e.writer.Close)
	sendConfig(t, e, "IID_RADARS:14", map[string]interface{}{"radars": []interface{}{
		map[string]interface{}{"id": 1, "period_s": 4.023, "lat": 49.36, "lon": 1.17, "source": "fits",
			"beam_deg": -3.0},
		map[string]interface{}{"id": 2, "period_s": 4.001, "lat": 51.2, "lon": 3.3, "source": "pin",
			// its other speed kept; itself, one within 0.5 % and one past 2 % left out
			"speeds_s": []interface{}{4.001, 4.04, 4.0012, 5.0}, "beam_deg": 10.4},
		map[string]interface{}{"id": 3, "period_s": -1.0, "lat": 51.2, "lon": 3.3, "source": "pin"}, // unreadable
		map[string]interface{}{"id": 4.5, "period_s": 4.0, "lat": 51.2, "lon": 3.3},                 // not an id
	}})
	got := e.radarLists[14]
	want := []listedRadar{
		{id: 1, periodS: 4.023, lat: 49.36, lon: 1.17},
		{id: 2, periodS: 4.001, lat: 51.2, lon: 3.3, pinned: true, otherSpeedsS: []float64{4.04}, beamDeg: 10.4},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}

	sendConfig(t, e, "IID_RADARS:14", nil)
	if _, ok := e.radarLists[14]; ok {
		t.Fatal("an empty value clears the code's list")
	}
	sendConfig(t, e, "IID_RADARS:300", map[string]interface{}{"radars": []interface{}{
		map[string]interface{}{"id": 1, "period_s": 4.0, "lat": 51.0, "lon": 1.0},
	}})
	if len(e.radarLists) != 0 {
		t.Fatal("a code outside 0-255 is refused")
	}
}
