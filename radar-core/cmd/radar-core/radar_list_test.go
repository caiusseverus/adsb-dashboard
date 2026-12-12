package main

import "testing"

func TestTheBackendsRadarListIsKeptPerCode(t *testing.T) {
	e := newEngine()
	t.Cleanup(e.writer.Close)
	sendConfig(t, e, "IID_RADARS:14", map[string]interface{}{"radars": []interface{}{
		map[string]interface{}{"id": 1, "period_s": 4.023, "lat": 49.36, "lon": 1.17, "source": "fits"},
		map[string]interface{}{"id": 2, "period_s": 4.001, "lat": 51.2, "lon": 3.3, "source": "pin", "timing": true},
		map[string]interface{}{"id": 3, "period_s": -1.0, "lat": 51.2, "lon": 3.3, "source": "pin"}, // unreadable
		map[string]interface{}{"id": 4.5, "period_s": 4.0, "lat": 51.2, "lon": 3.3},                 // not an id
	}})
	got := e.radarLists[14]
	want := []listedRadar{{1, 4.023, 49.36, 1.17, false, false, nil}, {2, 4.001, 51.2, 3.3, true, true, nil}}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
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
