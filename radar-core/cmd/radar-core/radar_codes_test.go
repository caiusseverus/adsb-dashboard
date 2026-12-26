package main

import "testing"

// A backend that connects again names every code it has radars on.
func TestCodesWithoutRadarsAnyMoreAreClearedOnConnecting(t *testing.T) {
	e := newEngine()
	t.Cleanup(e.writer.Close)
	e.observations = newObservationStream()
	radar := map[string]interface{}{"id": 1, "period_s": 4.0, "lat": 0, "lon": 0}
	for _, key := range []string{"IID_RADARS:6", "IID_RADARS:7"} {
		sendConfig(t, e, key, map[string]interface{}{"radars": []interface{}{radar}})
	}
	sendConfig(t, e, "IID_RADARS:8", map[string]interface{}{"radars": []interface{}{}, "tentative": 1})
	kept := e.equalLanes[6][0]
	sendConfig(t, e, radarCodesKey, "nonsense")
	if len(e.radarLists) != 2 {
		t.Fatal("an unreadable list of codes cleared some")
	}
	sendConfig(t, e, radarCodesKey, []interface{}{6})
	if len(e.radarLists) != 1 || len(e.equalLanes[7]) != 0 || e.observations.tentative[8] != 0 {
		t.Fatalf("lists %v, lanes on 7: %d, tentative on 8: %d", e.radarLists, len(e.equalLanes[7]), e.observations.tentative[8])
	}
	if e.equalLanes[6][0] != kept {
		t.Fatal("the radar still listed lost its lane")
	}
}
