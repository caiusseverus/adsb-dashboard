package sitefit

import "math"

// Obs is one burst with the aircraft's position at that instant. T is seconds
// on the IID's clock.
type Obs struct {
	ICAO        uint32
	T, Lat, Lon float64
}

// minWindowAircraft matches the offline fit: a rotation with fewer aircraft is
// dropped.
const minWindowAircraft = minObservations + 1

// WindowSweeps groups bursts, in time order, into windows of one period and
// keeps each aircraft's first burst per window. Bursts of other radars that
// share the code land at unrelated phases; the fit's capped loss absorbs them,
// so callers need not remove them.
func WindowSweeps(obs []Obs, period, rxLat, rxLon float64) []Sweep {
	if !finite(period, rxLat, rxLon) || period <= 0 {
		return nil
	}
	receiver := unit(rxLat, rxLon)
	var out []Sweep
	for i := 0; i < len(obs); {
		window := math.Floor(obs[i].T / period)
		start := window * period
		var all []aircraft
		var seen []uint32
		j := i
		for ; j < len(obs) && math.Floor(obs[j].T/period) == window; j++ {
			o := obs[j]
			if !finite(o.T, o.Lat, o.Lon) {
				continue
			}
			dup := false
			for _, id := range seen {
				if id == o.ICAO {
					dup = true
					break
				}
			}
			if dup {
				continue
			}
			seen = append(seen, o.ICAO)
			pos := unit(o.Lat, o.Lon)
			all = append(all, aircraft{pos, (o.T - start) - chordKM(pos, receiver)/lightKMS})
		}
		i = j
		if len(all) >= minWindowAircraft {
			out = append(out, Sweep{period: period, rxLat: rxLat, rxLon: rxLon, aircraft: thin(all)})
		}
	}
	return out
}
