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

// sweepTurns are the window lengths, in turns, that BestSweeps tries.
var sweepTurns = [...]int{1, 2, 4, 8}

// WindowSweeps groups bursts, in time order, into windows of one period and
// keeps each aircraft's first burst per window. Bursts of other radars that
// share the code land at unrelated phases; the fit's capped loss absorbs them,
// so callers need not remove them.
func WindowSweeps(obs []Obs, period, rxLat, rxLon float64) []Sweep {
	return TurnSweeps(obs, period, 1, rxLat, rxLon)
}

// BestSweeps builds sweeps of 1, 2, 4 or 8 turns, whichever gives the most,
// the fewest turns on a tie. A quiet code seldom hears enough aircraft in one
// turn; over a few turns it does. It returns the sweeps and their turns.
func BestSweeps(obs []Obs, period, rxLat, rxLon float64) ([]Sweep, int) {
	var best []Sweep
	bestTurns := 1
	for _, turns := range sweepTurns {
		if sweeps := TurnSweeps(obs, period, turns, rxLat, rxLon); len(sweeps) > len(best) {
			best, bestTurns = sweeps, turns
		}
	}
	return best, bestTurns
}

// TurnSweeps is WindowSweeps with windows of several turns. Phases are compared
// modulo the period, so bursts from different turns of a window line up as if
// heard in one; the period is known far better than the timing tolerance.
func TurnSweeps(obs []Obs, period float64, turns int, rxLat, rxLon float64) []Sweep {
	return turnSweeps(obs, period, turns, rxLat, rxLon, nil)
}

// An optional trace reuses the actual selection rules for fit diagnostics.
// Normal searches never allocate a second copy of their raw samples.
func turnSweeps(obs []Obs, period float64, turns int, rxLat, rxLon float64, trace *[][]Obs) []Sweep {
	if !finite(period, rxLat, rxLon) || period <= 0 || turns < 1 {
		return nil
	}
	receiver := unit(rxLat, rxLon)
	span := period * float64(turns)
	var out []Sweep
	for i := 0; i < len(obs); {
		window := math.Floor(obs[i].T / span)
		start := window * span
		var all []aircraft
		var seen []uint32
		var raw []Obs
		j := i
		for ; j < len(obs) && math.Floor(obs[j].T/span) == window; j++ {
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
			if trace != nil {
				raw = append(raw, o)
			}
			pos := unit(o.Lat, o.Lon)
			all = append(all, aircraft{pos, ellipsoid(o.Lat, o.Lon), (o.T - start) - chordKM(pos, receiver)/lightKMS})
		}
		i = j
		if len(all) >= minWindowAircraft {
			if trace != nil {
				*trace = append(*trace, thin(raw))
			}
			out = append(out, Sweep{period: period, rxLat: rxLat, rxLon: rxLon, aircraft: thin(all)})
		}
	}
	return out
}
