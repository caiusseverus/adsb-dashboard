// Package geometry models straight radio rays on the WGS84 ellipsoid.
// Distances and heights are metres, times are seconds, and input latitude
// and longitude are geodetic degrees. Use separate surface-distance functions
// for map display, ground-distance thresholds and site matching.
package geometry

import "math"

const (
	semiMajorM = 6378137.0
	flattening = 1 / 298.257223563
	e2         = flattening * (2 - flattening)
	lightMPS   = 299792458.0
)

// Point requires an explicit ellipsoidal height. nil means unknown, not zero.
// Callers must resolve provenance, vertical datum and freshness before use:
// neither a barometric altitude nor uncorrected terrain is an ellipsoid height.
type Point struct {
	LatDeg, LonDeg   float64
	EllipsoidHeightM *float64
}

// ECEF is a precomputed Earth-centred, Earth-fixed position. Its zero value
// is invalid. Components are private so that ENU vectors, degrees and unit
// sphere positions cannot be inadvertently supplied as ECEF coordinates.
type ECEF struct{ x, y, z float64 }

func (v ECEF) dot(w ECEF) float64 { return v.x*w.x + v.y*w.y + v.z*w.z }
func (v ECEF) sub(w ECEF) ECEF    { return ECEF{v.x - w.x, v.y - w.y, v.z - w.z} }

// Frame is a station and its local geodetic east, north, up basis.
type Frame struct {
	origin, east, north, up ECEF
}

func (p Point) prepare() (pos ECEF, sinLat, cosLat, sinLon, cosLon float64, ok bool) {
	if p.EllipsoidHeightM == nil || !(math.Abs(p.LatDeg) <= 90 && math.Abs(p.LonDeg) <= 180) {
		return
	}
	h := *p.EllipsoidHeightM
	// This terrestrial model excludes heights inside the ellipsoid's
	// evolute and values large enough to overflow a squared slant range.
	if !(h > -semiMajorM*(1-e2) && h < math.Sqrt(math.MaxFloat64)/4) {
		return
	}
	sinLat, cosLat = math.Sincos(p.LatDeg * math.Pi / 180)
	sinLon, cosLon = math.Sincos(p.LonDeg * math.Pi / 180)
	n := semiMajorM / math.Sqrt(1-e2*sinLat*sinLat)
	pos = ECEF{(n + h) * cosLat * cosLon, (n + h) * cosLat * sinLon, (n*(1-e2) + h) * sinLat}
	ok = true
	return
}

// Position prepares an aircraft or receiver for repeated distance calculations.
func (p Point) Position() (ECEF, bool) {
	pos, _, _, _, _, ok := p.prepare()
	return pos, ok
}

// Frame prepares a station. At a pole the specified longitude defines its meridian.
func (p Point) Frame() (Frame, bool) {
	pos, sp, cp, sl, cl, ok := p.prepare()
	if !ok {
		return Frame{}, false
	}
	return Frame{
		origin: pos,
		east:   ECEF{-sl, cl, 0},
		north:  ECEF{-sp * cl, -sp * sl, cp},
		up:     ECEF{cp * cl, cp * sl, sp},
	}, true
}

// ENU returns a local displacement in metres. The up component is a projection
// onto the station normal, not a difference of ellipsoid heights.
func (s Frame) ENU(target ECEF) (east, north, up float64, ok bool) {
	if s.origin == (ECEF{}) || target == (ECEF{}) {
		return 0, 0, 0, false
	}
	d := target.sub(s.origin)
	return d.dot(s.east), d.dot(s.north), d.dot(s.up), true
}

// SlantM returns straight-line range, including for a target directly overhead.
func (p ECEF) SlantM(other ECEF) (float64, bool) {
	if p == (ECEF{}) || other == (ECEF{}) {
		return 0, false
	}
	d := other.sub(p)
	return math.Sqrt(d.dot(d)), true
}

// TurnRange returns signed turns clockwise from north and slant range in metres.
// The azimuth is undefined directly overhead or below (including near-zero
// round-off from projecting a vertical ray); no bearing is invented.
func (s *Frame) TurnRange(target ECEF) (turn, metres float64, ok bool) {
	if s.origin == (ECEF{}) || target == (ECEF{}) {
		return 0, 0, false
	}
	d := target.sub(s.origin)
	e, n := d.dot(s.east), d.dot(s.north)
	// One tenth of a micrometre is far below sensor precision, but comfortably
	// above cancellation noise when subtracting Earth-sized ECEF coordinates.
	if e*e+n*n < 1e-14 {
		return 0, 0, false
	}
	return math.Atan2(e, n) / (2 * math.Pi), math.Sqrt(d.dot(d)), true
}

// Path returns the radar bearing and two-leg propagation delay, excluding
// transponder turnaround. Fits can cache the second leg via SlantM when the
// aircraft/receiver pair is reused across many candidate sites.
func (s *Frame) Path(aircraft, receiver ECEF) (turn, delayS float64, ok bool) {
	turn, outbound, ok := s.TurnRange(aircraft)
	if !ok {
		return 0, 0, false
	}
	inbound, ok := aircraft.SlantM(receiver)
	if !ok {
		return 0, 0, false
	}
	return turn, (outbound + inbound) / lightMPS, true
}
