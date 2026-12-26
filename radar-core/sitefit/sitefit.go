// Package sitefit estimates a stationary radar site from many sweeps at once.
//
// For a candidate site every aircraft in a sweep implies a beam phase
// (arrival time less its turn fraction and path delay). The correct site makes
// those phases agree within each sweep. It is a port of the offline experiment
// that was validated against saved sites; distances are km and times seconds.
package sitefit

import (
	"math"
	"math/bits"
	"slices"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// ModelVersion numbers the fit model: bump it whenever a change moves where
// fits of the same bursts land, so that the backend does not mix fits from the
// old and new models in one radar's place and spread.
//
//	1: bearings on a sphere (before 5260d62); fits from before versioning
//	2: bearings on the WGS84 ellipsoid
const ModelVersion = 2

const (
	earthDiameterKM = 12742.0
	lightKMS        = 299792.458
	capS            = 0.09 // capped absolute loss

	// WGS84 ellipsoid, km, for bearings: a radar's antenna turns in its level
	// plane, square to the ellipsoid normal, not to the line from Earth's centre.
	wgsA  = 6378.137
	wgsF  = 1 / 298.257223563
	wgsE2 = wgsF * (2 - wgsF)

	maxAircraft     = 24
	minObservations = 3

	halfLat = 4.0 // search half-widths around the receiver (about 445 km)
	halfLon = 6.5
	gridKM  = 8.0
	starts  = 24

	agreeKM = 2.0
	// agreeShare widens agreeKM for distant radars whose fit is good (mean
	// timing disagreement under widenLossS): seen from one side, their distance
	// is less certain than their bearing, so halves of a good fit differ more.
	// Scored on 2,206 logged fits of 23 pinned radars, this kept 92.9 % of the
	// fits within 5 km of their pin (85 % before) and passed 4 that were
	// 5-6.5 km off. The residual limit keeps out fits that land on the wrong
	// radar, seen live at 22-39 ms; right ones were 4-7 ms.
	//
	// Raised to 40 ms (2026-12-15). Those wrong fits were code-level fits from
	// before families split a code's radars by period. Scored on families over
	// sliding windows at two stations, against both stations' pins: at a station
	// where most radars turn at 4.61-4.62 s, other radars' bursts sit in each
	// family and right fits had losses of 20-51 ms, so 20 ms refused right fits;
	// 40 ms kept 90 % of right families there (79 % at 20 ms) and 93 % here
	// (92 %), and every fit it newly accepted that has a pin was 0-5.2 km from
	// it. The share of accepted fits within 5 km of their pin did not change. The
	// one wrong fit it let through was anticlockwise; Usable now requires a
	// clockwise fit (no right fit on either station was anticlockwise). At 60 ms
	// a fit more than 25 km from its pin got through.
	agreeShare = 0.02
	widenLossS = 0.040
	goodS      = 0.06
)

type vec struct{ x, y, z float64 }

func (a vec) dot(b vec) float64 { return a.x*b.x + a.y*b.y + a.z*b.z }

func unit(lat, lon float64) vec {
	sinLat, cosLat := math.Sincos(lat * math.Pi / 180)
	sinLon, cosLon := math.Sincos(lon * math.Pi / 180)
	return vec{cosLat * cosLon, cosLat * sinLon, sinLat}
}

// ellipsoid is a sea-level WGS84 position in Earth-centred, Earth-fixed km.
func ellipsoid(lat, lon float64) vec {
	sinLat, cosLat := math.Sincos(lat * math.Pi / 180)
	sinLon, cosLon := math.Sincos(lon * math.Pi / 180)
	n := wgsA / math.Sqrt(1-wgsE2*sinLat*sinLat)
	return vec{n * cosLat * cosLon, n * cosLat * sinLon, n * (1 - wgsE2) * sinLat}
}

// site is a candidate position with its local east and north axes. The axes
// are geodetic, so they span the WGS84 level plane at the site; ground is the
// site on the ellipsoid, for bearings.
type site struct{ up, east, north, ground vec }

func newSite(lat, lon float64) site {
	sinLat, cosLat := math.Sincos(lat * math.Pi / 180)
	sinLon, cosLon := math.Sincos(lon * math.Pi / 180)
	return site{
		up:     vec{cosLat * cosLon, cosLat * sinLon, sinLat},
		east:   vec{-sinLon, cosLon, 0},
		north:  vec{-sinLat * cosLon, -sinLat * sinLon, cosLat},
		ground: ellipsoid(lat, lon),
	}
}

// turnAt is the bearing from the site to ground (an ellipsoid position), in
// turns clockwise from north, between -0.5 and 0.5. It is the azimuth in the
// site's level plane of the line between the two points on the ellipsoid.
// Taking it on the sphere instead, with geodetic latitudes, is off by up to
// 0.07 degrees, varying with azimuth; on synthetic sweeps that moved fits
// 200-550 m. Heights are left out: 40,000 ft changes it by under 0.0002
// degrees.
func (at site) turnAt(ground vec) float64 {
	d := vec{ground.x - at.ground.x, ground.y - at.ground.y, ground.z - at.ground.z}
	return math.Atan2(d.dot(at.east), d.dot(at.north)) / (2 * math.Pi)
}

func chordKM(a, b vec) float64 {
	x, y, z := a.x-b.x, a.y-b.y, a.z-b.z
	return earthDiameterKM * math.Asin(math.Min(1, math.Sqrt(x*x+y*y+z*z)/2))
}

// DistanceKM is the great-circle distance between two positions.
func DistanceKM(lat1, lon1, lat2, lon2 float64) float64 {
	return chordKM(unit(lat1, lon1), unit(lat2, lon2))
}

type aircraft struct {
	pos    vec     // unit sphere, for path lengths
	ground vec     // on the ellipsoid, for bearings
	t      float64 // arrival relative to the reference, receive path removed
}

// Sweep is one rotation's usable observations.
type Sweep struct {
	period       float64
	rxLat, rxLon float64
	aircraft     []aircraft
}

// Aircraft is the number of aircraft kept from the frame.
func (s Sweep) Aircraft() int { return len(s.aircraft) }

// Receiver is the receiver position the sweep was timed at.
func (s Sweep) Receiver() (float64, float64) { return s.rxLat, s.rxLon }

func finite(values ...float64) bool {
	for _, v := range values {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return false
		}
	}
	return true
}

// NewSweep copies what the fit needs from a frame. Large frames are thinned
// evenly, always keeping the reference.
func NewSweep(frame *protocol.FrameReady, rxLat, rxLon float64) (Sweep, bool) {
	s := Sweep{period: frame.PeriodS, rxLat: rxLat, rxLon: rxLon}
	if !finite(frame.PeriodS, frame.RefArrivalUS, frame.RefLat, frame.RefLon) || frame.PeriodS <= 0 {
		return s, false
	}
	receiver := unit(rxLat, rxLon)
	all := make([]aircraft, 0, len(frame.Observations)+1)
	add := func(lat, lon, arrivalUS float64) {
		if !finite(lat, lon, arrivalUS) {
			return
		}
		pos := unit(lat, lon)
		all = append(all, aircraft{pos, ellipsoid(lat, lon), (arrivalUS-frame.RefArrivalUS)/1e6 - chordKM(pos, receiver)/lightKMS})
	}
	add(frame.RefLat, frame.RefLon, frame.RefArrivalUS)
	for _, o := range frame.Observations {
		add(o.Lat, o.Lon, o.ArrivalUS)
	}
	if len(all) < minObservations+1 {
		return s, false
	}
	s.aircraft = thin(all)
	return s, true
}

// thin keeps maxAircraft evenly spaced entries, always including the first
// and last.
func thin[T any](all []T) []T {
	if len(all) <= maxAircraft {
		return all
	}
	kept := make([]T, maxAircraft)
	for i := range kept {
		kept[i] = all[i*(len(all)-1)/(maxAircraft-1)]
	}
	return kept
}

// wrap folds a phase into [0, period).
func wrap(v, period float64) float64 { return v - period*math.Floor(v/period) }

// phases writes each aircraft's implied beam phase, within [0, period), for
// both directions.
func (s *Sweep) phases(at site, cw, ccw []float64) {
	for i, a := range s.aircraft {
		turn := at.turnAt(a.ground)
		base := a.t - chordKM(a.pos, at.up)/lightKMS
		cw[i] = wrap(base-s.period*turn, s.period)
		if ccw != nil {
			ccw[i] = wrap(base+s.period*turn, s.period)
		}
	}
}

// medoid returns the phase with the smallest capped circular distance to the
// others, and that summed distance. Phases must be within [0, period), which
// keeps this inner loop free of a general remainder.
//
// Phases further apart than capS all count the same, so each is first scored
// against those near it only, found by sorting them into bins. The full sum, in
// the order given, is then taken only for those whose score is the best or
// within rounding of it.
func medoid(r []float64, period float64) (float64, float64) {
	const (
		few      = 8 // below this, comparing every pair is quicker
		maxBins  = 64
		rounding = 1e-9 // far above the error of any sum here, far below a real difference
	)
	bins := min(int(period/capS), maxBins)
	if len(r) < few || len(r) > maxAircraft || bins < 3 {
		return medoidOf(r, r, period)
	}
	var members [maxBins]uint32 // which phases are in each bin
	var bin [maxAircraft]int
	scale := float64(bins) / period
	for i, v := range r {
		bin[i] = min(int(v*scale), bins-1)
		members[bin[i]] |= 1 << i
	}
	var score [maxAircraft]float64 // how much nearer than capS the others are, summed
	best := 0.0
	for i, c := range r {
		before, after := bin[i]-1, bin[i]+1
		if before < 0 {
			before = bins - 1
		}
		if after == bins {
			after = 0
		}
		// Each pair is measured once and counts for both.
		for near := (members[before] | members[bin[i]] | members[after]) >> (i + 1) << (i + 1); near != 0; near &= near - 1 {
			j := bits.TrailingZeros32(near)
			d := math.Abs(r[j] - c)
			if d > period/2 {
				d = period - d
			}
			if d < capS {
				score[i] += capS - d
				score[j] += capS - d
			}
		}
		best = max(best, score[i])
	}
	var likely [maxAircraft]float64
	n := 0
	for i, c := range r {
		if score[i] >= best-rounding {
			likely[n] = c
			n++
		}
	}
	return medoidOf(likely[:n], r, period)
}

// medoidOf is medoid with the choice limited to some of the phases.
func medoidOf(choice, r []float64, period float64) (float64, float64) {
	best, bestSum := 0.0, math.Inf(1)
	for _, c := range choice {
		sum := 0.0
		for _, v := range r {
			d := math.Abs(v - c)
			if d > period/2 {
				d = period - d
			}
			sum += min(d, capS)
			if sum >= bestSum {
				break
			}
		}
		if sum < bestSum {
			best, bestSum = c, sum
		}
	}
	return best, bestSum
}

// loss is the mean per-aircraft capped timing disagreement over all sweeps.
func loss(sweeps []Sweep, lat, lon float64, dir int) float64 {
	at := newSite(lat, lon)
	var cw, ccw [maxAircraft]float64
	total := 0.0
	for i := range sweeps {
		s := &sweeps[i]
		n := len(s.aircraft)
		r := cw[:n]
		if dir < 0 {
			s.phases(at, cw[:n], ccw[:n])
			r = ccw[:n]
		} else {
			s.phases(at, r, nil)
		}
		_, sum := medoid(r, s.period)
		total += sum / float64(n)
	}
	return total / float64(len(sweeps))
}

// Fit is one site estimate.
type Fit struct {
	Lat     float64 `json:"lat"`
	Lon     float64 `json:"lon"`
	Dir     int     `json:"dir"`
	LossS   float64 `json:"loss_s"`
	AtBound bool    `json:"at_bound"` // beyond the search area around the receiver
}

type candidate struct {
	value, lat, lon float64
	dir             int
}

func steps(low, high, step float64) []float64 {
	out := make([]float64, int(math.Ceil((high-low)/step)))
	for i := range out {
		out[i] = low + float64(i)*step
	}
	return out
}

// coarse evaluates a grid centred on the receiver in both rotation directions.
func coarse(sweeps []Sweep) []candidate {
	rlat, rlon := sweeps[0].rxLat, sweeps[0].rxLon
	lats := steps(rlat-halfLat, rlat+halfLat, gridKM/111.2)
	lons := steps(rlon-halfLon, rlon+halfLon, gridKM/(111.2*math.Cos(rlat*math.Pi/180)))
	all := make([]candidate, 0, 2*len(lats)*len(lons))
	var cw, ccw [maxAircraft]float64
	for _, lat := range lats {
		for _, lon := range lons {
			at := newSite(lat, lon)
			var sum [2]float64
			for i := range sweeps {
				s := &sweeps[i]
				n := len(s.aircraft)
				s.phases(at, cw[:n], ccw[:n])
				_, a := medoid(cw[:n], s.period)
				_, b := medoid(ccw[:n], s.period)
				sum[0] += a / float64(n)
				sum[1] += b / float64(n)
			}
			all = append(all,
				candidate{sum[0] / float64(len(sweeps)), lat, lon, 1},
				candidate{sum[1] / float64(len(sweeps)), lat, lon, -1})
		}
	}
	return coarseStarts(all)
}

func coarseStarts(all []candidate) []candidate {
	slices.SortFunc(all, func(a, b candidate) int {
		switch {
		case a.value < b.value:
			return -1
		case a.value > b.value:
			return 1
		default:
			return 0
		}
	})
	return all[:min(starts, len(all))]
}

// coarseWithHalves reuses each sweep's candidate-specific phases and medoid
// scores for the full search and the corresponding chronological half. Sum
// each group's terms in original sweep order; adding the two half sums would
// change floating point rounding, tie order and potentially the chosen start.
func coarseWithHalves(sweeps []Sweep) [3][]candidate {
	half := len(sweeps) / 2
	rlat, rlon := sweeps[0].Receiver()
	if lat, lon := sweeps[half].Receiver(); rlat != lat || rlon != lon {
		// Do not assume a common grid if a caller violates the input contract.
		return [3][]candidate{coarse(sweeps), coarse(sweeps[:half]), coarse(sweeps[half:])}
	}
	lats := steps(rlat-halfLat, rlat+halfLat, gridKM/111.2)
	lons := steps(rlon-halfLon, rlon+halfLon, gridKM/(111.2*math.Cos(rlat*math.Pi/180)))
	counts := [3]float64{float64(len(sweeps)), float64(half), float64(len(sweeps) - half)}
	var cw, ccw [maxAircraft]float64
	scores := make([][3][2]float64, 0, len(lats)*len(lons))
	for _, lat := range lats {
		for _, lon := range lons {
			at := newSite(lat, lon)
			var sum [3][2]float64
			group := 1
			for i := range sweeps {
				if i == half {
					group = 2
				}
				s := &sweeps[i]
				n := len(s.aircraft)
				s.phases(at, cw[:n], ccw[:n])
				_, a := medoid(cw[:n], s.period)
				_, b := medoid(ccw[:n], s.period)
				a /= float64(n)
				b /= float64(n)
				sum[0][0] += a
				sum[0][1] += b
				sum[group][0] += a
				sum[group][1] += b
			}
			scores = append(scores, sum)
		}
	}

	// Reuse one ranking buffer while retaining exactly the old insertion,
	// sort and tie behaviour for every group.
	ranked := make([]candidate, 0, 2*len(scores))
	var out [3][]candidate
	for group, n := range counts {
		ranked = ranked[:0]
		i := 0
		for _, lat := range lats {
			for _, lon := range lons {
				s := scores[i][group]
				ranked = append(ranked, candidate{s[0] / n, lat, lon, 1}, candidate{s[1] / n, lat, lon, -1})
				i++
			}
		}
		out[group] = slices.Clone(coarseStarts(ranked))
	}
	return out
}

// Solve fits one site to the sweeps: coarse grid, then local refinement.
func Solve(sweeps []Sweep) Fit {
	return solveStarts(sweeps, coarse(sweeps))
}

func solveStarts(sweeps []Sweep, candidates []candidate) Fit {
	best := Fit{LossS: math.Inf(1)}
	for _, c := range candidates {
		point, value := nelderMead(func(p [2]float64) float64 { return loss(sweeps, p[0], p[1], c.dir) },
			[3][2]float64{{c.lat, c.lon}, {c.lat + 0.05, c.lon}, {c.lat, c.lon + 0.08}})
		if value < best.LossS {
			best = Fit{Dir: c.dir, LossS: value}
			best.Lat, best.Lon = onGlobe(point[0], point[1])
		}
	}
	// The refinement is not held inside the search area, so a radar beyond it
	// is fitted beyond it; one just inside the edge is fitted where it is.
	// Spangdahlem, inside the outer 0.25 deg of longitude, was refused for being
	// near the edge on every fit, though each lay within 3 km of it.
	best.AtBound = math.Abs(best.Lat-sweeps[0].rxLat) > halfLat ||
		lonApart(best.Lon, sweeps[0].rxLon) > halfLon
	return best
}

// timingShare is the fraction of aircraft whose phase lies within goodS of the
// phase implied by the other aircraft in the same sweep.
func timingShare(sweeps []Sweep, fit Fit) float64 {
	at := newSite(fit.Lat, fit.Lon)
	var cw, ccw [maxAircraft]float64
	good, total := 0, 0
	for i := range sweeps {
		s := &sweeps[i]
		n := len(s.aircraft)
		r := cw[:n]
		s.phases(at, cw[:n], ccw[:n])
		if fit.Dir < 0 {
			r = ccw[:n]
		}
		others := make([]float64, 0, n)
		for j, v := range r {
			others = append(append(others[:0], r[:j]...), r[j+1:]...)
			if math.Abs(math.Remainder(v-center(others, s.period), s.period)) <= goodS {
				good++
			}
			total++
		}
	}
	return float64(good) / float64(total)
}

// center refines the medoid with the median offset of its inliers.
func center(values []float64, period float64) float64 {
	c, _ := medoid(values, period)
	var inliers []float64
	for _, v := range values {
		if d := math.Remainder(v-c, period); math.Abs(d) < capS {
			inliers = append(inliers, d)
		}
	}
	if len(inliers) == 0 {
		return c
	}
	slices.Sort(inliers)
	n := len(inliers)
	return c + (inliers[(n-1)/2]+inliers[n/2])/2
}

// Result is a fit with the evidence for trusting it.
type Result struct {
	Fit         Fit     `json:"fit"`
	FirstHalf   Fit     `json:"first_half"`
	SecondHalf  Fit     `json:"second_half"`
	HalvesKM    float64 `json:"halves_km"`
	TimingShare float64 `json:"timing_share"`
	// Usable means repeatable, not proven accurate: the two chronological
	// halves agree with each other and with the whole, within more for a distant radar than a near one, and the
	// estimate is inside the search area or, with a good loss, not far beyond it.
	Usable bool `json:"usable"`
	// Far marks a fit from the far search, which replaced an anticlockwise
	// best fit (see far.go).
	Far bool `json:"far,omitempty"`
}

// Evaluate fits all sweeps and each chronological half. Sweeps must be in time
// order and share one receiver position; at least two are required.
func Evaluate(sweeps []Sweep) (Result, bool) {
	if len(sweeps) < 2 {
		return Result{}, false
	}
	half := len(sweeps) / 2
	starts := coarseWithHalves(sweeps)
	r := Result{
		Fit:        solveStarts(sweeps, starts[0]),
		FirstHalf:  solveStarts(sweeps[:half], starts[1]),
		SecondHalf: solveStarts(sweeps[half:], starts[2]),
	}
	r.HalvesKM = DistanceKM(r.FirstHalf.Lat, r.FirstHalf.Lon, r.SecondHalf.Lat, r.SecondHalf.Lon)
	r.TimingShare = timingShare(sweeps, r.Fit)
	rxLat, rxLon := sweeps[0].Receiver()
	// Radars turn clockwise (owner decision, 2026-12-10); an anticlockwise fit
	// is a mirror and never usable.
	r.Usable = r.Fit.Dir > 0 && withinReach(r.Fit, rxLat, rxLon) &&
		r.halvesAgree(rxLat, rxLon)
	if FarSearch && r.Fit.Dir < 0 {
		if far := evaluateFar(sweeps); far.Fit.LossS < r.Fit.LossS {
			return far, true
		}
	}
	return r, true
}

// beyondKM is how far past the search area's edge a fit may lie and still be
// used. The refinement starts inside the grid but is not held there, and finds
// radars a little beyond it: on synthetic sweeps, radars up to 30 km beyond
// were fitted within 0.25 km, and every search that failed further out (60 to
// 100 km) had a loss above 35 ms and halves that disagreed. Live, Dusseldorf,
// Glasgow, Dublin, La Dole and others were fitted 2 to 130 km beyond, with
// agreeing halves and a loss near 13 ms, and refused (review 2026-12-13).
const beyondKM = 150.0

// withinReach says whether a fit is inside the search area, or beyond it by no
// more than beyondKM with a loss good enough to trust it.
func withinReach(fit Fit, rxLat, rxLon float64) bool {
	return !fit.AtBound || fit.LossS < widenLossS && beyondEdgeKM(fit.Lat, fit.Lon, rxLat, rxLon) <= beyondKM
}

// lonApart is how many degrees lie between two longitudes, the short way round.
func lonApart(a, b float64) float64 { return math.Abs(math.Remainder(a-b, 360)) }

// beyondEdgeKM is how far a position lies outside the search area, km;
// negative inside it.
func beyondEdgeKM(lat, lon, rxLat, rxLon float64) float64 {
	return max((math.Abs(lat-rxLat)-halfLat)*111.2, (lonApart(lon, rxLon)-halfLon)*111.2*math.Cos(rxLat*math.Pi/180))
}

// halvesAgree says whether the whole and both halves give one place. Two halves
// of a code with several radars can agree on one of them and the whole be another.
func (r Result) halvesAgree(rxLat, rxLon float64) bool {
	apart := max(r.HalvesKM,
		DistanceKM(r.Fit.Lat, r.Fit.Lon, r.FirstHalf.Lat, r.FirstHalf.Lon),
		DistanceKM(r.Fit.Lat, r.Fit.Lon, r.SecondHalf.Lat, r.SecondHalf.Lon))
	return halvesAgree(apart, r.Fit.LossS, DistanceKM(rxLat, rxLon, r.Fit.Lat, r.Fit.Lon))
}

// halvesAgree says whether the fits of two halves are close enough for a radar
// rangeKM from the receiver, given the whole fit's residual lossS.
func halvesAgree(halvesKM, lossS, rangeKM float64) bool {
	if lossS >= widenLossS {
		return halvesKM <= agreeKM
	}
	return halvesKM <= max(agreeKM, agreeShare*rangeKM)
}
