package sitefit

import (
	"math"
	"slices"
)

// Far search (experiment, off unless FarSearch is set; see
// .docs/development/far_radars_mirror_2026-12-15.md).
//
// A clockwise radar far beyond the traffic sees the aircraft over a narrow
// spread of bearings. A site on the other side of the traffic, turning the
// other way, orders them almost alike. The coarse grid covers only the search
// area, so when the real site lies outside it that anticlockwise mirror is the
// best start and wins. It is never usable: of 456 logged fits up to
// 2026-12-15, all 69 anticlockwise ones were refused and all 342 usable ones
// were clockwise. On two captured hours every family whose best fit turned
// anticlockwise had a clean clockwise fit 530-775 km away. Codes seen on
// both captures repeated within 18 km, and II-11's lay 1.4 and 2.4 km from
// the owner's pin, 706 km out. Radars turn clockwise (owner decision,
// 2026-12-10), so an anticlockwise best fit is taken as a sign that the radar
// lies outside the area and is searched for there, clockwise only.

// FarSearch enables the far search in Evaluate.
var FarSearch bool

const (
	farHalfLat = 12.0 // about 1330 km
	farHalfLon = 18.0
	farGridKM  = 28.0
	farStarts  = 12
)

// solveFar fits one clockwise site over the wide grid: a coarse pass, then
// refinement from the best starts.
func solveFar(sweeps []Sweep) Fit {
	rlat, rlon := sweeps[0].rxLat, sweeps[0].rxLon
	lats := steps(rlat-farHalfLat, rlat+farHalfLat, farGridKM/111.2)
	lons := steps(rlon-farHalfLon, rlon+farHalfLon, farGridKM/(111.2*math.Cos(rlat*math.Pi/180)))
	all := make([]candidate, 0, len(lats)*len(lons))
	for _, lat := range lats {
		for _, lon := range lons {
			all = append(all, candidate{loss(sweeps, lat, lon, 1), lat, lon, 1})
		}
	}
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
	best := Fit{LossS: math.Inf(1), Dir: 1}
	for _, c := range all[:min(farStarts, len(all))] {
		point, value := nelderMead(func(p [2]float64) float64 { return loss(sweeps, p[0], p[1], 1) },
			[3][2]float64{{c.lat, c.lon}, {c.lat + 0.05, c.lon}, {c.lat, c.lon + 0.08}})
		if value < best.LossS {
			best = Fit{Lat: point[0], Lon: point[1], Dir: 1, LossS: value}
		}
	}
	best.AtBound = math.Abs(best.Lat-rlat) > halfLat || math.Abs(best.Lon-rlon) > halfLon
	return best
}

// evaluateFar is Evaluate for a radar outside the search area. The whole fit
// and each half are searched independently. It is usable on the same evidence
// as a fit just beyond the edge, without that fit's limit on distance: a loss
// under widenLossS and halves that agree.
func evaluateFar(sweeps []Sweep) Result {
	half := len(sweeps) / 2
	r := Result{Fit: solveFar(sweeps), FirstHalf: solveFar(sweeps[:half]), SecondHalf: solveFar(sweeps[half:]), Far: true}
	r.HalvesKM = DistanceKM(r.FirstHalf.Lat, r.FirstHalf.Lon, r.SecondHalf.Lat, r.SecondHalf.Lon)
	r.TimingShare = timingShare(sweeps, r.Fit)
	rxLat, rxLon := sweeps[0].Receiver()
	r.Usable = r.Fit.LossS < widenLossS &&
		halvesAgree(r.HalvesKM, r.Fit.LossS, DistanceKM(rxLat, rxLon, r.Fit.Lat, r.Fit.Lon))
	return r
}
