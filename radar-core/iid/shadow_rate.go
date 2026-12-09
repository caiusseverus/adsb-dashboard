package iid

import (
	"log/slog"
	"math"
)

const (
	shadowRateCadenceUS = 30e6
	shadowRateMaxAgeUS  = 75e6
	shadowRateTolerance = 0.04 // degrees per second
	shadowRateMinSignal = 0.02 // degrees per second
	shadowRateWindows   = 3
)

type shadowRateConsensus struct {
	epochUS float64
	periodS float64
	slope   float64
	windows int
}

type shadowRateTrack struct {
	recent, middle, older residualObservation
}

// Use disjoint elapsed intervals within each aircraft. A phase step confined
// to either interval contributes an inconsistent slope instead of steering rate.
func longPeriodTrackSlopes(history []residualObservation, epochUS, periodS float64) ([]float64, int) {
	tracks := make(map[uint32]shadowRateTrack)
	for _, o := range history {
		age := (epochUS - o.EpochUS) / 1e6
		if o.ICAO == 0 || age <= 0 || age > 240 {
			continue
		}
		track := tracks[o.ICAO]
		var sample *residualObservation
		switch {
		case age <= 12:
			sample = &track.recent
		case age >= 32 && age <= 72:
			sample = &track.middle
		case age >= 120:
			sample = &track.older
		default:
			continue
		}
		if o.EpochUS > sample.EpochUS {
			*sample = o
			tracks[o.ICAO] = track
		}
	}
	baseRate := 360 / periodS
	slopeBetween := func(start, end residualObservation) float64 {
		elapsed := (end.EpochUS - start.EpochUS) / 1e6
		prediction := start.ResidualDeg + elapsed*baseRate
		return circularDiff(end.ResidualDeg, prediction) / elapsed
	}
	slopes := make([]float64, 0, len(tracks))
	matched := 0
	for _, track := range tracks {
		if track.recent.EpochUS == 0 || track.middle.EpochUS == 0 || track.older.EpochUS == 0 {
			continue
		}
		matched++
		short := slopeBetween(track.middle, track.recent)
		long := slopeBetween(track.older, track.middle)
		if math.Abs(short-long) <= shadowRateTolerance &&
			math.Abs(long) <= baseRate*refinementAbsBoundFraction {
			slopes = append(slopes, long)
		}
	}
	return slopes, matched
}

func (c *shadowRateConsensus) observe(epochUS, periodS float64, slopes []float64, matched int) (float64, int) {
	previous := *c
	*c = shadowRateConsensus{epochUS: epochUS, periodS: periodS}
	if len(slopes) < shadowMinTracks {
		return 0, 0
	}
	slope := shadowTrackMedian(slopes)
	support := 0
	for _, sample := range slopes {
		if sample*slope > 0 && math.Abs(sample-slope) <= shadowRateTolerance {
			support++
		}
	}
	if math.Abs(slope) < shadowRateMinSignal || support < shadowMinTracks || support*3 < matched*2 {
		return 0, support
	}
	c.slope, c.windows = slope, 1
	if previous.periodS == periodS && epochUS > previous.epochUS && epochUS-previous.epochUS <= shadowRateMaxAgeUS &&
		previous.slope*slope > 0 && math.Abs(previous.slope-slope) <= shadowRateTolerance {
		c.windows = min(previous.windows+1, shadowRateWindows)
	}
	if c.windows < shadowRateWindows {
		return 0, support
	}
	proposed := 360 / (360/periodS + slope)
	if math.Abs(proposed-periodS) > periodS*refinementAbsBoundFraction {
		return 0, support
	}
	return proposed, support
}

func (s *SyncState) logLongPeriodFit(epochUS float64) {
	if s.BasePeriodS <= 0 || epochUS-s.shadowRate.epochUS < shadowRateCadenceUS {
		return
	}
	slopes, matched := longPeriodTrackSlopes(s.shadowPhaseObservations, epochUS, s.BasePeriodS)
	proposed, support := s.shadowRate.observe(epochUS, s.BasePeriodS, slopes, matched)
	var proposedPeriod any
	if proposed > 0 {
		proposedPeriod = proposed
	}
	slog.Info("radar shadow long-period fit", "iid", s.IID, "epoch_us", epochUS,
		"base_period_s", s.BasePeriodS, "matched_tracks", matched, "consistent_tracks", len(slopes),
		"supporting_tracks", support, "agreement_windows", s.shadowRate.windows,
		"agreed_slope_deg_per_s", s.shadowRate.slope, "proposed_period_s", proposedPeriod)
}
