package iid

import (
	"log/slog"
	"math"
	"sort"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
)

const (
	shadowFitCadenceS = 10
	shadowMinTracks   = 3
)

type shadowAircraftTrack struct {
	slopeDegPerS  float64
	predictedDeg  float64
	innovationDeg float64
}

// Fit each aircraft in the fixed residual basis. Its intercept absorbs a
// persistent timing offset. Reserve the final sample to test phase continuity.
func fitShadowAircraftTrack(obs []residualObservation, epochUS float64) (shadowAircraftTrack, bool) {
	if len(obs) < 4 {
		return shadowAircraftTrack{}, false
	}
	latest := obs[len(obs)-1]
	training := obs[:len(obs)-1]
	first := training[0]
	if (training[len(training)-1].EpochUS-first.EpochUS)/1e6 < residualFitMinSpanS {
		return shadowAircraftTrack{}, false
	}
	var sumW, sumT, sumY, sumTT, sumTY float64
	y := first.ResidualDeg
	for _, sample := range training {
		y += circularDiff(sample.ResidualDeg, y)
		t := (sample.EpochUS - first.EpochUS) / 1e6
		w := sample.Weight
		sumW += w
		sumT += w * t
		sumY += w * y
		sumTT += w * t * t
		sumTY += w * t * y
	}
	denominator := sumW*sumTT - sumT*sumT
	if denominator <= 0 {
		return shadowAircraftTrack{}, false
	}
	slope := (sumW*sumTY - sumT*sumY) / denominator
	intercept := (sumY - slope*sumT) / sumW
	predict := func(atUS float64) float64 {
		return intercept + slope*(atUS-first.EpochUS)/1e6
	}
	return shadowAircraftTrack{
		slopeDegPerS:  slope,
		predictedDeg:  predict(epochUS),
		innovationDeg: circularDiff(latest.ResidualDeg, predict(latest.EpochUS)),
	}, true
}

func shadowAircraftTracks(history []residualObservation, epochUS float64) map[uint32]shadowAircraftTrack {
	observations := make(map[uint32][]residualObservation)
	for _, sample := range history {
		ageS := (epochUS - sample.EpochUS) / 1e6
		if sample.ICAO != 0 && sample.Weight > 0 && ageS > 0 && ageS <= refinementFitWindowS {
			observations[sample.ICAO] = append(observations[sample.ICAO], sample)
		}
	}
	tracks := make(map[uint32]shadowAircraftTrack)
	for icao, samples := range observations {
		sort.SliceStable(samples, func(i, j int) bool { return samples[i].EpochUS < samples[j].EpochUS })
		if (epochUS-samples[len(samples)-1].EpochUS)/1e6 > 2*shadowFitCadenceS {
			continue
		}
		if track, ok := fitShadowAircraftTrack(samples, epochUS); ok {
			tracks[icao] = track
		}
	}
	return tracks
}

func shadowTrackMedian(values []float64) float64 {
	sort.Float64s(values)
	middle := len(values) / 2
	return (values[(len(values)-1)/2] + values[middle]) / 2
}

func (s *SyncState) logShadowAircraftFit(epochUS, observedDeg float64, reference uint32) {
	now := rcclock.UnixSeconds()
	if now-s.lastShadowFitUnix < shadowFitCadenceS {
		return
	}
	s.lastShadowFitUnix = now
	s.logFixedPeriodPhase(epochUS, reference)
	s.logLongPeriodFit(epochUS)
	tracks := shadowAircraftTracks(s.residualHistory, epochUS)
	if len(tracks) < shadowMinTracks || s.residualFitPeriodS <= 0 {
		slog.Info("radar shadow aircraft fit", "iid", s.IID, "epoch_us", epochUS,
			"tracks", len(tracks), "available", false)
		return
	}
	slopes := make([]float64, 0, len(tracks))
	innovations := make([]float64, 0, len(tracks))
	for _, track := range tracks {
		slopes = append(slopes, track.slopeDegPerS)
		innovations = append(innovations, track.innovationDeg)
	}
	slope := shadowTrackMedian(slopes)
	for i := range slopes {
		slopes[i] = math.Abs(slopes[i] - slope)
	}

	rate := 360/s.residualFitPeriodS + slope
	if rate <= 0 {
		return
	}
	phaseRamp := (epochUS - s.residualFitEpochUS) / (s.residualFitPeriodS * 1e6) * 360
	var referenceInnovation any
	if track, ok := tracks[reference]; ok {
		referenceInnovation = circularDiff(observedDeg-phaseRamp, track.predictedDeg)
	}
	slog.Info("radar shadow aircraft fit", "iid", s.IID, "epoch_us", epochUS,
		"tracks", len(tracks), "available", true, "shadow_period_s", 360/rate,
		"current_candidate_s", s.CandidateEffectivePeriodS,
		"track_slope_deg_per_s", slope, "track_slope_mad_deg_per_s", shadowTrackMedian(slopes),
		"population_phase_innovation_deg", shadowTrackMedian(innovations),
		"reference_icao", reference, "reference_phase_innovation_deg", referenceInnovation)
}

// Keep this history independent of operational phase rejection and reacquisition.
func (s *SyncState) recordShadowPhase(epochUS, bearingDeg float64, icao uint32) {
	const capacity = 8192
	o := residualObservation{ICAO: icao, EpochUS: epochUS, ResidualDeg: bearingDeg}
	if len(s.shadowPhaseObservations) < capacity {
		s.shadowPhaseObservations = append(s.shadowPhaseObservations, o)
		return
	}
	s.shadowPhaseObservations[s.shadowPhaseNext] = o
	s.shadowPhaseNext = (s.shadowPhaseNext + 1) % capacity
}

type shadowPhasePair struct {
	older, recent residualObservation
}

// Compare held-out recent bearings to older bearings of the same aircraft.
// With a fixed period, constant aircraft-specific timing offsets cancel.
func fixedPeriodPhaseInnovations(observations []residualObservation, epochUS, periodS float64) (map[uint32]float64, []float64) {
	pairs := make(map[uint32]shadowPhasePair)
	for _, o := range observations {
		ageS := (epochUS - o.EpochUS) / 1e6
		pair := pairs[o.ICAO]
		switch {
		case ageS > 0 && ageS <= 12:
			if o.EpochUS > pair.recent.EpochUS {
				pair.recent = o
			}
		case ageS >= 30 && ageS <= 90:
			if o.EpochUS > pair.older.EpochUS {
				pair.older = o
			}
		default:
			continue
		}
		pairs[o.ICAO] = pair
	}
	byAircraft := make(map[uint32]float64)
	values := make([]float64, 0, len(pairs))
	for icao, pair := range pairs {
		if pair.older.EpochUS == 0 || pair.recent.EpochUS == 0 {
			continue
		}
		sweeps := (pair.recent.EpochUS - pair.older.EpochUS) / (periodS * 1e6)
		innovation := circularDiff(pair.recent.ResidualDeg, pair.older.ResidualDeg+360*sweeps)
		byAircraft[icao] = innovation
		values = append(values, innovation)
	}
	return byAircraft, values
}

func (s *SyncState) logFixedPeriodPhase(epochUS float64, reference uint32) {
	if s.BasePeriodS <= 0 {
		return
	}
	byAircraft, values := fixedPeriodPhaseInnovations(s.shadowPhaseObservations, epochUS, s.BasePeriodS)
	var population, spread, referenceInnovation any
	if len(values) >= shadowMinTracks {
		median := shadowTrackMedian(values)
		population = median
		for i := range values {
			values[i] = math.Abs(circularDiff(values[i], median))
		}
		spread = shadowTrackMedian(values)
	}
	if value, ok := byAircraft[reference]; ok {
		referenceInnovation = value
	}
	slog.Info("radar shadow fixed-period phase", "iid", s.IID, "epoch_us", epochUS,
		"base_period_s", s.BasePeriodS, "tracks", len(values),
		"population_phase_deg", population, "phase_mad_deg", spread,
		"reference_icao", reference, "reference_phase_deg", referenceInnovation)
}
