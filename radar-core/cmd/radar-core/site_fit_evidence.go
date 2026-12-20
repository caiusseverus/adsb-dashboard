package main

import (
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
	"github.com/caiusseverus/adsb-dashboard/radar-core/sitefit"
)

// The chosen basis can differ from both the initial job and the last
// attempt. Keep the actual slices only until the winning result is published.
type fitBasis struct {
	obs    []sitefit.Obs
	sweeps []sitefit.Sweep
	turns  int
}

func centroidWindow(obs []sitefit.Obs) *[2]float64 {
	if len(obs) == 0 {
		return nil
	}
	return &[2]float64{obs[0].T, obs[len(obs)-1].T}
}

func (b fitBasis) evidence(job familyJob, record familyRecord) *protocol.FitEvidence {
	m, ok := sitefit.MeasureSupport(b.obs, b.sweeps, b.turns, record.Result)
	if !ok {
		return nil
	}
	stage := "initial"
	if record.Strict != nil {
		stage = "strict"
	}
	if record.Split != nil && record.Split.Decision == usePhaseRefit {
		stage = "phase"
		if record.Strict != nil {
			stage = "strict_phase"
		}
	}
	return &protocol.FitEvidence{
		Version: 1, Stage: stage, SplitOff: job.split,
		Search: job.searchWindow, Cohort: *centroidWindow(b.obs), Support: [2]float64{m.StartS, m.EndS},
		Sweeps: len(b.sweeps), Turns: b.turns, Aircraft: m.Aircraft, Occurrences: m.Occurrences,
		ArcDeg: m.ArcDeg, MedianArcDeg: m.MedianArcDeg, WeakUSM: m.WeakUSM, StrongUSM: m.StrongUSM, WeakBearingDeg: m.WeakBearingDeg,
		Direction: record.Fit.Dir, Far: record.Far, AtBound: record.Fit.AtBound, TimingShare: record.TimingShare,
		FirstLossS: record.FirstHalf.LossS, SecondLossS: record.SecondHalf.LossS,
		MedianResidualS: m.MedianResidualS, P90ResidualS: m.P90ResidualS, CappedFraction: m.CappedFraction,
	}
}
