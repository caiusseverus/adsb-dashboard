// Package burst implements burst assembly and centroid computation.
// The centroid algorithm is a direct port of the finalize_pending_burst() of the
// backend's former C burst processor (backend/native/radar_burst.c, removed Dec 2026).
package burst

import "math"

// Reply is one Mode-S reply within a pending burst window.
type Reply struct {
	ArrivalUS  float64
	SignalDBFS float64
	HasSignal  bool
}

// Diagnostics captures alternate timestamp definitions for one burst.
type Diagnostics struct {
	SimpleCentroidUS   float64
	WeightedCentroidUS *float64
	CentroidDeltaUS    float64
	FirstReplyUS       float64
	StrongestReplyUS   *float64
	MidStrongWindowUS  *float64
	LastReplyUS        float64
	SpanUS             float64
	PeakAmplitude      *float64
}

// BurstSummary is the complete canonical and diagnostic summary of one burst.
type BurstSummary struct {
	CentroidUS float64
	SignalDBFS *float64
	NReplies   int
	Diagnostics
}

// Summarize computes canonical burst fields and alternate timestamp diagnostics
// in one allocation-light operation.
func Summarize(replies []Reply) BurstSummary {
	return summarize(replies, true)
}

func summarize(replies []Reply, captureDiagnostics bool) BurstSummary {
	if !captureDiagnostics {
		return summarizeCanonical(replies)
	}
	nReplies := len(replies)
	if nReplies == 0 {
		return BurstSummary{}
	}

	var canonicalWeight, canonicalWeightedSum float64
	var simpleSum float64
	var signalWeight, signalWeightedSum float64
	var bestSignal, strongestReplyUS float64
	hasSignal := false

	for _, reply := range replies {
		simpleSum += reply.ArrivalUS
		weight := 1.0
		if reply.HasSignal {
			weight = math.Pow(10.0, reply.SignalDBFS/20.0)
			if !hasSignal || reply.SignalDBFS > bestSignal {
				bestSignal = reply.SignalDBFS
				strongestReplyUS = reply.ArrivalUS
				hasSignal = true
			}
			if weight > 0 {
				signalWeightedSum += reply.ArrivalUS * weight
				signalWeight += weight
			}
		}
		canonicalWeightedSum += reply.ArrivalUS * weight
		canonicalWeight += weight
	}

	centroidUS := replies[nReplies-1].ArrivalUS
	if canonicalWeight > 0 {
		centroidUS = canonicalWeightedSum / canonicalWeight
	}

	var signalDBFS *float64
	if hasSignal {
		signalDBFS = &bestSignal
	}
	summary := BurstSummary{
		CentroidUS: centroidUS,
		SignalDBFS: signalDBFS,
		NReplies:   nReplies,
	}
	simpleCentroidUS := simpleSum / float64(nReplies)
	var strongestReply *float64
	var weightedCentroid *float64
	var midStrongWindow *float64
	if hasSignal {
		strongestReply = &strongestReplyUS
		threshold := bestSignal - 6.0
		var minStrong, maxStrong float64
		hasStrong := false
		for _, reply := range replies {
			if !reply.HasSignal || reply.SignalDBFS < threshold {
				continue
			}
			if !hasStrong || reply.ArrivalUS < minStrong {
				minStrong = reply.ArrivalUS
			}
			if !hasStrong || reply.ArrivalUS > maxStrong {
				maxStrong = reply.ArrivalUS
			}
			hasStrong = true
		}
		if hasStrong {
			value := (minStrong + maxStrong) / 2.0
			midStrongWindow = &value
		}
	}
	if nReplies >= 2 && signalWeight > 0 {
		value := signalWeightedSum / signalWeight
		weightedCentroid = &value
	}
	centroidDeltaUS := 0.0
	if weightedCentroid != nil {
		centroidDeltaUS = *weightedCentroid - simpleCentroidUS
	}

	firstReplyUS := replies[0].ArrivalUS
	lastReplyUS := replies[nReplies-1].ArrivalUS
	summary.Diagnostics = Diagnostics{
		SimpleCentroidUS:   simpleCentroidUS,
		WeightedCentroidUS: weightedCentroid,
		CentroidDeltaUS:    centroidDeltaUS,
		FirstReplyUS:       firstReplyUS,
		StrongestReplyUS:   strongestReply,
		MidStrongWindowUS:  midStrongWindow,
		LastReplyUS:        lastReplyUS,
		SpanUS:             lastReplyUS - firstReplyUS,
		PeakAmplitude:      signalDBFS,
	}
	return summary
}

func summarizeCanonical(replies []Reply) BurstSummary {
	nReplies := len(replies)
	if nReplies == 0 {
		return BurstSummary{}
	}
	var totalWeight, weightedSum, bestSignal float64
	hasSignal := false
	for _, reply := range replies {
		weight := 1.0
		if reply.HasSignal {
			weight = math.Pow(10.0, reply.SignalDBFS/20.0)
			if !hasSignal || reply.SignalDBFS > bestSignal {
				bestSignal = reply.SignalDBFS
				hasSignal = true
			}
		}
		weightedSum += reply.ArrivalUS * weight
		totalWeight += weight
	}
	centroidUS := replies[nReplies-1].ArrivalUS
	if totalWeight > 0 {
		centroidUS = weightedSum / totalWeight
	}
	var signalDBFS *float64
	if hasSignal {
		signalDBFS = &bestSignal
	}
	return BurstSummary{
		CentroidUS: centroidUS,
		SignalDBFS: signalDBFS,
		NReplies:   nReplies,
	}
}

// Centroid computes the signal-weighted burst centroid from a slice of replies.
//
// Weight per reply: w = 10^(signal_dbfs/20) if signal present, else 1.0.
// Centroid = sum(arrival_us * w) / sum(w).
// Fallback: if total weight is zero (no replies), returns 0.
// Signal: max (least negative) signal_dbfs among all replies; nil if none have signal.
func Centroid(replies []Reply) (centroidUS float64, signalDBFS *float64, nReplies int) {
	summary := Summarize(replies)
	return summary.CentroidUS, summary.SignalDBFS, summary.NReplies
}

// ComputeDiagnostics mirrors Python's refine_burst_center() and
// _compute_burst_timestamp_candidates() helpers for one burst.
func ComputeDiagnostics(replies []Reply) Diagnostics {
	return Summarize(replies).Diagnostics
}
