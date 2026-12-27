// Package burst implements burst assembly and centroid computation.
package burst

// Reply is one Mode-S reply within a pending burst window.
type Reply struct {
	ArrivalUS  float64
	SignalDBFS float64
	HasSignal  bool
}

// Diagnostics captures alternate timestamp definitions for one burst.
type Diagnostics struct {
	FirstReplyUS      float64
	StrongestReplyUS  *float64
	MidStrongWindowUS *float64
	LastReplyUS       float64
	SpanUS            float64
	PeakAmplitude     *float64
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

	summary := summarizeCanonical(replies)
	var strongestReply, midStrongWindow *float64
	if summary.SignalDBFS != nil {
		threshold := *summary.SignalDBFS - 6.0
		var minStrong, maxStrong float64
		hasStrong := false
		for _, reply := range replies {
			if !reply.HasSignal || reply.SignalDBFS < threshold {
				continue
			}
			if strongestReply == nil && reply.SignalDBFS == *summary.SignalDBFS {
				at := reply.ArrivalUS
				strongestReply = &at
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

	firstReplyUS := replies[0].ArrivalUS
	lastReplyUS := replies[nReplies-1].ArrivalUS
	summary.Diagnostics = Diagnostics{
		FirstReplyUS:      firstReplyUS,
		StrongestReplyUS:  strongestReply,
		MidStrongWindowUS: midStrongWindow,
		LastReplyUS:       lastReplyUS,
		SpanUS:            lastReplyUS - firstReplyUS,
		PeakAmplitude:     summary.SignalDBFS,
	}
	return summary
}

func summarizeCanonical(replies []Reply) BurstSummary {
	nReplies := len(replies)
	if nReplies == 0 {
		return BurstSummary{}
	}
	var sum, bestSignal float64
	hasSignal := false
	for _, reply := range replies {
		sum += reply.ArrivalUS
		if reply.HasSignal && (!hasSignal || reply.SignalDBFS > bestSignal) {
			bestSignal = reply.SignalDBFS
			hasSignal = true
		}
	}
	var signalDBFS *float64
	if hasSignal {
		signalDBFS = &bestSignal
	}
	return BurstSummary{
		CentroidUS: sum / float64(nReplies),
		SignalDBFS: signalDBFS,
		NReplies:   nReplies,
	}
}

// Centroid computes the burst centroid, the plain mean of the reply times; 0
// without replies. Signal strength has no part in it: it is that of the
// aircraft's transmission on its way to the receiver, and does not tell where
// the radar's beam was.
// Signal: max (least negative) signal_dbfs among all replies; nil if none have signal.
func Centroid(replies []Reply) (centroidUS float64, signalDBFS *float64, nReplies int) {
	summary := Summarize(replies)
	return summary.CentroidUS, summary.SignalDBFS, summary.NReplies
}
