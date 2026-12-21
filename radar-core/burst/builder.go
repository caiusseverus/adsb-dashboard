package burst

import (
	"container/heap"
	"sort"
	"time"
)

const rawReplyTraceLimit = 64

// RawReplyTrace is one observed reply relative to the first recorded reply.
type RawReplyTrace struct {
	OffsetUS   float64 `json:"offset_us"`
	SignalDBFS float64 `json:"signal_dbfs"`
	HasSignal  bool    `json:"has_signal"`
}

// FiredBurst is emitted when a burst window closes.
type FiredBurst struct {
	IID                uint8
	ICAO               uint32
	CentroidUS         float64
	NReplies           int
	SignalDBFS         *float64 // nil if no signal in any reply
	SimpleCentroidUS   float64
	WeightedCentroidUS *float64
	CentroidDeltaUS    float64
	FirstReplyUS       float64
	StrongestReplyUS   *float64
	MidStrongWindowUS  *float64
	LastReplyUS        float64
	SpanUS             float64
	PeakAmplitude      *float64
	FiredAt            time.Time
	RawReplies         []RawReplyTrace `json:"raw_replies,omitempty"`
	RawReplyTruncated  bool            `json:"raw_reply_truncated,omitempty"`
	ReplyGapsUS        []float64       `json:"-"` // only when EnableReplyGaps is set
}

// pendingBurst tracks in-flight replies for one (IID, ICAO) pair.
type pendingBurst struct {
	icao          uint32
	replies       []Reply
	lastArrivalUS float64
	deadlineUS    float64
	heapIndex     int
}

type pendingHeap []*pendingBurst

func (h pendingHeap) Len() int { return len(h) }

func (h pendingHeap) Less(i, j int) bool {
	if h[i].deadlineUS == h[j].deadlineUS {
		return h[i].icao < h[j].icao
	}
	return h[i].deadlineUS < h[j].deadlineUS
}

func (h pendingHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIndex = i
	h[j].heapIndex = j
}

func (h *pendingHeap) Push(value interface{}) {
	pb := value.(*pendingBurst)
	pb.heapIndex = len(*h)
	*h = append(*h, pb)
}

func (h *pendingHeap) Pop() interface{} {
	old := *h
	last := len(old) - 1
	pb := old[last]
	old[last] = nil
	pb.heapIndex = -1
	*h = old[:last]
	return pb
}

// Builder accumulates replies for one IID and fires bursts on gap detection.
// Not safe for concurrent use; the caller serialises access per IID.
type Builder struct {
	iid                uint8
	pending            map[uint32]*pendingBurst // active bursts keyed by ICAO
	deadlines          pendingHeap
	burstGapUS         float64
	gapConfigured      bool
	captureDiagnostics bool
	captureRawReplies  bool
	captureReplyGaps   bool
}

// EnableReplyGaps puts the time between successive replies on fired bursts.
// Configure it before feeding the builder.
func (b *Builder) EnableReplyGaps() { b.captureReplyGaps = true }

// EnableRawReplyTrace retains bounded reply timing evidence on fired bursts.
// Configure it before feeding the builder.
func (b *Builder) EnableRawReplyTrace() {
	b.captureRawReplies = true
	b.captureDiagnostics = true
}

// NewBuilder creates a Builder for the given IID.
func NewBuilder(iid uint8) *Builder {
	return NewBuilderWithDiagnostics(iid, true)
}

// NewBuilderWithDiagnostics creates a Builder with explicit alternate timestamp capture.
func NewBuilderWithDiagnostics(iid uint8, captureDiagnostics bool) *Builder {
	return &Builder{
		iid:                iid,
		pending:            make(map[uint32]*pendingBurst),
		deadlines:          make(pendingHeap, 0),
		captureDiagnostics: captureDiagnostics,
	}
}

// OnEvent processes one reply. It returns any bursts that fired as a result of
// the gap check triggered by this arrival.
//
// Algorithm mirrors the former backend/native/radar_burst.c (removed Dec 2026):
//  1. Fire active bursts whose deadline is before the new arrival.
//  2. Append the new reply to the pending burst for this ICAO.
func (b *Builder) OnEvent(arrivalUS float64, icao uint32, signalDBFS *float64, burstGapUS float64) []FiredBurst {
	b.configureGap(burstGapUS)
	fired := b.expireThrough(arrivalUS, time.Now())

	// Step 2: append reply to pending burst for this ICAO.
	pb, ok := b.pending[icao]
	if !ok {
		pb = &pendingBurst{icao: icao, heapIndex: -1}
		b.pending[icao] = pb
	}
	r := Reply{ArrivalUS: arrivalUS, HasSignal: signalDBFS != nil}
	if signalDBFS != nil {
		r.SignalDBFS = *signalDBFS
	}
	pb.replies = append(pb.replies, r)
	pb.lastArrivalUS = arrivalUS
	pb.deadlineUS = arrivalUS + b.burstGapUS
	if pb.heapIndex < 0 {
		heap.Push(&b.deadlines, pb)
	} else {
		heap.Fix(&b.deadlines, pb.heapIndex)
	}

	return fired
}

func (b *Builder) configureGap(burstGapUS float64) {
	if b.gapConfigured && b.burstGapUS == burstGapUS {
		return
	}
	b.burstGapUS = burstGapUS
	b.gapConfigured = true
	for _, pb := range b.pending {
		pb.deadlineUS = pb.lastArrivalUS + burstGapUS
	}
	heap.Init(&b.deadlines)
}

// ConfigureGap updates deadlines for all active bursts when configuration changes.
func (b *Builder) ConfigureGap(burstGapUS float64) {
	b.configureGap(burstGapUS)
}

// ExpireThrough fires active bursts whose deadlines are strictly before cutoffUS.
func (b *Builder) ExpireThrough(cutoffUS float64) []FiredBurst {
	return b.expireThrough(cutoffUS, time.Now())
}

func (b *Builder) expireThrough(cutoffUS float64, firedAt time.Time) []FiredBurst {
	var fired []FiredBurst
	for len(b.deadlines) > 0 && b.deadlines[0].deadlineUS < cutoffUS {
		pb := heap.Pop(&b.deadlines).(*pendingBurst)
		delete(b.pending, pb.icao)
		fired = append(fired, b.fire(pb, firedAt))
	}
	if len(fired) > 1 {
		sort.Slice(fired, func(i, j int) bool {
			return fired[i].CentroidUS < fired[j].CentroidUS
		})
	}
	return fired
}

func (b *Builder) fire(pb *pendingBurst, firedAt time.Time) FiredBurst {
	summary := summarize(pb.replies, b.captureDiagnostics)
	result := FiredBurst{
		IID:                b.iid,
		ICAO:               pb.icao,
		CentroidUS:         summary.CentroidUS,
		NReplies:           summary.NReplies,
		SignalDBFS:         summary.SignalDBFS,
		SimpleCentroidUS:   summary.SimpleCentroidUS,
		WeightedCentroidUS: summary.WeightedCentroidUS,
		CentroidDeltaUS:    summary.CentroidDeltaUS,
		FirstReplyUS:       summary.FirstReplyUS,
		StrongestReplyUS:   summary.StrongestReplyUS,
		MidStrongWindowUS:  summary.MidStrongWindowUS,
		LastReplyUS:        summary.LastReplyUS,
		SpanUS:             summary.SpanUS,
		PeakAmplitude:      summary.PeakAmplitude,
		FiredAt:            firedAt,
	}
	if b.captureRawReplies {
		result.RawReplies, result.RawReplyTruncated = traceReplies(pb.replies)
	}
	if b.captureReplyGaps && len(pb.replies) > 1 {
		result.ReplyGapsUS = make([]float64, len(pb.replies)-1)
		for i := range result.ReplyGapsUS {
			result.ReplyGapsUS[i] = pb.replies[i+1].ArrivalUS - pb.replies[i].ArrivalUS
		}
	}
	return result
}

func traceReplies(replies []Reply) ([]RawReplyTrace, bool) {
	if len(replies) == 0 {
		return nil, false
	}
	count := min(len(replies), rawReplyTraceLimit)
	trace := make([]RawReplyTrace, count)
	for i := range trace {
		index := i
		if len(replies) > count {
			index = i * (len(replies) - 1) / (count - 1)
		}
		reply := replies[index]
		trace[i] = RawReplyTrace{
			OffsetUS:   reply.ArrivalUS - replies[0].ArrivalUS,
			SignalDBFS: reply.SignalDBFS,
			HasSignal:  reply.HasSignal,
		}
	}
	return trace, len(replies) > count
}

// NextDeadlineUS returns the earliest active burst deadline.
func (b *Builder) NextDeadlineUS() (float64, bool) {
	if len(b.deadlines) == 0 {
		return 0, false
	}
	return b.deadlines[0].deadlineUS, true
}

// Reset clears all pending state for this IID.
func (b *Builder) Reset() {
	b.pending = make(map[uint32]*pendingBurst)
	b.deadlines = make(pendingHeap, 0)
	b.gapConfigured = false
}

// ActiveICAOs returns the number of ICAOs with pending (unfired) replies.
func (b *Builder) ActiveICAOs() int {
	return len(b.pending)
}
