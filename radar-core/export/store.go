package export

import (
	"sync"
	"time"
)

const retainedCompactHeadThreshold = 1024

type retainedBuffer[T any] struct {
	entries []T
	head    int
}

func (b *retainedBuffer[T]) activeLen() int {
	return len(b.entries) - b.head
}

func (b *retainedBuffer[T]) append(entry T, max int) {
	b.entries = append(b.entries, entry)
	if max > 0 {
		excess := b.activeLen() - max
		if excess > 0 {
			b.head += excess
		}
	}
	b.compactIfNeeded()
}

func (b *retainedBuffer[T]) pruneBefore(cutoffNS int64, ts func(T) int64) {
	for b.head < len(b.entries) && ts(b.entries[b.head]) < cutoffNS {
		b.head++
	}
	b.compactIfNeeded()
}

func (b *retainedBuffer[T]) snapshot(filter func(T) bool) []T {
	active := b.entries[b.head:]
	if filter == nil {
		out := make([]T, len(active))
		copy(out, active)
		return out
	}
	out := make([]T, 0, len(active))
	for _, entry := range active {
		if filter(entry) {
			out = append(out, entry)
		}
	}
	return out
}

func (b *retainedBuffer[T]) retain(filter func(T) bool) {
	active := b.entries[b.head:]
	if len(active) == 0 {
		b.entries = b.entries[:0]
		b.head = 0
		return
	}
	dst := b.entries[:0]
	for _, entry := range active {
		if filter(entry) {
			dst = append(dst, entry)
		}
	}
	b.entries = dst
	b.head = 0
}

func (b *retainedBuffer[T]) compactIfNeeded() {
	if b.head <= 0 {
		return
	}
	if b.head >= len(b.entries) {
		b.entries = b.entries[:0]
		b.head = 0
		return
	}
	if b.head < retainedCompactHeadThreshold && b.head*2 < len(b.entries) {
		return
	}
	n := copy(b.entries, b.entries[b.head:])
	b.entries = b.entries[:n]
	b.head = 0
}

// Store retains bounded exported DTOs for snapshot and reconnect reconciliation.
type Store struct {
	mu          sync.Mutex
	track       retainedBuffer[TrackObservation]
	evidence    retainedBuffer[EvidenceEvent]
	sweepFrames retainedBuffer[SweepFrame]
	maxTrack    int
	maxEvidence int
	maxFrames   int
	retentionS  float64
}

func NewStore(maxTrack, maxEvidence, maxFrames int, retentionS float64) *Store {
	return &Store{
		maxTrack:    maxTrack,
		maxEvidence: maxEvidence,
		maxFrames:   maxFrames,
		retentionS:  retentionS,
	}
}

func (s *Store) RecordTrackObservation(obs TrackObservation) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked(time.Now())
	s.track.append(obs, s.maxTrack)
}

func (s *Store) RecordEvidenceEvent(evt EvidenceEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked(time.Now())
	s.evidence.append(evt, s.maxEvidence)
}

func (s *Store) RecordBurstActivity(obs TrackObservation, evt EvidenceEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked(time.Now())
	s.track.append(obs, s.maxTrack)
	s.evidence.append(evt, s.maxEvidence)
}

func (s *Store) RecordSweepFrame(frame SweepFrame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked(time.Now())
	s.sweepFrames.append(frame, s.maxFrames)
}

func (s *Store) ResetIID(iid uint8) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.track.retain(func(entry TrackObservation) bool { return entry.IID != iid })
	s.evidence.retain(func(entry EvidenceEvent) bool { return entry.IID != iid })
	s.sweepFrames.retain(func(entry SweepFrame) bool { return entry.IID != iid })
}

func (s *Store) Snapshot(targetIID *uint8) ([]TrackObservation, []EvidenceEvent, []SweepFrame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked(time.Now())

	var filterIID func(uint8) bool
	if targetIID != nil {
		target := *targetIID
		filterIID = func(iid uint8) bool { return iid == target }
	}

	tracks := s.track.snapshot(func(entry TrackObservation) bool {
		return filterIID == nil || filterIID(entry.IID)
	})
	evidence := s.evidence.snapshot(func(entry EvidenceEvent) bool {
		return filterIID == nil || filterIID(entry.IID)
	})
	frames := s.sweepFrames.snapshot(func(entry SweepFrame) bool {
		return filterIID == nil || filterIID(entry.IID)
	})
	return tracks, evidence, frames
}

func (s *Store) pruneLocked(now time.Time) {
	if s.retentionS <= 0 {
		return
	}
	cutoff := now.Add(-time.Duration(s.retentionS * float64(time.Second))).UnixNano()
	s.track.pruneBefore(cutoff, func(entry TrackObservation) int64 {
		return int64(entry.WallTS * float64(time.Second))
	})
	s.evidence.pruneBefore(cutoff, func(entry EvidenceEvent) int64 {
		return int64(entry.WallTS * float64(time.Second))
	})
	s.sweepFrames.pruneBefore(cutoff, func(entry SweepFrame) int64 {
		return int64(entry.ExportedAt * float64(time.Second))
	})
}
