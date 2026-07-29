package clock

import (
	"sync"
	"time"
)

// Source supplies the current wall-clock instant for runtime or replay use.
type Source interface {
	Now() time.Time
}

type systemSource struct{}

func (systemSource) Now() time.Time { return time.Now() }

var (
	mu      sync.RWMutex
	current Source = systemSource{}
)

// Now returns the current time from the active source.
func Now() time.Time {
	mu.RLock()
	src := current
	mu.RUnlock()
	return src.Now()
}

// Since mirrors time.Since using the active source.
func Since(t time.Time) time.Duration {
	return Now().Sub(t)
}

// UnixSeconds returns the current Unix timestamp in fractional seconds.
func UnixSeconds() float64 {
	return float64(Now().UnixNano()) / 1e9
}

// Set swaps the active time source and returns a restore function.
func Set(src Source) func() {
	if src == nil {
		src = systemSource{}
	}
	mu.Lock()
	prev := current
	current = src
	mu.Unlock()
	return func() {
		mu.Lock()
		current = prev
		mu.Unlock()
	}
}

// Manual is a mutable deterministic clock for replay/tests.
type Manual struct {
	mu  sync.RWMutex
	now time.Time
}

// NewManual returns a manual clock anchored at start.
func NewManual(start time.Time) *Manual {
	return &Manual{now: start}
}

// Now returns the current manual time.
func (m *Manual) Now() time.Time {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.now
}

// Advance moves the manual clock forward by d.
func (m *Manual) Advance(d time.Duration) {
	m.mu.Lock()
	m.now = m.now.Add(d)
	m.mu.Unlock()
}

// AdvanceTo sets the manual clock to t if t is not earlier than the current time.
func (m *Manual) AdvanceTo(t time.Time) {
	m.mu.Lock()
	if t.After(m.now) {
		m.now = t
	}
	m.mu.Unlock()
}
