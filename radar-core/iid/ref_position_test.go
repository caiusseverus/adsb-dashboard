package iid

import (
	"testing"
	"time"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// The computer's clock is put back 10 s after aircraft 1's position came: the
// cache no longer gives that position, so it must not win the choice.
func TestReferenceNeedsAPositionTheCacheWouldGive(t *testing.T) {
	clock := rcclock.NewManual(time.Unix(990, 0))
	defer rcclock.Set(clock)()
	cache := NewPositionCache()
	fix := func(icao uint32, ts float64) {
		cache.UpdateWithProvenance(icao, 51, 0, nil, ts, &protocol.PositionProvenance{ExpiresAt: ts + 15})
	}
	fix(1, 1000)
	fix(2, 990)
	var records []BurstRecord
	for i := 0; i < 6; i++ {
		records = append(records, BurstRecord{ICAO: 1, CentroidUS: float64(i) * 4e6})
		if i > 0 {
			records = append(records, BurstRecord{ICAO: 2, CentroidUS: float64(i)*4e6 + 1e6})
		}
	}
	if got := SelectReference(records, 4, 0, 21e6, cache); got != 2 {
		t.Fatalf("reference = %d, want 2, whose position can be used", got)
	}
}
