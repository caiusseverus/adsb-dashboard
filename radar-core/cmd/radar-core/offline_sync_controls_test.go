package main

import (
	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	"math"
	"testing"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
)

// An experiment at the model boundary, not a substitute for the production
// router, position cache, lane authority logic or independently labelled RF.
func TestOfflineSyncModelControls(t *testing.T) {
	type result struct {
		raw, paired, referenceRaw, shadowRaw, skips, accepted, transitions, restarts int
		reference, shadow                                                            []float64
	}
	run := func(maxAge float64, changeReference, offsetReference, silence bool) result {
		var out result
		const realPeriod = 4.0008
		const listedPeriod = 4.0
		const base = 1000.0
		truth := func(s float64) float64 { return math.Mod(37+360*(s-base)/realPeriod, 360) }
		anchor := time.Unix(1700000000, 0)
		clock := rcclock.NewManual(anchor)
		defer rcclock.Set(clock)()
		sync := iid.NewSyncState(7, listedPeriod, base*1e6, truth(base), 1)
		var model disciplinedModel
		oldRef := uint32(1)
		for k := 0; k < 900; k++ {
			now := base + float64(k)*4 + float64(k%11)*0.34
			if silence && k >= 450 {
				now += 1801
			}
			clock.AdvanceTo(anchor.Add(time.Duration((now - base) * float64(time.Second))))
			target := truth(now)
			if k%6 == 5 { // fixed validation events are withheld from both models
				out.raw++
				out.referenceRaw++ // constructed with known initial phase
				dt := now - model.lastS
				if model.on && dt >= 0 && dt <= disciplinedGapS {
					out.shadowRaw++
				}
				if model.on && dt >= 0 && dt <= disciplinedGapS && now-model.startedS >= disciplinedWarmS {
					ref := sync.PredictBearing(now * 1e6)
					shadow := model.angle + dt*model.rate
					out.paired++
					out.reference = append(out.reference, math.Abs(wrapDeg(target-ref)))
					out.shadow = append(out.shadow, math.Abs(wrapDeg(target-shadow)))
				}
				continue
			}
			// These are declared fixture ages, applied identically to both models.
			// No cache seeking or inferred real-world attribution is performed.
			age := 1.0
			if k%4 == 1 {
				age = 20
			}
			if age > maxAge {
				out.skips++
				continue
			}
			ref := uint32(1)
			noisy := target + 0.35*math.Sin(float64(k)*0.69) + (age-1)*0.05
			independent := noisy
			if changeReference && k >= 300 {
				ref = 2
			}
			if offsetReference && k >= 300 {
				noisy += 0.65 // known offset in the reference measurement only
			}
			if oldRef != ref {
				out.transitions++
				sync.RecordReferenceChange(ref)
				oldRef = ref
			}
			if sync.UpdateEpoch(now*1e6, noisy, listedPeriod, 1, 4, age, ref) {
				out.accepted++
			}
			model.observe(now, independent, listedPeriod, nil)
		}
		out.restarts = int(model.restarts)
		return out
	}
	base := run(15, false, false, false)
	expiry := run(30, false, false, false)
	reference := run(15, true, false, false)
	offset := run(15, false, true, false)
	gap := run(15, false, false, true)
	for i, r := range []result{base, expiry, reference, offset, gap} {
		if r.raw != 150 || r.referenceRaw != r.raw || r.shadowRaw < r.paired || r.paired == 0 || r.accepted == 0 || len(r.reference) != r.paired || len(r.shadow) != r.paired {
			t.Fatalf("arm %d: invalid paired denominator %+v", i, r)
		}
		summarise := func(label string, values []float64) (p50, p95 float64) {
			t.Helper()
			for _, v := range values {
				if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 180 {
					t.Fatalf("arm %d (%s): invalid angular error %g", i, label, v)
				}
			}
			p50, p95 = *quantileOf(values, .5), *quantileOf(values, .95)
			if math.IsNaN(p50) || math.IsNaN(p95) || math.IsInf(p50, 0) || math.IsInf(p95, 0) || p95 < p50 {
				t.Fatalf("arm %d (%s): invalid error percentiles %g / %g", i, label, p50, p95)
			}
			return p50, p95
		}
		ref50, ref95 := summarise("reference", r.reference)
		shadow50, shadow95 := summarise("shadow", r.shadow)
		t.Logf("arm=%d withheld=%d reference_raw=%d shadow_raw=%d paired_post_warmup=%d excluded_age=%d epoch_accepted=%d reference_changes=%d shadow_restarts=%d reference_p50=%.4f reference_p95=%.4f shadow_p50=%.4f shadow_p95=%.4f", i, r.raw, r.referenceRaw, r.shadowRaw, r.paired, r.skips, r.accepted, r.transitions, r.restarts, ref50, ref95, shadow50, shadow95)
	}
	if base.skips != 150 || expiry.skips != 0 || reference.skips != base.skips || offset.skips != base.skips || gap.skips != base.skips {
		t.Fatal("expiry factor was not isolated")
	}
	if base.transitions != 0 || expiry.transitions != 0 || reference.transitions != 1 || offset.transitions != 0 || gap.transitions != 0 {
		t.Fatal("reference factor was not isolated")
	}
	if base.restarts != 0 || expiry.restarts != 0 || reference.restarts != 0 || offset.restarts != 0 || gap.restarts != 1 || gap.paired >= base.paired {
		t.Fatal("gap restart/warmup factor not isolated")
	}
}
