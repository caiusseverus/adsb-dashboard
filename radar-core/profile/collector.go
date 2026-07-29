package profile

import (
	"sort"
	"sync"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/export"
)

const (
	stageSampleMax = 4096
	stageTopN      = 8
)

var knownStages = []string{
	"radar_event_handler_total",
	"burst_grouping",
	"burst_processing",
	"add_burst",
	"df11_verification",
	"reference_selection",
	"dominant_check",
	"phase_check",
	"frame_accumulator",
	"frame_mutation",
	"frame_finalisation",
	"sync_update",
	"refinement_residual",
	"observation_export",
	"evidence_export",
	"burst_emission",
	"iid_state_emission",
	"shared_map_lock_wait",
	"snapshot_request_enqueue",
	"snapshot_export",
	"snapshot_write",
	"snapshot_age",
}

type sampleWindow struct {
	values []float64
	start  int
	count  int
	max    int
}

func newSampleWindow(max int) sampleWindow {
	return sampleWindow{
		values: make([]float64, max),
		max:    max,
	}
}

func (w *sampleWindow) Add(v float64) {
	if w.max <= 0 {
		return
	}
	if w.count < w.max {
		idx := (w.start + w.count) % w.max
		w.values[idx] = v
		w.count++
		return
	}
	w.values[w.start] = v
	w.start = (w.start + 1) % w.max
}

func (w *sampleWindow) Snapshot() []float64 {
	out := make([]float64, w.count)
	if w.count == 0 {
		return out
	}
	if w.count < w.max || w.start == 0 {
		copy(out, w.values[:w.count])
		return out
	}
	n := copy(out, w.values[w.start:])
	copy(out[n:], w.values[:w.start])
	return out
}

type stat struct {
	count   uint64
	totalMS float64
	maxMS   float64
	samples sampleWindow
}

type iidStat struct {
	iid uint8
	stat
}

type statSnapshot struct {
	count   uint64
	totalMS float64
	maxMS   float64
	samples []float64
}

type iidStatSnapshot struct {
	iid uint8
	statSnapshot
}

// Collector aggregates wall-clock timings for exported diagnostics.
type Collector struct {
	mu              sync.Mutex
	start           time.Time
	stats           map[string]*stat
	counters        map[string]uint64
	handlerByIID    map[uint8]*iidStat
	burstFiredByIID map[uint8]uint64
}

func NewCollector() *Collector {
	stats := make(map[string]*stat, len(knownStages))
	for _, name := range knownStages {
		stats[name] = &stat{samples: newSampleWindow(stageSampleMax)}
	}
	return &Collector{
		start:           time.Now(),
		stats:           stats,
		counters:        make(map[string]uint64),
		handlerByIID:    make(map[uint8]*iidStat),
		burstFiredByIID: make(map[uint8]uint64),
	}
}

func (c *Collector) Observe(stage string, dur time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.observeLocked(stage, dur)
}

func (c *Collector) ObserveHandlerIID(iid uint8, dur time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.handlerByIID[iid]
	if !ok {
		entry = &iidStat{iid: iid, stat: stat{samples: newSampleWindow(stageSampleMax)}}
		c.handlerByIID[iid] = entry
	}
	observeInto(&entry.stat, dur)
}

func (c *Collector) AddCounter(name string, delta uint64) {
	if delta == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.counters[name] += delta
}

func (c *Collector) AddBurstFiredIID(iid uint8, delta uint64) {
	if delta == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.burstFiredByIID[iid] += delta
}

func (c *Collector) observeLocked(stage string, dur time.Duration) {
	entry, ok := c.stats[stage]
	if !ok {
		entry = &stat{samples: newSampleWindow(stageSampleMax)}
		c.stats[stage] = entry
	}
	observeInto(entry, dur)
}

func observeInto(entry *stat, dur time.Duration) {
	ms := float64(dur) / float64(time.Millisecond)
	entry.count++
	entry.totalMS += ms
	if ms > entry.maxMS {
		entry.maxMS = ms
	}
	entry.samples.Add(ms)
}

func (c *Collector) Snapshot() map[string]export.StageProfile {
	stats, _, _, _ := c.snapshotState()
	return stageProfilesFromSnapshots(stats)
}

func (c *Collector) HotPathSnapshot() map[string]interface{} {
	stats, counters, handlerByIID, burstFiredByIID := c.snapshotState()
	uptimeS := time.Since(c.start).Seconds()
	if uptimeS <= 0 {
		uptimeS = 1
	}
	rates := make(map[string]float64, len(counters))
	for name, count := range counters {
		rates[name] = float64(count) / uptimeS
	}

	return map[string]interface{}{
		"uptime_s":         uptimeS,
		"timings":          stageProfilesFromSnapshots(stats),
		"counters":         counters,
		"rates_per_s":      rates,
		"handler_iids_top": topIIDStats(handlerByIID, stageTopN),
		"burst_iids_top":   topIIDCounts(burstFiredByIID, stageTopN),
	}
}

func (c *Collector) snapshotState() (map[string]statSnapshot, map[string]uint64, []iidStatSnapshot, map[uint8]uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()

	stats := make(map[string]statSnapshot, len(knownStages))
	for _, name := range knownStages {
		entry, ok := c.stats[name]
		if !ok {
			stats[name] = statSnapshot{}
			continue
		}
		stats[name] = statSnapshot{
			count:   entry.count,
			totalMS: entry.totalMS,
			maxMS:   entry.maxMS,
			samples: entry.samples.Snapshot(),
		}
	}

	handlerByIID := make([]iidStatSnapshot, 0, len(c.handlerByIID))
	for _, entry := range c.handlerByIID {
		handlerByIID = append(handlerByIID, iidStatSnapshot{
			iid: entry.iid,
			statSnapshot: statSnapshot{
				count:   entry.count,
				totalMS: entry.totalMS,
				maxMS:   entry.maxMS,
				samples: entry.samples.Snapshot(),
			},
		})
	}

	return stats, cloneCounts(c.counters), handlerByIID, cloneBurstCounts(c.burstFiredByIID)
}

func stageProfilesFromSnapshots(stats map[string]statSnapshot) map[string]export.StageProfile {
	out := make(map[string]export.StageProfile, len(stats))
	for _, name := range knownStages {
		out[name] = stageProfileFromSnapshot(stats[name])
	}
	return out
}

func stageProfileFromSnapshot(entry statSnapshot) export.StageProfile {
	summary := percentileSummary(entry.samples)
	mean := 0.0
	if entry.count > 0 {
		mean = entry.totalMS / float64(entry.count)
	}
	return export.StageProfile{
		Count:   entry.count,
		TotalMS: entry.totalMS,
		MaxMS:   entry.maxMS,
		MeanMS:  mean,
		P50MS:   summary["p50"],
		P95MS:   summary["p95"],
		P99MS:   summary["p99"],
	}
}

func percentileSummary(values []float64) map[string]float64 {
	if len(values) == 0 {
		return map[string]float64{"p50": 0.0, "p95": 0.0, "p99": 0.0}
	}
	sort.Float64s(values)
	n := len(values)
	return map[string]float64{
		"p50": values[minInt(n-1, percentileIndex(n, 0.50))],
		"p95": values[minInt(n-1, percentileIndex(n, 0.95))],
		"p99": values[minInt(n-1, percentileIndex(n, 0.99))],
	}
}

func percentileIndex(n int, p float64) int {
	if n <= 1 {
		return 0
	}
	idx := int(float64(n-1) * p)
	if idx < 0 {
		return 0
	}
	return idx
}

func topIIDStats(items []iidStatSnapshot, limit int) []map[string]float64 {
	sort.Slice(items, func(i, j int) bool {
		if items[i].totalMS == items[j].totalMS {
			return items[i].iid < items[j].iid
		}
		return items[i].totalMS > items[j].totalMS
	})
	if len(items) > limit {
		items = items[:limit]
	}
	out := make([]map[string]float64, 0, len(items))
	for _, entry := range items {
		summary := percentileSummary(entry.samples)
		mean := 0.0
		if entry.count > 0 {
			mean = entry.totalMS / float64(entry.count)
		}
		out = append(out, map[string]float64{
			"iid":      float64(entry.iid),
			"count":    float64(entry.count),
			"total_ms": entry.totalMS,
			"mean_ms":  mean,
			"p95_ms":   summary["p95"],
			"p99_ms":   summary["p99"],
			"max_ms":   entry.maxMS,
		})
	}
	return out
}

func topIIDCounts(counts map[uint8]uint64, limit int) []map[string]uint64 {
	type pair struct {
		iid   uint8
		count uint64
	}
	items := make([]pair, 0, len(counts))
	for iid, count := range counts {
		items = append(items, pair{iid: iid, count: count})
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].count == items[j].count {
			return items[i].iid < items[j].iid
		}
		return items[i].count > items[j].count
	})
	if len(items) > limit {
		items = items[:limit]
	}
	out := make([]map[string]uint64, 0, len(items))
	for _, item := range items {
		out = append(out, map[string]uint64{
			"iid":   uint64(item.iid),
			"count": item.count,
		})
	}
	return out
}

func cloneCounts(in map[string]uint64) map[string]uint64 {
	out := make(map[string]uint64, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func cloneBurstCounts(in map[uint8]uint64) map[uint8]uint64 {
	out := make(map[uint8]uint64, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
