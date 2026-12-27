package main

import (
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
	"github.com/caiusseverus/adsb-dashboard/radar-core/spacing"
)

// The radar list is every confirmed radar on each code, as the backend's
// radar list has them: its permanent id, period and position (pin, else the
// median of its fits). Per-radar sync gives each one a lane, keyed by that id,
// so that worker and backend always mean the same radar.

// turnsAt says whether a period can be this radar's, as RadarTrack.turns_at does.
func (r listedRadar) turnsAt(periodS float64) bool {
	near := func(s float64) bool { return math.Abs(periodS/s-1) < 0.01 }
	return near(r.periodS) || slices.ContainsFunc(r.otherSpeedsS, near)
}

// speedsS is every period (s) it is known to turn at, the listed one first.
func (r listedRadar) speedsS() []float64 {
	return append([]float64{r.periodS}, r.otherSpeedsS...)
}

const radarListKeyPrefix = "IID_RADARS:"

// radarCodesKey names every code with a list, sent with the lists on connecting.
const radarCodesKey = "RADAR_CODES"

// keepRadarLists clears the lists of codes the backend no longer has one for:
// one that reconnects or restarts does not know which this worker still holds.
// The caller holds burstMu.
func (e *engine) keepRadarLists(value interface{}) {
	codes, ok := value.([]interface{})
	if !ok {
		slog.Warn("radar-core: invalid list of radar codes")
		return
	}
	var kept [256]bool
	for _, v := range codes {
		if code, ok := numericConfigValue(v); ok && code >= 0 && code < 256 {
			kept[int(code)] = true
		}
	}
	for iid := range kept {
		if !kept[iid] && e.holdsList(uint8(iid)) {
			e.setRadarList(&protocol.ConfigUpdate{Key: radarListKeyPrefix + strconv.Itoa(iid)})
		}
	}
}

// holdsList says whether the backend has told this worker of radars on a code,
// confirmed or not.
func (e *engine) holdsList(iid uint8) bool {
	if _, ok := e.radarLists[iid]; ok || e.observations != nil && e.observations.tentative[iid] > 0 {
		return true
	}
	return e.siteFamilies != nil && e.siteFamilies.knows(iid)
}

type listedRadar struct {
	id       int64
	periodS  float64
	lat, lon float64
	pinned   bool
	pattern  *spacing.Pattern // its saved pulse pattern; nil if none or unreadable
	// The other speeds (periods s) the radar has been seen turning at, from the
	// list's speeds_s; none for most radars. Its disciplined model may start at any.
	otherSpeedsS []float64
	beamDeg      float64 // its beam width, from the list's beam_deg; 0 if not known
	// Until 15 Dec 2026 the list also marked the radar the code's timing followed
	// ("timing"); only the lane log used it.
}

// setRadarList applies an IID_RADARS config. A value without usable radars
// clears the code's list; radars that cannot be read are left out. The caller
// holds burstMu.
func (e *engine) setRadarList(msg *protocol.ConfigUpdate) {
	number, err := strconv.ParseUint(strings.TrimPrefix(msg.Key, radarListKeyPrefix), 10, 8)
	if err != nil {
		slog.Warn("radar-core: invalid radar list key", "key", msg.Key)
		return
	}
	iidNum := uint8(number)
	radars := parseRadarList(msg.Value)
	if s := e.observations; s != nil {
		tentative, _ := numericConfigValue(field(msg.Value, "tentative"))
		s.tentative[iidNum] = int(max(0, tentative))
		s.reset(false)
	}
	if e.siteFamilies != nil {
		e.siteFamilies.setKnown(iidNum, knownFromList(msg.Value, radars))
	}
	if len(radars) == 0 {
		if _, had := e.radarLists[iidNum]; had {
			delete(e.radarLists, iidNum)
			slog.Info("radar-core: radar list cleared", "iid", iidNum)
			e.reconcileEqualLanes(iidNum)
		}
		return
	}
	e.radarLists[iidNum] = radars
	defer e.reconcileEqualLanes(iidNum)
	ids := make([]int64, len(radars))
	for i, radar := range radars {
		ids[i] = radar.id
	}
	slog.Info("radar-core: radar list set", "iid", iidNum, "radars", ids)
}

func parseRadarList(value interface{}) []listedRadar {
	entries, ok := field(value, "radars").([]interface{})
	if !ok {
		return nil
	}
	var out []listedRadar
	for _, entry := range entries {
		id, okID := numericConfigValue(field(entry, "id"))
		period, okPeriod := numericConfigValue(field(entry, "period_s"))
		lat, okLat := numericConfigValue(field(entry, "lat"))
		lon, okLon := numericConfigValue(field(entry, "lon"))
		source, _ := field(entry, "source").(string)
		if !okID || !okPeriod || !okLat || !okLon || id != math.Trunc(id) || id <= 0 ||
			math.IsNaN(period) || math.IsInf(period, 0) || period <= 0 ||
			math.IsNaN(lat) || math.IsNaN(lon) || math.Abs(lat) > 90 || math.Abs(lon) > 180 {
			continue
		}
		out = append(out, listedRadar{
			id: int64(id), periodS: period, lat: lat, lon: lon, pinned: source == "pin",
			pattern: parsePattern(field(entry, "pattern")), otherSpeedsS: parseOtherSpeeds(field(entry, "speeds_s"), period),
			beamDeg: parseBeam(field(entry, "beam_deg")),
		})
	}
	return out
}

// parseBeam reads a radar's beam width, deg; 0 when absent or impossible.
func parseBeam(value interface{}) float64 {
	beam, ok := numericConfigValue(value)
	if !ok || !(beam > 0 && beam <= 360) {
		return 0
	}
	return beam
}

// parseOtherSpeeds reads a radar's speeds_s (periods s, its current one first)
// and keeps those more than 0.5 % from its listed period, within 2 % of it.
func parseOtherSpeeds(value interface{}, periodS float64) []float64 {
	speeds, ok := value.([]interface{})
	if !ok {
		return nil
	}
	var out []float64
	for _, v := range speeds {
		s, ok := numericConfigValue(v)
		if !ok || math.IsNaN(s) || math.IsInf(s, 0) || s <= 0 {
			continue
		}
		if apart := math.Abs(s/periodS - 1); apart >= 0.005 && apart < 0.02 {
			out = append(out, s)
		}
	}
	return out
}

// parsePattern reads a radar's saved gap histogram ({"bins": [...], "counts":
// [...]}, as Histogram.Sparse lists them); nil when absent or not a histogram.
func parsePattern(value interface{}) *spacing.Pattern {
	binList, okBins := field(value, "bins").([]interface{})
	countList, okCounts := field(value, "counts").([]interface{})
	if !okBins || !okCounts || len(binList) != len(countList) {
		return nil
	}
	binNumbers := make([]uint16, len(binList))
	counts := make([]uint32, len(countList))
	for i := range binList {
		bin, okBin := numericConfigValue(binList[i])
		count, okCount := numericConfigValue(countList[i])
		if !okBin || !okCount || bin != math.Trunc(bin) || count != math.Trunc(count) ||
			bin < 1 || bin > math.MaxUint16 || count < 1 || count > math.MaxUint32 {
			return nil
		}
		binNumbers[i], counts[i] = uint16(bin), uint32(count)
	}
	h, ok := spacing.HistogramFrom(binNumbers, counts)
	if !ok {
		return nil
	}
	return h.Pattern()
}

// field reads one key of a decoded map, whichever map type the codec chose.
func field(value interface{}, key string) interface{} {
	switch fields := value.(type) {
	case map[string]interface{}:
		return fields[key]
	case map[interface{}]interface{}:
		return fields[key]
	}
	return nil
}

// knownFromList is what a radar list tells the search about a code; nil if
// the list was cleared.
func knownFromList(value interface{}, radars []listedRadar) *knownRadars {
	if value == nil {
		return nil
	}
	tentative, _ := numericConfigValue(field(value, "tentative"))
	known := &knownRadars{tentative: int(max(0, tentative))}
	for _, radar := range radars {
		known.periods = append(known.periods, radar.periodS)
		known.listed = append(known.listed, radar.id)
		if radar.pattern != nil {
			known.saved = append(known.saved, savedPattern{track: radar.id, period: radar.periodS, pattern: radar.pattern})
		}
	}
	return known
}
