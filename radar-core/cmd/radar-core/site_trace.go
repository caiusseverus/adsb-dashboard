package main

import (
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/fm"
	"github.com/caiusseverus/adsb-dashboard/radar-core/frame"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

const (
	siteTraceFrameLimit      = 32
	siteTraceMaxObservations = 256
	siteTraceInterval        = 5 * time.Second
	siteTraceMaxIIDs         = 4
)

type siteTraceFrame struct {
	Frame    *protocol.FrameReady    `json:"frame"`
	Result   *protocol.FMFrameResult `json:"result"`
	Receiver fm.ReceiverGeometry     `json:"receiver"`
}

type siteTraceFrames struct {
	entries   [siteTraceFrameLimit]siteTraceFrame
	written   uint64
	oversized uint64
}

type siteTraceIID struct {
	Frames          []siteTraceFrame         `json:"frames"`
	EvictedFrames   uint64                   `json:"evicted_frames"`
	OversizedFrames uint64                   `json:"oversized_frames"`
	FamilyRejected  []frame.FamilyTraceEntry `json:"family_rejected"`
	BurstRejected   []frame.FamilyTraceEntry `json:"burst_rejected"`
	BurstAdmitted   []frame.FamilyTraceEntry `json:"burst_admitted"`
}

type siteTraceSnapshot struct {
	Version   int                    `json:"version"`
	CreatedAt time.Time              `json:"created_at"`
	IIDs      map[uint8]siteTraceIID `json:"iids"`
}

type siteAcquisitionTrace struct {
	path   string
	mu     sync.Mutex
	frames map[uint8]*siteTraceFrames
}

func newSiteAcquisitionTrace(path string) *siteAcquisitionTrace {
	if path == "" {
		return nil
	}
	return &siteAcquisitionTrace{path: path, frames: map[uint8]*siteTraceFrames{26: {}, 60: {}}}
}

// configuredSiteAcquisitionTrace selects at most siteTraceMaxIIDs IID rings.
// A bad explicit selection disables capture to avoid tracing unintended IIDs.
func configuredSiteAcquisitionTrace(path, selection string) *siteAcquisitionTrace {
	trace := newSiteAcquisitionTrace(path)
	if trace == nil || strings.TrimSpace(selection) == "" {
		return trace
	}
	iids := strings.Split(selection, ",")
	if len(iids) > siteTraceMaxIIDs {
		slog.Warn("radar-core: site trace disabled", "reason", "at most four IIDs can be selected")
		return nil
	}
	frames := make(map[uint8]*siteTraceFrames, len(iids))
	for _, token := range iids {
		iid, err := strconv.ParseUint(strings.TrimSpace(token), 10, 8)
		if err != nil || frames[uint8(iid)] != nil {
			slog.Warn("radar-core: site trace disabled", "reason", "expected distinct decimal IIDs", "selection", selection)
			return nil
		}
		frames[uint8(iid)] = &siteTraceFrames{}
	}
	trace.frames = frames
	return trace
}

func (t *siteAcquisitionTrace) enabledFor(iid uint8) bool {
	return t != nil && t.frames[iid] != nil
}

func (t *siteAcquisitionTrace) record(input *protocol.FrameReady, result *protocol.FMFrameResult, receiver fm.ReceiverGeometry) {
	t.mu.Lock()
	defer t.mu.Unlock()
	ring := t.frames[input.IID]
	if len(input.Observations) > siteTraceMaxObservations {
		ring.oversized++
		return
	}
	// The accumulator transfers ownership of the completed observation slice.
	ring.entries[ring.written%siteTraceFrameLimit] = siteTraceFrame{Frame: input, Result: result, Receiver: receiver}
	ring.written++
}

func (e *engine) siteTraceSnapshot() siteTraceSnapshot {
	t := e.siteTrace
	snapshot := siteTraceSnapshot{Version: 1, CreatedAt: time.Now().UTC(), IIDs: make(map[uint8]siteTraceIID, len(t.frames))}
	t.mu.Lock()
	for iid, ring := range t.frames {
		count := min(ring.written, siteTraceFrameLimit)
		first := ring.written - count
		row := siteTraceIID{Frames: make([]siteTraceFrame, 0, count), EvictedFrames: first, OversizedFrames: ring.oversized}
		for index := first; index < ring.written; index++ {
			row.Frames = append(row.Frames, ring.entries[index%siteTraceFrameLimit])
		}
		snapshot.IIDs[iid] = row
	}
	t.mu.Unlock()
	for iid, row := range snapshot.IIDs {
		e.mapMu.RLock()
		accumulator := e.accumulators[iid]
		e.mapMu.RUnlock()
		if accumulator != nil {
			for _, entry := range accumulator.FamilyTrace() {
				switch entry.Gate {
				case "obs_not_dominant":
					row.FamilyRejected = append(row.FamilyRejected, entry)
				case "observation_admitted", "reference_opened":
					row.BurstAdmitted = append(row.BurstAdmitted, entry)
				default:
					row.BurstRejected = append(row.BurstRejected, entry)
				}
			}
		}
		snapshot.IIDs[iid] = row
	}
	return snapshot
}

func (e *engine) runSiteTraceExport(stop <-chan struct{}) {
	ticker := time.NewTicker(siteTraceInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			if err := writeSiteTrace(e.siteTrace.path, e.siteTraceSnapshot()); err != nil {
				slog.Warn("radar-core: site trace write failed", "error", err)
			}
		}
	}
}

func writeSiteTrace(path string, snapshot siteTraceSnapshot) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".radar-site-trace-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	encodeErr := json.NewEncoder(file).Encode(snapshot)
	closeErr := file.Close()
	if encodeErr != nil {
		return encodeErr
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(file.Name(), path)
}
