package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"math"
	"net"
	"os"
	"sync/atomic"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	"github.com/caiusseverus/adsb-dashboard/radar-core/spacing"
)

// A distinct, optional, lossy socket keeps a slow survey consumer out of the
// normal writer. Only bounded scalar evidence crosses the burst lock.
const (
	observationQueueSize     = 2048
	observationBatchSize     = 32
	maxObservationCandidates = 32
	maxObservationBytes      = 60 * 1024
)

type observationEvent struct {
	Seq              uint64    `json:"seq"`
	BurstID          uint64    `json:"burst_id"`
	ICAO             uint32    `json:"icao"`
	Code             uint8     `json:"code"`
	Centroid         float64   `json:"centroid_us"`
	Duration         float64   `json:"duration_us"`
	Replies          int       `json:"replies"`
	Received         float64   `json:"received_s"`
	Gaps             []float64 `json:"gaps_us"`
	Reason           string    `json:"reason"`
	Method           string    `json:"method"`
	Candidates       []int64   `json:"candidates"`
	RadarID          int64     `json:"radar_id"`
	Period           float64   `json:"period_s"`
	Recurrences      int       `json:"recurrences"`
	Tentative        int       `json:"tentative"`
	Lat              *float64  `json:"lat,omitempty"`
	Lon              *float64  `json:"lon,omitempty"`
	OriginSource     string    `json:"origin_source,omitempty"`
	OriginGeneration uint64    `json:"origin_generation,omitempty"`
	ModelGeneration  uint64    `json:"model_generation,omitempty"`
	PhaseSource      string    `json:"phase_source,omitempty"`
	PhaseEpoch       float64   `json:"phase_epoch_us,omitempty"`
	Offset           float64   `json:"phase_offset_deg"`
	EffectivePeriod  float64   `json:"effective_period_s,omitempty"`
	SyncAge          float64   `json:"sync_age_s"`
	Usable           bool      `json:"usable"`
	Bearing          *float64  `json:"bearing_deg,omitempty"`
	Jitter           *float64  `json:"jitter_deg,omitempty"`
}
type observationBatch struct {
	Version    int                `json:"version"`
	Receiver   string             `json:"receiver"`
	Session    string             `json:"session"`
	Epoch      uint64             `json:"epoch"`
	Generation uint64             `json:"generation"`
	Dropped    uint64             `json:"dropped"`
	Events     []observationEvent `json:"events"`
}
type queuedObservation struct {
	epoch, generation uint64
	event             observationEvent
}
type observationModel struct {
	fit, revision uint64
	source        string
}

type observationStream struct {
	// Only a private replay engine may install this synchronous sink.
	replaySink             func(*engine, *burst.FiredBurst, observationEvent)
	models                 map[int64]observationModel
	receiver, session      string
	seq, epoch, generation uint64 // guarded by engine.burstMu
	tentative              [256]int
	identity               observationIdentity
	queue                  chan queuedObservation
	lost                   atomic.Uint64
}

func newObservationStream() *observationStream {
	var token [16]byte
	rand.Read(token[:])
	receiver := os.Getenv("LOCALISE_RECEIVER_ID")
	if receiver == "" || len(receiver) > 64 {
		receiver = "local"
	}
	return &observationStream{session: hex.EncodeToString(token[:]), receiver: receiver, epoch: 1, generation: 1, queue: make(chan queuedObservation, observationQueueSize)}
}

func (s *observationStream) reset(clock bool) {
	if clock {
		s.epoch++
	} else {
		s.generation++
	}
	s.identity = observationIdentity{}
	clear(s.models)
}

func (s *observationStream) capture(e *engine, f *burst.FiredBurst) {
	s.seq++
	// Advance sequence even on loss. Never wait for encoding, disk or a reader.
	if len(s.queue) == cap(s.queue) {
		s.lost.Add(1)
		return
	}
	event := s.decide(e, f)
	if s.replaySink != nil {
		s.replaySink(e, f, event)
		return
	}
	select {
	case s.queue <- queuedObservation{s.epoch, s.generation, event}:
	default:
		s.lost.Add(1)
	}
}

func (s *observationStream) decide(e *engine, f *burst.FiredBurst) observationEvent {
	out := observationEvent{Seq: s.seq, BurstID: s.seq, ICAO: f.ICAO, Code: f.IID, Centroid: f.CentroidUS, Replies: f.NReplies, Received: rcclock.UnixSeconds(), Tentative: s.tentative[f.IID], Candidates: []int64{}}
	for _, gap := range f.ReplyGapsUS {
		out.Duration += gap
	}
	out.Gaps = append([]float64{}, f.ReplyGapsUS[:min(spacing.MaxGaps, len(f.ReplyGapsUS))]...)
	list := e.radarLists[f.IID]
	if len(list) > maxObservationCandidates {
		out.Reason = "candidate_limit"
		return out
	}
	m := s.identity.match(list, f, out.Tentative)
	out.Reason, out.Method, out.RadarID = m.Reason, m.Method, m.ID
	out.Candidates = append(out.Candidates, m.CandidateIDs...)
	out.Period, out.Recurrences = m.PeriodS, m.Recurrences
	if m.ID == 0 {
		return out
	}
	out.Reason = "no_lane"
	for _, lane := range e.equalLanes[f.IID] {
		if lane.radar.id != m.ID {
			continue
		}
		origin := lane.origin
		out.Lat, out.Lon = &origin.Lat, &origin.Lon
		out.OriginSource = "fit"
		if lane.radar.pinned {
			out.OriginSource = "pin"
		}
		out.OriginGeneration = origin.Generation
		p := lane.state.ObservationPhase()
		// Fit IDs can restart at zero on reacquisition. Keep a monotonic
		// per-lane revision even across losses or a switch of phase basis.
		if s.models == nil {
			s.models = make(map[int64]observationModel)
		}
		model := s.models[m.ID]
		if model.revision == 0 || model.fit != p.FitEpoch || model.source != p.Source {
			model = observationModel{p.FitEpoch, model.revision + 1, p.Source}
			s.models[m.ID] = model
		}
		out.ModelGeneration = model.revision
		out.SyncAge = p.AgeS
		if p.Reason != "" {
			out.Reason = p.Reason
			return out
		}
		if p.RejectShare > laneMaxRejectShare {
			out.Reason = "rejects_most_frames"
			return out
		}
		if p.Timing.Origin != origin {
			out.Reason = "origin_changed"
			return out
		}
		out.PhaseSource, out.PhaseEpoch, out.Offset, out.EffectivePeriod = p.Source, p.Timing.EpochUS, p.Timing.Phase, p.Timing.PeriodS
		theta := out.Offset + 360*(out.Centroid-out.PhaseEpoch)/(out.EffectivePeriod*1e6)
		bearing := math.Mod(math.Mod(theta, 360)+360, 360)
		jitter := p.JitterDeg
		out.Usable, out.Bearing, out.Jitter, out.Reason = true, &bearing, &jitter, "used"
		return out
	}
	return out
}

// Batch boundaries never straddle a receiver reset or catalogue replacement.
func (s *observationStream) deliver(stop <-chan struct{}, send func([]byte) error) {
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	batch := observationBatch{Version: 1, Receiver: s.receiver, Session: s.session, Events: make([]observationEvent, 0, observationBatchSize)}
	flush := func() {
		if len(batch.Events) == 0 {
			return
		}
		batch.Dropped = s.lost.Load()
		data, err := json.Marshal(batch)
		if err != nil || len(data) > maxObservationBytes || send(data) != nil {
			s.lost.Add(uint64(len(batch.Events)))
		}
		batch.Events = batch.Events[:0]
	}
	for {
		select {
		case <-stop:
			flush()
			return
		case <-tick.C:
			flush()
		case next := <-s.queue:
			if batch.Epoch != next.epoch || batch.Generation != next.generation {
				flush()
			}
			batch.Epoch, batch.Generation = next.epoch, next.generation
			batch.Events = append(batch.Events, next.event)
			if len(batch.Events) == observationBatchSize {
				flush()
			}
		}
	}
}

func (e *engine) startObservations(stop <-chan struct{}) {
	path := os.Getenv("LOCALISE_OBSERVATION_SOCKET")
	if path == "" {
		return
	}
	dest := &net.UnixAddr{Name: path, Net: "unixgram"}
	conn, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Net: "unixgram"})
	if err != nil {
		slog.Warn("observation socket unavailable", "error", err)
		return
	}
	s := newObservationStream()
	e.observations = s
	go func() {
		defer conn.Close()
		s.deliver(stop, func(b []byte) error {
			if err := conn.SetWriteDeadline(time.Now().Add(5 * time.Millisecond)); err != nil {
				return err
			}
			_, err := conn.WriteToUnix(b, dest)
			return err
		})
	}()
}
