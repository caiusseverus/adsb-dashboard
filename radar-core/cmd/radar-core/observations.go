package main

import (
	"cmp"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"math"
	"net"
	"os"
	"slices"
	"sync/atomic"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
)

// A distinct, optional, lossy socket keeps a slow survey consumer out of the
// normal writer. Only bounded scalar evidence crosses the burst lock.
const (
	observationQueueSize     = 2048
	observationBatchSize     = 32
	maxObservationCandidates = 32
	maxObservationBytes      = 60 * 1024
	// Contract 2 (22 Dec 2026) adds each burst's first arrival, more of its gaps
	// and the beams of the radars.
	observationVersion = 2
	maxObservationGaps = 16
	// Each lane's beam goes out once a second of receiver time, whether or not a
	// burst was given to it: the localiser measures against beams that were on an
	// aircraft no pattern could place.
	observationBeamEveryUS = 1e6
	observationBeamBatch   = 128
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
	First            float64   `json:"first_us"` // arrival of the first reply; gaps_us count from it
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

// observationBeam is where a radar's beam points: offset + 360·(t − epoch)/period
// on the arrival clock, from the model the worker routes by.
type observationBeam struct {
	RadarID int64   `json:"radar_id"`
	Code    uint8   `json:"code"`
	Lat     float64 `json:"lat"`
	Lon     float64 `json:"lon"`
	Pinned  bool    `json:"pinned"`
	PeriodS float64 `json:"period_s"`
	EpochUS float64 `json:"epoch_us"`
	Offset  float64 `json:"offset_deg"`
	FitDeg  float64 `json:"fit_deg"`  // the model's own spread
	BeamDeg float64 `json:"beam_deg"` // the radar's beam width; 0 if not known
	// When a burst last agreed with this beam; left out in the reference sync mode, which does not keep it.
	AgreedUS float64 `json:"agreed_us,omitempty"`
}
type observationBatch struct {
	Version    int                `json:"version"`
	Receiver   string             `json:"receiver"`
	Session    string             `json:"session"`
	Epoch      uint64             `json:"epoch"`
	Generation uint64             `json:"generation"`
	Dropped    uint64             `json:"dropped"`
	Events     []observationEvent `json:"events"`
	BeamsAt    float64            `json:"beams_at_us,omitempty"`
	Beams      []observationBeam  `json:"beams,omitempty"`
}
type queuedObservation struct {
	epoch, generation uint64
	event             observationEvent
	beams             []observationBeam // a report of beams instead of an event
	beamsAtUS         float64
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
	beamsAtUS              float64 // when beams last went out; guarded by engine.burstMu
	// Set while the dashboard has aircraft location switched off, so nothing is
	// worked out for a socket nobody reads.
	idle    atomic.Bool
	wasIdle bool // guarded by engine.burstMu
}

func newObservationStream() *observationStream {
	var token [16]byte
	rand.Read(token[:])
	return &observationStream{session: hex.EncodeToString(token[:]), receiver: "local", epoch: 1, generation: 1, queue: make(chan queuedObservation, observationQueueSize)}
}

func (s *observationStream) reset(clock bool) {
	if clock {
		s.epoch++
	} else {
		s.generation++
	}
	s.identity = observationIdentity{}
	s.beamsAtUS = 0
	clear(s.models)
}

func (s *observationStream) capture(e *engine, f *burst.FiredBurst) {
	if s.idle.Load() {
		s.wasIdle = true
		return
	}
	if s.wasIdle {
		s.wasIdle = false
		s.reset(false)
	}
	if s.replaySink != nil { // nobody empties the queue then
		s.seq++
		s.replaySink(e, f, s.decide(e, f))
		return
	}
	s.captureBeams(e, f.CentroidUS)
	s.seq++
	// Advance sequence even on loss. Never wait for encoding, disk or a reader.
	if len(s.queue) == cap(s.queue) {
		s.lost.Add(1)
		return
	}
	event := s.decide(e, f)
	select {
	case s.queue <- queuedObservation{epoch: s.epoch, generation: s.generation, event: event}:
	default:
		s.lost.Add(1)
	}
}

// captureBeams queues every usable lane's beam, once each observationBeamEveryUS.
// A full queue skips a report: the next is a second away. The caller holds burstMu.
func (s *observationStream) captureBeams(e *engine, nowUS float64) {
	if s.beamsAtUS != 0 && nowUS >= s.beamsAtUS && nowUS-s.beamsAtUS < observationBeamEveryUS {
		return
	}
	s.beamsAtUS = nowUS
	var beams []observationBeam
	for code, lanes := range e.equalLanes {
		for _, lane := range lanes {
			p := e.observedPhase(lane)
			if p.Reason != "" {
				continue
			}
			agreedUS := 0.0
			if m := e.laneModel(lane); m != nil && e.syncMode == syncDisciplined {
				agreedUS = m.lastGoodS * 1e6
			}
			beams = append(beams, observationBeam{RadarID: lane.radar.id, Code: code, Lat: lane.origin.Lat, Lon: lane.origin.Lon,
				Pinned: lane.radar.pinned, PeriodS: p.Timing.PeriodS, EpochUS: p.Timing.EpochUS, Offset: p.Timing.Phase,
				FitDeg: p.JitterDeg, BeamDeg: lane.radar.beamDeg, AgreedUS: agreedUS})
		}
	}
	slices.SortFunc(beams, func(a, b observationBeam) int { return cmp.Compare(a.RadarID, b.RadarID) })
	for part := range slices.Chunk(beams, observationBeamBatch) {
		select {
		case s.queue <- queuedObservation{epoch: s.epoch, generation: s.generation, beams: part, beamsAtUS: nowUS}:
		default:
			return
		}
	}
}

// observedPhase is the lane's beam from the model the worker routes by (see
// sync_mode.go), with Reason set when that may not be used. The caller holds
// burstMu.
func (e *engine) observedPhase(lane *radarLane) iid.ObservationPhase {
	if e.syncMode != syncDisciplined {
		p := lane.state.ObservationPhase()
		if p.Reason == "" && p.RejectShare > laneMaxRejectShare {
			p.Reason = "rejects_most_frames"
		} else if p.Reason == "" && p.Timing.Origin != lane.origin {
			p.Reason = "origin_changed"
		} else if p.Reason == "" && e.latestArrivalUS-p.Timing.EpochUS > disciplinedGapS*1e6 {
			p.Reason = modelWaiting // see disciplinedModel.silentAt
		}
		return p
	}
	p := iid.ObservationPhase{Source: "disciplined"}
	m := e.laneModel(lane)
	if m == nil {
		p.Reason = "no_sync"
		return p
	}
	nowS := e.latestArrivalUS / 1e6
	p.Reason, p.AgeS, p.FitEpoch = m.notUsable(nowS), nowS-m.lastS, uint64(max(0, m.startedS*1e6))
	p.JitterDeg, _ = m.fitDeg()
	periodS, epochUS, offsetDeg, ok := m.phase()
	if !ok {
		p.Reason = modelWaiting
		return p
	}
	p.Timing = iid.FrameTiming{Origin: lane.origin, PeriodS: periodS, EpochUS: epochUS, Phase: offsetDeg}
	return p
}

func (s *observationStream) decide(e *engine, f *burst.FiredBurst) observationEvent {
	out := observationEvent{Seq: s.seq, BurstID: s.seq, ICAO: f.ICAO, Code: f.IID, Centroid: f.CentroidUS, First: f.FirstArrivalUS, Replies: f.NReplies, Received: rcclock.UnixSeconds(), Tentative: s.tentative[f.IID], Candidates: []int64{}}
	for _, gap := range f.ReplyGapsUS {
		out.Duration += gap
	}
	out.Gaps = append([]float64{}, f.ReplyGapsUS[:min(maxObservationGaps, len(f.ReplyGapsUS))]...)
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
		p := e.observedPhase(lane)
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
	batch := observationBatch{Version: observationVersion, Receiver: s.receiver, Session: s.session, Events: make([]observationEvent, 0, observationBatchSize)}
	flush := func() {
		if len(batch.Events) == 0 && len(batch.Beams) == 0 {
			return
		}
		batch.Dropped = s.lost.Load()
		data, err := json.Marshal(batch)
		if err != nil || len(data) > maxObservationBytes || send(data) != nil {
			s.lost.Add(uint64(len(batch.Events)))
		}
		batch.Events = batch.Events[:0]
		batch.Beams, batch.BeamsAt = nil, 0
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
			if next.beams != nil {
				flush()
				batch.Beams, batch.BeamsAt = next.beams, next.beamsAtUS
				flush()
				continue
			}
			batch.Events = append(batch.Events, next.event)
			if len(batch.Events) == observationBatchSize {
				flush()
			}
		}
	}
}

// followReader goes by the reader's socket: the dashboard has one only while
// aircraft location is switched on.
func (s *observationStream) followReader(path string) {
	_, err := os.Stat(path)
	s.idle.Store(err != nil)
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
	s.followReader(path)
	e.observations = s
	go func() {
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				s.followReader(path)
			}
		}
	}()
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
