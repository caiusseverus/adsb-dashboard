package protocol

// Message type constants — inbound (Python → radar-core).
const (
	MsgRadarEvent     uint8 = 1
	MsgPositionUpdate uint8 = 2
	MsgConfigUpdate   uint8 = 3
	MsgSnapshotReq    uint8 = 4
	// 5 was RESET_IID, which cleared a code's own sync (until 15 Dec 2026); do not reuse.
	MsgRadarEventBatch uint8 = 6
)

// Message type constants — outbound (radar-core → Python).
const (
	MsgBurstFired uint8 = 10
	MsgFrameReady uint8 = 11
	// 12 was IID_STATE, each code's own sync (until 15 Dec 2026); do not reuse.
	MsgSnapshotResp uint8 = 13
	MsgHealth       uint8 = 14
	// 15 and 16 were the retired frame solver's FM_FRAME_RESULT and FM_STATE; do not reuse.
	MsgBurstFiredBatch  uint8 = 18
	MsgSiteFit          uint8 = 19
	MsgRadarFingerprint uint8 = 20
	MsgRadarSync        uint8 = 21
	MsgSearchStatus     uint8 = 22
)

// --- Inbound messages ---

// ReceiverClock v1 identifies one primary 48-bit, 12 MHz Beast source.
// Raw is the native counter. Ticks is unwrapped and bridged by the sender;
// ArrivalUS stays on the wire for older workers.
type ReceiverClock struct {
	Version uint8  `codec:"v"`
	Source  string `codec:"src"`
	Epoch   uint64 `codec:"epoch"`
	Raw     uint64 `codec:"raw"`
	Ticks   uint64 `codec:"ticks"`
}

// ClockGeneration is echoed on each timing-dependent result, including
// individual entries in burst batches that may straddle a reset.
type ClockGeneration struct {
	Source string `codec:"src"`
	Epoch  uint64 `codec:"epoch"`
}

// RadarEvent is one decoded DF11 IID reply extracted from a Beast frame.
// arrival_us is the Beast hardware timestamp in microseconds (unwrapped monotonic).
type RadarEvent struct {
	Clock      *ReceiverClock `codec:"clock,omitempty"`
	MsgType    uint8          `codec:"t"`
	ArrivalUS  float64        `codec:"a"`
	IID        uint8          `codec:"i"`
	ICAO       uint32         `codec:"c"`
	SignalDBFS *float32       `codec:"s"`
}

type RadarEventBatch struct {
	MsgType        uint8        `codec:"t"`
	Events         []RadarEvent `codec:"e"`
	Count          uint16       `codec:"n"`
	BatchCreatedTS *float64     `codec:"bc"`
	FirstArrivalUS *float64     `codec:"fa"`
	LastArrivalUS  *float64     `codec:"la"`
}

// PositionProvenance v1 describes the coordinate observation and optional,
// independently dated barometric altitude. It is absent from legacy messages.
type PositionProvenance struct {
	Version      uint8    `codec:"v"`
	Revision     uint64   `codec:"r"`
	Source       string   `codec:"source"`
	TimeBasis    string   `codec:"time_basis"`
	ExpiresAt    float64  `codec:"expires_at"`
	ReceiptTS    *float64 `codec:"receipt_ts,omitempty"`
	FamilyWallTS *float64 `codec:"family_wall_ts,omitempty"` // native historical sample, not live expiry
	Clock        string   `codec:"clock,omitempty"`
	Epoch        *uint64  `codec:"epoch,omitempty"`
	Ticks        *uint64  `codec:"ticks,omitempty"`
	AltBaroTS    *float64 `codec:"alt_baro_ts,omitempty"`
	AltClock     string   `codec:"alt_clock,omitempty"`
	AltEpoch     *uint64  `codec:"alt_epoch,omitempty"`
	AltTicks     *uint64  `codec:"alt_ticks,omitempty"`
}

// PositionUpdate carries the latest ADS-B position for one aircraft.
// ts is the wall-clock epoch when the position was last seen.
type PositionUpdate struct {
	Provenance *PositionProvenance `codec:"pos,omitempty"`

	MsgType uint8   `codec:"t"`
	ICAO    uint32  `codec:"c"`
	Lat     float64 `codec:"la"`
	Lon     float64 `codec:"lo"`
	AltFt   *int32  `codec:"al"`
	TS      float64 `codec:"ts"`
}

// ConfigUpdate sets one operational knob by name.
// Value is a MessagePack scalar or a key-specific map.
type ConfigUpdate struct {
	MsgType uint8       `codec:"t"`
	Key     string      `codec:"k"`
	Value   interface{} `codec:"v"`
}

// SnapshotReq asks radar-core to return a SnapshotResp.
// Scope is "all", "status", "iid:N" (N decimal, 0..255), or "health".
type SnapshotReq struct {
	MsgType uint8  `codec:"t"`
	ReqID   uint32 `codec:"r"`
	Scope   string `codec:"sc"`
}

// --- Outbound messages ---

// BurstFired is emitted when a burst window closes and the centroid is computed.
// Position fields are nil if no ADS-B fix was available within the freshness window.
type BurstFired struct {
	Clock *ClockGeneration `codec:"cg,omitempty"`

	MsgType            uint8    `codec:"t"`
	IID                uint8    `codec:"i"`
	ICAO               uint32   `codec:"c"`
	CentroidUS         float64  `codec:"cu"`
	SimpleCentroidUS   *float64 `codec:"cs,omitempty"`
	WeightedCentroidUS *float64 `codec:"cw,omitempty"`
	CentroidDeltaUS    *float64 `codec:"cd,omitempty"`
	FirstReplyUS       *float64 `codec:"cf,omitempty"`
	StrongestReplyUS   *float64 `codec:"ct,omitempty"`
	MidStrongWindowUS  *float64 `codec:"cm,omitempty"`
	LastReplyUS        *float64 `codec:"cl,omitempty"`
	SpanUS             *float64 `codec:"cp,omitempty"`
	PeakAmplitude      *float32 `codec:"pk,omitempty"`
	NReplies           uint8    `codec:"n"`
	SignalDBFS         *float32 `codec:"s"`
	Lat                *float64 `codec:"la"`
	Lon                *float64 `codec:"lo"`
	BearingDeg         *float32 `codec:"br"`
	RangeNM            *float32 `codec:"rn"`
	PosAgeS            *float32 `codec:"pa"`
	DominantFamily     bool     `codec:"df"`
	FamilyEligibility  string   `codec:"fe"`
	// Route is how the code's radar lanes took the burst (stage 4b-1 of
	// retiring the code-level sync): "sorted" (pulse pattern), "sole" (the
	// code's only lane), "gated" (one usable lane's beam), "seeded" (every lane
	// not usable), or, fed to none: "other" (an unlisted radar's pattern),
	// "off_beam", "unlocated", "ambiguous" (two usable beams), "unclaimed".
	// Empty when the code has no lanes.
	Route string      `codec:"rt,omitempty"`
	Lanes []BurstLane `codec:"ln,omitempty"` // the lanes fed, with the burst's miss against each
}

// BurstLane is one radar lane a burst was fed to, and how far the aircraft
// was from where that lane's beam pointed when the burst arrived, judged
// before the burst updated the lane.
type BurstLane struct {
	RadarID int64 `codec:"ri"`
	// ResidualDeg is the aircraft's bearing from the radar minus the lane's
	// predicted beam, in (-180, 180]; absent without a phase or a fresh
	// position.
	ResidualDeg *float32 `codec:"r,omitempty"`
	Usable      bool     `codec:"u,omitempty"` // the lane's sync was usable then
}

// BurstFiredBatch wraps already-normalised BurstFired events to reduce
// per-frame overhead on the outbound IPC path. Individual event payloads keep
// the exact BurstFired schema for compatibility and deterministic fan-out.
type BurstFiredBatch struct {
	MsgType         uint8        `codec:"t"`
	Events          []BurstFired `codec:"e"`
	Count           uint16       `codec:"n"`
	FirstCentroidUS *float64     `codec:"fc"`
	LastCentroidUS  *float64     `codec:"lc"`
}

// FrameObservation is one non-reference aircraft within a SweepFrame.
type FrameObservation struct {
	ICAO             uint32  `codec:"c"`
	Lat              float64 `codec:"la"`
	Lon              float64 `codec:"lo"`
	ArrivalUS        float64 `codec:"a"`
	NReplies         uint8   `codec:"n"`
	PosAgeS          float32 `codec:"pa"`
	Interpolated     bool    `codec:"ip"`
	PositionSourceTS float64 `codec:"pts"`
}

// FrameReady is emitted when a sweep frame is complete. The same payload is
// consumed internally by radar-core's FM worker; Python may still subscribe to
// it for diagnostics or optional shadow compatibility, but it is no longer the
// default operational FM solve boundary.
//
// RefPosAgeS carries the wall-clock age (in seconds) of the reference
// aircraft's ADS-B position fix at the time the frame was opened.  Nil means
// the age was not available (receivers should not treat nil as "fresh").
type FrameReady struct {
	Clock *ClockGeneration `codec:"cg,omitempty"`

	MsgType             uint8              `codec:"t"`
	IID                 uint8              `codec:"i"`
	FrameIndex          uint32             `codec:"fi"`
	PeriodS             float64            `codec:"p"`
	RefICAO             uint32             `codec:"rc"`
	RefLat              float64            `codec:"rla"`
	RefLon              float64            `codec:"rlo"`
	RefArrivalUS        float64            `codec:"ra"`
	RefPosAgeS          *float32           `codec:"rpa"`
	RefInterpolated     bool               `codec:"rip"`
	RefPositionSourceTS float64            `codec:"rpts"`
	Observations        []FrameObservation `codec:"obs"`
	Quality             string             `codec:"q"`
	// RadarID is the radar whose lane closed the frame; 0 for the code's own
	// state (stage 4b-1).
	RadarID int64 `codec:"ri,omitempty"`
}

// Until 15 Dec 2026 (stage 4b-4e) IID_STATE carried each code's own sync, as
// OperationalIIDStateMessage (the versioned operational contract,
// OperationalIIDState) or the older full IIDState shape. Each radar's sync is
// RADAR_SYNC now.

// SnapshotResp is the response to a SnapshotReq. Rejected requests retain the
// request ID and use snapshot_scope="error" with a bounded snapshot_error map.
// Successful payload shape depends on the requested scope.
type SnapshotResp struct {
	MsgType uint8                  `codec:"t"`
	ReqID   uint32                 `codec:"r"`
	Payload map[string]interface{} `codec:"pl"`
}

// Health is emitted every 10 seconds as a liveness signal.
type Health struct {
	MsgType                          uint8   `codec:"t"`
	UptimeS                          float64 `codec:"up"`
	EventsIn                         uint64  `codec:"ei"`
	BurstsFired                      uint64  `codec:"bf"`
	FramesEmitted                    uint64  `codec:"fe"` // lifetime completed lane frames, independent of FRAME_READY writes
	ActiveIIDs                       uint8   `codec:"ai"`
	SnapshotStatusRequestsReceived   uint64  `codec:"ssrr"`
	SnapshotStatusRequestsCoalesced  uint64  `codec:"ssrc"`
	SnapshotStatusRequestsSuperseded uint64  `codec:"ssrs"`
	SnapshotStatusWorkerStarts       uint64  `codec:"ssws"`
	SnapshotStatusResponsesBuilt     uint64  `codec:"ssrb"`
	SnapshotStatusLastReqReceived    uint32  `codec:"sslr"`
	SnapshotStatusLastReqBuilt       uint32  `codec:"sslb"`
	SnapshotStatusWriterEnqueued     uint64  `codec:"sswe"`
	SnapshotStatusWriterStarted      uint64  `codec:"sswt"`
	SnapshotStatusWriterWritten      uint64  `codec:"ssww"`
	SnapshotStatusWriterSkipped      uint64  `codec:"sswk"`
	SnapshotStatusWriterDropped      uint64  `codec:"sswd"`
	SnapshotStatusWriterCoalesced    uint64  `codec:"sswc"`
	SnapshotStatusWriterPending      uint32  `codec:"sswp"`
	SnapshotStatusLastReqEnqueued    uint32  `codec:"ssle"`
	SnapshotStatusLastReqStarted     uint32  `codec:"ssls"`
	SnapshotStatusLastReqWritten     uint32  `codec:"sslw"`
	WriterNormalDepth                uint32  `codec:"wnd"`
	WriterLowDepth                   uint32  `codec:"wld"`
	WriterNormalOldestAgeMS          uint64  `codec:"wna"`
	WriterLowOldestAgeMS             uint64  `codec:"wla"`
	// Keys qd, dc and sbs (the retired position solver's queue depth, drops and
	// busy time) are not reused.
}

// SiteFit is one usable long-window fit of a radar's site. Several radars can
// share an IID; each is fitted on its own, told apart by its period.
type SiteFit struct {
	Clock    *ClockGeneration `codec:"cg,omitempty"`
	Evidence *FitEvidence     `codec:"ev,omitempty"`

	MsgType uint8   `codec:"t"`
	IID     uint8   `codec:"i"`
	PeriodS float64 `codec:"p"`
	Lat     float64 `codec:"la"`
	Lon     float64 `codec:"lo"`
	Bursts  uint32  `codec:"n"`
	At      float64 `codec:"ts"` // unix seconds
	// The fit's evidence: its mean per-aircraft timing disagreement, and how
	// far apart the fits of its two halves landed.
	LossS    float64 `codec:"ls"`
	HalvesKM float64 `codec:"hk"`
	// The fit model that placed it, sitefit.ModelVersion; 0 from older workers.
	Model uint8 `codec:"mv,omitempty"`
}

// RadarFingerprint describes one radar on an IID from the replies it draws, as
// learned in a period search: its pulse spacing and pattern, replies per burst
// and burst length. Sent after every search for each radar with enough gaps,
// whether or not its site fit is usable.
type RadarFingerprint struct {
	Clock *ClockGeneration `codec:"cg,omitempty"`

	RadarID   int64     `codec:"ri,omitempty"` // permanent backend ID if known
	FamilyID  int       `codec:"fi,omitempty"` // provisional, scoped to this worker and IID
	FitLat    *float64  `codec:"la,omitempty"` // matching usable SITE_FIT only
	FitLon    *float64  `codec:"lo,omitempty"`
	MsgType   uint8     `codec:"t"`
	IID       uint8     `codec:"i"`
	PeriodS   float64   `codec:"p"`
	SpacingMS float64   `codec:"sp"`
	Excess    float64   `codec:"ex"` // share of gaps explained by multiples of the spacing beyond chance
	PeakMS    []float64 `codec:"pk"` // the most common gaps, most common first
	PeakShare []float64 `codec:"ps"`
	Bursts    uint32    `codec:"n"` // bursts that fit this period and no other
	Gaps      uint32    `codec:"g"`
	Replies   float64   `codec:"rm"` // median replies per burst
	SpanP90MS float64   `codec:"du"` // 90th percentile of burst length, bursts of 3 or more replies
	Long      uint32    `codec:"nl"` // how many such bursts
	At        float64   `codec:"ts"` // unix seconds
	// The whole gap histogram, as spacing.Histogram.Sparse gives it: the bins
	// holding gaps, numbered from 1, and their counts. The backend keeps it with
	// the radar and sends it back in the radar list, so that the radar is
	// recognised after a restart. Older workers do not send it.
	HistBins   []uint16 `codec:"hb,omitempty"`
	HistCounts []uint32 `codec:"hc,omitempty"`
}

// RadarOrigin describes the geometry used by this sync revision.
type RadarOrigin struct {
	Lat        float64 `codec:"lat"`
	Lon        float64 `codec:"lon"`
	Generation uint64  `codec:"generation"`
	Source     string  `codec:"source"`
	AdoptedAt  float64 `codec:"adopted_at"`
}

// RadarSync is the sync of one radar on an IID, by the backend's radar id: the
// radar the IID's own state follows (Main), or another listed radar followed in
// a lane of its own. Sent every few seconds for each listed radar the worker
// follows. Older backends do not know the type and drop it.
type RadarSync struct {
	Clock  *ClockGeneration `codec:"cg,omitempty"`
	Origin *RadarOrigin     `codec:"or,omitempty"`

	MsgType        uint8    `codec:"t"`
	IID            uint8    `codec:"i"`
	RadarID        int64    `codec:"ri"`
	Main           bool     `codec:"m"`
	Present        bool     `codec:"sp"`
	Usable         bool     `codec:"su"`
	NotUsable      string   `codec:"nu,omitempty"` // why not, when Usable is false (laneUnusableReason)
	Holdover       bool     `codec:"ho"`
	PeriodS        *float64 `codec:"p,omitempty"`
	PhaseEpochUS   *float64 `codec:"pe,omitempty"`
	PhaseOffsetDeg *float64 `codec:"po,omitempty"`
	Quality        float32  `codec:"q"`
	JitterDeg      *float32 `codec:"j,omitempty"`
	ResidualEMA    *float32 `codec:"re,omitempty"`
	SyncFrames     uint16   `codec:"nf"`
	RejectedFrames uint16   `codec:"nr"`
	RefICAO        *uint32  `codec:"rc,omitempty"`
	Bursts         uint64   `codec:"b"` // bursts the radar's state holds now
	Gated          uint64   `codec:"g"` // bursts placed to the lane since it opened: by pattern, as the only lane, or by phase
	Seeded         uint64   `codec:"sd"`
	At             float64  `codec:"ts"` // unix seconds
	// SyncModel names the model the phase and usability come from: "reference"
	// (the lane's sync) or "disciplined" (its disciplined model). Older backends
	// ignore it; older workers leave it out.
	SyncModel string `codec:"sm,omitempty"`
}

// SearchStatus is where the radar search stands on every code it holds bursts
// for, sent every 30 s. Older backends do not know the type and drop it.
type SearchStatus struct {
	Clock *ClockGeneration `codec:"cg,omitempty"`

	MsgType    uint8        `codec:"t"`
	At         float64      `codec:"ts"` // unix seconds
	MinBursts  uint32       `codec:"mb"` // bursts a code needs before it is searched
	MinSpanS   float64      `codec:"ms"` // and how far back they must reach
	FreeCPU    float64      `codec:"fc"` // the machine's idle CPU share; -1 if unknown
	IdleFactor float64      `codec:"if"` // the search idles this multiple of each piece of work
	FitASAP    bool         `codec:"fe"`
	Codes      []CodeSearch `codec:"c"`
}

// CodeSearch is one code's search.
type CodeSearch struct {
	IID     uint8   `codec:"i"`
	Bursts  uint32  `codec:"n"`  // in its buffer
	SpanS   float64 `codec:"sp"` // how far back they reach
	State   string  `codec:"st"` // gathering, waiting, due, searching or fitting
	DueS    float64 `codec:"du"` // seconds until its next search; 0 or less: due
	Place   uint16  `codec:"pl"` // its place among due codes, from 1; 0 if not due
	Settled bool    `codec:"se"` // its last search found only its confirmed radars
	Pending uint16  `codec:"pe"` // fits queued
	// Its last search: when, from how many bursts, the periods it found and
	// what became of each: queued, fitting, usable, not usable, same radar, no
	// fit, or why it was skipped (few bursts, few sweeps).
	LastAt     float64   `codec:"la,omitempty"`
	LastBursts uint32    `codec:"lb,omitempty"`
	Periods    []float64 `codec:"lp,omitempty"`
	Outcomes   []string  `codec:"lo,omitempty"`
}
