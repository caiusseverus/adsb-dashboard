package export

// RadarSnapshot is the stable exported top-level object for Python/UI consumers.
type RadarSnapshot struct {
	GeneratedAt       float64                 `codec:"generated_at" json:"generated_at"`
	UptimeS           float64                 `codec:"uptime_s" json:"uptime_s"`
	EventsIn          uint64                  `codec:"events_in" json:"events_in"`
	BurstsFired       uint64                  `codec:"bursts_fired" json:"bursts_fired"`
	FramesEmitted     uint64                  `codec:"frames_emitted" json:"frames_emitted"`
	ActiveIIDs        int                     `codec:"active_iids" json:"active_iids"`
	EvidenceEvents    []EvidenceEvent         `codec:"evidence_events" json:"evidence_events"`
	TrackObservations []TrackObservation      `codec:"track_observations" json:"track_observations"`
	Profile           map[string]StageProfile `codec:"profile" json:"profile"`
}

// Until 15 Dec 2026 (stage 4b-4e) the snapshot also had IIDs (IIDSnapshot, each
// code's own sync) and SweepFrames (SweepFrame, SweepFrameObservation: the
// code's own frames). Neither is made any more: each radar's sync is RADAR_SYNC.

// EvidenceEvent is the stable exported compact evidence DTO.
type EvidenceEvent struct {
	Kind                  string   `codec:"kind" json:"kind"`
	IID                   uint8    `codec:"iid" json:"iid"`
	ICAO                  uint32   `codec:"icao" json:"icao"`
	ArrivalUS             float64  `codec:"arrival_us" json:"arrival_us"`
	SimpleCentroidUS      *float64 `codec:"simple_centroid_us" json:"simple_centroid_us"`
	WeightedCentroidUS    *float64 `codec:"weighted_centroid_us" json:"weighted_centroid_us"`
	CentroidDeltaUS       *float64 `codec:"centroid_delta_us" json:"centroid_delta_us"`
	FirstReplyUS          *float64 `codec:"first_reply_us" json:"first_reply_us"`
	StrongestReplyUS      *float64 `codec:"strongest_reply_us" json:"strongest_reply_us"`
	MidStrongWindowUS     *float64 `codec:"mid_strong_window_us" json:"mid_strong_window_us"`
	LastReplyUS           *float64 `codec:"last_reply_us" json:"last_reply_us"`
	SpanUS                *float64 `codec:"span_us" json:"span_us"`
	PeakAmplitude         *float32 `codec:"peak_amplitude" json:"peak_amplitude"`
	WallTS                float64  `codec:"wall_ts" json:"wall_ts"`
	NReplies              uint8    `codec:"n_replies" json:"n_replies"`
	SignalDBFS            *float32 `codec:"signal_dbfs" json:"signal_dbfs"`
	TruthLat              *float64 `codec:"truth_lat" json:"truth_lat"`
	TruthLon              *float64 `codec:"truth_lon" json:"truth_lon"`
	PositionAgeS          *float32 `codec:"position_age_s" json:"position_age_s"`
	DominantFamily        bool     `codec:"dominant_family" json:"dominant_family"`
	FamilyEligibility     string   `codec:"family_eligibility" json:"family_eligibility"`
	AssociationConfidence float32  `codec:"association_confidence" json:"association_confidence"`
}

// TrackObservation is the stable exported Stage 3 observation DTO.
type TrackObservation struct {
	IID                   uint8    `codec:"iid" json:"iid"`
	ICAO                  uint32   `codec:"icao" json:"icao"`
	ArrivalUS             float64  `codec:"arrival_us" json:"arrival_us"`
	WallTS                float64  `codec:"wall_ts" json:"wall_ts"`
	SignalDBFS            *float32 `codec:"signal_dbfs" json:"signal_dbfs"`
	TruthLat              *float64 `codec:"truth_lat" json:"truth_lat"`
	TruthLon              *float64 `codec:"truth_lon" json:"truth_lon"`
	PositionAgeS          *float32 `codec:"position_age_s" json:"position_age_s"`
	AssociationConfidence float32  `codec:"association_confidence" json:"association_confidence"`
	DominantFamily        bool     `codec:"dominant_family" json:"dominant_family"`
	FamilyEligibility     string   `codec:"family_eligibility" json:"family_eligibility"`
}

// StageProfile is one exported timing aggregate.
type StageProfile struct {
	Count   uint64  `codec:"count" json:"count"`
	TotalMS float64 `codec:"total_ms" json:"total_ms"`
	MaxMS   float64 `codec:"max_ms" json:"max_ms"`
	MeanMS  float64 `codec:"mean_ms" json:"mean_ms"`
	P50MS   float64 `codec:"p50_ms" json:"p50_ms"`
	P95MS   float64 `codec:"p95_ms" json:"p95_ms"`
	P99MS   float64 `codec:"p99_ms" json:"p99_ms"`
}
