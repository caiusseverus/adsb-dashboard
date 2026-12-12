package protocol

// Message type constants — inbound (Python → radar-core).
const (
	MsgRadarEvent      uint8 = 1
	MsgPositionUpdate  uint8 = 2
	MsgConfigUpdate    uint8 = 3
	MsgSnapshotReq     uint8 = 4
	MsgResetIID        uint8 = 5
	MsgRadarEventBatch uint8 = 6
)

// Message type constants — outbound (radar-core → Python).
const (
	MsgBurstFired       uint8 = 10
	MsgFrameReady       uint8 = 11
	MsgIIDState         uint8 = 12
	MsgSnapshotResp     uint8 = 13
	MsgHealth           uint8 = 14
	MsgFMFrameResult    uint8 = 15
	MsgFMState          uint8 = 16
	MsgBurstFiredBatch  uint8 = 18
	MsgSiteFit          uint8 = 19
	MsgRadarFingerprint uint8 = 20
	MsgRadarSync        uint8 = 21
	MsgSearchStatus     uint8 = 22
)

// --- Inbound messages ---

// RadarEvent is one decoded DF11 IID reply extracted from a Beast frame.
// arrival_us is the Beast hardware timestamp in microseconds (unwrapped monotonic).
type RadarEvent struct {
	MsgType    uint8    `codec:"t"`
	ArrivalUS  float64  `codec:"a"`
	IID        uint8    `codec:"i"`
	ICAO       uint32   `codec:"c"`
	SignalDBFS *float32 `codec:"s"`
}

type RadarEventBatch struct {
	MsgType        uint8        `codec:"t"`
	Events         []RadarEvent `codec:"e"`
	Count          uint16       `codec:"n"`
	BatchCreatedTS *float64     `codec:"bc"`
	FirstArrivalUS *float64     `codec:"fa"`
	LastArrivalUS  *float64     `codec:"la"`
}

// PositionUpdate carries the latest ADS-B position for one aircraft.
// ts is the wall-clock epoch when the position was last seen.
type PositionUpdate struct {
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

// ResetIID clears all per-IID operational state for one IID.
type ResetIID struct {
	MsgType uint8 `codec:"t"`
	IID     uint8 `codec:"i"`
}

// --- Outbound messages ---

// BurstFired is emitted when a burst window closes and the centroid is computed.
// Position fields are nil if no ADS-B fix was available within the freshness window.
type BurstFired struct {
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
}

// OperationalIIDState is the small, versioned operational contract authored by
// radar-core. Consumers must validate Version before treating any authority or
// readiness field as canonical.
type OperationalIIDState struct {
	Version               string   `codec:"v"`
	IID                   uint8    `codec:"i"`
	Revision              uint32   `codec:"rv"`
	RotationStatus        string   `codec:"st"`
	BasePeriodS           *float64 `codec:"bp"`
	CandidatePeriodS      *float64 `codec:"cp"`
	LockedPeriodS         *float64 `codec:"lp"`
	OperationalPeriodS    *float64 `codec:"op"`
	PeriodSource          string   `codec:"ps"`
	ReferenceICAO         *uint32  `codec:"rc"`
	ReadinessState        string   `codec:"rs"`
	ReadinessReason       string   `codec:"rr"`
	ReadinessBlockingGate string   `codec:"bg"`
	OwnerEnabled          bool     `codec:"oe"`
	Operational           bool     `codec:"ok"`
	HandoffState          string   `codec:"hs"`
	PeriodAuthority       string   `codec:"pa"`
	SyncAuthority         string   `codec:"sa"`
	PhaseAuthority        string   `codec:"pha"`
	Usable                bool     `codec:"u"`
	Holdover              bool     `codec:"h"`
	PhaseBasis            string   `codec:"pb"`
	PhaseEpochUS          *float64 `codec:"pe"`
	PhaseOffsetDeg        *float64 `codec:"po"`
	PhaseTimingUsable     bool     `codec:"pt"`
	PhaseAbsolute         bool     `codec:"abs"`
	UpdatedAt             float64  `codec:"ts"`
}

type Op = OperationalIIDState

// OperationalIIDStateMessage is the live IID_STATE envelope. Deep diagnostic
// state is available through snapshot requests instead of being repeated on
// every operational update.
type OperationalIIDStateMessage struct {
	MsgType     uint8 `codec:"t"`
	Operational Op    `codec:"op"`
}

// IIDState is the legacy full decode shape retained for rolling compatibility.
// New live messages use OperationalIIDStateMessage. Revision is monotonically
// increasing per IID; Python discards messages older than the last seen.
type IIDState struct {
	MsgType                                      uint8    `codec:"t"`
	IID                                          uint8    `codec:"i"`
	PeriodS                                      *float64 `codec:"p"`
	RPM                                          *float32 `codec:"rpm"`
	Status                                       string   `codec:"st"`
	RefICAO                                      *uint32  `codec:"rc"`
	SyncQuality                                  float32  `codec:"sq"`
	SyncStatePresent                             bool     `codec:"sp"`
	SyncStateUsable                              bool     `codec:"su"`
	SyncPeriodS                                  *float64 `codec:"sps"`
	SyncPhaseEpochUS                             *float64 `codec:"sep"`
	SyncPhaseOffsetDeg                           *float64 `codec:"sod"`
	SyncJitterDeg                                *float32 `codec:"sj"`
	SyncResidualEMA                              *float32 `codec:"sre"`
	SyncLastResidual                             *float32 `codec:"slr"`
	SyncNFrames                                  uint16   `codec:"snf"`
	SyncNRejected                                uint16   `codec:"snr"`
	SyncHoldover                                 bool     `codec:"sh"`
	PeriodSource                                 string   `codec:"psrc"`
	BasePeriodS                                  *float64 `codec:"bps"`
	PeriodDeltaS                                 *float64 `codec:"pds"`
	EffectivePeriodS                             *float64 `codec:"eps"`
	RefinedState                                 string   `codec:"rfs"`
	RefinedStateReason                           string   `codec:"rfr"`
	CandidateDeltaS                              *float64 `codec:"cdt"`
	CandidateEffectivePeriodS                    *float64 `codec:"cep"`
	LockedDeltaS                                 *float64 `codec:"ldt"`
	LockedEffectivePeriodS                       *float64 `codec:"lep"`
	DriftDeltaS                                  *float64 `codec:"ddt"`
	OperationalEffectivePeriodS                  *float64 `codec:"oep"`
	OperationalPeriodSource                      string   `codec:"ops"`
	CandidateDeltaDrivesOperationalPeriod        bool     `codec:"cdo"`
	RefinedLockEpochUS                           *float64 `codec:"rlu"`
	RefinedLockAgeS                              *float64 `codec:"rla"`
	RefinedLockAcquired                          bool     `codec:"rla2"`
	RefinedLockLost                              bool     `codec:"rll2"`
	RefinedLockReason                            string   `codec:"rlr"`
	RefinedLockLostReason                        string   `codec:"rllr"`
	RefinedLockDF11ScoreDelta                    *float64 `codec:"rlds"`
	RefinedLockDF11SampleCount                   uint16   `codec:"rldc"`
	RefinedLockCandidateDeltaS                   *float64 `codec:"rlcd"`
	RefinedLockLockedDeltaS                      *float64 `codec:"rlld"`
	RefinedLockCandidateLockedDeltaDiffS         *float64 `codec:"rlcf"`
	RefinedLockDemoteToBase                      bool     `codec:"rldb"`
	RefinedDegradedReason                        string   `codec:"rdr"`
	CandidateInternalGatePass                    bool     `codec:"cigp"`
	CandidateInternalGateFirstFailed             string   `codec:"cigf"`
	CandidateLockEligible                        bool     `codec:"clke"`
	CandidateObservingReason                     string   `codec:"caor"`
	CandidateVerifyEntryReason                   string   `codec:"cver"`
	CandidateObservingAgeS                       *float64 `codec:"caoa"`
	CandidateVerifyAgeS                          *float64 `codec:"cvaa"`
	CandidateResetRebaseInvalidated              bool     `codec:"crri"`
	CandidateStrictGatePass                      bool     `codec:"csgp"`
	CandidateRefinementGatePass                  bool     `codec:"crgp"`
	CandidateDF11GatePass                        bool     `codec:"cdfp"`
	RefinementStatusRaw                          string   `codec:"rraw"`
	RefinementStatusDisplay                      string   `codec:"rdis"`
	RefinementFitStatus                          string   `codec:"rfit"`
	RefinementLockEligible                       bool     `codec:"rleg"`
	RefinementLockBlockReason                    string   `codec:"rblk"`
	RefinementGatePass                           bool     `codec:"rgps"`
	RefinementGateFirstFailed                    string   `codec:"rgff"`
	RefinementResetRebaseActive                  bool     `codec:"rrst"`
	RefinementOutOfBoundsActive                  bool     `codec:"roob"`
	RefinementSlopeGatePass                      bool     `codec:"rsgp"`
	RefinementCandidateStabilityPass             bool     `codec:"rcsp"`
	ResidualSlopeDegPS                           *float64 `codec:"rsps"`
	ResidualSlopeEMADegPS                        *float64 `codec:"rse"`
	ResidualSlopeStdDegPS                        *float64 `codec:"rss"`
	ProposedDeltaS                               *float64 `codec:"ppd"`
	AppliedDeltaS                                *float64 `codec:"pad"`
	LastSlewLimited                              bool     `codec:"lsl"`
	LastHardBound                                bool     `codec:"lhb"`
	HardBoundReason                              string   `codec:"hbr"`
	HardBoundLimitS                              *float64 `codec:"hls"`
	HardBoundLimitPPM                            *float64 `codec:"hlp"`
	RequestedDeltaS                              *float64 `codec:"rds"`
	RequestedDeltaPPM                            *float64 `codec:"rdp"`
	CurrentDeltaS                                *float64 `codec:"cds"`
	CurrentDeltaPPM                              *float64 `codec:"cdp"`
	DeltaToBaseS                                 *float64 `codec:"dbs"`
	DeltaToBasePPM                               *float64 `codec:"dbp"`
	DFBasePeriodS                                *float64 `codec:"dfb"`
	PeriodDisagreementS                          *float64 `codec:"pgs"`
	PeriodDisagreementPPM                        *float64 `codec:"pgp"`
	PeriodRefineStatus                           string   `codec:"prs"`
	PeriodAgreesWithDF                           bool     `codec:"pag"`
	PeriodRejectReason                           string   `codec:"prr"`
	FitObservationCount                          uint16   `codec:"foc"`
	FitSpanS                                     *float64 `codec:"fsp"`
	FitICAOCount                                 uint16   `codec:"fic"`
	FitPerICAOMin                                uint16   `codec:"fmn"`
	FitPerICAOMedian                             *float64 `codec:"fmd"`
	FitPerICAOMax                                uint16   `codec:"fmx"`
	FitRetentionWindowS                          *float64 `codec:"frw"`
	FitGlobalCapHit                              bool     `codec:"fgh"`
	FitLastEvictionReason                        string   `codec:"fer"`
	FitInlierRatio                               *float64 `codec:"fir"`
	SuspiciousICAOCount                          uint16   `codec:"sic"`
	SuspiciousICAOLastReason                     string   `codec:"sir"`
	FitEpochID                                   uint32   `codec:"fei"`
	FitEpochStartedUnix                          *float64 `codec:"fes"`
	FitEpochResetReason                          string   `codec:"frr"`
	FitEpochObservationCount                     uint16   `codec:"feo"`
	FitEpochSpanS                                *float64 `codec:"fep"`
	FitDroppedOnEpochReset                       uint32   `codec:"fdr"`
	FitSegmentCount                              uint32   `codec:"fsg"`
	SlopeSignConvention                          string   `codec:"ssc"`
	HoldoverReason                               string   `codec:"shr"`
	HoldoverQualityGateFailed                    uint32   `codec:"shq"`
	HoldoverMissingDFBasePeriod                  uint32   `codec:"shm"`
	HoldoverHardResidualReject                   uint32   `codec:"shh"`
	HoldoverNoReference                          uint32   `codec:"shn"`
	HoldoverStaleReferencePosition               uint32   `codec:"shs"`
	HoldoverPeriodDisagreement                   uint32   `codec:"shp"`
	HoldoverInsufficientAircraft                 uint32   `codec:"shi"`
	HoldoverNoDominantFamily                     uint32   `codec:"shd"`
	HoldoverSyncStateMissing                     uint32   `codec:"shx"`
	UpdateEpochAttempts                          uint32   `codec:"uea"`
	UpdateEpochAccepts                           uint32   `codec:"uec"`
	UpdateEpochRejects                           uint32   `codec:"uer"`
	LastUpdateEpochRejectReason                  string   `codec:"uel"`
	LastUpdateEpochNAircraft                     uint16   `codec:"uen"`
	LastUpdateEpochRefPosAgeS                    *float64 `codec:"uep"`
	LastUpdateEpochRefICAO                       *uint32  `codec:"uei"`
	LastUpdateEpochResidualDeg                   *float64 `codec:"ued"`
	LastUpdateEpochPredictedDeg                  *float64 `codec:"ueg"`
	LastUpdateEpochObservedDeg                   *float64 `codec:"ueo"`
	LastUpdateEpochOutcome                       string   `codec:"ueou"`
	LastUpdateEpochCandidateEpochAgeS            *float64 `codec:"ueca"`
	PhaseOffsetCandidateRawDeg                   *float64 `codec:"pocr"`
	PhaseOffsetCandidateWrappedDeg               *float64 `codec:"pocw"`
	PhaseOffsetBlendedDeg                        *float64 `codec:"pobd"`
	PhaseOffsetBlendDeltaDeg                     *float64 `codec:"podd"`
	PhaseOffsetDeltaBeforeBlendDeg               *float64 `codec:"podb"`
	PhaseOffsetDeltaAfterBlendDeg                *float64 `codec:"poda"`
	PhaseOffsetPreviousDeg                       *float64 `codec:"popr"`
	PhaseOffsetPreviousFitEpochDeg               *float64 `codec:"pofe"`
	ConsecutiveHardResidualRejects               uint32   `codec:"uek"`
	LastAcceptedEpochAgeS                        *float64 `codec:"uea2"`
	SyncEpochAgeS                                *float64 `codec:"ues2"`
	CurrentPhaseEpochUS                          *float64 `codec:"uec2"`
	CandidateEpochUS                             *float64 `codec:"uen2"`
	SyncReacquiredProvisional                    bool     `codec:"uerp"`
	UpdateEpochRejectQualityGate                 uint32   `codec:"ueq"`
	UpdateEpochRejectMissingBase                 uint32   `codec:"uem"`
	UpdateEpochRejectHardResidual                uint32   `codec:"ueh"`
	UpdateEpochRejectNoReference                 uint32   `codec:"uenr"`
	UpdateEpochRejectStaleRefPos                 uint32   `codec:"ues"`
	UpdateEpochRejectInsufficientAC              uint32   `codec:"uei2"`
	UpdateEpochLastStrictGatePass                bool     `codec:"uesp"`
	ReacquireSupportObsCount                     uint16   `codec:"rso"`
	ReacquireSupportICAOCount                    uint16   `codec:"rsi"`
	PhaseOffsetDiscontinuityOldDeg               *float64 `codec:"pdo"`
	PhaseOffsetDiscontinuityNewDeg               *float64 `codec:"pdn"`
	PhaseOffsetDiscontinuityDeltaDeg             *float64 `codec:"pdd"`
	PhaseOffsetDiscontinuityThresholdDeg         *float64 `codec:"pdt"`
	PhaseOffsetDiscontinuityFitEpochID           uint32   `codec:"pdf"`
	PhaseOffsetDiscontinuityCurrentEpochUS       *float64 `codec:"pdc"`
	PhaseOffsetDiscontinuityCandidateEpochUS     *float64 `codec:"pdx"`
	PhaseOffsetDiscontinuityPreviousRefICAO      *uint32  `codec:"pdp"`
	PhaseOffsetDiscontinuityCurrentRefICAO       *uint32  `codec:"pdr"`
	PhaseOffsetDiscontinuityReferenceChanged     bool     `codec:"pdrc"`
	PhaseOffsetDiscontinuityBasisNote            string   `codec:"pdb"`
	WeakFitDiscontinuityIgnoredCount             uint32   `codec:"wfdc"`
	LastWeakFitDiscontinuityDeltaDeg             *float64 `codec:"wfdd"`
	LastWeakFitDiscontinuityOldDeg               *float64 `codec:"wfdo"`
	LastWeakFitDiscontinuityNewDeg               *float64 `codec:"wfdn"`
	LastWeakFitDiscontinuityFitObs               uint16   `codec:"wfob"`
	LastWeakFitDiscontinuityFitICAOs             uint16   `codec:"wfio"`
	GoSyncUnusableReason                         string   `codec:"gsur"`
	GoSyncUsableQualityOK                        bool     `codec:"gsuq"`
	GoSyncUsableQualityValue                     *float64 `codec:"gsuv"`
	GoSyncUsableHoldoverOK                       bool     `codec:"gsuh"`
	GoSyncUsablePeriodAgrees                     bool     `codec:"gsup"`
	GoSyncUsablePeriodRejectReason               string   `codec:"gsupr"`
	GoSyncUsableStrictGatePass                   bool     `codec:"gsus"`
	GoHoldoverActive                             bool     `codec:"ghoa"`
	GoHoldoverReason                             string   `codec:"ghor"`
	GoHoldoverEnteredTS                          *float64 `codec:"ghot"`
	GoHoldoverAgeS                               *float64 `codec:"ghag"`
	GoReacquireExitDecision                      string   `codec:"grxd"`
	GoReacquireExitDecisionReason                string   `codec:"grxr"`
	GoReacquireFirstFailedGate                   string   `codec:"grfg"`
	GoReacquireHiddenGateName                    string   `codec:"grhg"`
	GoReacquireTemporalPending                   bool     `codec:"grtp"`
	GoReacquireValidRefICAO                      bool     `codec:"grvr"`
	GoReacquireRefPositionPresent                bool     `codec:"grpp"`
	GoReacquireRefPosAgeS                        *float64 `codec:"grpa"`
	GoReacquireRefPosAgeLimitS                   *float64 `codec:"gral"`
	GoReacquireRefPosFresh                       bool     `codec:"grfr"`
	GoReacquireNAircraft                         uint16   `codec:"grna"`
	GoReacquireMinAircraft                       uint16   `codec:"grma"`
	GoReacquireAircraftCountOK                   bool     `codec:"grac"`
	GoReacquireSupportObsCount                   uint16   `codec:"grso"`
	GoReacquireSupportICAOCount                  uint16   `codec:"grsi"`
	GoReacquireFitSupportOK                      bool     `codec:"grfo"`
	GoReacquireHardRejectStreak                  uint32   `codec:"grhs"`
	GoReacquireMinHardRejectStreak               uint32   `codec:"grmh"`
	GoReacquireHardRejectConditionOK             bool     `codec:"grho"`
	GoOperationalReadyStreak                     uint16   `codec:"gors"`
	GoOperationalPromotionThreshold              uint16   `codec:"gopt"`
	GoOperationalHysteresisDecision              string   `codec:"gohd"`
	GoOperationalHysteresisReason                string   `codec:"gohr"`
	GoOperationalHysteresisBlocking              bool     `codec:"gohb"`
	GoOperationalHysteresisRequiredConsec        uint16   `codec:"gohrc"`
	GoOperationalHysteresisCurrentConsec         uint16   `codec:"gohcc"`
	GoOperationalHysteresisGateReady             bool     `codec:"gohg"`
	GoOperationalHysteresisGateReason            string   `codec:"gohgr"`
	GoReadinessState                             string   `codec:"grs"`
	GoReadinessReason                            string   `codec:"grr"`
	GoReadinessBlockingGate                      string   `codec:"grbg"`
	GoReadinessSourceVersion                     string   `codec:"grsv"`
	GoDF11VerificationState                      string   `codec:"gdfs"`
	GoDF11VerificationReason                     string   `codec:"gdfr"`
	GoDF11VerificationConfidence                 string   `codec:"gdfc"`
	GoDF11VerificationSampleCount                uint16   `codec:"gdfn"`
	GoDF11VerificationWindowS                    *float64 `codec:"gdfw"`
	GoDF11VerificationBaseAlignmentScore         *float64 `codec:"gdfb"`
	GoDF11VerificationCandidateAlignmentScore    *float64 `codec:"gdfa"`
	GoDF11VerificationScoreDelta                 *float64 `codec:"gdfd"`
	GoDF11VerificationAlignmentDelta             *float64 `codec:"gdfx"`
	GoDF11VerificationBaseOnTimeCount            uint16   `codec:"gdfot"`
	GoDF11VerificationCandidateOnTimeCount       uint16   `codec:"gdfct"`
	GoDF11VerificationBaseResidualSpreadDeg      *float64 `codec:"gdfbs"`
	GoDF11VerificationCandidateResidualSpreadDeg *float64 `codec:"gdfcs"`
	GoDF11VerificationCandidateBetterThanBase    bool     `codec:"gdfg"`
	QualityStatusAtEval                          string   `codec:"qst"`
	ExportedRotationStatusAtQualityEval          string   `codec:"qrs"`
	HasBasePeriodAtQualityEval                   bool     `codec:"qbp"`
	QualityFormulaPath                           string   `codec:"qfp"`
	QualityStatusMismatch                        bool     `codec:"qsm"`
	QualityExpectedFromExportedStatus            *float64 `codec:"qex"`
	GoDiagnosticSyncQuality                      *float64 `codec:"qdq"`
	QualityEvalSeq                               uint32   `codec:"qev"`
	QualityEvalAgeS                              *float64 `codec:"qea"`
	QualityDemotedDFPeriodDisagree               bool     `codec:"qdd"`
	QualityDemotedDFPeriodDisagreeReason         string   `codec:"qdr"`
	QualityOriginalStatus                        string   `codec:"qos"`
	QualityEffectiveStatus                       string   `codec:"qes"`
	QualityOriginalValue                         *float64 `codec:"qov"`
	QualityEffectiveValue                        *float64 `codec:"qef"`
	Operational                                  Op       `codec:"op"`
	NBurstRecords                                uint16   `codec:"nb"`
	LastUpdated                                  float64  `codec:"lu"`
	Revision                                     uint32   `codec:"rv"`
}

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
	FramesEmitted                    uint64  `codec:"fe"`
	QueueDepth                       uint16  `codec:"qd"`
	DropCount                        uint32  `codec:"dc"`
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
	// SolverBusyS is the cumulative wall time spent on queued FM frames.
	// Workers that send it also fill QueueDepth and DropCount.
	SolverBusyS float64 `codec:"sbs"`
}

// FMFrameResult is emitted after radar-core solves/adjudicates one sweep frame.
type FMFrameResult struct {
	MsgType                  uint8    `codec:"t"`
	IID                      uint8    `codec:"i"`
	FrameIndex               uint32   `codec:"fi"`
	SweepStartUS             float64  `codec:"su"`
	Success                  bool     `codec:"ok"`
	SolveStatus              string   `codec:"ss"`
	SolveReason              string   `codec:"sr"`
	CandidatePosition        bool     `codec:"cp"`
	AccumAccepted            bool     `codec:"aa"`
	RejectionReason          string   `codec:"rr"`
	AdmissionTier            string   `codec:"at"`
	Lat                      *float64 `codec:"la"`
	Lon                      *float64 `codec:"lo"`
	CEPM                     *float64 `codec:"cep"`
	NContributingArcs        uint16   `codec:"na"`
	AzimuthSpreadDeg         float32  `codec:"az"`
	Weight                   float64  `codec:"w"`
	PairwiseRMSDeg           float32  `codec:"rms"`
	ClusterMemberCount       uint16   `codec:"cm"`
	SecondClusterMemberCount uint16   `codec:"sm"`
	MemberDominanceRatio     float32  `codec:"md"`
	WeightDominanceRatio     float32  `codec:"wd"`
	SupportDominanceRatio    float32  `codec:"sd"`
	BestClusterSupportScore  float32  `codec:"bs"`
	AmbiguitySameLobeBypass  bool     `codec:"sl"`
	ProcessedAt              float64  `codec:"ts"`
}

// FMState is the compact per-IID accumulated FM state authored by radar-core.
type FMState struct {
	MsgType                       uint8             `codec:"t"`
	IID                           uint8             `codec:"i"`
	FramesReachingSolver          uint64            `codec:"fr"`
	SolverSuccess                 uint64            `codec:"sc"`
	CandidatePositions            uint64            `codec:"cp"`
	SolverNoCandidate             uint64            `codec:"nc"`
	AccumulationRejected          uint64            `codec:"ar"`
	AccumulationRejectionReasons  map[string]uint64 `codec:"rr"`
	AccumulationAccepted          uint64            `codec:"aa"`
	AccumulationAcceptanceTiers   map[string]uint64 `codec:"at"`
	AccumulationWritten           uint64            `codec:"aw"`
	LastRejectionReason           string            `codec:"lr"`
	LastAdmissionTier             string            `codec:"lt"`
	AccumulatedFramePositions     uint32            `codec:"af"`
	CentroidAvailable             bool              `codec:"ca"`
	CentroidLat                   *float64          `codec:"la"`
	CentroidLon                   *float64          `codec:"lo"`
	CentroidCEPM                  *float64          `codec:"cep"`
	CentroidInliers               uint32            `codec:"ci"`
	CentroidTotal                 uint32            `codec:"ct"`
	CentroidStage0Survivors       uint32            `codec:"cs"`
	CentroidRejectionCounts       map[string]int    `codec:"cr"`
	CentroidFrameMembership       []float64         `codec:"cf"` // Positive sweep starts are inliers. Negative starts were excluded.
	LastFrameSuccess              bool              `codec:"fs"`
	LastFrameReason               string            `codec:"frr"`
	LastFrameIndex                uint32            `codec:"fi"`
	LastFrameHadCandidatePosition bool              `codec:"fh"`
	LastSolveStatus               string            `codec:"lss"`
	LastSolveReason               string            `codec:"lsr"`
	LastAmbiguitySameLobeBypass   bool              `codec:"lsl"`
	LastClusterMemberCount        uint16            `codec:"lcm"`
	LastSecondClusterMemberCount  uint16            `codec:"lsm"`
	LastSupportDominanceRatio     float32           `codec:"lsd"`
	LastPairwiseRMSDeg            float32           `codec:"lpr"`
	LastFrameLat                  *float64          `codec:"fla"`
	LastFrameLon                  *float64          `codec:"flo"`
	LastFrameCEPM                 *float64          `codec:"fcep"`
	UpdatedAt                     float64           `codec:"ts"`
	Valid                         bool              `codec:"v"`
	Quality                       string            `codec:"q"`
	ConfigEpoch                   uint64            `codec:"ce"`
	SolveEpoch                    uint64            `codec:"se"`
	LastValidAt                   float64           `codec:"va"`
	InputWindowS                  float64           `codec:"iw"`
}

// SiteFit is one usable long-window fit of a radar's site. Several radars can
// share an IID; each is fitted on its own, told apart by its period.
type SiteFit struct {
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
}

// RadarFingerprint describes one radar on an IID from the replies it draws, as
// learned in a period search: its pulse spacing and pattern, replies per burst
// and burst length. Sent after every search for each radar with enough gaps,
// whether or not its site fit is usable.
type RadarFingerprint struct {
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

// RadarSync is the sync of one radar on an IID, by the backend's radar id: the
// radar the IID's own state follows (Main), or another listed radar followed in
// a lane of its own. Sent every few seconds for each listed radar the worker
// follows. Older backends do not know the type and drop it.
type RadarSync struct {
	MsgType        uint8    `codec:"t"`
	IID            uint8    `codec:"i"`
	RadarID        int64    `codec:"ri"`
	Main           bool     `codec:"m"`
	Present        bool     `codec:"sp"`
	Usable         bool     `codec:"su"`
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
	Gated          uint64   `codec:"g"` // a lane's: bursts its phase gate gave it since it opened
	Seeded         uint64   `codec:"sd"`
	At             float64  `codec:"ts"` // unix seconds
}

// SearchStatus is where the radar search stands on every code it holds bursts
// for, sent every 30 s. Older backends do not know the type and drop it.
type SearchStatus struct {
	MsgType    uint8        `codec:"t"`
	At         float64      `codec:"ts"` // unix seconds
	MinBursts  uint32       `codec:"mb"` // bursts a code needs before it is searched
	MinSpanS   float64      `codec:"ms"` // and how far back they must reach
	FreeCPU    float64      `codec:"fc"` // the machine's idle CPU share; -1 if unknown
	IdleFactor float64      `codec:"if"` // the search idles this multiple of each piece of work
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
