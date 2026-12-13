package iid

import (
	"log/slog"
	"math"
	"os"
	"sort"
	"strconv"
	"time"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
)

type DF11VerificationState string

const (
	DF11VerificationUnavailable   DF11VerificationState = "unavailable"
	DF11VerificationInsufficient  DF11VerificationState = "insufficient_data"
	DF11VerificationRefinedBetter DF11VerificationState = "refined_better"
	DF11VerificationRefinedWorse  DF11VerificationState = "refined_worse"
	DF11VerificationTie           DF11VerificationState = "tie"
)

type RefinedState string

const (
	RefinedStateBaseOnly           RefinedState = "BASE_ONLY"
	RefinedStateCandidateRefining  RefinedState = "CANDIDATE_REFINING"
	RefinedStateCandidateObserving RefinedState = "CANDIDATE_OBSERVING"
	RefinedStateCandidateVerifying RefinedState = "CANDIDATE_VERIFYING"
	RefinedStateLocked             RefinedState = "REFINED_LOCKED"
	RefinedStateDriftTracking      RefinedState = "REFINED_DRIFT_TRACKING"
	RefinedStateDegraded           RefinedState = "REFINED_DEGRADED"
	RefinedStateHoldover           RefinedState = "HOLDOVER"
)

// SyncState tracks the live sweep-phase synchronisation for one IID.
// Port of LiveSyncState (core fields only) from sweep.py.
//
// The bearing conversion formula is:
//
//	bearing_deg = ((arrival_us - PhaseEpochUS) / (PeriodS*1e6) * 360 + PhaseOffsetDeg) mod 360
type SyncState struct {
	populationPhase populationPhaseFit
	// lastStrictPassUnix is when a frame last passed the strict gate, while
	// the sync has held since (0: not since the last holdover or reacquire).
	lastStrictPassUnix float64

	// The last independently verified rotation rate belongs to the radar
	// family, even while its current beam phase is unavailable.
	verifiedPeriodS                               float64
	verificationComparisonPeriodS                 float64
	IID                                           uint8
	PeriodS                                       float64 // deprecated alias for EffectivePeriodS; kept for tests/compatibility only.
	BasePeriodS                                   float64
	PeriodDeltaS                                  float64 // compatibility alias for CandidateDeltaS; not operational outside locked states.
	EffectivePeriodS                              float64
	CandidateDeltaS                               float64
	CandidateEffectivePeriodS                     float64
	LockedDeltaS                                  float64
	LockedEffectivePeriodS                        float64
	DriftDeltaS                                   float64
	OperationalEffectivePeriodS                   float64
	OperationalPeriodSource                       string
	CandidateDeltaDrivesOperationalPeriod         bool
	RefinedState                                  RefinedState
	RefinedStateReason                            string
	RefinedLockEpochUS                            float64
	RefinedLockUnix                               float64
	RefinedLockReason                             string
	RefinedLockLostReason                         string
	RefinedLockAcquired                           bool
	RefinedLockLost                               bool
	RefinedLockDemoteToBase                       bool
	RefinedLockDF11ScoreDelta                     float64
	RefinedLockDF11SampleCount                    int
	RefinedDegradedReason                         string
	DF11VerificationState                         DF11VerificationState
	DF11VerificationReason                        string
	DF11VerificationConfidence                    string
	DF11VerificationSampleCount                   int
	DF11VerificationWindowS                       float64
	DF11VerificationBaseAlignmentScore            float64
	DF11VerificationCandidateAlignmentScore       float64
	DF11VerificationScoreDelta                    float64
	DF11VerificationAlignmentDelta                float64
	DF11VerificationBaseOnTimeCount               int
	DF11VerificationCandidateOnTimeCount          int
	DF11VerificationBaseResidualSpreadDeg         float64
	DF11VerificationCandidateResidualSpreadDeg    float64
	DF11VerificationCandidateBetterThanBase       bool
	DF11VerificationUpdatedUnix                   float64
	CandidateStableDeltaStepStreak                int
	CandidateStableDeltaWindowPass                bool
	CandidateStableDeltaLastStepS                 float64
	CandidateObservingStartedUnix                 float64
	CandidateObservingFitEpochID                  uint64
	CandidateObservingBasePeriodS                 float64
	CandidateVerificationStartedUnix              float64
	CandidateVerificationFitEpochID               uint64
	CandidateVerificationBasePeriodS              float64
	verificationCandidatePeriodS                  float64
	verificationPhaseEpochUS                      float64
	verificationPhaseOffsetDeg                    float64
	CandidateVerificationBlockedReason            string
	CandidateVerifyEntryReason                    string
	CandidateInternalGatePass                     bool
	CandidateInternalGateFirstFailed              string
	CandidateLockEligible                         bool
	CandidateResetRebaseInvalidated               bool
	CandidateStrictGatePass                       bool
	CandidateRefinementGatePass                   bool
	CandidateDF11GatePass                         bool
	PhaseEpochUS                                  float64 // Beast-monotonic centroid of last accepted reference burst
	PhaseOffsetDeg                                float64 // Geometric bearing from radar to ref aircraft at epoch (0 until radar pos known)
	SyncQuality                                   float64 // 0.0–1.0 from rotation model status
	SyncJitterDeg                                 float64 // 1-sigma jitter estimate from residual EMA
	ResidualEMA                                   float64 // EMA of |circular residual| degrees
	AcceptedResidualEMA                           float64 // as ResidualEMA, over accepted frames only
	RejectShareEMA                                float64 // recent share of frames rejected as outliers, 0 to 1
	NSyncFrames                                   int     // accepted frame count
	NRejectedFrames                               int     // rejected frame count
	LastResidualDeg                               float64
	Holdover                                      bool // true when last update was rejected / too weak
	LastUpdated                                   time.Time
	PeriodSource                                  string
	PeriodAgreesWithDF                            bool
	PeriodRejectReason                            string
	ResidualSlopeDegPerS                          float64
	PeriodRefinementStatus                        string
	RefinementPlottedCount                        uint64
	RefinementEligibleCount                       uint64
	RefinementRejectedCount                       uint64
	RefinementReferenceUpdates                    uint64
	RefinementLastRejectReason                    string
	RefinementLastObservationUnix                 float64
	FitObservationCount                           int
	FitSpanS                                      float64
	FitICAOCount                                  int
	FitPerICAOMin                                 int
	FitPerICAOMedian                              float64
	FitPerICAOMax                                 int
	FitRetentionWindowS                           float64
	FitGlobalCapHit                               bool
	FitLastEvictionReason                         string
	FitEligibleObservations                       int
	FitRejectedObservations                       int
	FitInlierRatio                                float64
	SuspiciousICAOCount                           int
	SuspiciousICAOLastReason                      string
	ResidualSlopeEMADegPerS                       float64
	ResidualSlopeStdDegPerS                       float64
	ProposedDeltaS                                float64
	AppliedDeltaS                                 float64
	LastSlewLimited                               bool
	LastHardBound                                 bool
	HardBoundReason                               string
	HardBoundLimitS                               float64
	HardBoundLimitPPM                             float64
	RequestedDeltaS                               float64
	RequestedDeltaPPM                             float64
	CurrentDeltaS                                 float64
	CurrentDeltaPPM                               float64
	DeltaToBaseS                                  float64
	DeltaToBasePPM                                float64
	DFBasePeriodS                                 float64
	PeriodDisagreementS                           float64
	PeriodDisagreementPPM                         float64
	FitEpochID                                    uint64
	FitEpochStartedUnix                           float64
	FitEpochResetReason                           string
	FitEpochObservationCount                      int
	FitEpochSpanS                                 float64
	FitDroppedOnEpochReset                        int
	FitSegmentCount                               uint64
	SlopeSignConvention                           string
	HoldoverReason                                string
	HoldoverEnteredUnix                           float64
	HoldoverReasonCounts                          map[string]uint64
	UpdateEpochAttempts                           uint64
	UpdateEpochAccepts                            uint64
	UpdateEpochRejects                            uint64
	LastUpdateEpochRejectReason                   string
	LastUpdateEpochNAircraft                      int
	LastUpdateEpochRefPosAgeS                     float64
	LastUpdateEpochRefICAO                        uint32
	UpdateEpochRejectCounts                       map[string]uint64
	LastUpdateEpochStrictGatePass                 bool
	LastUpdateEpochResidualDeg                    float64
	LastUpdateEpochRawResidualDeg                 float64
	LastUpdateEpochWrappedResidualDeg             float64
	LastUpdateEpochPredictedDeg                   float64
	LastUpdateEpochPredictedWrappedDeg            float64
	LastUpdateEpochObservedDeg                    float64
	LastUpdateEpochRefBearingDeg                  float64
	LastUpdateEpochRefRangeNM                     float64
	LastUpdateEpochOutcome                        string
	LastUpdateEpochCandidateEpochAgeS             float64
	LastUpdateEpochPhaseOffsetCandidateRawDeg     float64
	LastUpdateEpochPhaseOffsetCandidateWrappedDeg float64
	LastUpdateEpochPhaseOffsetBlendedDeg          float64
	LastUpdateEpochPhaseOffsetBlendDeltaDeg       float64
	LastUpdateEpochPhaseOffsetDeltaBeforeBlendDeg float64
	LastUpdateEpochPhaseOffsetDeltaAfterBlendDeg  float64
	LastUpdateEpochPreviousPhaseOffsetDeg         float64
	LastUpdateEpochPreviousFitEpochPhaseOffsetDeg float64
	HardRejectTransitionConsecutiveBefore         uint64
	HardRejectTransitionConsecutiveAfter          uint64
	HardRejectEnteredHoldover                     bool
	HardRejectGateReason                          string
	ConsecutiveHardResidualRejects                uint64
	ConsecutiveHardBoundRejects                   uint64
	LastRejectedDeltaS                            float64
	LastRejectedDeltaReason                       string
	LastRejectedDeltaEpochID                      uint64
	LastRejectedDeltaPPM                          float64
	LastAcceptedEpochUS                           float64
	LastAcceptedEpochAtUnix                       float64
	SyncEpochAgeS                                 float64
	LastAcceptedEpochAgeS                         float64
	CurrentPhaseEpochUS                           float64
	CandidateEpochUS                              float64
	ReacquiredProvisional                         bool
	LastUpdateEpochRawCandidateAircraftCount      int
	LastUpdateEpochPositionedAircraftCount        int
	LastUpdateEpochDominantAircraftCount          int
	LastUpdateEpochFrameObservationCount          int
	LastUpdateEpochInputReferenceICAO             uint32
	LastUpdateEpochInputReferenceBurstUS          float64
	LastUpdateEpochInputReferencePosAgeS          float64
	LastUpdateEpochExcludedMissingPosition        int
	LastUpdateEpochExcludedStalePosition          int
	LastUpdateEpochExcludedNotDominant            int
	LastUpdateEpochExcludedOutsideWindow          int
	fitEpochFirstEpochUS                          float64
	fitEpochLastEpochUS                           float64
	fitEpochResidualBasis                         string
	fitEpochReferenceICAO                         uint32
	fitEpochPhaseOffsetDeg                        float64
	fitEpochHoldover                              bool
	fitEpochBasePeriodS                           float64
	fitEpochAuthorityBasis                        string
	residualHistory                               []residualObservation
	residualFitEpochUS                            float64
	residualFitPeriodS                            float64
	lastShadowFitUnix                             float64
	shadowPhaseObservations                       []residualObservation
	shadowPhaseNext                               int
	shadowRate                                    shadowRateConsensus
	residualPerICAO                               map[uint32]int
	residualCountFrequency                        [refinementPerICAOCap + 2]int
	residualHardInlierCount                       int
	fitValidScratch                               []residualObservation
	fitUnwrappedScratch                           []float64
	df11VerificationHistory                       df11VerificationWindow
	df11VerificationBaseScratch                   []float64
	df11VerificationCandidateScratch              []float64
	df11VerificationLastEpochUS                   float64
	df11VerificationLastSummaryEpochUS            float64
	df11VerificationLastCapacityHitEpochUS        float64
	df11VerificationSummaryDirty                  bool
	icaoRejectHistory                             map[uint32][]float64
	icaoRejectSweptS                              float64 // when icaoRejectHistory was last swept of departed aircraft
	icaoSuspiciousUntil                           map[uint32]float64
	slopeHistory                                  []float64
	FitEpochResetCountByReason                    map[string]uint64
	LastFitEpochResetUnix                         float64
	FitObservationsAddedSinceReset                int
	FitObservationsRejectedSinceReset             int
	LastFitObservationRejectReason                string
	CurrentReferenceICAO                          uint32
	PreviousReferenceICAO                         uint32
	ReferenceChangeCount                          uint64
	ReferenceLastChangeUnix                       float64
	ObservationDropCountsByReason                 map[string]uint64
	LastUpdateEpochRefPosMissingReason            string // "not_in_cache", "stale", or ""
	ReacquireSupportObservationCount              int    // preserved across reacquire for canReacquireInHoldover
	ReacquireSupportICAOCount                     int    // preserved across reacquire for canReacquireInHoldover
	ReacquireExitDecision                         string
	ReacquireExitDecisionReason                   string
	ReacquireFirstFailedGate                      string
	ReacquireHiddenGateName                       string
	ReacquireTemporalPending                      bool
	ReacquireValidRefICAO                         bool
	ReacquireRefPositionPresent                   bool
	ReacquireRefPosAgeS                           float64
	ReacquireRefPosAgeLimitS                      float64
	ReacquireRefPosFresh                          bool
	ReacquireNAircraft                            int
	ReacquireMinAircraft                          int
	ReacquireAircraftCountOK                      bool
	ReacquireFitSupportOK                         bool
	ReacquireHardRejectStreak                     uint64
	ReacquireMinHardRejectStreak                  uint64
	ReacquireHardRejectConditionOK                bool
	PhaseOffsetDiscontinuityOldDeg                float64
	PhaseOffsetDiscontinuityNewDeg                float64
	PhaseOffsetDiscontinuityDeltaDeg              float64
	PhaseOffsetDiscontinuityThresholdDeg          float64
	PhaseOffsetDiscontinuityFitEpochID            uint64
	PhaseOffsetDiscontinuityCurrentEpochUS        float64
	PhaseOffsetDiscontinuityCandidateEpochUS      float64
	PhaseOffsetDiscontinuityPreviousRefICAO       uint32
	PhaseOffsetDiscontinuityCurrentRefICAO        uint32
	PhaseOffsetDiscontinuityReferenceChanged      bool
	PhaseOffsetDiscontinuityBasisNote             string
	WeakFitDiscontinuityIgnoredCount              uint64
	LastWeakFitDiscontinuityDeltaDeg              float64
	LastWeakFitDiscontinuityOldDeg                float64
	LastWeakFitDiscontinuityNewDeg                float64
	LastWeakFitDiscontinuityFitObs                int
	LastWeakFitDiscontinuityFitICAOs              int
	SyncUnusableReason                            string
	SyncUsableQualityOK                           bool
	SyncUsableQualityValue                        float64
	SyncUsableHoldoverOK                          bool
	SyncUsablePeriodAgrees                        bool
	SyncUsablePeriodRejectReason                  string
	SyncUsableStrictGatePass                      bool
	QualityStatusAtEval                           string
	ExportedRotationStatusAtQualityEval           string
	HasBasePeriodAtQualityEval                    bool
	BasePeriodPresentAtQualityEval                bool
	SyncBasePeriodPresentAtQualityEval            bool
	PeriodPresentAtQualityEval                    bool
	EffectivePeriodPresentAtQualityEval           bool
	PeriodAgreesWithDFAtQualityEval               bool
	PeriodRejectReasonAtQualityEval               string
	HoldoverAtQualityEval                         bool
	QualityEvalUnix                               float64
	QualityEvalSeq                                uint64
	QualityFormulaPath                            string
	QualityStatusMismatch                         bool
	QualityExpectedFromExportedStatus             float64
	QualityOriginalStatusAtEval                   string
	QualityEffectiveStatusAtEval                  string
	QualityOriginalValueAtEval                    float64
	QualityEffectiveValueAtEval                   float64
	QualityDemotedDFPeriodDisagree                bool
	QualityDemotedDFPeriodDisagreeReason          string
}

const (
	// Residual convention used by all refiner inputs:
	// residual_deg = observed_bearing_deg - predicted_bearing_deg, wrapped to [-180, +180].
	residualRejectDeg                  = 50.0 // hard-reject threshold (degrees)
	residualSoftDeg                    = 20.0 // soft-accept threshold
	residualSoftWeight                 = 0.25
	residualEMAAlpha                   = 0.2
	residualFitMinObs                  = 8
	residualFitMinSpanS                = 20.0
	residualFitMinICAOs                = 1
	refinementFitWindowS               = 120.0
	refinementPerICAOCap               = 8
	refinementGlobalCap                = 256
	refinementAbsBoundFraction         = 0.005
	refinementSlewFractionPerStep      = 0.00025
	refinementDecayOnReject            = 0.98
	refinementStalePositionMaxS        = 8.0
	suspiciousRejectThreshold          = 3
	suspiciousRejectWindowS            = 30.0
	suspiciousExcludeWindowS           = 60.0
	slopeEMAAlpha                      = 0.2
	slopeStdWindow                     = 12
	reacquireMinConsecutiveHardRejects = 3
	reacquireFallbackHardRejects       = 8
	reacquireFallbackNoAcceptAgeS      = 30.0
	reacquireMinFitObs                 = 12
	reacquireMinFitICAOs               = 3
	maintenanceMinFitObs               = 24
	maintenanceMinFitICAOs             = 6
	maintenanceMinFitSpanS             = 40.0
	fitEpochPhaseOffsetResetDeg        = 30.0
	fitEpochBaseRelChangeThreshold     = 0.001
	hardBoundHistoryResetThreshold     = 3
	refinedCandidateStableRequired     = 4
	refinedCandidateStableStepFrac     = 0.1
	df11VerificationWindowS            = 90.0
	df11VerificationMinSamples         = 30
	df11VerificationHighSamples        = 100
	df11VerificationStaleMaxS          = 30.0
	df11VerificationTieEpsilon         = 1.0
	df11VerificationOnTimeThresholdDeg = 6.0
	df11VerificationMaxSamples         = 1024
	df11VerificationMaxSamplesPerICAO  = 512
	df11VerificationSummaryCadenceUS   = 250_000.0
)

type fitEpochContext struct {
	epochUS        float64
	residualBasis  string
	referenceICAO  uint32
	phaseOffsetDeg float64
	holdover       bool
	basePeriodS    float64
	authorityBasis string
	// True only for accepted UpdateEpoch calls where per-step blend diagnostics
	// are available. Used to prevent false discontinuity resets from accumulated
	// gradual drift across a long fit epoch.
	allowGradualRebase bool
}

type residualObservation struct {
	EpochUS     float64
	ResidualDeg float64
	NAircraft   int
	RefPosAgeS  float64
	ICAO        uint32
	Dominant    bool
	Soft        bool
	Weight      float64
}

type df11VerificationObservation struct {
	EpochUS              float64
	ICAO                 uint32
	BaseResidualDeg      float64
	CandidateResidualDeg float64
}

// syncQuality derives a 0-1 quality score from a rotation status string.
// Mirrors _sync_quality_from_model() in sweep.py.
func syncQuality(status string, hasPeriod bool) float64 {
	if !hasPeriod {
		return 0.0
	}
	switch status {
	case "SINGLE_RADAR":
		return 1.0
	case "LIKELY_SINGLE":
		return 0.8
	case "CHECK_MULTI":
		return 0.5
	case "MULTI_RADAR":
		return 0.3
	}
	return 0.0
}

// NewSyncState bootstraps a SyncState from the first accepted sweep frame.
// phaseOffsetDeg is the geometric bearing from radar to reference aircraft
// (0.0 when the radar position is unknown — Stage 3 default).
func NewSyncState(iid uint8, periodS, epochUS, phaseOffsetDeg, quality float64) *SyncState {
	return &SyncState{
		IID:                              iid,
		PeriodS:                          periodS,
		BasePeriodS:                      periodS,
		PeriodDeltaS:                     0,
		EffectivePeriodS:                 periodS,
		CandidateEffectivePeriodS:        periodS,
		OperationalEffectivePeriodS:      periodS,
		OperationalPeriodSource:          "df_alignment",
		RefinedState:                     RefinedStateBaseOnly,
		RefinedStateReason:               "initialized_from_df_base",
		RefinedLockReason:                "",
		RefinedLockLostReason:            "",
		DF11VerificationState:            DF11VerificationUnavailable,
		DF11VerificationReason:           "candidate_verification_unavailable",
		DF11VerificationConfidence:       "low",
		DF11VerificationWindowS:          df11VerificationWindowS,
		PhaseEpochUS:                     epochUS,
		PhaseOffsetDeg:                   phaseOffsetDeg,
		SyncQuality:                      quality,
		SyncJitterDeg:                    5.0,
		ResidualEMA:                      5.0,
		AcceptedResidualEMA:              5.0,
		NSyncFrames:                      1,
		Holdover:                         false,
		LastUpdated:                      rcclock.Now(),
		PeriodSource:                     "df_alignment",
		PeriodAgreesWithDF:               true,
		PeriodRefinementStatus:           "base_only",
		FitRetentionWindowS:              refinementFitWindowS,
		SlopeSignConvention:              "observed_minus_predicted",
		HardBoundLimitPPM:                refinementAbsBoundFraction * 1e6,
		FitInlierRatio:                   -1.0,
		HoldoverReasonCounts:             make(map[string]uint64),
		UpdateEpochRejectCounts:          make(map[string]uint64),
		icaoRejectHistory:                make(map[uint32][]float64),
		icaoSuspiciousUntil:              make(map[uint32]float64),
		slopeHistory:                     make([]float64, 0, slopeStdWindow),
		FitEpochResetCountByReason:       make(map[string]uint64),
		ObservationDropCountsByReason:    make(map[string]uint64),
		LastAcceptedEpochUS:              epochUS,
		ReacquireSupportObservationCount: 0,
		ReacquireSupportICAOCount:        0,
		LastAcceptedEpochAtUnix:          rcclock.UnixSeconds(),
	}
}

func (s *SyncState) setRefinedState(state RefinedState, reason string) {
	if state == "" {
		state = RefinedStateBaseOnly
	}
	s.RefinedState = state
	s.RefinedStateReason = reason
	switch state {
	case RefinedStateBaseOnly, RefinedStateCandidateRefining, RefinedStateDegraded, RefinedStateHoldover:
		s.clearCandidateObservationWindowLocked()
	}
	if state != RefinedStateDegraded && reason != "" {
		s.RefinedDegradedReason = ""
	}
}

func (s *SyncState) clearRefinedLockTransitionFlagsLocked() {
	s.RefinedLockAcquired = false
	s.RefinedLockLost = false
	s.RefinedLockDemoteToBase = false
}

func (s *SyncState) clearCandidateVerificationWindowLocked() {
	s.CandidateVerificationStartedUnix = 0
	s.CandidateVerificationFitEpochID = 0
	s.CandidateVerificationBasePeriodS = 0
	s.verificationCandidatePeriodS = 0
	s.verificationComparisonPeriodS = 0
	s.CandidateVerificationBlockedReason = ""
	s.CandidateVerifyEntryReason = ""
}

func (s *SyncState) clearCandidateObservationWindowLocked() {
	s.CandidateObservingStartedUnix = 0
	s.CandidateObservingFitEpochID = 0
	s.CandidateObservingBasePeriodS = 0
	s.clearCandidateVerificationWindowLocked()
}

func (s *SyncState) SetDF11VerificationResult(
	state DF11VerificationState,
	reason string,
	confidence string,
	sampleCount int,
	baseScore float64,
	candidateScore float64,
) {
	s.df11VerificationSummaryDirty = false
	if state == "" {
		state = DF11VerificationUnavailable
	}
	if confidence == "" {
		confidence = "low"
	}
	if reason == "" {
		reason = "candidate_verification_unavailable"
	}
	s.DF11VerificationState = state
	s.DF11VerificationReason = reason
	s.DF11VerificationConfidence = confidence
	s.DF11VerificationSampleCount = sampleCount
	s.DF11VerificationWindowS = df11VerificationWindowS
	s.DF11VerificationBaseAlignmentScore = baseScore
	s.DF11VerificationCandidateAlignmentScore = candidateScore
	s.DF11VerificationScoreDelta = baseScore - candidateScore
	s.DF11VerificationAlignmentDelta = candidateScore - baseScore
	s.DF11VerificationCandidateBetterThanBase = candidateScore < baseScore
	s.DF11VerificationUpdatedUnix = rcclock.UnixSeconds()
}

func (s *SyncState) verificationPeriodForStateLocked() (float64, bool) {
	switch s.RefinedState {
	case RefinedStateLocked, RefinedStateDriftTracking:
		if s.LockedEffectivePeriodS > 0 {
			return s.LockedEffectivePeriodS, true
		}
		if s.BasePeriodS+s.LockedDeltaS > 0 {
			return s.BasePeriodS + s.LockedDeltaS, true
		}
	default:
		if s.CandidateEffectivePeriodS > 0 {
			return s.CandidateEffectivePeriodS, true
		}
		if s.BasePeriodS+s.CandidateDeltaS > 0 {
			return s.BasePeriodS + s.CandidateDeltaS, true
		}
	}
	return 0, false
}

func (s *SyncState) ObserveDF11VerificationSameEvent(epochUS float64, icao uint32, observedBearingDeg float64) {
	s.observePopulationPhase(epochUS, icao, observedBearingDeg)
	if s.BasePeriodS <= 0 {
		s.SetDF11VerificationResult(DF11VerificationUnavailable, "missing_df_base_period", "low", 0, 0, 0)
		return
	}
	candidatePeriodS, ok := s.verificationPeriodForStateLocked()
	if !ok || candidatePeriodS <= 0 {
		s.SetDF11VerificationResult(DF11VerificationUnavailable, "candidate_verification_unavailable", "low", 0, 0, 0)
		return
	}
	baseBearing := s.predictBearingAt(epochUS, s.BasePeriodS*1e6)
	candidateBearing := s.predictBearingAt(epochUS, candidatePeriodS*1e6)
	if s.RefinedState == RefinedStateCandidateVerifying && s.verificationCandidatePeriodS > 0 {
		elapsedS := (epochUS - s.verificationPhaseEpochUS) / 1e6
		if elapsedS <= 0 {
			return
		}
		baseBearing = s.verificationPhaseOffsetDeg + 360*elapsedS/s.verificationComparisonPeriodS
		candidateBearing = s.verificationPhaseOffsetDeg + 360*elapsedS/s.verificationCandidatePeriodS
	}
	baseResidual := circularDiff(observedBearingDeg, baseBearing)
	candidateResidual := circularDiff(observedBearingDeg, candidateBearing)
	if s.df11VerificationLastEpochUS > 0 && epochUS < s.df11VerificationLastEpochUS {
		s.SetDF11VerificationResult(DF11VerificationUnavailable, "non_monotonic_df11_epoch", "low", s.df11VerificationHistory.count, 0, 0)
		return
	}
	oldCount := s.df11VerificationHistory.count
	s.pruneDF11VerificationHistoryLocked(epochUS)
	obs := df11VerificationObservation{
		EpochUS:              epochUS,
		ICAO:                 icao,
		BaseResidualDeg:      baseResidual,
		CandidateResidualDeg: candidateResidual,
	}
	s.df11VerificationLastEpochUS = epochUS
	s.DF11VerificationUpdatedUnix = rcclock.UnixSeconds()
	if !s.df11VerificationHistory.append(obs) {
		s.df11VerificationLastCapacityHitEpochUS = epochUS
		s.df11VerificationSummaryDirty = true
		s.refreshDF11VerificationSummaryLocked()
		return
	}
	s.df11VerificationSummaryDirty = true
	s.publishDF11VerificationIncrementalLocked()
	newCount := s.df11VerificationHistory.count
	crossedThreshold := crossedCountThreshold(oldCount, newCount, df11VerificationMinSamples) ||
		crossedCountThreshold(oldCount, newCount, df11VerificationHighSamples)
	if s.df11VerificationLastSummaryEpochUS == 0 ||
		epochUS-s.df11VerificationLastSummaryEpochUS >= df11VerificationSummaryCadenceUS ||
		crossedThreshold {
		s.refreshDF11VerificationSummaryLocked()
	}
}

func (s *SyncState) pruneDF11VerificationHistoryLocked(epochUS float64) {
	cutoffUS := epochUS - df11VerificationWindowS*1e6
	s.df11VerificationHistory.expireBefore(cutoffUS)
}

func crossedCountThreshold(before, after, threshold int) bool {
	return (before < threshold && after >= threshold) || (before >= threshold && after < threshold)
}

func (s *SyncState) df11VerificationCapacityExceededLocked() bool {
	if s.df11VerificationLastCapacityHitEpochUS <= 0 || s.df11VerificationLastEpochUS <= 0 {
		return false
	}
	return s.df11VerificationLastEpochUS-s.df11VerificationLastCapacityHitEpochUS <= df11VerificationWindowS*1e6
}

func (s *SyncState) publishDF11VerificationIncrementalLocked() {
	n := s.df11VerificationHistory.count
	s.DF11VerificationWindowS = df11VerificationWindowS
	s.DF11VerificationSampleCount = n
	s.DF11VerificationBaseOnTimeCount = s.df11VerificationHistory.baseOnTime
	s.DF11VerificationCandidateOnTimeCount = s.df11VerificationHistory.candidateOnTime
	s.DF11VerificationBaseResidualSpreadDeg = circularSpreadFromSumsDeg(
		s.df11VerificationHistory.baseSin,
		s.df11VerificationHistory.baseCos,
		n,
	)
	s.DF11VerificationCandidateResidualSpreadDeg = circularSpreadFromSumsDeg(
		s.df11VerificationHistory.candidateSin,
		s.df11VerificationHistory.candidateCos,
		n,
	)
}

func df11VerificationScore(residuals []float64) (score, spread float64) {
	if len(residuals) == 0 {
		return 0, 0
	}
	absVals := make([]float64, 0, len(residuals))
	for _, residual := range residuals {
		absVals = append(absVals, math.Abs(residual))
	}
	sort.Float64s(absVals)
	p50 := percentileSorted(absVals, 0.50)
	p95 := percentileSorted(absVals, 0.95)
	spread = circularSpreadDeg(residuals)
	return p50 + p95 + spread, spread
}

func percentileSorted(sortedVals []float64, q float64) float64 {
	if len(sortedVals) == 0 {
		return 0
	}
	if len(sortedVals) == 1 {
		return sortedVals[0]
	}
	if q <= 0 {
		return sortedVals[0]
	}
	if q >= 1 {
		return sortedVals[len(sortedVals)-1]
	}
	pos := q * float64(len(sortedVals)-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	if lo == hi {
		return sortedVals[lo]
	}
	frac := pos - float64(lo)
	return sortedVals[lo] + (sortedVals[hi]-sortedVals[lo])*frac
}

func circularSpreadDeg(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	var sumSin, sumCos float64
	for _, deg := range vals {
		rad := deg * math.Pi / 180.0
		sumSin += math.Sin(rad)
		sumCos += math.Cos(rad)
	}
	r := math.Sqrt(sumSin*sumSin+sumCos*sumCos) / float64(len(vals))
	if r <= 0 {
		return 180.0
	}
	if r > 1 {
		r = 1
	}
	return math.Sqrt(-2.0*math.Log(r)) * 180.0 / math.Pi
}

func (s *SyncState) refreshDF11VerificationSummaryLocked() {
	if !s.df11VerificationSummaryDirty {
		return
	}
	s.DF11VerificationWindowS = df11VerificationWindowS
	n := s.df11VerificationHistory.count
	s.DF11VerificationSampleCount = n
	s.df11VerificationHistory.rebuildAggregates()
	s.publishDF11VerificationIncrementalLocked()
	s.df11VerificationLastSummaryEpochUS = s.df11VerificationLastEpochUS
	s.df11VerificationSummaryDirty = false
	if s.df11VerificationCapacityExceededLocked() {
		s.DF11VerificationState = DF11VerificationUnavailable
		s.DF11VerificationReason = "verification_window_capacity_exceeded"
		s.DF11VerificationConfidence = "low"
		s.DF11VerificationBaseAlignmentScore = 0
		s.DF11VerificationCandidateAlignmentScore = 0
		s.DF11VerificationScoreDelta = 0
		s.DF11VerificationAlignmentDelta = 0
		s.DF11VerificationCandidateBetterThanBase = false
		return
	}
	if n == 0 {
		s.DF11VerificationState = DF11VerificationInsufficient
		s.DF11VerificationReason = "insufficient_same_event_df11_samples"
		s.DF11VerificationConfidence = "low"
		s.DF11VerificationBaseAlignmentScore = 0
		s.DF11VerificationCandidateAlignmentScore = 0
		s.DF11VerificationScoreDelta = 0
		s.DF11VerificationAlignmentDelta = 0
		s.DF11VerificationBaseOnTimeCount = 0
		s.DF11VerificationCandidateOnTimeCount = 0
		s.DF11VerificationBaseResidualSpreadDeg = 0
		s.DF11VerificationCandidateResidualSpreadDeg = 0
		s.DF11VerificationCandidateBetterThanBase = false
		return
	}
	if cap(s.df11VerificationBaseScratch) < n {
		s.df11VerificationBaseScratch = make([]float64, n, df11VerificationMaxSamples)
		s.df11VerificationCandidateScratch = make([]float64, n, df11VerificationMaxSamples)
	} else {
		s.df11VerificationBaseScratch = s.df11VerificationBaseScratch[:n]
		s.df11VerificationCandidateScratch = s.df11VerificationCandidateScratch[:n]
	}
	index := 0
	s.df11VerificationHistory.forEach(func(obs df11VerificationObservation) {
		s.df11VerificationBaseScratch[index] = math.Abs(obs.BaseResidualDeg)
		s.df11VerificationCandidateScratch[index] = math.Abs(obs.CandidateResidualDeg)
		index++
	})
	sort.Float64s(s.df11VerificationBaseScratch)
	sort.Float64s(s.df11VerificationCandidateScratch)
	baseSpread := s.DF11VerificationBaseResidualSpreadDeg
	candidateSpread := s.DF11VerificationCandidateResidualSpreadDeg
	baseScore := percentileSorted(s.df11VerificationBaseScratch, 0.50) +
		percentileSorted(s.df11VerificationBaseScratch, 0.95) + baseSpread
	candidateScore := percentileSorted(s.df11VerificationCandidateScratch, 0.50) +
		percentileSorted(s.df11VerificationCandidateScratch, 0.95) + candidateSpread
	s.DF11VerificationBaseAlignmentScore = baseScore
	s.DF11VerificationCandidateAlignmentScore = candidateScore
	s.DF11VerificationScoreDelta = baseScore - candidateScore
	s.DF11VerificationAlignmentDelta = candidateScore - baseScore
	s.DF11VerificationBaseResidualSpreadDeg = baseSpread
	s.DF11VerificationCandidateResidualSpreadDeg = candidateSpread
	s.DF11VerificationCandidateBetterThanBase = candidateScore < baseScore
	switch {
	case n >= df11VerificationHighSamples:
		s.DF11VerificationConfidence = "high"
	case n >= df11VerificationMinSamples:
		s.DF11VerificationConfidence = "medium"
	default:
		s.DF11VerificationConfidence = "low"
	}
	if n < df11VerificationMinSamples {
		s.DF11VerificationState = DF11VerificationInsufficient
		s.DF11VerificationReason = "insufficient_same_event_df11_samples"
		return
	}
	s.DF11VerificationReason = "ok"
	delta := candidateScore - baseScore
	switch {
	case delta < -df11VerificationTieEpsilon:
		s.DF11VerificationState = DF11VerificationRefinedBetter
	case delta > df11VerificationTieEpsilon:
		s.DF11VerificationState = DF11VerificationRefinedWorse
	default:
		s.DF11VerificationState = DF11VerificationTie
	}
}

func (s *SyncState) refreshCandidateEffectivePeriodLocked() {
	if s.BasePeriodS <= 0 {
		s.CandidateEffectivePeriodS = 0
		return
	}
	s.CandidateEffectivePeriodS = s.BasePeriodS + s.CandidateDeltaS
	if s.CandidateEffectivePeriodS <= 0 || math.IsNaN(s.CandidateEffectivePeriodS) || math.IsInf(s.CandidateEffectivePeriodS, 0) {
		s.CandidateDeltaS = 0
		s.PeriodDeltaS = 0
		s.CandidateEffectivePeriodS = s.BasePeriodS
	}
}

func (s *SyncState) refreshLockedEffectivePeriodLocked() {
	if s.verifiedPeriodS > 0 {
		s.LockedEffectivePeriodS = s.verifiedPeriodS
		s.LockedDeltaS = s.verifiedPeriodS - s.BasePeriodS
		return
	}
	if s.BasePeriodS <= 0 {
		s.LockedEffectivePeriodS = 0
		return
	}
	s.LockedEffectivePeriodS = s.BasePeriodS + s.LockedDeltaS
	if s.LockedEffectivePeriodS <= 0 || math.IsNaN(s.LockedEffectivePeriodS) || math.IsInf(s.LockedEffectivePeriodS, 0) {
		s.LockedDeltaS = 0
		s.LockedEffectivePeriodS = s.BasePeriodS
	}
}

func (s *SyncState) SelectOperationalPeriod() (periodS float64, source string, candidateDrives bool) {
	if s.verifiedPeriodS > 0 {
		if s.RefinedState == RefinedStateLocked && !s.Holdover {
			return s.verifiedPeriodS, "go_refined_locked", false
		}
		return s.verifiedPeriodS, "go_refined_retained", false
	}
	if s.BasePeriodS <= 0 || math.IsNaN(s.BasePeriodS) || math.IsInf(s.BasePeriodS, 0) {
		return 0, "unavailable", false
	}
	switch s.RefinedState {
	case RefinedStateLocked:
		period := s.BasePeriodS + s.LockedDeltaS
		if period > 0 && !math.IsNaN(period) && !math.IsInf(period, 0) {
			return period, "go_refined_locked", false
		}
	case RefinedStateDriftTracking:
		period := s.BasePeriodS + s.LockedDeltaS + s.DriftDeltaS
		if period > 0 && !math.IsNaN(period) && !math.IsInf(period, 0) {
			return period, "go_refined_drift_tracking", false
		}
	}
	return s.BasePeriodS, "df_alignment", false
}

func (s *SyncState) refreshOperationalPeriodLocked() {
	s.refreshCandidateEffectivePeriodLocked()
	s.refreshLockedEffectivePeriodLocked()
	period, source, candidateDrives := s.SelectOperationalPeriod()
	s.OperationalEffectivePeriodS = period
	s.EffectivePeriodS = period
	s.PeriodS = period
	s.OperationalPeriodSource = source
	s.CandidateDeltaDrivesOperationalPeriod = candidateDrives
	if source == "df_alignment" {
		s.PeriodSource = "df_alignment"
	} else {
		s.PeriodSource = source
	}
}

func (s *SyncState) candidateStableStepThresholdLocked() float64 {
	if s.BasePeriodS <= 0 {
		return 0
	}
	slew := s.BasePeriodS * refinementSlewFractionPerStep
	threshold := slew * refinedCandidateStableStepFrac
	if threshold < 1e-9 {
		threshold = 1e-9
	}
	return threshold
}

func (s *SyncState) updateCandidateStabilityLocked(step float64) {
	s.CandidateStableDeltaLastStepS = step
	threshold := s.candidateStableStepThresholdLocked()
	if syncTraceIIDError == nil && uint8(syncTraceIID) == s.IID {
		previousStreak := s.CandidateStableDeltaStepStreak
		defer func() {
			slog.Info("radar candidate stability",
				"iid", s.IID, "epoch_attempt", s.UpdateEpochAttempts,
				"step_s", step, "threshold_s", threshold, "candidate_delta_s", s.CandidateDeltaS,
				"previous_streak", previousStreak, "streak", s.CandidateStableDeltaStepStreak,
				"fit_epoch", s.FitEpochID, "fit_aircraft", s.FitICAOCount,
				"fit_observations", s.FitObservationCount, "slope_deg_per_s", s.ResidualSlopeDegPerS,
				"reference_icao", s.LastUpdateEpochRefICAO)
		}()
	}
	if threshold <= 0 {
		s.CandidateStableDeltaStepStreak = 0
		s.CandidateStableDeltaWindowPass = false
		return
	}
	if math.Abs(step) <= threshold && math.Abs(s.CandidateDeltaS) > 0 {
		s.CandidateStableDeltaStepStreak++
	} else {
		s.CandidateStableDeltaStepStreak = 0
	}
	s.CandidateStableDeltaWindowPass = s.CandidateStableDeltaStepStreak >= refinedCandidateStableRequired
}

func (s *SyncState) df11VerificationAvailableLocked() bool {
	switch s.DF11VerificationState {
	case DF11VerificationRefinedBetter, DF11VerificationRefinedWorse, DF11VerificationTie, DF11VerificationInsufficient:
		return true
	default:
		return false
	}
}

func (s *SyncState) df11VerificationStaleLocked(nowUnix float64) bool {
	if s.DF11VerificationUpdatedUnix <= 0 {
		return true
	}
	age := nowUnix - s.DF11VerificationUpdatedUnix
	return age > df11VerificationStaleMaxS
}

func (s *SyncState) candidateObservationReadyLocked() bool {
	return s.CandidateStableDeltaWindowPass && s.CandidateDeltaS != 0
}

func (s *SyncState) candidateInternalGatePassesLocked() (bool, string) {
	if s.BasePeriodS <= 0 {
		return false, "missing_df_base_period"
	}
	if s.LastUpdateEpochDominantAircraftCount <= 0 && s.FitICAOCount <= 0 {
		return false, "no_dominant_family"
	}
	if !s.LastUpdateEpochStrictGatePass {
		return false, "strict_gate_failed"
	}
	if s.SyncQuality < 0.3 {
		return false, "quality_gate_failed"
	}
	if s.Holdover {
		return false, "holdover"
	}
	if s.PeriodRejectReason != "" {
		return false, s.PeriodRejectReason
	}
	switch s.PeriodRefinementStatus {
	case "held", "applied_slew_limited":
	default:
		return false, "refinement_gates_failed"
	}
	if !s.CandidateStableDeltaWindowPass {
		return false, "candidate_delta_not_stable"
	}
	if s.verificationCandidatePeriodS > 0 &&
		math.Abs(s.BasePeriodS+s.CandidateDeltaS-s.verificationCandidatePeriodS) > 4*s.candidateStableStepThresholdLocked() {
		return false, "candidate_window_invalidated_period_change"
	}
	if s.CandidateObservingFitEpochID != 0 && s.FitEpochID != s.CandidateObservingFitEpochID {
		return false, "candidate_window_invalidated_fit_epoch_reset"
	}
	if s.CandidateObservingBasePeriodS > 0 {
		rel := math.Abs(s.BasePeriodS-s.CandidateObservingBasePeriodS) / math.Max(s.BasePeriodS, s.CandidateObservingBasePeriodS)
		if rel > fitEpochBaseRelChangeThreshold {
			return false, "candidate_window_invalidated_base_period_change"
		}
	}
	return true, "ok"
}

func (s *SyncState) candidateDF11GatePassesLocked(nowUnix float64) (bool, string) {
	if !s.df11VerificationAvailableLocked() {
		return false, "candidate_verification_unavailable"
	}
	if s.df11VerificationStaleLocked(nowUnix) {
		return false, "candidate_verification_stale"
	}
	if s.DF11VerificationState != DF11VerificationRefinedBetter {
		if s.DF11VerificationState == DF11VerificationRefinedWorse {
			return false, "df11_refined_worse_than_base"
		}
		return false, "df11_verification_not_refined_better"
	}
	if s.DF11VerificationSampleCount < df11VerificationMinSamples {
		return false, "df11_insufficient_verification"
	}
	if s.DF11VerificationReason != "ok" {
		return false, s.DF11VerificationReason
	}
	if s.DF11VerificationConfidence != "medium" && s.DF11VerificationConfidence != "high" {
		return false, "df11_verification_low_confidence"
	}
	if !s.DF11VerificationCandidateBetterThanBase {
		return false, "df11_candidate_not_better_than_base"
	}
	return true, "ok"
}

// candidateTiesLocked reports a settled tie: with enough replies checked, the
// candidate period predicts them as well as the period it would replace. Either
// period serves, so the candidate may lock. Refusing both left radars synced and
// right for hours without ever giving verified timing.
func (s *SyncState) candidateTiesLocked(nowUnix float64) bool {
	return s.DF11VerificationState == DF11VerificationTie &&
		!s.df11VerificationStaleLocked(nowUnix) &&
		s.DF11VerificationSampleCount >= df11VerificationMinSamples &&
		s.DF11VerificationReason == "ok" &&
		(s.DF11VerificationConfidence == "medium" || s.DF11VerificationConfidence == "high")
}

func (s *SyncState) candidateShouldReturnToRefiningLocked(reason string) bool {
	switch reason {
	case "candidate_delta_not_stable",
		"candidate_window_invalidated_period_change",
		"candidate_window_invalidated_fit_epoch_reset",
		"candidate_window_invalidated_base_period_change",
		"refinement_out_of_bounds":
		return true
	default:
		return false
	}
}

func (s *SyncState) enterCandidateObservingLocked(reason string, nowUnix float64) {
	if s.RefinedState != RefinedStateCandidateObserving {
		s.CandidateObservingStartedUnix = nowUnix
		s.CandidateObservingFitEpochID = s.FitEpochID
		s.CandidateObservingBasePeriodS = s.BasePeriodS
	}
	s.clearCandidateVerificationWindowLocked()
	s.setRefinedState(RefinedStateCandidateObserving, reason)
}

func (s *SyncState) enterCandidateVerifyingLocked(reason string, nowUnix float64) {
	if s.RefinedState != RefinedStateCandidateVerifying {
		s.CandidateVerificationStartedUnix = nowUnix
		s.verificationCandidatePeriodS = s.BasePeriodS + s.CandidateDeltaS
		s.verificationComparisonPeriodS = s.BasePeriodS
		if s.verifiedPeriodS > 0 {
			s.verificationComparisonPeriodS = s.verifiedPeriodS
		}
		s.verificationPhaseEpochUS = s.PhaseEpochUS
		s.verificationPhaseOffsetDeg = s.PhaseOffsetDeg
		window := &s.df11VerificationHistory
		clear(window.perICAO)
		*window = df11VerificationWindow{items: window.items, perICAO: window.perICAO}
		s.df11VerificationLastEpochUS = 0
		s.df11VerificationLastSummaryEpochUS = 0
		s.df11VerificationLastCapacityHitEpochUS = 0
		s.SetDF11VerificationResult(DF11VerificationUnavailable, "candidate_verification_unavailable", "low", 0, 0, 0)
		s.publishDF11VerificationIncrementalLocked()
	}
	s.CandidateVerificationFitEpochID = s.FitEpochID
	s.CandidateVerificationBasePeriodS = s.BasePeriodS
	s.CandidateVerifyEntryReason = reason
	if s.CandidateVerificationBlockedReason == "" {
		s.CandidateVerificationBlockedReason = "candidate_verification_unavailable"
	}
	s.setRefinedState(RefinedStateCandidateVerifying, reason)
}

func (s *SyncState) refreshCandidateGateDiagnosticsLocked(nowUnix float64) {
	internalPass, internalReason := s.candidateInternalGatePassesLocked()
	s.CandidateInternalGatePass = internalPass
	if internalPass {
		s.CandidateInternalGateFirstFailed = ""
	} else {
		s.CandidateInternalGateFirstFailed = internalReason
	}
	s.CandidateLockEligible = internalPass
	s.CandidateStrictGatePass = s.LastUpdateEpochStrictGatePass
	s.CandidateRefinementGatePass = s.PeriodRejectReason == "" && (s.PeriodRefinementStatus == "held" || s.PeriodRefinementStatus == "applied_slew_limited")
	s.CandidateResetRebaseInvalidated = internalReason == "candidate_window_invalidated_fit_epoch_reset" || internalReason == "candidate_window_invalidated_base_period_change"
	df11Pass, _ := s.candidateDF11GatePassesLocked(nowUnix)
	s.CandidateDF11GatePass = df11Pass
}

func (s *SyncState) refinementStatusRawLocked() string {
	return s.PeriodRefinementStatus
}

func (s *SyncState) refinementOutOfBoundsActiveLocked() bool {
	return s.PeriodRefinementStatus == "proposed_out_of_bounds_decay" || s.PeriodRejectReason == "refinement_out_of_bounds"
}

func (s *SyncState) refinementResetRebaseActiveLocked() bool {
	if s.CandidateResetRebaseInvalidated {
		return true
	}
	return s.PeriodRefinementStatus == "reset_invalid_effective_period"
}

func (s *SyncState) refinementFitStatusLocked() string {
	if s.Holdover || s.PeriodRefinementStatus == "holdover" {
		return "unavailable"
	}
	if s.refinementOutOfBoundsActiveLocked() {
		return "out_of_bounds"
	}
	if s.refinementResetRebaseActiveLocked() {
		return "reset_rebase_pending"
	}
	switch s.PeriodRefinementStatus {
	case "held", "applied_slew_limited", "base_only", "stable":
		return "stable"
	case "insufficient_history", "insufficient_span", "insufficient_icaos":
		return "insufficient_history"
	case "missing_df_base_period", "no_reference", "":
		return "unavailable"
	default:
		return "unstable"
	}
}

func (s *SyncState) refinementStatusDisplayLocked() string {
	if s.Holdover || s.PeriodRefinementStatus == "holdover" {
		return "holdover"
	}
	switch s.refinementFitStatusLocked() {
	case "stable":
		return "stable"
	case "insufficient_history":
		return "insufficient_history"
	case "reset_rebase_pending":
		return "reset_rebase_pending"
	case "out_of_bounds":
		return "out_of_bounds"
	case "unavailable":
		return "unavailable"
	default:
		return "unstable"
	}
}

func (s *SyncState) refinementSlopeGatePassLocked() bool {
	switch s.PeriodRefinementStatus {
	case "held", "applied_slew_limited", "base_only", "stable", "proposed_out_of_bounds_decay":
		return true
	default:
		return false
	}
}

func (s *SyncState) refinementCandidateStabilityPassLocked() bool {
	return s.CandidateStableDeltaWindowPass && s.CandidateDeltaS != 0
}

func (s *SyncState) refinementLockBlockReasonLocked() string {
	if s.CandidateRefinementGatePass {
		return ""
	}
	if s.refinementResetRebaseActiveLocked() {
		return "reset_rebase_pending"
	}
	if s.refinementOutOfBoundsActiveLocked() {
		return "refinement_out_of_bounds"
	}
	switch s.PeriodRefinementStatus {
	case "base_only":
		return "refinement_status_base_only"
	case "stable":
		return "refinement_status_stable_display_only"
	case "insufficient_history", "insufficient_span", "insufficient_icaos":
		return s.PeriodRefinementStatus
	case "missing_df_base_period", "no_reference", "no_dominant_family":
		return s.PeriodRefinementStatus
	case "fit_invalid_decay":
		if s.PeriodRejectReason != "" {
			return s.PeriodRejectReason
		}
		if s.RefinementLastRejectReason != "" {
			return s.RefinementLastRejectReason
		}
		return "fit_invalid_decay"
	case "all_rejected":
		if s.RefinementLastRejectReason != "" {
			return s.RefinementLastRejectReason
		}
		return "all_rejected"
	case "reset_invalid_effective_period":
		return "invalid_effective_period"
	case "":
		return "unknown"
	default:
		if s.PeriodRejectReason != "" {
			return s.PeriodRejectReason
		}
		return s.PeriodRefinementStatus
	}
}

func (s *SyncState) promotionGatePassesLocked() (bool, string) {
	if s.RefinedState != RefinedStateCandidateVerifying {
		return false, "not_candidate_verifying"
	}
	if ok, reason := s.candidateInternalGatePassesLocked(); !ok {
		return false, reason
	}
	if s.CandidateVerificationFitEpochID != 0 && s.FitEpochID != s.CandidateVerificationFitEpochID {
		return false, "candidate_window_invalidated_fit_epoch_reset"
	}
	if s.CandidateVerificationBasePeriodS > 0 {
		rel := math.Abs(s.BasePeriodS-s.CandidateVerificationBasePeriodS) / math.Max(s.BasePeriodS, s.CandidateVerificationBasePeriodS)
		if rel > fitEpochBaseRelChangeThreshold {
			return false, "candidate_window_invalidated_base_period_change"
		}
	}
	return s.candidateDF11GatePassesLocked(rcclock.UnixSeconds())
}

func (s *SyncState) acquireRefinedLockLocked(reason string) {
	nowUnix := rcclock.UnixSeconds()
	s.LockedDeltaS = s.CandidateDeltaS
	if s.verificationCandidatePeriodS > 0 {
		s.LockedDeltaS = s.verificationCandidatePeriodS - s.BasePeriodS
	}
	s.verifiedPeriodS = s.BasePeriodS + s.LockedDeltaS
	s.RefinedLockEpochUS = s.CandidateEpochUS
	s.RefinedLockUnix = nowUnix
	s.RefinedLockReason = reason
	s.RefinedLockLostReason = ""
	s.RefinedLockDF11ScoreDelta = s.DF11VerificationScoreDelta
	s.RefinedLockDF11SampleCount = s.DF11VerificationSampleCount
	s.setRefinedState(RefinedStateLocked, reason)
	s.clearRefinedLockTransitionFlagsLocked()
	s.RefinedLockAcquired = true
	s.refreshOperationalPeriodLocked()
}

func (s *SyncState) demoteRefinedLockLocked(state RefinedState, reason string, demoteToBase bool) {
	if state == "" {
		state = RefinedStateDegraded
	}
	s.RefinedDegradedReason = reason
	s.RefinedLockLostReason = reason
	s.clearCandidateObservationWindowLocked()
	s.clearRefinedLockTransitionFlagsLocked()
	s.RefinedLockLost = true
	s.RefinedLockDemoteToBase = demoteToBase && s.verifiedPeriodS <= 0
	if state == RefinedStateBaseOnly {
		s.setRefinedState(RefinedStateBaseOnly, reason)
	} else {
		s.setRefinedState(state, reason)
	}
	s.refreshOperationalPeriodLocked()
}

func (s *SyncState) reconcileRefinedStateMachineLocked() {
	s.refreshDF11VerificationSummaryLocked()
	nowUnix := rcclock.UnixSeconds()
	defer s.refreshCandidateGateDiagnosticsLocked(nowUnix)
	if s.Holdover {
		if s.RefinedState == RefinedStateLocked || s.RefinedState == RefinedStateDriftTracking || s.RefinedLockLostReason == "holdover_started" {
			s.RefinedLockLost = true
			s.RefinedLockLostReason = "holdover_started"
			s.RefinedLockDemoteToBase = s.verifiedPeriodS <= 0
		}
		return
	}
	s.clearRefinedLockTransitionFlagsLocked()
	switch s.RefinedState {
	case RefinedStateLocked, RefinedStateDriftTracking:
		if s.DF11VerificationState == DF11VerificationRefinedWorse {
			s.demoteRefinedLockLocked(RefinedStateDegraded, "df11_refined_worse_than_base", true)
			return
		}
		if !s.df11VerificationAvailableLocked() {
			s.demoteRefinedLockLocked(RefinedStateDegraded, "candidate_verification_unavailable", true)
			return
		}
		if s.df11VerificationStaleLocked(rcclock.UnixSeconds()) {
			s.demoteRefinedLockLocked(RefinedStateDegraded, "candidate_verification_stale", true)
			return
		}
		if s.FitEpochID != 0 && s.CandidateVerificationFitEpochID != 0 && s.FitEpochID != s.CandidateVerificationFitEpochID {
			s.demoteRefinedLockLocked(RefinedStateBaseOnly, "fit_epoch_reset_invalidated_lock", true)
			return
		}
		if s.CandidateVerificationBasePeriodS > 0 {
			rel := math.Abs(s.BasePeriodS-s.CandidateVerificationBasePeriodS) / math.Max(s.BasePeriodS, s.CandidateVerificationBasePeriodS)
			if rel > fitEpochBaseRelChangeThreshold {
				s.demoteRefinedLockLocked(RefinedStateBaseOnly, "base_period_changed_invalidated_lock", true)
				return
			}
		}
		if math.Abs(s.CandidateDeltaS-s.LockedDeltaS) > s.candidateStableStepThresholdLocked()*4.0 {
			s.demoteRefinedLockLocked(RefinedStateDegraded, "candidate_delta_diverged_from_lock", true)
			return
		}
	case RefinedStateCandidateRefining, RefinedStateBaseOnly, RefinedStateDegraded:
		if s.candidateObservationReadyLocked() {
			s.enterCandidateObservingLocked("candidate_observing_external_verification", nowUnix)
			s.CandidateVerificationBlockedReason = "candidate_verification_unavailable"
		}
	case RefinedStateCandidateObserving:
		if !s.candidateObservationReadyLocked() {
			s.clearCandidateObservationWindowLocked()
			s.setRefinedState(RefinedStateCandidateRefining, "candidate_delta_not_stable")
			return
		}
		if ok, reason := s.candidateInternalGatePassesLocked(); ok {
			s.enterCandidateVerifyingLocked("df11_verification_pending", nowUnix)
			return
		} else {
			s.RefinedStateReason = reason
			s.CandidateVerificationBlockedReason = reason
			if s.candidateShouldReturnToRefiningLocked(reason) {
				s.clearCandidateObservationWindowLocked()
				s.setRefinedState(RefinedStateCandidateRefining, reason)
			}
		}
	case RefinedStateCandidateVerifying:
		if !s.candidateObservationReadyLocked() {
			s.clearCandidateObservationWindowLocked()
			s.setRefinedState(RefinedStateCandidateRefining, "candidate_delta_not_stable")
			return
		}
		if s.CandidateObservingFitEpochID == 0 {
			s.CandidateObservingFitEpochID = s.FitEpochID
		}
		if s.CandidateObservingBasePeriodS <= 0 {
			s.CandidateObservingBasePeriodS = s.BasePeriodS
		}
		if s.CandidateVerificationFitEpochID == 0 {
			s.CandidateVerificationFitEpochID = s.FitEpochID
		}
		if s.CandidateVerificationBasePeriodS <= 0 {
			s.CandidateVerificationBasePeriodS = s.BasePeriodS
		}
		if ok, reason := s.candidateInternalGatePassesLocked(); !ok {
			s.CandidateVerificationBlockedReason = reason
			if s.candidateShouldReturnToRefiningLocked(reason) {
				s.clearCandidateObservationWindowLocked()
				s.setRefinedState(RefinedStateCandidateRefining, reason)
				return
			}
			s.enterCandidateObservingLocked(reason, nowUnix)
			s.CandidateVerificationBlockedReason = reason
			return
		}
		if ok, reason := s.promotionGatePassesLocked(); ok {
			s.acquireRefinedLockLocked("df11_verified_refined_better")
			return
		} else if reason == "df11_verification_not_refined_better" && s.candidateTiesLocked(nowUnix) {
			s.acquireRefinedLockLocked("df11_verified_tie")
			return
		} else {
			s.CandidateVerificationBlockedReason = reason
			s.RefinedStateReason = reason
		}
	}
}

func (s *SyncState) enterHoldover(reason string) {
	if s.RefinedState == RefinedStateLocked || s.RefinedState == RefinedStateDriftTracking {
		s.RefinedLockLost = true
		s.RefinedLockLostReason = "holdover_started"
		s.RefinedLockDemoteToBase = s.verifiedPeriodS <= 0
	}
	if !s.Holdover {
		s.HoldoverEnteredUnix = rcclock.UnixSeconds()
	}
	s.Holdover = true
	s.lastStrictPassUnix = 0
	s.setRefinedState(RefinedStateHoldover, reason)
	s.refreshOperationalPeriodLocked()
	s.HoldoverReason = reason
	if reason != "" {
		s.HoldoverReasonCounts[reason] = s.HoldoverReasonCounts[reason] + 1
	}
}

// UpdateEpoch advances the sync epoch when a new reference aircraft burst arrives.
// nAircraft is the number of aircraft seen in the frame window; refPosAgeS is
// the age of the reference aircraft's position at burst time.
// phaseOffsetDeg is 0.0 until radar position is known.
//
// Returns true if the update was accepted.
func (s *SyncState) rejectUpdateEpoch(reason string) bool {
	s.UpdateEpochRejects++
	s.LastUpdateEpochRejectReason = reason
	s.LastUpdateEpochOutcome = "rejected"
	if reason != "" {
		s.UpdateEpochRejectCounts[reason] = s.UpdateEpochRejectCounts[reason] + 1
	}
	return false
}

func (s *SyncState) setUpdateEpochDiagnostics(candidateEpochUS, observedDeg, predictedDeg, rawResidualDeg, wrappedResidualDeg float64) {
	s.CandidateEpochUS = candidateEpochUS
	s.CurrentPhaseEpochUS = s.PhaseEpochUS
	s.LastUpdateEpochObservedDeg = observedDeg
	s.LastUpdateEpochPredictedDeg = predictedDeg
	s.LastUpdateEpochPredictedWrappedDeg = wrap360(predictedDeg)
	s.LastUpdateEpochRawResidualDeg = rawResidualDeg
	s.LastUpdateEpochWrappedResidualDeg = wrappedResidualDeg
	s.LastUpdateEpochResidualDeg = wrappedResidualDeg
	s.LastUpdateEpochRefBearingDeg = observedDeg
	s.LastUpdateEpochRefRangeNM = -1.0
	s.LastUpdateEpochOutcome = ""
	s.HardRejectEnteredHoldover = false
	s.HardRejectTransitionConsecutiveBefore = s.ConsecutiveHardResidualRejects
	s.HardRejectTransitionConsecutiveAfter = s.ConsecutiveHardResidualRejects
	s.HardRejectGateReason = ""
	nowUnix := rcclock.UnixSeconds()
	if s.LastAcceptedEpochAtUnix > 0 {
		age := nowUnix - s.LastAcceptedEpochAtUnix
		if age < 0 {
			age = 0
		}
		s.LastAcceptedEpochAgeS = age
	} else {
		s.LastAcceptedEpochAgeS = 0
	}
	if candidateEpochUS > 0 && s.PhaseEpochUS > 0 {
		epochAge := (candidateEpochUS - s.PhaseEpochUS) / 1e6
		if epochAge < 0 {
			epochAge = -epochAge
		}
		s.SyncEpochAgeS = epochAge
	} else {
		s.SyncEpochAgeS = 0
	}
	s.LastUpdateEpochCandidateEpochAgeS = s.SyncEpochAgeS
	s.LastUpdateEpochPhaseOffsetCandidateRawDeg = observedDeg
	s.LastUpdateEpochPhaseOffsetCandidateWrappedDeg = wrap360(observedDeg)
	s.LastUpdateEpochPhaseOffsetBlendedDeg = wrap360(s.PhaseOffsetDeg)
	s.LastUpdateEpochPhaseOffsetBlendDeltaDeg = 0
	s.LastUpdateEpochPhaseOffsetDeltaBeforeBlendDeg = 0
	s.LastUpdateEpochPhaseOffsetDeltaAfterBlendDeg = 0
	s.LastUpdateEpochPreviousPhaseOffsetDeg = wrap360(s.PhaseOffsetDeg)
	s.LastUpdateEpochPreviousFitEpochPhaseOffsetDeg = wrap360(s.fitEpochPhaseOffsetDeg)
}

// A holdover is hopeless when reacquiring cannot succeed: every reference
// for some minutes disagrees with the model, so the fit that reacquiring
// needs never gains support. The model was wrong, not the references.
const (
	hopelessHoldoverMinS        = 300.0
	hopelessHoldoverHardRejects = 20
)

func (s *SyncState) hopelessHoldover(nowUnix float64) bool {
	return s.Holdover &&
		s.ConsecutiveHardResidualRejects >= hopelessHoldoverHardRejects &&
		!s.ReacquireFitSupportOK &&
		s.HoldoverEnteredUnix > 0 && nowUnix-s.HoldoverEnteredUnix >= hopelessHoldoverMinS &&
		s.LastAcceptedEpochAtUnix > 0 && nowUnix-s.LastAcceptedEpochAtUnix >= hopelessHoldoverMinS
}

func (s *SyncState) canReacquireInHoldover(periodS float64, nAircraft int, refPosAgeS float64, refICAO uint32) bool {
	return s.updateReacquireDiagnosticsLocked(periodS, nAircraft, refPosAgeS, refICAO, true)
}

func (s *SyncState) updateReacquireDiagnosticsLocked(periodS float64, nAircraft int, refPosAgeS float64, refICAO uint32, hardRejectConditionOK bool) bool {
	periodOK := periodS > 0 && !math.IsNaN(periodS) && !math.IsInf(periodS, 0)
	refOK := refICAO != 0
	refPresent := refPosAgeS >= 0 && !math.IsNaN(refPosAgeS) && !math.IsInf(refPosAgeS, 0)
	refFresh := refPresent && refPosAgeS <= refinementStalePositionMaxS
	minAircraft := 2
	aircraftOK := nAircraft >= minAircraft
	obsCount := s.FitObservationCount
	if s.ReacquireSupportObservationCount > obsCount {
		obsCount = s.ReacquireSupportObservationCount
	}
	icaoCount := s.FitICAOCount
	if s.ReacquireSupportICAOCount > icaoCount {
		icaoCount = s.ReacquireSupportICAOCount
	}
	fitSupportOK := obsCount >= reacquireMinFitObs && icaoCount >= reacquireMinFitICAOs
	s.ReacquireValidRefICAO = refOK
	s.ReacquireRefPositionPresent = refPresent
	s.ReacquireRefPosAgeS = refPosAgeS
	s.ReacquireRefPosAgeLimitS = refinementStalePositionMaxS
	s.ReacquireRefPosFresh = refFresh
	s.ReacquireNAircraft = nAircraft
	s.ReacquireMinAircraft = minAircraft
	s.ReacquireAircraftCountOK = aircraftOK
	s.ReacquireSupportObservationCount = obsCount
	s.ReacquireSupportICAOCount = icaoCount
	s.ReacquireFitSupportOK = fitSupportOK
	s.ReacquireHardRejectStreak = s.ConsecutiveHardResidualRejects
	s.ReacquireMinHardRejectStreak = reacquireMinConsecutiveHardRejects
	s.ReacquireHardRejectConditionOK = hardRejectConditionOK
	s.ReacquireTemporalPending = false
	s.ReacquireHiddenGateName = ""
	s.ReacquireFirstFailedGate = ""
	switch {
	case !periodOK:
		s.ReacquireFirstFailedGate = "reacquire_period_valid"
	case !refOK:
		s.ReacquireFirstFailedGate = "reacquire_valid_ref_icao"
	case !refPresent:
		s.ReacquireFirstFailedGate = "reacquire_ref_position_present"
	case !refFresh:
		s.ReacquireFirstFailedGate = "reacquire_ref_pos_fresh"
	case !aircraftOK:
		s.ReacquireFirstFailedGate = "reacquire_aircraft_count"
	case !fitSupportOK:
		s.ReacquireFirstFailedGate = "reacquire_fit_support"
	case !hardRejectConditionOK:
		s.ReacquireFirstFailedGate = "reacquire_hard_reject_condition"
		s.ReacquireHiddenGateName = "reacquire_hard_reject_condition"
		s.ReacquireTemporalPending = true
	}
	supportOK := periodOK && refOK && refPresent && refFresh && aircraftOK && fitSupportOK
	if supportOK && hardRejectConditionOK {
		s.ReacquireExitDecision = "reacquired_provisional"
		s.ReacquireExitDecisionReason = "all_reacquire_gates_passed"
	} else if s.ReacquireTemporalPending {
		s.ReacquireExitDecision = "pending"
		s.ReacquireExitDecisionReason = s.ReacquireFirstFailedGate
	} else {
		s.ReacquireExitDecision = "blocked"
		s.ReacquireExitDecisionReason = s.ReacquireFirstFailedGate
	}
	return supportOK
}

func (s *SyncState) hasStrongResidualSupport() bool {
	obsCount := s.FitObservationCount
	if s.ReacquireSupportObservationCount > obsCount {
		obsCount = s.ReacquireSupportObservationCount
	}
	icaoCount := s.FitICAOCount
	if s.ReacquireSupportICAOCount > icaoCount {
		icaoCount = s.ReacquireSupportICAOCount
	}
	spanS := s.FitSpanS
	return obsCount >= maintenanceMinFitObs &&
		icaoCount >= maintenanceMinFitICAOs &&
		spanS >= maintenanceMinFitSpanS
}

func (s *SyncState) ResetFitEpochOnModelChange(reason string, referenceICAO uint32, authorityBasis string) {
	s.rotateFitEpochLocked(reason, fitEpochContext{
		epochUS:        s.CandidateEpochUS,
		residualBasis:  "observed_minus_predicted",
		referenceICAO:  referenceICAO,
		phaseOffsetDeg: s.PhaseOffsetDeg,
		holdover:       s.Holdover,
		basePeriodS:    s.BasePeriodS,
		authorityBasis: authorityBasis,
	})
}

func (s *SyncState) resetFitEpochLocked(reason string) {
	dropped := len(s.residualHistory)
	if dropped > 0 {
		s.FitDroppedOnEpochReset += dropped
		s.FitSegmentCount++
	}
	s.residualHistory = s.residualHistory[:0]
	s.slopeHistory = s.slopeHistory[:0]
	clear(s.residualPerICAO)
	s.residualCountFrequency = [refinementPerICAOCap + 2]int{}
	s.residualHardInlierCount = 0
	s.fitValidScratch = s.fitValidScratch[:0]
	s.fitUnwrappedScratch = s.fitUnwrappedScratch[:0]
	s.FitObservationCount = 0
	s.FitSpanS = 0
	s.FitICAOCount = 0
	s.FitPerICAOMin = 0
	s.FitPerICAOMedian = 0
	s.FitPerICAOMax = 0
	s.FitGlobalCapHit = false
	s.FitLastEvictionReason = ""
	s.FitEpochResetReason = reason
	s.FitInlierRatio = -1.0
	s.fitEpochFirstEpochUS = 0
	s.fitEpochLastEpochUS = 0
	s.ProposedDeltaS = 0
	s.AppliedDeltaS = 0
	s.refreshCandidateEffectivePeriodLocked()
	s.refreshOperationalPeriodLocked()
	s.LastSlewLimited = false
	s.LastHardBound = false
	s.HardBoundReason = ""
	s.ResidualSlopeDegPerS = 0
	s.RequestedDeltaS = 0
	s.RequestedDeltaPPM = 0
	s.FitObservationsAddedSinceReset = 0
	s.FitObservationsRejectedSinceReset = 0
	s.LastFitObservationRejectReason = ""
	s.ObservationDropCountsByReason = make(map[string]uint64)
	s.ReacquireSupportObservationCount = 0
	s.ReacquireSupportICAOCount = 0
}

func (s *SyncState) startFitEpochIfNeededLocked(ctx fitEpochContext) {
	if s.FitEpochID == 0 {
		s.FitEpochID = 1
		s.FitSegmentCount = 1
	}
	if s.FitEpochStartedUnix <= 0 {
		nowUnix := rcclock.UnixSeconds()
		s.FitEpochStartedUnix = nowUnix
		s.fitEpochFirstEpochUS = ctx.epochUS
		s.fitEpochLastEpochUS = ctx.epochUS
		s.fitEpochResidualBasis = ctx.residualBasis
		s.fitEpochReferenceICAO = ctx.referenceICAO
		s.fitEpochPhaseOffsetDeg = ctx.phaseOffsetDeg
		s.fitEpochHoldover = ctx.holdover
		s.fitEpochBasePeriodS = ctx.basePeriodS
		s.fitEpochAuthorityBasis = ctx.authorityBasis
		if s.FitEpochResetReason == "" {
			s.FitEpochResetReason = "initialized"
		}
	}
}

func (s *SyncState) rotateFitEpochLocked(reason string, ctx fitEpochContext) {
	s.resetFitEpochLocked(reason)
	s.FitEpochResetCountByReason[reason] = s.FitEpochResetCountByReason[reason] + 1
	s.LastFitEpochResetUnix = rcclock.UnixSeconds()
	s.FitEpochID++
	s.FitEpochStartedUnix = 0
	s.FitEpochResetReason = reason
	s.startFitEpochIfNeededLocked(ctx)
}

func (s *SyncState) reacquireClearSlopeFitHistoryLocked() {
	if s.FitObservationCount > s.ReacquireSupportObservationCount {
		s.ReacquireSupportObservationCount = s.FitObservationCount
	}
	if s.FitICAOCount > s.ReacquireSupportICAOCount {
		s.ReacquireSupportICAOCount = s.FitICAOCount
	}
	dropped := len(s.residualHistory)
	if dropped > 0 {
		s.FitDroppedOnEpochReset += dropped
	}
	s.residualHistory = s.residualHistory[:0]
	s.slopeHistory = s.slopeHistory[:0]
	clear(s.residualPerICAO)
	s.residualCountFrequency = [refinementPerICAOCap + 2]int{}
	s.residualHardInlierCount = 0
	s.fitValidScratch = s.fitValidScratch[:0]
	s.fitUnwrappedScratch = s.fitUnwrappedScratch[:0]
	s.FitObservationCount = 0
	s.FitSpanS = 0
	s.FitICAOCount = 0
	s.FitPerICAOMin = 0
	s.FitPerICAOMedian = 0
	s.FitPerICAOMax = 0
	s.FitGlobalCapHit = false
	s.FitLastEvictionReason = ""
	s.FitEpochResetReason = "phase_epoch_reacquired"
	s.FitInlierRatio = -1.0
	s.fitEpochFirstEpochUS = 0
	s.fitEpochLastEpochUS = 0
	s.ProposedDeltaS = 0
	s.AppliedDeltaS = 0
	s.refreshCandidateEffectivePeriodLocked()
	s.refreshOperationalPeriodLocked()
	s.LastSlewLimited = false
	s.LastHardBound = false
	s.HardBoundReason = ""
	s.ResidualSlopeDegPerS = 0
	s.RequestedDeltaS = 0
	s.RequestedDeltaPPM = 0
	s.FitObservationsAddedSinceReset = 0
	s.FitObservationsRejectedSinceReset = 0
	s.LastFitObservationRejectReason = ""
	s.FitEpochResetCountByReason["phase_epoch_reacquired"] = s.FitEpochResetCountByReason["phase_epoch_reacquired"] + 1
	s.LastFitEpochResetUnix = rcclock.UnixSeconds()
}

func (s *SyncState) maybeResetFitEpochLocked(ctx fitEpochContext) {
	if ctx.residualBasis == "" {
		ctx.residualBasis = "observed_minus_predicted"
	}
	if ctx.authorityBasis == "" {
		ctx.authorityBasis = "go_refiner_active"
	}
	s.startFitEpochIfNeededLocked(ctx)
	if len(s.residualHistory) == 0 {
		return
	}
	if ctx.residualBasis != s.fitEpochResidualBasis {
		s.rotateFitEpochLocked("residual_basis_changed", ctx)
		return
	}
	base := ctx.basePeriodS
	prevBase := s.fitEpochBasePeriodS
	if base > 0 && prevBase > 0 {
		rel := math.Abs(base-prevBase) / math.Max(base, prevBase)
		if rel > fitEpochBaseRelChangeThreshold {
			s.rotateFitEpochLocked("base_period_changed_material", ctx)
			return
		}
	}
	if ctx.authorityBasis != s.fitEpochAuthorityBasis {
		isHoldoverToggle := (ctx.authorityBasis == "go_refiner_active" && s.fitEpochAuthorityBasis == "go_refiner_holdover") ||
			(ctx.authorityBasis == "go_refiner_holdover" && s.fitEpochAuthorityBasis == "go_refiner_active")
		if !isHoldoverToggle {
			s.rotateFitEpochLocked("period_authority_changed", ctx)
			return
		}
	}
	deltaDeg := circularDiff(ctx.phaseOffsetDeg, s.fitEpochPhaseOffsetDeg)
	if math.Abs(deltaDeg) > fitEpochPhaseOffsetResetDeg {
		if !s.hasSupportedFitEpochForDiscontinuity() {
			s.WeakFitDiscontinuityIgnoredCount++
			s.LastWeakFitDiscontinuityDeltaDeg = deltaDeg
			s.LastWeakFitDiscontinuityOldDeg = wrap360(s.fitEpochPhaseOffsetDeg)
			s.LastWeakFitDiscontinuityNewDeg = wrap360(ctx.phaseOffsetDeg)
			s.LastWeakFitDiscontinuityFitObs = s.FitObservationCount
			s.LastWeakFitDiscontinuityFitICAOs = s.FitICAOCount
			// Weak-fit epochs are not trusted enough for destructive
			// discontinuity rotation. Rebase context to avoid churn.
			s.fitEpochPhaseOffsetDeg = ctx.phaseOffsetDeg
			if ctx.referenceICAO != 0 {
				s.fitEpochReferenceICAO = ctx.referenceICAO
			}
			s.FitEpochResetReason = "phase_offset_discontinuity_ignored_weak_fit"
			return
		}
		if ctx.allowGradualRebase {
			perUpdateBlendDeltaDeg := s.LastUpdateEpochPhaseOffsetBlendDeltaDeg
			if !math.IsNaN(perUpdateBlendDeltaDeg) && !math.IsInf(perUpdateBlendDeltaDeg, 0) && math.Abs(perUpdateBlendDeltaDeg) <= fitEpochPhaseOffsetResetDeg {
				// Supported epoch but tiny accepted per-update movement: treat this
				// as gradual drift baseline staleness, not a destructive jump.
				s.fitEpochPhaseOffsetDeg = ctx.phaseOffsetDeg
				if ctx.referenceICAO != 0 {
					s.fitEpochReferenceICAO = ctx.referenceICAO
				}
				s.FitEpochResetReason = "phase_offset_discontinuity_rebased_gradual_drift"
				return
			}
		}
		s.LastUpdateEpochPreviousFitEpochPhaseOffsetDeg = wrap360(s.fitEpochPhaseOffsetDeg)
		s.LastUpdateEpochPreviousPhaseOffsetDeg = wrap360(s.PhaseOffsetDeg)
		s.PhaseOffsetDiscontinuityOldDeg = wrap360(s.fitEpochPhaseOffsetDeg)
		s.PhaseOffsetDiscontinuityNewDeg = wrap360(ctx.phaseOffsetDeg)
		s.PhaseOffsetDiscontinuityDeltaDeg = deltaDeg
		s.PhaseOffsetDiscontinuityThresholdDeg = fitEpochPhaseOffsetResetDeg
		s.PhaseOffsetDiscontinuityFitEpochID = s.FitEpochID
		s.PhaseOffsetDiscontinuityCurrentEpochUS = s.fitEpochLastEpochUS
		s.PhaseOffsetDiscontinuityCandidateEpochUS = ctx.epochUS
		s.PhaseOffsetDiscontinuityPreviousRefICAO = s.fitEpochReferenceICAO
		s.PhaseOffsetDiscontinuityCurrentRefICAO = ctx.referenceICAO
		s.PhaseOffsetDiscontinuityReferenceChanged = s.fitEpochReferenceICAO != 0 && ctx.referenceICAO != 0 && s.fitEpochReferenceICAO != ctx.referenceICAO
		s.PhaseOffsetDiscontinuityBasisNote = "go_internal_relative_phase"
		s.rotateFitEpochLocked("phase_offset_discontinuity", ctx)
	}
}

func (s *SyncState) hasSupportedFitEpochForDiscontinuity() bool {
	return s.FitObservationCount >= reacquireMinFitObs &&
		s.FitICAOCount >= reacquireMinFitICAOs
}

// syncUsableMaxResidualDeg is the most the frames sync accepted may miss by,
// on average, for the sync to be reported usable. It is not part of
// refreshSyncUsableDiagnosticsLocked, which also decides how frames are timed:
// a loose sync goes on timing them, which is how it tightens again.
const syncUsableMaxResidualDeg = 10.0

// syncUnusableResidual is the reported reason for a sync missing by more.
const syncUnusableResidual = "residual_above_limit"

// strictPassHoldS is how long a frame that passed the strict gate (enough
// aircraft) keeps the sync usable through accepted frames with fewer. Refused
// only for its latest frame's aircraft, a sync misses by little more than a
// usable one (median 2.4 against 1.1 degrees on dev, 2026-12-13) and goes over
// the residual limit in the next minute 3 times in 421. Most such refusals
// last one to three minutes. Holdover and the residual limit still apply.
const strictPassHoldS = 180.0

// strictGateHeldLocked says the latest frame passed the strict gate, or one
// did within strictPassHoldS with no holdover or reacquire since.
func (s *SyncState) strictGateHeldLocked() bool {
	if s.LastUpdateEpochStrictGatePass {
		return true
	}
	return s.lastStrictPassUnix > 0 && rcclock.UnixSeconds()-s.lastStrictPassUnix <= strictPassHoldS
}

// tightLocked says the frames sync accepted miss by no more than the limit.
func (s *SyncState) tightLocked() bool {
	return s.AcceptedResidualEMA <= syncUsableMaxResidualDeg
}

func (s *SyncState) refreshSyncUsableDiagnosticsLocked() bool {
	s.SyncUsableQualityValue = s.SyncQuality
	s.SyncUsableQualityOK = s.SyncQuality >= 0.3
	s.SyncUsableHoldoverOK = !s.Holdover
	s.SyncUsablePeriodAgrees = s.PeriodAgreesWithDF
	s.SyncUsablePeriodRejectReason = s.PeriodRejectReason
	s.SyncUsableStrictGatePass = s.strictGateHeldLocked()
	s.SyncUnusableReason = ""
	if !s.SyncUsableQualityOK {
		s.SyncUnusableReason = "quality_below_threshold"
	} else if !s.SyncUsableHoldoverOK {
		s.SyncUnusableReason = "holdover"
	} else if !s.SyncUsablePeriodAgrees {
		s.SyncUnusableReason = "period_disagrees_with_df"
	} else if s.SyncUsablePeriodRejectReason != "" {
		s.SyncUnusableReason = s.SyncUsablePeriodRejectReason
	} else if !s.SyncUsableStrictGatePass {
		s.SyncUnusableReason = "strict_gate_failed"
	}
	return s.SyncUnusableReason == ""
}

func (s *SyncState) markFitEpochObservationLocked(epochUS float64, referenceICAO uint32, phaseOffsetDeg float64, basePeriodS float64, holdover bool, authorityBasis string) {
	if epochUS > 0 {
		if s.fitEpochFirstEpochUS <= 0 {
			s.fitEpochFirstEpochUS = epochUS
		}
		s.fitEpochLastEpochUS = epochUS
		if s.fitEpochLastEpochUS >= s.fitEpochFirstEpochUS {
			s.FitEpochSpanS = (s.fitEpochLastEpochUS - s.fitEpochFirstEpochUS) / 1e6
		}
	}
	s.FitEpochObservationCount = len(s.residualHistory)
	if referenceICAO != 0 {
		s.fitEpochReferenceICAO = referenceICAO
	}
	s.fitEpochPhaseOffsetDeg = phaseOffsetDeg
	s.fitEpochBasePeriodS = basePeriodS
	s.fitEpochHoldover = holdover
	if authorityBasis != "" {
		s.fitEpochAuthorityBasis = authorityBasis
	}
}

func (s *SyncState) updateHardBoundDiagnosticsLocked(absBound float64, hardBoundReason string) {
	base := s.BasePeriodS
	effective := s.OperationalEffectivePeriodS
	if effective <= 0 {
		effective, _, _ = s.SelectOperationalPeriod()
	}
	s.DFBasePeriodS = base
	s.HardBoundLimitS = absBound
	s.HardBoundLimitPPM = refinementAbsBoundFraction * 1e6
	s.HardBoundReason = hardBoundReason
	s.RequestedDeltaS = s.ProposedDeltaS
	if base > 0 {
		s.RequestedDeltaPPM = s.ProposedDeltaS / base * 1e6
		s.CurrentDeltaPPM = s.CandidateDeltaS / base * 1e6
		s.DeltaToBasePPM = (effective - base) / base * 1e6
	} else {
		s.RequestedDeltaPPM = 0
		s.CurrentDeltaPPM = 0
		s.DeltaToBasePPM = 0
	}
	s.CurrentDeltaS = s.CandidateDeltaS
	s.DeltaToBaseS = effective - base
	s.PeriodDisagreementS = effective - base
	if base > 0 {
		s.PeriodDisagreementPPM = s.PeriodDisagreementS / base * 1e6
	} else {
		s.PeriodDisagreementPPM = 0
	}
}

func (s *SyncState) SetLastUpdateEpochInputDiagnostics(
	rawCandidateAircraftCount int,
	positionedAircraftCount int,
	dominantAircraftCount int,
	frameObservationCount int,
	referenceICAO uint32,
	referenceBurstUS float64,
	referencePosAgeS float64,
	excludedMissingPosition int,
	excludedStalePosition int,
	excludedNotDominant int,
	excludedOutsideWindow int,
) {
	s.LastUpdateEpochRawCandidateAircraftCount = rawCandidateAircraftCount
	s.LastUpdateEpochPositionedAircraftCount = positionedAircraftCount
	s.LastUpdateEpochDominantAircraftCount = dominantAircraftCount
	s.LastUpdateEpochFrameObservationCount = frameObservationCount
	s.LastUpdateEpochInputReferenceICAO = referenceICAO
	s.LastUpdateEpochInputReferenceBurstUS = referenceBurstUS
	s.LastUpdateEpochInputReferencePosAgeS = referencePosAgeS
	s.LastUpdateEpochExcludedMissingPosition = excludedMissingPosition
	s.LastUpdateEpochExcludedStalePosition = excludedStalePosition
	s.LastUpdateEpochExcludedNotDominant = excludedNotDominant
	s.LastUpdateEpochExcludedOutsideWindow = excludedOutsideWindow
}

func (s *SyncState) setPhaseOffsetBlendDiagnostics(existingAtNewEpoch, candidateWrappedDeg, blendedDeg float64) {
	s.LastUpdateEpochPhaseOffsetCandidateRawDeg = s.LastUpdateEpochObservedDeg
	s.LastUpdateEpochPhaseOffsetCandidateWrappedDeg = wrap360(candidateWrappedDeg)
	s.LastUpdateEpochPhaseOffsetBlendedDeg = wrap360(blendedDeg)
	s.LastUpdateEpochPhaseOffsetBlendDeltaDeg = circularDiff(blendedDeg, existingAtNewEpoch)
	s.LastUpdateEpochPhaseOffsetDeltaBeforeBlendDeg = circularDiff(candidateWrappedDeg, existingAtNewEpoch)
	s.LastUpdateEpochPhaseOffsetDeltaAfterBlendDeg = circularDiff(blendedDeg, s.fitEpochPhaseOffsetDeg)
	s.LastUpdateEpochPreviousPhaseOffsetDeg = wrap360(s.PhaseOffsetDeg)
	s.LastUpdateEpochPreviousFitEpochPhaseOffsetDeg = wrap360(s.fitEpochPhaseOffsetDeg)
}

var syncTraceIID, syncTraceIIDError = strconv.ParseUint(os.Getenv("RADAR_CORE_SYNC_TRACE_IID"), 10, 8)

func (s *SyncState) UpdateEpoch(newEpochUS, newOffsetDeg, periodS, quality float64, nAircraft int, refPosAgeS float64, refICAOOpt ...uint32) (accepted bool) {
	refICAO := uint32(0)
	if len(refICAOOpt) > 0 {
		refICAO = refICAOOpt[0]
	}
	s.UpdateEpochAttempts++
	if syncTraceIIDError == nil && uint8(syncTraceIID) == s.IID {
		previousDelta := s.CandidateDeltaS
		previousEpoch := s.FitEpochID
		previousReference := s.LastUpdateEpochRefICAO
		defer func() {
			slog.Info("radar sync update",
				"iid", s.IID, "attempt", s.UpdateEpochAttempts, "epoch_us", newEpochUS,
				"accepted", accepted, "state", s.RefinedState, "state_reason", s.RefinedStateReason,
				"base_period_s", periodS, "candidate_delta_s", s.CandidateDeltaS,
				"candidate_change_s", s.CandidateDeltaS-previousDelta,
				"stability_step_s", s.CandidateStableDeltaLastStepS,
				"stability_threshold_s", s.candidateStableStepThresholdLocked(),
				"stability_streak", s.CandidateStableDeltaStepStreak,
				"fit_aircraft", s.FitICAOCount, "fit_observations", s.FitObservationCount,
				"input_aircraft", nAircraft, "reference_icao", refICAO,
				"previous_reference_icao", previousReference, "reference_age_s", refPosAgeS,
				"fit_epoch", s.FitEpochID, "previous_fit_epoch", previousEpoch,
				"fit_reset_reason", s.FitEpochResetReason,
				"residual_deg", s.LastUpdateEpochWrappedResidualDeg,
				"slope_deg_per_s", s.ResidualSlopeDegPerS, "quality", s.SyncQuality,
				"strict_pass", s.LastUpdateEpochStrictGatePass,
				"reject_reason", s.LastUpdateEpochRejectReason, "holdover_reason", s.HoldoverReason,
				"verification_blocker", s.CandidateVerificationBlockedReason,
				"df11_state", s.DF11VerificationState, "df11_reason", s.DF11VerificationReason,
				"df11_matches", s.DF11VerificationSampleCount,
				"df11_base_score", s.DF11VerificationBaseAlignmentScore,
				"df11_candidate_score", s.DF11VerificationCandidateAlignmentScore,
				"verification_period_s", s.verificationCandidatePeriodS,
				"verification_comparison_period_s", s.verificationComparisonPeriodS)
		}()
		s.logShadowAircraftFit(newEpochUS, newOffsetDeg, refICAO)
	}
	s.LastUpdateEpochNAircraft = nAircraft
	s.LastUpdateEpochRefPosAgeS = refPosAgeS
	s.LastUpdateEpochRefICAO = refICAO
	s.LastUpdateEpochStrictGatePass = false
	if periodS <= 0 || math.IsNaN(periodS) || math.IsInf(periodS, 0) {
		s.enterHoldover("missing_df_base_period")
		s.reconcileRefinedStateMachineLocked()
		s.PeriodRejectReason = "missing_df_base_period"
		s.PeriodRefinementStatus = "missing_df_base_period"
		s.PeriodDeltaS = 0
		s.CandidateDeltaS = 0
		s.CandidateEffectivePeriodS = 0
		s.LockedDeltaS = 0
		s.LockedEffectivePeriodS = 0
		s.DriftDeltaS = 0
		s.EffectivePeriodS = 0
		s.OperationalEffectivePeriodS = 0
		s.PeriodS = 0
		s.ResidualSlopeDegPerS = 0
		return s.rejectUpdateEpoch("missing_df_base_period")
	}

	// refPosAgeS < 0 is the sentinel for "no entry in Go position cache".
	// This is distinct from a stale position and must surface as its own reason.
	// Note: -1.0 would pass the gate checks below (−1 ≤ 8), so intercept here.
	if refPosAgeS < 0 {
		s.enterHoldover("missing_reference_position")
		s.reconcileRefinedStateMachineLocked()
		return s.rejectUpdateEpoch("missing_reference_position")
	}

	// Strict authority gate.
	strictEligible := nAircraft >= 4 || (nAircraft >= 3 && refPosAgeS <= 2.0)
	// Maintenance gate: allow epoch tracking to continue with thinner traffic.
	maintenanceEligible := nAircraft >= 2 && refPosAgeS <= refinementStalePositionMaxS
	if !maintenanceEligible && nAircraft >= 1 && refPosAgeS <= refinementStalePositionMaxS && s.hasStrongResidualSupport() {
		maintenanceEligible = true
	}
	if !maintenanceEligible {
		s.enterHoldover("quality_gate_failed")
		if nAircraft < 3 {
			s.enterHoldover("insufficient_aircraft")
		} else {
			s.enterHoldover("stale_reference_position")
		}
		s.reconcileRefinedStateMachineLocked()
		if nAircraft < 2 {
			return s.rejectUpdateEpoch("insufficient_aircraft")
		}
		return s.rejectUpdateEpoch("stale_reference_position")
	}

	predictionPeriodS := s.EffectivePeriodS
	if predictionPeriodS <= 0 || math.IsNaN(predictionPeriodS) || math.IsInf(predictionPeriodS, 0) {
		predictionPeriodS = periodS
	}
	periodUS := predictionPeriodS * 1e6

	// Circular residual between the new observation and our current prediction.
	predicted := s.predictBearingAt(newEpochUS, periodUS)
	rawResidual := newOffsetDeg - predicted
	residual := circularDiff(newOffsetDeg, predicted)
	absResidual := math.Abs(residual)
	s.setUpdateEpochDiagnostics(newEpochUS, newOffsetDeg, predicted, rawResidual, residual)

	newResidualEMA := (1.0-residualEMAAlpha)*s.ResidualEMA + residualEMAAlpha*absResidual

	// Hard reject.
	if absResidual > residualRejectDeg {
		beforeReject := s.ConsecutiveHardResidualRejects
		s.NRejectedFrames++
		s.RejectShareEMA = (1.0-residualEMAAlpha)*s.RejectShareEMA + residualEMAAlpha
		s.LastResidualDeg = residual
		s.ResidualEMA = newResidualEMA
		s.SyncJitterDeg = clamp(newResidualEMA, 2.0, 20.0)
		s.ConsecutiveHardResidualRejects++
		s.HardRejectTransitionConsecutiveBefore = beforeReject
		s.HardRejectTransitionConsecutiveAfter = s.ConsecutiveHardResidualRejects
		s.HardRejectGateReason = "wrapped_abs_residual_gt_50deg"
		if s.Holdover {
			s.enterHoldover("hard_residual_reject_holdover")
			hardRejectConditionOK := s.ConsecutiveHardResidualRejects >= reacquireMinConsecutiveHardRejects ||
				(s.ConsecutiveHardResidualRejects >= reacquireFallbackHardRejects && s.LastAcceptedEpochAgeS >= reacquireFallbackNoAcceptAgeS)
			canReacquire := s.updateReacquireDiagnosticsLocked(periodS, nAircraft, refPosAgeS, refICAO, hardRejectConditionOK)
			if canReacquire && hardRejectConditionOK {
				s.PhaseEpochUS = newEpochUS
				s.PhaseOffsetDeg = wrap360(newOffsetDeg)
				s.SyncQuality = quality
				s.Holdover = false
				s.HoldoverReason = "reacquired_provisional"
				s.setRefinedState(RefinedStateCandidateRefining, "reacquired_provisional")
				s.refreshOperationalPeriodLocked()
				s.LastUpdateEpochStrictGatePass = false
				s.lastStrictPassUnix = 0
				s.ReacquiredProvisional = true
				s.LastUpdateEpochOutcome = "provisional_reacquire"
				s.UpdateEpochAccepts++
				s.LastUpdateEpochRejectReason = ""
				s.LastUpdated = rcclock.Now()
				s.LastAcceptedEpochUS = newEpochUS
				s.LastAcceptedEpochAtUnix = float64(s.LastUpdated.UnixNano()) / 1e9
				s.ConsecutiveHardResidualRejects = 0
				s.LastAcceptedEpochAgeS = 0
				s.SyncEpochAgeS = 0
				s.reacquireClearSlopeFitHistoryLocked()
				s.startFitEpochIfNeededLocked(fitEpochContext{
					epochUS:        newEpochUS,
					residualBasis:  "observed_minus_predicted",
					referenceICAO:  refICAO,
					phaseOffsetDeg: s.PhaseOffsetDeg,
					holdover:       s.Holdover,
					basePeriodS:    s.BasePeriodS,
					authorityBasis: "go_refiner_active",
				})
				return true
			}
		} else {
			s.HardRejectEnteredHoldover = true
			s.enterHoldover("hard_residual_reject")
			s.reconcileRefinedStateMachineLocked()
		}
		return s.rejectUpdateEpoch("hard_residual_reject")
	}

	// Blending alpha: soft-accept for large residuals, normal EMA otherwise.
	inertia := float64(min(s.NSyncFrames+1, 30))
	alpha := 1.0 / math.Max(inertia, 2.0)
	if absResidual > residualSoftDeg {
		alpha = 0.1
	}

	// Re-express existing sync at the new epoch, then blend in the new observation.
	existingAtNewEpoch := wrap360((newEpochUS-s.PhaseEpochUS)/periodUS*360.0 + s.PhaseOffsetDeg)
	blendedOffset := wrap360(existingAtNewEpoch + alpha*residual)
	s.setPhaseOffsetBlendDiagnostics(existingAtNewEpoch, newOffsetDeg, blendedOffset)

	s.BasePeriodS = periodS
	if !s.Holdover && (s.RefinedState == "" || s.RefinedState == RefinedStateBaseOnly) {
		s.setRefinedState(RefinedStateCandidateRefining, "candidate_refinement_observing")
	}
	s.maybeResetFitEpochLocked(fitEpochContext{
		epochUS:            newEpochUS,
		residualBasis:      "observed_minus_predicted",
		referenceICAO:      refICAO,
		phaseOffsetDeg:     blendedOffset,
		holdover:           s.Holdover,
		basePeriodS:        s.BasePeriodS,
		authorityBasis:     "go_refiner_active",
		allowGradualRebase: true,
	})
	fitResidual := s.residualForPeriodFitLocked(newEpochUS, newOffsetDeg)
	s.appendResidualObservationLocked(newEpochUS, fitResidual, 0, true, false, 1.0, nAircraft, refPosAgeS)
	s.markFitEpochObservationLocked(newEpochUS, refICAO, blendedOffset, s.BasePeriodS, s.Holdover, "go_refiner_active")
	s.RefinementReferenceUpdates++
	s.PeriodAgreesWithDF = true
	s.PhaseEpochUS = newEpochUS
	s.PhaseOffsetDeg = blendedOffset
	s.SyncQuality = quality
	s.SyncJitterDeg = clamp(newResidualEMA, 1.5, 15.0)
	s.ResidualEMA = newResidualEMA
	s.AcceptedResidualEMA = (1.0-residualEMAAlpha)*s.AcceptedResidualEMA + residualEMAAlpha*absResidual
	s.RejectShareEMA = (1.0 - residualEMAAlpha) * s.RejectShareEMA
	s.NSyncFrames++
	s.LastResidualDeg = residual
	s.Holdover = false
	s.HoldoverReason = ""
	if s.RefinedState == RefinedStateHoldover {
		s.setRefinedState(RefinedStateCandidateRefining, "candidate_refinement_observing")
	}
	s.UpdateEpochAccepts++
	s.ReacquiredProvisional = false
	s.LastUpdateEpochOutcome = "accepted"
	s.LastUpdateEpochRejectReason = ""
	s.LastUpdateEpochStrictGatePass = strictEligible
	s.LastAcceptedEpochUS = newEpochUS
	s.LastAcceptedEpochAtUnix = rcclock.UnixSeconds()
	if strictEligible {
		s.lastStrictPassUnix = s.LastAcceptedEpochAtUnix
	}
	s.ConsecutiveHardResidualRejects = 0
	s.LastAcceptedEpochAgeS = 0
	s.SyncEpochAgeS = 0
	s.LastUpdated = rcclock.Now()

	// Promotion must see the completed epoch, including its strict gate
	// result and the new phase anchor, before opening a verification window.
	s.applyBoundedPeriodRefinement()
	s.refreshOperationalPeriodLocked()
	if s.OperationalEffectivePeriodS <= 0 {
		s.PeriodRefinementStatus = "reset_invalid_effective_period"
		s.PeriodRejectReason = "invalid_effective_period"
		s.reconcileRefinedStateMachineLocked()
	}
	return true
}

func (s *SyncState) resetPeriodRefinement(reason string) {
	preserveLockedDelta := s.LockedDeltaS
	preserveLockEpochUS := s.RefinedLockEpochUS
	preserveLockUnix := s.RefinedLockUnix
	preserveLockReason := s.RefinedLockReason
	preserveLockScoreDelta := s.RefinedLockDF11ScoreDelta
	preserveLockSampleCount := s.RefinedLockDF11SampleCount
	keepLockedDiagnostics := preserveLockedDelta != 0 || preserveLockEpochUS > 0 || preserveLockUnix > 0
	s.PeriodDeltaS = 0
	s.CandidateDeltaS = 0
	s.CandidateEffectivePeriodS = s.BasePeriodS
	if keepLockedDiagnostics {
		s.LockedDeltaS = preserveLockedDelta
		s.LockedEffectivePeriodS = s.BasePeriodS + preserveLockedDelta
		s.RefinedLockEpochUS = preserveLockEpochUS
		s.RefinedLockUnix = preserveLockUnix
		s.RefinedLockReason = preserveLockReason
		s.RefinedLockDF11ScoreDelta = preserveLockScoreDelta
		s.RefinedLockDF11SampleCount = preserveLockSampleCount
	} else {
		s.LockedDeltaS = 0
		s.LockedEffectivePeriodS = s.BasePeriodS
		s.RefinedLockEpochUS = 0
		s.RefinedLockUnix = 0
		s.RefinedLockReason = ""
		s.RefinedLockDF11ScoreDelta = 0
		s.RefinedLockDF11SampleCount = 0
	}
	s.DriftDeltaS = 0
	s.OperationalEffectivePeriodS = s.BasePeriodS
	s.CandidateDeltaDrivesOperationalPeriod = false
	if reason == "holdover" {
		s.setRefinedState(RefinedStateHoldover, reason)
	} else {
		s.setRefinedState(RefinedStateBaseOnly, reason)
	}
	s.ResidualSlopeDegPerS = 0
	s.PeriodRefinementStatus = reason
	s.PeriodRejectReason = ""
	s.resetFitEpochLocked(reason)
	s.EffectivePeriodS = s.BasePeriodS
	s.PeriodS = s.EffectivePeriodS
	s.PeriodSource = "df_alignment"
	s.OperationalPeriodSource = "df_alignment"
	s.FitEligibleObservations = 0
	s.FitRejectedObservations = 0
	s.ProposedDeltaS = 0
	s.AppliedDeltaS = 0
	s.LastSlewLimited = false
	s.LastHardBound = false
	s.ConsecutiveHardBoundRejects = 0
	s.HardBoundReason = ""
	s.LastRejectedDeltaS = 0
	s.LastRejectedDeltaReason = ""
	s.LastRejectedDeltaEpochID = 0
	s.LastRejectedDeltaPPM = 0
	s.HardBoundLimitS = s.BasePeriodS * refinementAbsBoundFraction
	s.HardBoundLimitPPM = refinementAbsBoundFraction * 1e6
	s.RequestedDeltaS = 0
	s.RequestedDeltaPPM = 0
	s.CurrentDeltaS = 0
	s.CurrentDeltaPPM = 0
	s.DeltaToBaseS = 0
	s.DeltaToBasePPM = 0
	s.DFBasePeriodS = s.BasePeriodS
	s.PeriodDisagreementS = 0
	s.PeriodDisagreementPPM = 0
	s.ResidualSlopeEMADegPerS = 0
	s.ResidualSlopeStdDegPerS = 0
	s.CandidateStableDeltaStepStreak = 0
	s.CandidateStableDeltaWindowPass = false
	s.CandidateStableDeltaLastStepS = 0
	s.refreshOperationalPeriodLocked()
}

func (s *SyncState) appendResidualObservationLocked(
	epochUS, residualDeg float64,
	icao uint32,
	dominant bool,
	soft bool,
	weight float64,
	nAircraft int,
	refPosAgeS float64,
) {
	if weight <= 0 || math.IsNaN(weight) || math.IsInf(weight, 0) {
		weight = 1.0
	}
	obs := residualObservation{
		EpochUS: epochUS, ResidualDeg: residualDeg, NAircraft: nAircraft, RefPosAgeS: refPosAgeS,
		ICAO: icao, Dominant: dominant, Soft: soft, Weight: weight,
	}
	if s.residualPerICAO == nil {
		s.residualPerICAO = make(map[uint32]int)
		s.residualHistory = make([]residualObservation, 0, refinementGlobalCap)
		s.fitValidScratch = make([]residualObservation, 0, refinementGlobalCap)
		s.fitUnwrappedScratch = make([]float64, 0, refinementGlobalCap)
	}
	insertAt := len(s.residualHistory)
	if insertAt > 0 && epochUS < s.residualHistory[insertAt-1].EpochUS {
		// Normal live and replay input is chronological. Keep rare late
		// observations ordered so pruning and phase unwrapping agree.
		insertAt = sort.Search(len(s.residualHistory), func(i int) bool {
			return s.residualHistory[i].EpochUS > epochUS
		})
		s.residualHistory = append(s.residualHistory, residualObservation{})
		copy(s.residualHistory[insertAt+1:], s.residualHistory[insertAt:])
		s.residualHistory[insertAt] = obs
	} else {
		s.residualHistory = append(s.residualHistory, obs)
	}
	s.addResidualAccountingLocked(obs)
	if icao != 0 && s.residualPerICAO[icao] > refinementPerICAOCap {
		for i := range s.residualHistory {
			if s.residualHistory[i].ICAO == icao {
				s.removeResidualObservationLocked(i)
				s.FitLastEvictionReason = "per_icao_cap"
				break
			}
		}
	}
	newestEpochUS := s.residualHistory[len(s.residualHistory)-1].EpochUS
	cutoffUS := newestEpochUS - refinementFitWindowS*1e6
	idx := 0
	for idx < len(s.residualHistory) && s.residualHistory[idx].EpochUS < cutoffUS {
		idx++
	}
	if idx > 0 {
		for i := 0; i < idx; i++ {
			s.removeResidualAccountingLocked(s.residualHistory[i])
		}
		copy(s.residualHistory, s.residualHistory[idx:])
		s.residualHistory = s.residualHistory[:len(s.residualHistory)-idx]
		s.FitLastEvictionReason = "window_prune"
	}
	for len(s.residualHistory) > refinementGlobalCap {
		s.removeResidualObservationLocked(0)
		s.FitGlobalCapHit = true
		s.FitLastEvictionReason = "global_cap"
	}
	s.FitObservationCount = len(s.residualHistory)
	s.FitEpochObservationCount = len(s.residualHistory)
	s.computeFitDistributionLocked()
}

func (s *SyncState) addResidualAccountingLocked(obs residualObservation) {
	if obs.ICAO != 0 {
		oldCount := s.residualPerICAO[obs.ICAO]
		if oldCount > 0 {
			s.residualCountFrequency[oldCount]--
		}
		newCount := oldCount + 1
		s.residualPerICAO[obs.ICAO] = newCount
		s.residualCountFrequency[newCount]++
	}
	if !obs.Soft {
		s.residualHardInlierCount++
	}
}

func (s *SyncState) removeResidualAccountingLocked(obs residualObservation) {
	if obs.ICAO != 0 {
		oldCount := s.residualPerICAO[obs.ICAO]
		s.residualCountFrequency[oldCount]--
		newCount := oldCount - 1
		if newCount <= 0 {
			delete(s.residualPerICAO, obs.ICAO)
		} else {
			s.residualPerICAO[obs.ICAO] = newCount
			s.residualCountFrequency[newCount]++
		}
	}
	if !obs.Soft {
		s.residualHardInlierCount--
	}
}

func (s *SyncState) removeResidualObservationLocked(index int) {
	s.removeResidualAccountingLocked(s.residualHistory[index])
	copy(s.residualHistory[index:], s.residualHistory[index+1:])
	s.residualHistory = s.residualHistory[:len(s.residualHistory)-1]
}

func (s *SyncState) computeFitDistributionLocked() {
	if len(s.residualHistory) == 0 {
		s.FitSpanS = 0
		s.FitICAOCount = 0
		s.FitPerICAOMin = 0
		s.FitPerICAOMedian = 0
		s.FitPerICAOMax = 0
		return
	}
	first := s.residualHistory[0].EpochUS
	last := s.residualHistory[len(s.residualHistory)-1].EpochUS
	s.FitSpanS = (last - first) / 1e6
	s.FitICAOCount = len(s.residualPerICAO)
	if len(s.residualPerICAO) == 0 {
		s.FitPerICAOMin = 0
		s.FitPerICAOMedian = 0
		s.FitPerICAOMax = 0
		return
	}
	minCount := 0
	maxCount := 0
	lowerRank := (s.FitICAOCount - 1) / 2
	upperRank := s.FitICAOCount / 2
	lowerCount := 0
	upperCount := 0
	cumulative := 0
	for count := 1; count <= refinementPerICAOCap; count++ {
		frequency := s.residualCountFrequency[count]
		if frequency == 0 {
			continue
		}
		if minCount == 0 {
			minCount = count
		}
		maxCount = count
		nextCumulative := cumulative + frequency
		if lowerCount == 0 && lowerRank < nextCumulative {
			lowerCount = count
		}
		if upperCount == 0 && upperRank < nextCumulative {
			upperCount = count
		}
		cumulative = nextCumulative
	}
	s.FitPerICAOMin = minCount
	s.FitPerICAOMax = maxCount
	s.FitPerICAOMedian = float64(lowerCount+upperCount) / 2
}

func (s *SyncState) computeFitInlierRatio() {
	// Hard inliers = observations in residualHistory with Soft=false (|residual| <= 20°)
	// Soft outliers = observations with Soft=true (20° < |residual| <= 50°)
	// Hard rejects = observations rejected before entering residualHistory, counted by FitRejectedObservations.
	// eligible = len(residualHistory) + FitRejectedObservations
	// fit_inlier_ratio = inlier_count / eligible
	eligible := len(s.residualHistory) + s.FitRejectedObservations
	if eligible <= 0 {
		s.FitInlierRatio = -1.0 // sentinel for "no data" — Python maps this to None
		return
	}
	s.FitInlierRatio = float64(s.residualHardInlierCount) / float64(eligible)
	if s.FitInlierRatio < 0.0 {
		s.FitInlierRatio = 0.0
	} else if s.FitInlierRatio > 1.0 {
		s.FitInlierRatio = 1.0
	}
}

func (s *SyncState) markICAORejectLocked(icao uint32, nowS float64, reason string) {
	if icao == 0 {
		return
	}
	h := append(s.icaoRejectHistory[icao], nowS)
	cutoff := nowS - suspiciousRejectWindowS
	idx := 0
	for idx < len(h) && h[idx] < cutoff {
		idx++
	}
	if idx > 0 {
		h = h[idx:]
	}
	s.icaoRejectHistory[icao] = h
	if nowS-s.icaoRejectSweptS >= suspiciousRejectWindowS {
		// Entries are trimmed only when their own aircraft is rejected again,
		// so drop aircraft with no reject inside the window.
		for other, times := range s.icaoRejectHistory {
			if len(times) == 0 || times[len(times)-1] < cutoff {
				delete(s.icaoRejectHistory, other)
			}
		}
		s.icaoRejectSweptS = nowS
	}
	if len(h) > suspiciousRejectThreshold {
		s.icaoSuspiciousUntil[icao] = nowS + suspiciousExcludeWindowS
		s.SuspiciousICAOLastReason = reason
	}
	s.updateSuspiciousCountLocked(nowS)
}

func (s *SyncState) updateSuspiciousCountLocked(nowS float64) {
	count := 0
	for icao, until := range s.icaoSuspiciousUntil {
		if until <= nowS {
			delete(s.icaoSuspiciousUntil, icao)
			continue
		}
		count++
	}
	s.SuspiciousICAOCount = count
}

// residualForPeriodFitLocked expresses accepted bearings against a fixed phase
// ramp. Live residuals still determine acceptance and weight, but their moving
// prediction baseline must not enter the fit. Keep this basis until the history
// is cleared, including across operational lock and reference-epoch changes.
func (s *SyncState) residualForPeriodFitLocked(epochUS, observedDeg float64) float64 {
	if len(s.residualHistory) == 0 {
		s.residualFitEpochUS = epochUS
		s.residualFitPeriodS = s.BasePeriodS
	}
	basePhase := (epochUS - s.residualFitEpochUS) / (s.residualFitPeriodS * 1e6) * 360
	return circularDiff(observedDeg, basePhase)
}

func (s *SyncState) AddRefinementResidualObservation(
	epochUS float64,
	residualDeg float64,
	icao uint32,
	dominant bool,
	nAircraft int,
	refPosAgeS float64,
	referenceICAO uint32,
	authorityBasis string,
) {
	s.RefinementPlottedCount++
	s.RefinementLastObservationUnix = rcclock.UnixSeconds()
	defer s.computeFitInlierRatio()
	nowS := s.RefinementLastObservationUnix
	s.updateSuspiciousCountLocked(nowS)
	if s.BasePeriodS <= 0 {
		s.PeriodRefinementStatus = "missing_df_base_period"
		s.RefinementLastRejectReason = "missing_df_base_period"
		s.FitRejectedObservations++
		s.FitObservationsRejectedSinceReset++
		s.LastFitObservationRejectReason = "missing_df_base_period"
		s.ObservationDropCountsByReason["missing_df_base_period"] = s.ObservationDropCountsByReason["missing_df_base_period"] + 1
		return
	}
	if !dominant {
		s.RefinementRejectedCount++
		s.FitRejectedObservations++
		s.RefinementLastRejectReason = "no_dominant_family"
		s.HoldoverReasonCounts["no_dominant_family"] = s.HoldoverReasonCounts["no_dominant_family"] + 1
		s.markICAORejectLocked(icao, nowS, "no_dominant_family")
		s.FitObservationsRejectedSinceReset++
		s.LastFitObservationRejectReason = "no_dominant_family"
		s.ObservationDropCountsByReason["no_dominant_family"] = s.ObservationDropCountsByReason["no_dominant_family"] + 1
		return
	}
	predictedDeg := s.PredictBearing(epochUS)
	invalidPrediction := predictedDeg < 0 || math.IsNaN(predictedDeg) || math.IsInf(predictedDeg, 0) || math.IsInf(s.EffectivePeriodS, 0)
	if epochUS <= 0 || math.IsNaN(epochUS) || math.IsInf(epochUS, 0) || math.IsNaN(residualDeg) || math.IsInf(residualDeg, 0) || invalidPrediction {
		s.RefinementRejectedCount++
		s.FitRejectedObservations++
		s.RefinementLastRejectReason = "invalid_observation"
		s.markICAORejectLocked(icao, nowS, "invalid_observation")
		s.FitObservationsRejectedSinceReset++
		s.LastFitObservationRejectReason = "invalid_observation"
		s.ObservationDropCountsByReason["invalid_observation"] = s.ObservationDropCountsByReason["invalid_observation"] + 1
		return
	}
	if refPosAgeS < 0 || math.IsNaN(refPosAgeS) || math.IsInf(refPosAgeS, 0) {
		s.RefinementRejectedCount++
		s.FitRejectedObservations++
		s.RefinementLastRejectReason = "invalid_ref_position_age"
		s.markICAORejectLocked(icao, nowS, "invalid_ref_position_age")
		s.FitObservationsRejectedSinceReset++
		s.LastFitObservationRejectReason = "invalid_ref_position_age"
		s.ObservationDropCountsByReason["invalid_ref_position_age"] = s.ObservationDropCountsByReason["invalid_ref_position_age"] + 1
		return
	}
	if refPosAgeS > refinementStalePositionMaxS {
		s.RefinementRejectedCount++
		s.FitRejectedObservations++
		s.RefinementLastRejectReason = "stale_ref_position"
		s.markICAORejectLocked(icao, nowS, "stale_ref_position")
		s.FitObservationsRejectedSinceReset++
		s.LastFitObservationRejectReason = "stale_ref_position"
		s.ObservationDropCountsByReason["stale_ref_position"] = s.ObservationDropCountsByReason["stale_ref_position"] + 1
		return
	}
	if syncTraceIIDError == nil && uint8(syncTraceIID) == s.IID && icao != 0 {
		s.recordShadowPhase(epochUS, residualDeg+predictedDeg, icao)
	}
	absResidual := math.Abs(residualDeg)
	if absResidual > residualRejectDeg {
		s.RefinementRejectedCount++
		s.FitRejectedObservations++
		s.RefinementLastRejectReason = "hard_outlier"
		s.markICAORejectLocked(icao, nowS, "hard_outlier")
		s.FitObservationsRejectedSinceReset++
		s.LastFitObservationRejectReason = "hard_outlier"
		s.ObservationDropCountsByReason["hard_outlier"] = s.ObservationDropCountsByReason["hard_outlier"] + 1
		return
	}
	if until, ok := s.icaoSuspiciousUntil[icao]; ok && until > nowS {
		s.RefinementRejectedCount++
		s.FitRejectedObservations++
		s.RefinementLastRejectReason = "suspicious_icao_excluded"
		s.FitObservationsRejectedSinceReset++
		s.LastFitObservationRejectReason = "suspicious_icao_excluded"
		s.ObservationDropCountsByReason["suspicious_icao_excluded"] = s.ObservationDropCountsByReason["suspicious_icao_excluded"] + 1
		return
	}
	soft := absResidual > residualSoftDeg
	weight := 1.0
	if soft {
		weight = residualSoftWeight
	}
	s.RefinementEligibleCount++
	s.FitEligibleObservations++
	// Capture the prediction used by the producer before epoch resets can
	// change operational authority. Reconstruct the accepted observed bearing.
	observedDeg := residualDeg + predictedDeg
	s.maybeResetFitEpochLocked(fitEpochContext{
		epochUS:        epochUS,
		residualBasis:  "observed_minus_predicted",
		referenceICAO:  referenceICAO,
		phaseOffsetDeg: s.PhaseOffsetDeg,
		holdover:       s.Holdover,
		basePeriodS:    s.BasePeriodS,
		authorityBasis: authorityBasis,
	})
	fitResidual := s.residualForPeriodFitLocked(epochUS, observedDeg)
	s.appendResidualObservationLocked(epochUS, fitResidual, icao, dominant, soft, weight, nAircraft, refPosAgeS)
	s.markFitEpochObservationLocked(epochUS, referenceICAO, s.PhaseOffsetDeg, s.BasePeriodS, s.Holdover, authorityBasis)
	s.FitObservationsAddedSinceReset++
	s.LastFitObservationRejectReason = ""
	s.applyBoundedPeriodRefinement()
	s.refreshOperationalPeriodLocked()
	s.RefinementLastRejectReason = ""
}

func (s *SyncState) AddRefinementResidualValue(
	epochUS float64,
	residualDeg float64,
	icao uint32,
	dominant bool,
	nAircraft int,
	refPosAgeS float64,
	referenceICAO uint32,
	authorityBasis string,
) {
	s.AddRefinementResidualObservation(epochUS, residualDeg, icao, dominant, nAircraft, refPosAgeS, referenceICAO, authorityBasis)
}

func (s *SyncState) RecordReferenceChange(newICAO uint32) {
	if newICAO == s.CurrentReferenceICAO {
		return
	}
	s.PreviousReferenceICAO = s.CurrentReferenceICAO
	s.CurrentReferenceICAO = newICAO
	if s.PreviousReferenceICAO != 0 {
		s.ReferenceChangeCount++
	}
	s.ReferenceLastChangeUnix = rcclock.UnixSeconds()
}

func (s *SyncState) applyBoundedPeriodRefinement() {
	if s.BasePeriodS <= 0 {
		s.PeriodDeltaS = 0
		s.CandidateDeltaS = 0
		s.CandidateEffectivePeriodS = 0
		s.ResidualSlopeDegPerS = 0
		s.PeriodRefinementStatus = "missing_df_base_period"
		s.PeriodRejectReason = "missing_df_base_period"
		s.updateHardBoundDiagnosticsLocked(0, "")
		return
	}
	if len(s.residualHistory) < residualFitMinObs {
		s.ResidualSlopeDegPerS = 0
		s.ProposedDeltaS = 0
		s.AppliedDeltaS = 0
		s.PeriodRefinementStatus = "insufficient_history"
		s.PeriodRejectReason = ""
		s.LastHardBound = false
		s.HardBoundReason = ""
		s.updateCandidateStabilityLocked(0)
		s.reconcileRefinedStateMachineLocked()
		s.refreshOperationalPeriodLocked()
		return
	}
	if s.FitSpanS < residualFitMinSpanS {
		s.ResidualSlopeDegPerS = 0
		s.ProposedDeltaS = 0
		s.AppliedDeltaS = 0
		s.PeriodRefinementStatus = "insufficient_span"
		s.PeriodRejectReason = ""
		s.LastHardBound = false
		s.HardBoundReason = ""
		s.updateCandidateStabilityLocked(0)
		s.reconcileRefinedStateMachineLocked()
		s.refreshOperationalPeriodLocked()
		return
	}
	if s.FitICAOCount < residualFitMinICAOs {
		s.ResidualSlopeDegPerS = 0
		s.ProposedDeltaS = 0
		s.AppliedDeltaS = 0
		s.PeriodRefinementStatus = "insufficient_icaos"
		s.PeriodRejectReason = ""
		s.LastHardBound = false
		s.HardBoundReason = ""
		s.updateCandidateStabilityLocked(0)
		s.reconcileRefinedStateMachineLocked()
		s.refreshOperationalPeriodLocked()
		return
	}

	slope, ok, reason := s.fitResidualSlopeDegPerSLocked()
	if !ok {
		s.CandidateDeltaS *= refinementDecayOnReject
		s.PeriodDeltaS = s.CandidateDeltaS
		s.ResidualSlopeDegPerS = 0
		s.PeriodRefinementStatus = "fit_invalid_decay"
		s.PeriodRejectReason = reason
		s.updateCandidateStabilityLocked(0)
		s.reconcileRefinedStateMachineLocked()
		s.refreshOperationalPeriodLocked()
		return
	}
	s.ResidualSlopeDegPerS = slope
	s.updateSlopeDiagnosticsLocked(slope)

	// The fit measures angular rate relative to its fixed period, not the
	// current operational prediction. Convert that rate to a total correction
	// relative to today's base (which may have changed slightly within an epoch).
	fitPeriod := s.residualFitPeriodS
	if fitPeriod <= 0 {
		fitPeriod = s.BasePeriodS
	}
	rate := 360/fitPeriod + slope
	if rate <= 0 || math.IsNaN(rate) || math.IsInf(rate, 0) || math.IsInf(360/rate, 0) {
		s.CandidateDeltaS *= refinementDecayOnReject
		s.PeriodDeltaS = s.CandidateDeltaS
		s.ProposedDeltaS = 0
		s.RequestedDeltaS = 0
		s.AppliedDeltaS = 0
		s.PeriodRefinementStatus = "fit_invalid_decay"
		s.PeriodRejectReason = "invalid_fitted_angular_rate"
		s.updateCandidateStabilityLocked(0)
		s.reconcileRefinedStateMachineLocked()
		s.refreshOperationalPeriodLocked()
		return
	}
	proposedDelta := 360/rate - s.BasePeriodS
	s.ProposedDeltaS = proposedDelta
	s.RequestedDeltaS = proposedDelta
	s.LastSlewLimited = false
	s.LastHardBound = false
	s.HardBoundReason = ""
	absBound := s.BasePeriodS * refinementAbsBoundFraction
	s.HardBoundLimitS = absBound
	s.HardBoundLimitPPM = refinementAbsBoundFraction * 1e6
	if math.Abs(proposedDelta) > absBound {
		s.CandidateDeltaS *= refinementDecayOnReject
		s.PeriodDeltaS = s.CandidateDeltaS
		s.PeriodRefinementStatus = "proposed_out_of_bounds_decay"
		s.PeriodRejectReason = "refinement_out_of_bounds"
		s.LastHardBound = true
		s.AppliedDeltaS = 0
		s.HardBoundReason = "requested_delta_exceeds_hard_bound"
		s.ConsecutiveHardBoundRejects++
		s.LastRejectedDeltaS = proposedDelta
		s.LastRejectedDeltaReason = "requested_delta_exceeds_hard_bound"
		s.LastRejectedDeltaEpochID = s.FitEpochID
		if s.BasePeriodS > 0 {
			s.LastRejectedDeltaPPM = proposedDelta / s.BasePeriodS * 1e6
		} else {
			s.LastRejectedDeltaPPM = 0
		}
		s.updateHardBoundDiagnosticsLocked(absBound, s.HardBoundReason)
		s.ProposedDeltaS = 0
		s.RequestedDeltaS = 0
		s.RequestedDeltaPPM = 0
		s.updateCandidateStabilityLocked(0)
		s.reconcileRefinedStateMachineLocked()
		s.refreshOperationalPeriodLocked()
		if s.Holdover {
			s.HoldoverReasonCounts["hard_bound_reject"] = s.HoldoverReasonCounts["hard_bound_reject"] + 1
		}
		if s.ConsecutiveHardBoundRejects >= hardBoundHistoryResetThreshold {
			s.rotateFitEpochLocked("repeated_hard_bound_reject", fitEpochContext{
				epochUS:        s.CandidateEpochUS,
				residualBasis:  "observed_minus_predicted",
				referenceICAO:  s.LastUpdateEpochRefICAO,
				phaseOffsetDeg: s.PhaseOffsetDeg,
				holdover:       s.Holdover,
				basePeriodS:    s.BasePeriodS,
				authorityBasis: "go_refiner_active",
			})
		}
		return
	}

	slew := s.BasePeriodS * refinementSlewFractionPerStep
	target := clamp(proposedDelta, -absBound, absBound)
	step := target - s.CandidateDeltaS
	rawStep := step
	step = clamp(step, -slew, slew)
	if math.Abs(rawStep-step) > 1e-12 {
		s.LastSlewLimited = true
	}
	s.CandidateDeltaS = clamp(s.CandidateDeltaS+step, -absBound, absBound)
	s.PeriodDeltaS = s.CandidateDeltaS
	s.AppliedDeltaS = step
	if math.Abs(s.CandidateDeltaS) < 1e-12 {
		s.CandidateDeltaS = 0
		s.PeriodDeltaS = 0
	}
	s.ConsecutiveHardBoundRejects = 0
	if !s.Holdover && (s.RefinedState == RefinedStateBaseOnly || s.RefinedState == RefinedStateCandidateRefining) {
		s.setRefinedState(RefinedStateCandidateRefining, "candidate_delta_updated")
	}
	s.PeriodRejectReason = ""
	switch {
	case s.CandidateDeltaS == 0:
		s.PeriodRefinementStatus = "base_only"
	case step != 0:
		s.PeriodRefinementStatus = "applied_slew_limited"
	default:
		s.PeriodRefinementStatus = "held"
	}
	s.updateCandidateStabilityLocked(step)
	s.reconcileRefinedStateMachineLocked()
	s.refreshOperationalPeriodLocked()
	s.updateHardBoundDiagnosticsLocked(absBound, "")
}

func (s *SyncState) updateSlopeDiagnosticsLocked(slope float64) {
	s.ResidualSlopeEMADegPerS = (1.0-slopeEMAAlpha)*s.ResidualSlopeEMADegPerS + slopeEMAAlpha*slope
	if len(s.slopeHistory) < slopeStdWindow {
		s.slopeHistory = append(s.slopeHistory, slope)
	} else {
		copy(s.slopeHistory, s.slopeHistory[1:])
		s.slopeHistory[len(s.slopeHistory)-1] = slope
	}
	if len(s.slopeHistory) == 0 {
		s.ResidualSlopeStdDegPerS = 0
		return
	}
	var mean float64
	for _, v := range s.slopeHistory {
		mean += v
	}
	mean /= float64(len(s.slopeHistory))
	var ss float64
	for _, v := range s.slopeHistory {
		d := v - mean
		ss += d * d
	}
	s.ResidualSlopeStdDegPerS = math.Sqrt(ss / float64(len(s.slopeHistory)))
}

func fitResidualSlopeDegPerS(obs []residualObservation) (float64, bool, string) {
	if len(obs) < residualFitMinObs {
		return 0, false, "insufficient_history"
	}
	ordered := append([]residualObservation(nil), obs...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].EpochUS < ordered[j].EpochUS })
	slope, ok, reason, _, _ := fitResidualSlopeDegPerSWithScratch(ordered, nil, nil)
	return slope, ok, reason
}

func (s *SyncState) fitResidualSlopeDegPerSLocked() (float64, bool, string) {
	slope, ok, reason, valid, unwrapped := fitResidualSlopeDegPerSWithScratch(
		s.residualHistory,
		s.fitValidScratch[:0],
		s.fitUnwrappedScratch[:0],
	)
	s.fitValidScratch = valid
	s.fitUnwrappedScratch = unwrapped
	return slope, ok, reason
}

func fitResidualSlopeDegPerSWithScratch(
	obs []residualObservation,
	valid []residualObservation,
	unwrapped []float64,
) (float64, bool, string, []residualObservation, []float64) {
	if len(obs) < residualFitMinObs {
		return 0, false, "insufficient_history", valid, unwrapped
	}

	for _, o := range obs {
		if o.EpochUS <= 0 || math.IsNaN(o.EpochUS) || math.IsInf(o.EpochUS, 0) {
			continue
		}
		if math.IsNaN(o.ResidualDeg) || math.IsInf(o.ResidualDeg, 0) {
			continue
		}
		w := o.Weight
		if w <= 0 || math.IsNaN(w) || math.IsInf(w, 0) {
			continue
		}
		valid = append(valid, o)
	}
	if len(valid) < residualFitMinObs {
		return 0, false, "insufficient_history", valid, unwrapped
	}

	t0US := valid[0].EpochUS
	spanS := (valid[len(valid)-1].EpochUS - t0US) / 1e6
	if spanS < residualFitMinSpanS {
		return 0, false, "insufficient_fit_span", valid, unwrapped
	}

	if cap(unwrapped) < len(valid) {
		unwrapped = make([]float64, len(valid))
	} else {
		unwrapped = unwrapped[:len(valid)]
	}
	unwrapped[0] = valid[0].ResidualDeg
	prev := unwrapped[0]
	for i := 1; i < len(valid); i++ {
		candidate := valid[i].ResidualDeg
		for candidate-prev > 180.0 {
			candidate -= 360.0
		}
		for candidate-prev < -180.0 {
			candidate += 360.0
		}
		unwrapped[i] = candidate
		prev = candidate
	}

	var sumW, sumT, sumY float64
	for i, o := range valid {
		w := o.Weight
		t := (o.EpochUS - t0US) / 1e6
		sumW += w
		sumT += w * t
		sumY += w * unwrapped[i]
	}
	if sumW <= 0 {
		return 0, false, "fit_degenerate", valid, unwrapped
	}
	meanT := sumT / sumW
	meanY := sumY / sumW
	var num, den float64
	for i, o := range valid {
		w := o.Weight
		t := (o.EpochUS - t0US) / 1e6
		dt := t - meanT
		num += w * dt * (unwrapped[i] - meanY)
		den += w * dt * dt
	}
	if den <= 0 || math.IsNaN(den) || math.IsInf(den, 0) {
		return 0, false, "fit_degenerate", valid, unwrapped
	}
	slope := num / den
	if math.IsNaN(slope) || math.IsInf(slope, 0) {
		return 0, false, "fit_invalid", valid, unwrapped
	}
	return slope, true, "", valid, unwrapped
}

// PredictBearing returns the predicted bearing in [0, 360) for an arrival at
// arrivalUS. Returns -1 if no sync state is available.
//
// NOTE: The Go sync state is anchored on a relative phase offset (0.0 until
// the radar position is known).  This is intentional — Go sync provides a
// phase-tracking signal, not an absolute bearing engine.  Do not assume the
// returned value is a geographic bearing unless PhaseOffsetDeg has been
// properly initialised with a geometric reference.
func (s *SyncState) PredictBearing(arrivalUS float64) float64 {
	if s.EffectivePeriodS <= 0 {
		return -1
	}
	periodUS := s.EffectivePeriodS * 1e6
	return wrap360(s.predictBearingAt(arrivalUS, periodUS))
}

func (s *SyncState) predictBearingAt(arrivalUS, periodUS float64) float64 {
	if periodUS <= 0 {
		return s.PhaseOffsetDeg
	}
	return (arrivalUS-s.PhaseEpochUS)/periodUS*360.0 + s.PhaseOffsetDeg
}

// wrap360 wraps an angle to [0, 360). Unlike math.Mod, this is always
// non-negative even for negative inputs.
func wrap360(deg float64) float64 {
	r := math.Mod(deg, 360.0)
	if r < 0 {
		r += 360.0
	}
	return r
}

// circularDiff returns the signed difference b-a, normalised to (-180, 180].
func circularDiff(b, a float64) float64 {
	d := wrap360(b - a)
	if d > 180.0 {
		d -= 360.0
	}
	return d
}

func clamp(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
