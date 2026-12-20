package protocol

// FitEvidence describes a published site solution. The three inclusive
// windows contain burst centroid seconds on SiteFit.Clock, never Unix time.
// Weighted centroids can lie between hardware ticks. Without Clock their
// epoch is unknown and windows cannot be compared across searches.
type FitEvidence struct {
	Version  int         `codec:"v"`
	Stage    string      `codec:"stage"`
	SplitOff bool        `codec:"split_off"`
	Search   *[2]float64 `codec:"search_s,omitempty"`
	Cohort   [2]float64  `codec:"cohort_s"`
	Support  [2]float64  `codec:"support_s"`

	Sweeps         int     `codec:"sweeps"`
	Turns          int     `codec:"turns"`
	Aircraft       int     `codec:"aircraft"`
	Occurrences    int     `codec:"occurrences"`
	ArcDeg         float64 `codec:"arc_deg"`
	MedianArcDeg   float64 `codec:"median_arc_deg"`
	WeakUSM        float64 `codec:"weak_us_m"`
	StrongUSM      float64 `codec:"strong_us_m"`
	WeakBearingDeg float64 `codec:"weak_bearing_deg"`

	Direction       int     `codec:"direction"`
	Far             bool    `codec:"far"`
	AtBound         bool    `codec:"at_bound"`
	TimingShare     float64 `codec:"timing_share"`
	FirstLossS      float64 `codec:"first_loss_s"`
	SecondLossS     float64 `codec:"second_loss_s"`
	MedianResidualS float64 `codec:"median_residual_s"`
	P90ResidualS    float64 `codec:"p90_residual_s"`
	CappedFraction  float64 `codec:"capped_fraction"`
}
