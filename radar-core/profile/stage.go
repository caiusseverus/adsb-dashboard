package profile

// StageProfile is one timing aggregate.
type StageProfile struct {
	Count   uint64  `codec:"count" json:"count"`
	TotalMS float64 `codec:"total_ms" json:"total_ms"`
	MaxMS   float64 `codec:"max_ms" json:"max_ms"`
	MeanMS  float64 `codec:"mean_ms" json:"mean_ms"`
	P50MS   float64 `codec:"p50_ms" json:"p50_ms"`
	P95MS   float64 `codec:"p95_ms" json:"p95_ms"`
	P99MS   float64 `codec:"p99_ms" json:"p99_ms"`
}
