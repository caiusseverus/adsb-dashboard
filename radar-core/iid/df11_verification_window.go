package iid

import "math"

type df11VerificationWindow struct {
	items           []df11VerificationObservation
	head            int
	count           int
	perICAO         map[uint32]int
	baseOnTime      int
	candidateOnTime int
	baseSin         float64
	baseCos         float64
	candidateSin    float64
	candidateCos    float64
}

func (w *df11VerificationWindow) ensureStorage() {
	if w.items == nil {
		w.items = make([]df11VerificationObservation, df11VerificationMaxSamples)
		w.perICAO = make(map[uint32]int)
	}
}

func (w *df11VerificationWindow) addAggregates(obs df11VerificationObservation) {
	if math.Abs(obs.BaseResidualDeg) <= df11VerificationOnTimeThresholdDeg {
		w.baseOnTime++
	}
	if math.Abs(obs.CandidateResidualDeg) <= df11VerificationOnTimeThresholdDeg {
		w.candidateOnTime++
	}
	baseRad := obs.BaseResidualDeg * math.Pi / 180.0
	candidateRad := obs.CandidateResidualDeg * math.Pi / 180.0
	w.baseSin += math.Sin(baseRad)
	w.baseCos += math.Cos(baseRad)
	w.candidateSin += math.Sin(candidateRad)
	w.candidateCos += math.Cos(candidateRad)
	w.perICAO[obs.ICAO]++
}

func (w *df11VerificationWindow) removeAggregates(obs df11VerificationObservation) {
	if math.Abs(obs.BaseResidualDeg) <= df11VerificationOnTimeThresholdDeg {
		w.baseOnTime--
	}
	if math.Abs(obs.CandidateResidualDeg) <= df11VerificationOnTimeThresholdDeg {
		w.candidateOnTime--
	}
	baseRad := obs.BaseResidualDeg * math.Pi / 180.0
	candidateRad := obs.CandidateResidualDeg * math.Pi / 180.0
	w.baseSin -= math.Sin(baseRad)
	w.baseCos -= math.Cos(baseRad)
	w.candidateSin -= math.Sin(candidateRad)
	w.candidateCos -= math.Cos(candidateRad)
	if remaining := w.perICAO[obs.ICAO] - 1; remaining > 0 {
		w.perICAO[obs.ICAO] = remaining
	} else {
		delete(w.perICAO, obs.ICAO)
	}
}

func (w *df11VerificationWindow) oldest() (df11VerificationObservation, bool) {
	if w.count == 0 {
		return df11VerificationObservation{}, false
	}
	return w.items[w.head], true
}

func (w *df11VerificationWindow) removeOldest() {
	if w.count == 0 {
		return
	}
	obs := w.items[w.head]
	w.removeAggregates(obs)
	w.items[w.head] = df11VerificationObservation{}
	w.head = (w.head + 1) % len(w.items)
	w.count--
	if w.count == 0 {
		w.head = 0
	}
}

func (w *df11VerificationWindow) expireBefore(cutoffUS float64) {
	for {
		oldest, ok := w.oldest()
		if !ok || oldest.EpochUS >= cutoffUS {
			return
		}
		w.removeOldest()
	}
}

func (w *df11VerificationWindow) append(obs df11VerificationObservation) bool {
	w.ensureStorage()
	if w.count >= len(w.items) || w.perICAO[obs.ICAO] >= df11VerificationMaxSamplesPerICAO {
		return false
	}
	index := (w.head + w.count) % len(w.items)
	w.items[index] = obs
	w.count++
	w.addAggregates(obs)
	return true
}

func (w *df11VerificationWindow) forEach(fn func(df11VerificationObservation)) {
	for i := 0; i < w.count; i++ {
		fn(w.items[(w.head+i)%len(w.items)])
	}
}

func (w *df11VerificationWindow) rebuildAggregates() {
	w.baseOnTime = 0
	w.candidateOnTime = 0
	w.baseSin = 0
	w.baseCos = 0
	w.candidateSin = 0
	w.candidateCos = 0
	clear(w.perICAO)
	w.forEach(w.addAggregates)
}

func circularSpreadFromSumsDeg(sumSin, sumCos float64, count int) float64 {
	if count == 0 {
		return 0
	}
	r := math.Sqrt(sumSin*sumSin+sumCos*sumCos) / float64(count)
	if r <= 0 {
		return 180.0
	}
	if r > 1 {
		r = 1
	}
	return math.Sqrt(-2.0*math.Log(r)) * 180.0 / math.Pi
}
