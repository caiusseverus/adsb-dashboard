package fm

import "math"

// BeamOrigin reads the last accepted centroid without rebuilding protocol
// diagnostics or running a solve on the burst path.
func (s *State) BeamOrigin(iid uint8, _ float64) (lat, lon float64, generation uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := s.perIID[iid]
	if st == nil {
		return 0, 0, 0
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	site := st.establishedSite
	if !site.Available {
		return 0, 0, 0
	}
	lat, lon = site.Lat, site.Lon
	if math.IsNaN(lat) || math.IsNaN(lon) || math.Abs(lat) > 90 || math.Abs(lon) > 180 {
		return 0, 0, 0
	}
	return lat, lon, st.configEpoch
}

// RestoreSite seeds a verified site when the worker has no established one.
// A reconnect can resend persisted data while the worker is still running.
func (s *State) RestoreSite(iid uint8, lat, lon, cepM, verifiedAt float64, inliers int) bool {
	if !finiteSiteValidationNumber(lat) || math.Abs(lat) > 90 ||
		!finiteSiteValidationNumber(lon) || math.Abs(lon) > 180 ||
		!finiteSiteValidationNumber(cepM) || cepM < 0 ||
		!finiteSiteValidationNumber(verifiedAt) || verifiedAt <= 0 || inliers < 0 {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.perIID[iid]
	if st == nil {
		epoch := s.configEpoch
		if s.iidEpochs[iid] > epoch {
			epoch = s.iidEpochs[iid]
		}
		st = &iidState{stats: newStats(), configEpoch: epoch}
		s.perIID[iid] = st
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.establishedSite.Available {
		return false
	}
	st.establishedSite = centroidResult{Available: true, Lat: lat, Lon: lon, SigmaCombinedM: cepM, NInliers: inliers}
	st.establishedSiteAt = verifiedAt
	if st.solveEpoch == 0 {
		st.solveEpoch = 1
	}
	return true
}
