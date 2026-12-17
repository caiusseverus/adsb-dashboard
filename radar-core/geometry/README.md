# Radar geometry: offline comparison only

`geometry` works in WGS84 geodetic degrees, ellipsoidal metres and seconds.
A missing height invalidates the strict calculation; an explicitly supplied
zero is valid. A vertical line has range but no defined horizontal bearing.
Signed azimuth is in turns clockwise from geodetic north, not the initial
surface-geodesic azimuth. Surface distances, search boundaries and UI
projections continue to use their existing conventions.

`sitefit.CompareGeometry` is an opt-in Go API for local refinement on the
same preselected, time-aligned observations in both models. It returns
two diagnostic estimates, never an accepted fit or updated pin. It uses the
existing capped circular medoid loss and simplex tolerances; neither an
apparent error reduction on exact synthetic data nor a small triangle proves
site accuracy. Explicit preselection prevents silently dropping only the
aircraft that are missing height in one comparison. Keep separately counted
missing-height observations in any evaluation denominator.

- Supply one receiver, one receiver epoch, 4–24 distinct aircraft per
  sweep, raw burst times in seconds, one height per aircraft at the burst,
  the radar antenna height to hold constant locally, and a non-degenerate
  local latitude/longitude simplex. Direction +1 means clockwise.
- The legacy comparator uses zero-height WGS84 azimuth and spherical
  surface-arc distances. The shadow uses physical horizontal projection
  and both ECEF slant ranges. Neither estimates turnaround variation,
  atmospheric effects or unmodelled time alignment.
- Aircraft altitude in an existing position message may be barometric,
  cached, or of unknown age. Do not pass those values straight to this
  model. A surveyed antenna ellipsoid height needs no further mast
  correction. Orthometric terrain requires geoid undulation and actual
  phase-centre offset; a missing terrain value is not sea level.
- No live clock, lane gate, period refinement, pin, stored fit or solver
  authority changes here. The shadow string is separate from the active
  fit version. Before live migration, agree a datum/fallback policy,
  supply age and provenance with time-aligned altitude, coordinate split,
  live phase, lane and residual consumers on one basis and version, and
  isolate existing model history. Compare against disjoint held-out
  evidence before switching. Do not mix raw and corrected phase epochs.

From `radar-core`:

    go test ./geometry ./sitefit -count=1
    go test ./sitefit -run '^TestShadow' -v
    go test ./sitefit -run '^$' -bench=GeometryTurnRange -count=3 -cpu=1

The benchmark times a single precomputed bearing and outbound range. It
does not measure the whole fitter or promise a particular target-host gain.

## Reproducing independent synthetic truth

The fixed cases in the tests were produced with external PROJ cartesian and
topocentric operations. To recreate an ENU vector for an aircraft with a
given station, replace the three station arguments below and supply the
aircraft longitude, latitude (degrees) and ellipsoidal height (metres) to
PROJ's cct utility:

    echo '1.6 53 12000 0' | cct -d 12 +proj=pipeline \
      +step +proj=unitconvert +xy_in=deg +xy_out=rad \
      +step +proj=cart +ellps=WGS84 \
      +step +proj=topocentric +ellps=WGS84 +lat_0=52 +lon_0=0 +h_0=200

In this command the first column must be **longitude**; the test point
52°N/0°E to 53°N/1.6°E uses longitude 1.6. Compute the ENU vector twice,
once at the radar and once at the receiver. The truth turn is
`atan2(east, north) / (2*pi)` at the radar, and the delay is the sum of
the two vector norms divided by 299792458. The sweep generator in the
test comments adds that delay to the known rotation phase. No external
library or network is required to run the Go tests.
