package fm

import "math"

// projection is an azimuthal equidistant plane in km: distance and bearing from
// its centre are the great-circle values.
type projection struct{ lat, lon float64 }

func newProjection(lat, lon float64) projection { return projection{lat: lat, lon: lon} }

func (p projection) toXY(lat, lon float64) (float64, float64) {
	h := sq(math.Sin(rad(lat-p.lat)/2)) + math.Cos(rad(p.lat))*math.Cos(rad(lat))*sq(math.Sin(rad(lon-p.lon)/2))
	distKM := 2 * rEarthM / 1000 * math.Asin(math.Min(1, math.Sqrt(h)))
	bearing := rad(bearingDeg(p.lat, p.lon, lat, lon))
	return distKM * math.Sin(bearing), distKM * math.Cos(bearing)
}

func (p projection) fromXY(x, y float64) (float64, float64) {
	return destinationPoint(p.lat, p.lon, math.Atan2(x, y), math.Hypot(x, y)/(rEarthM/1000))
}

// destinationPoint follows a great circle for an angular distance.
func destinationPoint(lat, lon, bearingRad, angle float64) (float64, float64) {
	p1 := rad(lat)
	p2 := math.Asin(math.Sin(p1)*math.Cos(angle) + math.Cos(p1)*math.Sin(angle)*math.Cos(bearingRad))
	dl := math.Atan2(math.Sin(bearingRad)*math.Sin(angle)*math.Cos(p1), math.Cos(angle)-math.Sin(p1)*math.Sin(p2))
	return deg(p2), math.Mod(lon+deg(dl)+540, 360) - 180
}
