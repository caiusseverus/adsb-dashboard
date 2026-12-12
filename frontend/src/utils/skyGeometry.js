// Same spherical Earth as geo.js and the Sky terrain profiles. Ground range
// is an arc length. Project the target into the receiver's local tangent plane.
const EARTH_NM = 3440.065
const FT_TO_M = 0.3048

export function elevDeg(altitudeFt, rangeNm, receiverAltFt = 0) {
  if (!Number.isFinite(altitudeFt) || !Number.isFinite(receiverAltFt)
    || !Number.isFinite(rangeNm) || rangeNm < 0) return null
  if (rangeNm === 0 && altitudeFt === receiverAltFt) return null
  const arc = rangeNm / EARTH_NM
  const radius = EARTH_NM * 1852 + altitudeFt * FT_TO_M
  const up = (altitudeFt - receiverAltFt) * FT_TO_M - 2 * radius * Math.sin(arc / 2) ** 2
  return Math.atan2(up, radius * Math.sin(arc)) * 180 / Math.PI
}
