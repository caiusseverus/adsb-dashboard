import { useEachMinute } from './useEachMinute'

// One radar's own history, for its detail panel.
export function useRadarHistory(radarId) {
  const { data, failed } = useEachMinute(`/api/radar/events?radar=${radarId}&limit=50`)
  return { events: data?.events ?? null, failed }
}
