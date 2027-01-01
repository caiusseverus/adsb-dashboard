# Receiver

Use the Receiver tab to compare local reception across time, check for processing losses and see where aircraft are being picked up. The header shows the age of the last local frame separately from the dashboard's WebSocket status.

## Read the raster

One row covers one UTC day, newest first. Time runs left to right from 00:00 to 24:00. The initial view shows 90 days of messages per second averaged over one-minute intervals. Each source cell covers a whole interval. Drag horizontally to see individual minutes when the screen is narrower than 1,440 pixels. Select a row for a daily trace. Arrow keys move the cursor, Enter selects a day and Escape resets zoom.

- **Absolute** keeps the same limits for the selected metric across periods. Use the two number inputs to change them. Values beyond the limits take the end colours.
- **Auto** uses the minimum and maximum across the loaded period.
- **Deviation** subtracts the median for the same interval on the prior days in the selected history, excluding today and missing samples. Blue indicates a decrease and amber an increase. Changes in proportions are in percentage points. A historical row can contribute to its own reference.
- **Log** increases the visibility of small differences near the lower limit, or around zero in deviation mode.
- Grey indicates unavailable data, including a missing reference in deviation mode. Future intervals have a separate background. A measured zero remains a valid sample.

The browser keeps the six most recent combinations of metric, bucket and history length in memory until page reload. Each view loads once while cached. Every minute and on returning to a view, the browser requests changes since the last saved minute. Noise floor updates revisit five minutes for late hardware readings. The canvas normally repaints just the affected interval. A scale change, UTC rollover or correction to a prior day can require a full repaint. Only completed, persisted minutes appear. Larger buckets take the mean of available minute measurements, including mean drops per minute. Short gaps can disappear when aggregated. Use the one-minute view to investigate interruptions. Under **Receiver events**, record a gain, filter or software change at the selected UTC time. The annotations are shared by dashboard users and persist until deleted.

## Compare like with like

The local message rate counts primary Beast input before message validation and excludes frames marked as synthetic MLAT and frames from named network feeds. DF rates count accepted local messages. The message rate per aircraft divides the local input rate by all tracked aircraft, so changes in traffic mix can affect it. The tracked count includes aircraft without positions. Queue drops cover the shared decoder queue.

Older historical rates can include network traffic. The raster marks the start of local records in its explanatory text. It computes separate medians for the two periods. Local minute records are retained for 365 days. Older data and raw coverage use their existing retention settings. Pure readsb JSON mode lacks the separate Beast frame counters.

The summary compares live values against daily means for the same UTC hour on the previous 30 days. With at least four matching dates, it separates weekdays and weekends. The amber indicator shows values outside the P10–P90 band. Traffic changes alone can move a value outside the band. The small traces show recorded minutes in the last hour.

**Availability** counts elapsed UTC minutes with messages. Silent minutes have an observed zero. Unrecorded periods can include application downtime. **Aircraft by position source** counts unique aircraft per day, preferring ADS-B if both sources supplied positions.

**Directional change** compares today's local P95 with the median of prior daily P95 values in 10° sectors and 5 nm range bins. Each comparison requires 20 samples today and 20 on each of at least three prior days. Compare equivalent altitude bands. A shorter range can reflect a different traffic pattern. The density and historical bearing views include MLAT. The daily local maximum excludes MLAT and samples beyond MAX_RANGE_NM when the day is summarised. A single accepted outlier can still affect it.

## Complete data

**How complete is the aircraft data?** on Receiver > Now shows how much of what aircraft say is up to date, by distance. Every 10 seconds the dashboard looks at each airborne aircraft heard in the last 10 seconds and notes how long ago each of its values was heard. The table covers the last ten full minutes.

| Value | Up to date within |
| --- | --- |
| Position, altitude, ground speed, track, vertical rate | 15 s |
| Heading, airspeed, selected altitude | 30 s |
| Callsign, squawk | 60 s |

An aircraft is **complete** when its position, altitude, ground speed and track are all up to date. Only aircraft that send ADS-B count for this, including those whose position is missing at that moment. The others are shown on their own, since they never give a position and the rest depends on what the radars ask them.

- The position has to be the aircraft's own. MLAT positions do not count. Speed and track can also come from replies to radars, or from MLAT results.
- An aircraft without a position of its own in the last minute has no known distance. It counts under **All** only.
- Distant aircraft are heard less well. More distant traffic lowers the overall figure without any change in the receiver, so compare the same distance.
- With readsb as the only source, just the position is measured: readsb does not say when it heard the rest. In hybrid mode, only values from the Beast input count.

Receiver > History has the same figure under **Performance over time**, as **Complete data**. The counts by distance are kept for 30 days, the overall figure for 365 days, for the usual range on Receiver > Now.

## Positions received

An aircraft in the air sends its position about twice a second, whether or not the frequency is free. **Positions received by traffic**, on Receiver > Now beside the table above, shows how much of that reaches you with few and with many aircraft in the air, by distance. Receiver > History shows the same share over time, under **Performance over time**, **Complete data**.

The dashboard does not count every message for this. Every 10 seconds it looks at how many aircraft sent a position that arrived in the last 0.4 seconds, by the receiver's own clock. On recordings this came within about 3 percentage points of a real count.

- With more aircraft, more is lost. The likely reason is that messages overlap, but interference and the receiver's own limits can add to it, and day and night differ in more than traffic.
- Completeness can stay near 100 % while many positions are lost: one every 15 seconds is enough for it.
- To judge a change to the antenna, gain or filter, compare the same distance and the same traffic before and after.
- An aircraft that sends fewer than two positions a second looks as if some were lost.
- It needs Beast input as the only source of positions. In readsb and hybrid modes, positions come from readsb's file and this is not measured.
- The records are kept for 30 days. A new installation needs about a day, with a quiet night and a busy period, to show the difference.

## Signal warnings

A warning appears under the summary when something is clearly wrong. Nothing is shown otherwise.

| Warning | Shown when |
|---|---|
| Signal levels look wrong | at least half of the messages have the same level, for 10 minutes |
| Signal levels are missing | at least 10% of messages have no level, for 10 minutes |
| Signals too strong | over 15% of messages in an hour are above −3 dBFS |
| Signal weaker than usual | 4 dB or more below usual, for 3 hours |
| Fewer messages than usual | 25% or more below usual for each aircraft, for 3 hours |
| Range shorter than usual | 15% or more below usual, for 3 hours |

Usual is the same time of day over the last 14 days, and needs at least 3 days. Messages and range are compared only at times when there are usually 50 or more aircraft.

- After a change to your receiver, add a note. The comparison then starts again, and needs 3 days before the last three warnings can appear.
- A receiver that sets its own gain can hide a loss of signal. Then only the last two react, and only to large losses.
- A slow decline over weeks is not noticed, as the usual declines with it.
- With readsb as the only source, there are no warnings: it does not pass on single messages.

## Hardware statistics

In Beast mode, turn on **Read receiver figures from readsb** in Settings, under More settings, and check that the paths there can be read on the computer that runs the dashboard. With Docker, add the folders to `docker-compose.yml` as read-only volumes.

The reader uses stats.json in READSB_JSON_DIR and the optional Airspy statistics file. Polling defaults to enabled in readsb and hybrid modes. Missing values display as dashes. The local signal percentiles use nonzero Beast amplitudes from accepted primary frames. The historical signal distribution in Detailed diagnostics covers aircraft with recorded positions and therefore samples a different population.

## Before and after a change

**Before and after a change**, on Receiver > History, shows whether a new gain, filter or antenna helped. Choose one of your notes (Receiver > Now, **Your notes**) or another time, and 1, 3, 7 or 14 days on each side.

With **Any two periods** you compare two set-ups directly, whatever you changed in between. The times between your notes are listed, and you can enter other dates. The two may not overlap.

Traffic alone changes reception by more than most changes to a receiver do. So each group of 20 aircraft and each distance is compared with the same group on the other side, and counts equally on both. What only one side has is left out.

- The main answer is the share of ADS-B positions received. On recordings of ordinary days from one station it differed by up to 5 percentage points at the same traffic, so a smaller difference is called not clear.
- Complete data, range, signal, noise, rejected messages and messages per aircraft are shown at the same traffic too, without an answer. They are compared even where positions received were not recorded yet. Messages per aircraft also depends on how often radars ask.
- Weather, interference or another change at the same time can also cause a difference.
- The 10 minutes on either side of the change are left out. Around one change, a period stops at your next note.
- Both sides need at least an hour with a similar number of aircraft. Records go back 30 days. Positions received needs Beast input as the only source of positions.
