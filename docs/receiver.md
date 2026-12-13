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

## Hardware statistics

In Beast mode, optional file polling can be enabled independently of position decoding. Set the following in the backend environment, adjusting paths to files accessible to the backend process, then restart the service.

```dotenv
READSB_STATS_ENABLED=true
READSB_JSON_DIR=/run/readsb
AIRSPY_STATS_PATH=/run/airspy_adsb/stats.json
```

The reader uses stats.json in READSB_JSON_DIR and the optional Airspy statistics file. Polling defaults to enabled in readsb and hybrid modes. Missing values display as dashes. The local signal percentiles use nonzero Beast amplitudes from accepted primary frames. The historical signal distribution in Detailed diagnostics covers aircraft with recorded positions and therefore samples a different population.
