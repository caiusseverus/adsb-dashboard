# Events

The Events page shows emergency squawks, received ACAS resolution advisories and possible GPS interference. All times on the page are UTC. The page refreshes every 15 seconds while visible. Active squawks and advisories stay visible above the historical filters. Select a summary card to filter one table or an activity bar to restrict both. Search, sort and CSV export operate on the entire matching history across pages.

## Interpreting the records

The first accepted observation creates a pending record. The Candidates filter shows pending and unconfirmed records separately from the main totals. Historical records from before lifecycle tracking are marked Legacy. Their original IDs and times are preserved and they count towards totals. The migration cannot recover discarded messages or verify past decodes.

| Observation | Confirmation rule |
| --- | --- |
| Beast emergency squawk | Two or more fresh reports of 7500, 7600 or 7700 spanning at least two seconds. The sources are DF5, DF21 and ADS-B TC28 subtype 1. |
| readsb JSON emergency squawk | A change in the reported code or emergency state with a matching explicit emergency status in a recent snapshot. A code alone remains a candidate. |
| ACAS | Two matching reports within 12 seconds. Sources include DF16, Comm-B BDS 3,0, ADS-B TC28 subtype 2 and timestamped readsb ACAS payloads when available. |

In hybrid mode, Beast supplies event observations. A JSON feed may omit advisory bytes or per-report timestamps. Repeated snapshots cannot establish that the same squawk was transmitted again. In readsb-only mode this can cause a continuing code to appear as signal lost.

A different squawk closes an emergency. Its duration ends at the last observation of that code. An ACAS termination closes an encounter. Advisory changes within an active encounter appear as stages. The table classifies an encounter by its latest advisory. A new, distinct reported threat starts a separate record. If an active record has no fresh reports for over 60 seconds it becomes signal lost. This does not establish that the emergency ended or a conflict resolved.

## Possible GPS interference

ADS-B position messages say how sure an aircraft is of its place. Once a minute the dashboard looks for aircraft that were sure for at least three minutes and then either say they are unsure (not known within about 0.2 nm), or stop sending a position for two minutes while their other ADS-B messages are still well heard. Aircraft that were never sure while heard are left out, as are aircraft on the ground.

One such aircraft is taken as a fault of its own and is not shown. When three or more lose their GPS within 5 minutes and 60 nm of each other, the page shows an event, and others nearby join it while it is on or within five minutes of its losses. The page lists every event that was on at some time in the chosen period. The place given is the average of where they were last sure. An event stays active until every aircraft in it has recovered, landed or not been heard for five minutes.

After a restart of the dashboard it takes three minutes before a new loss can be noticed.

An event suggests interference but does not prove it. These limits have been tested on recordings without any interference and on made-up events, not yet on a real one. False positions sent by spoofing are not detected if the aircraft still says it is sure. This needs the raw Beast stream (INGEST_MODE=beast).

## Diagnostics and storage

Expand Diagnostics to see input timestamps, decoder counters since startup, queued event writes and database errors. Recorder status describes the writer task. Input freshness and reception coverage are separate. A quiet receiver may never capture both aircraft in an encounter.

The writer checks for changes every two seconds and retries failed writes by event key. Notifications are attempted after confirmation has been saved. Clean shutdown drains pending changes and startup restores open records. An abrupt process failure can lose updates still in memory. Notification delivery is best effort.

The recorder saves available rolling position samples from two minutes before first observation through two minutes after the last observation. The local plot is north up and centred on the first available fix. Replay shows sampled data and is limited by receiver coverage and sampling frequency. Older records can use minute-level coverage samples while available.

Set EVENT_RETENTION_DAYS to a positive number of days to change event and track retention. The default is 365 days. The page and list APIs expose up to the latest 365 days. The database schema is upgraded automatically when the updated backend starts.

## Endpoints

- GET `/api/gps/events` accepts days, or start and end, and returns the possible GPS interference with the aircraft affected.
- GET `/api/events/health` returns writer and reception diagnostics.
- GET `/api/events/summary?days=30` returns confirmed and legacy counts.
- GET `/api/squawks/events` and `/api/acas/events` accept days, limit, offset, search and filter. Without a filter the list includes candidates. Use confirmed, active, unconfirmed, a squawk code or an advisory category to narrow the list.
- GET `/api/squawks/context/{id}` and `/api/acas/context/{id}` return the event and available track samples.
