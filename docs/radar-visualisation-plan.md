# Radar visualisations implementation plan

Proposed delivery order. Each numbered section is independently testable. Preserve radar selection, solver behaviour, operational thresholds and diagnostic settings. The first release covers sections 1–3.

## 1. Remove the selected code's Radar overview card

- [ ] Keep the page-wide Overview, Codes and Radars sections. In RadarPage.jsx replace the Timing overview link in SelectionBar with Verification, linking directly to Position Verification. Move Actions next to the selected code. Keep one RadarActionsModal, explicitly name its target code and close on code change. Preserve focus return, confirmations and action availability when quiet.
- [ ] Retire OperatorRadarSummary and its grid slot after migrating its information. Put sync usability, age, period, retained status, coherence and phase in the verification header. Identify which radar supplies timing separately from the radar being inspected. Put location source, coordinates and pin versus fit information in an expandable site detail. Always show blockers, stale data and pin warnings inline. Avoid duplicating healthy status text.
- [ ] Order the selected workspace in both DOM and CSS as Verification, Alignment, Sweep diagnosis, advanced diagnostics. Use a side column for verification metrics and stack below on narrow screens. Keep the field square and avoid shrinking it to fit a sidebar.

Acceptance — keyboard navigation and jump links work on desktop and mobile. Select a shared code, isolate one radar and verify Actions still names the code. Switch codes with the dialog open. Test quiet, retained, blocked and missing-site states.

## 2. Establish trustworthy live evidence

- [ ] Capture baseline frame times, arrival-to-paint delay, server load, bytes per second and heap on a busy shared code and a quiet code. Save representative replay fixtures with identifiers removed. Check the live radar-list and history failures before relying on live validation.
- [ ] In RadarTimingPanels and ReceiverCentredRadarField use one receiver-time cutoff including the existing render delay. Snapshot the same visible events for the field, count and legend. Report an intentionally longer summary window explicitly. Separate unavailable inputs, no traffic, stale evidence and valid zero matches. With 80 replies and no list, report 80 unassessed.
- [ ] For each positioned reply retain signed beam error, usable candidate identities and observation time. Distinguish unique matches, multiple candidates within tolerance, no match among usable beams and unassessed. Flag incomplete coverage when only some beams are usable. Keep the 6° default. Display filters and tolerance never change the solver. Hold the attribution at observation time for history, or explicitly label a current-model reprojection.
- [ ] For accuracy percentages use an independently attributable population including misses. Where attribution depends on the same beam test, show descriptive match counts only. Distinguish replies, burst centres, aircraft and rotations. Indicate sampling, buffer truncation and gaps. Clear per-code state on selection or receiver epoch changes.

Acceptance — fixture tests cover boundary angles, north crossing, tied beams, missing receiver, stale sync, delayed packets and reconnect overlap. Counts reconcile at every sampled cutoff.

## 3. Make Position Verification the primary view

- [ ] Keep the existing animated receiver-centred field by default. Add radar isolation, radar-centred mode, zoom, pan, reset and accessible inspection of aircraft, arrival time, predicted and observed bearing, signed error and attribution. Keep off-screen origins geometrically correct.
- [ ] Offer the current three-second trail, one or five rotations of the selected radar, 30 seconds and two minutes. Disable rotation windows without a valid period. Separate raw replay from bounded accumulated bins. Show actual retained duration when the current 60,000-event cap limits history. Pause the view while ingestion continues, allow scrubbing and provide Return to live. Snapshot model and site history for faithful replay.
- [ ] Offer radar identity, signed early/late and absolute error colours with units, symbols and a persistent legend. Show matched and unassessed counts, distinct aircraft, coverage, signed bias, median absolute error, p95 and shares within 1°, 3° and 6° where valid. Use a fixed labelled accuracy window independent of trail length.

Acceptance — replay a known sweep at different refresh rates. Verify identical attribution, stable counts, true origin after zoom and no misleading motion during a stalled feed.

## 4. Stream Alignment evidence

- [ ] Preserve recorded sync-driving burst centres as the default. Retain histogram, shared-code evidence, aircraft focus and diagnostic projections. Clearly distinguish radar attribution from the timing radar against which errors are measured.
- [ ] Draw faint observations, a rolling median and 5th–95th percentile band around a labelled zero line. Use signed circular errors with a consistent branch. Break lines across gaps and model resets. Show actual sample counts and suppress unsupported bands. Keep measured spread distinct from configured limits.
- [ ] Add a linked residual histogram and accepted, excluded and ambiguous support timeline with distinct aircraft counts. Obtain summaries before display downsampling. If only accepted observations are available, label that subset and omit unavailable categories. Add timestamped acquisition, holdover, loss, period, site and reference changes where recorded.
- [ ] Bootstrap with useChartHistory and mergeChartHistoryPayload. Add a selected-code subscription for recorded deltas using existing burst and DF11 cursors, bounded batches, epoch changes and gap recovery. Reuse existing transport if it can carry deltas without delaying sync. Keep HTTP fallback, stop polling while streaming and resnapshot after unrecoverable gaps.

Acceptance — compare streaming and HTTP results over the same fixture including duplicates, gaps, reset and reconnect. Changing chart width must not change statistics. Verify narrow, biased, drifting, widening and bimodal examples.

## 5. Diagnose completed sweeps and compare models

- [ ] Extend SweepResidualPanel and sweepResiduals.js. Plot sweep medians, the existing fitted drift line, sample support and slope uncertainty. Use stable symmetric axes, visible overflow counts and full-range zoom. Describe patterns as possible causes. Keep positive values late and label milliseconds per sweep separately from milliseconds.
- [ ] Add a heatmap with completed sweeps down the page, north through 360° across, and signed median error per cell. Toggle raw and sweep-median-removed errors. Leave missing cells blank, mark low support and expose burst and aircraft counts on focus. Keep the bearing scatter with sector medians and spread. Offer a polar version with the same bins, clockwise from north and a zero ring. Never bridge empty sectors. Show range and directional coverage alongside geometry.
- [ ] Replace the two-second frame poll in normal operation with completed-frame notifications or deltas for the selected code. Deduplicate by epoch and frame identity. Keep bounded HTTP recovery and the diagnostics-off explanation. Avoid enabling expensive diagnostics globally. Cache completed raw observations and recompute derived results when the selected model changes.
- [ ] Keep Freeze model. Compare frozen and current models on identical later bursts with the same exclusions. Retain pin versus fit comparison. Label current-model retrospective fits separately. For predictive comparisons store the model available before each observation and exclude training leakage. Show elapsed time, common sample counts, drift, median absolute error and p95. Invalidate comparisons on clock reset, code change or lost baseline.

Acceptance — inject known offset, drift, sector bias, sparse traffic and missing frames. Check fitted signs and units, heatmap gaps, consistent sector values and equal comparison populations.

## 6. Add longer-term context

- [ ] Place a compact status history beneath verification metrics. Align sync, model use, observation support and freshness with the alignment time axis. Add rotation deviations from a labelled baseline with measured, effective and applied values. Mark gaps and distinguish unavailable from zero.
- [ ] Add pin and fit trails, distance over time and optional geographic background using existing map facilities. Display uncertainty only when supplied by a validated estimator. Keep the default field uncluttered.
- [ ] Audit retained events first. Where necessary add bounded per-radar history for model transitions and fitted positions. Label session-only coverage until durable history exists. Avoid recording full raw traffic for long-term trends.

## Rendering and delivery checks

| Surface | Current source | Proposed behaviour |
| --- | --- | --- |
| Beam, replies and fading | /ws/timing batches about 100 ms, HTTP fallback 1 s | Animate using requestAnimationFrame and receiver time. Draw real replies at their timestamps. Stop projection when stale. |
| Radar models | Radar tracks polled every 10 s, selected sync separately updated roughly every 300 ms on change | Track age per radar. Deliver changed beam parameters by radar identity if lag is significant. Never apply one radar's phase to every radar on a code. |
| Alignment | Five-minute history, incremental HTTP every 1.5 s | Scroll continuously on a monotonic display clock anchored to receiver time. Paint received deltas on the next frame. Update attribution separately when known. |
| Sweep plots | HTTP every 2 s | Append on sweep completion. A partial sweep has no final median. |
| Histograms, metrics and history | Derived or retained | Update on data changes, coalesce text updates to at most 4 Hz and avoid animated transitions between measurements. |

- [ ] Keep high-frequency drawing out of React state. Cache static canvas layers, bound queues, suspend hidden panels and catch up on resume. Respect reduced motion. Do not interpolate observations or conceal a disconnect with continued scrolling.
- [ ] For each phase run frontend npm run test:static and npm run build, relevant backend pytest tests for transport changes, and browser checks at desktop and mobile widths. Verify keyboard access, high DPI, reduced motion and colour-independent labels. Save before and after screenshots.
- [ ] Compare to section 2 baseline on the same replay and machine. Proposed targets at 60 Hz are p95 visible frame interval under 25 ms and p95 received-batch-to-paint under 100 ms. Measure source-to-browser lag separately. Run 30 minutes under load and check bounded memory after retention fills, no extra dropped events, no overlapping fallback requests and no regression in sync delivery. Retain polling fallback until parity is demonstrated.
