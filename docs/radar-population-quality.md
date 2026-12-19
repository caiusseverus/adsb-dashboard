# Civilian Radar Finder: population quality v1 (offline proposal)

Measure each permanent radar's evidence with its exposure and limitations. A
consistent period is not a position check; reliable lock is not small bearing
error; repeated fits can all be wrong. This prototype aggregates synthetic,
already-normalized civilian cooperative ADS-B QA evidence. It does not ingest
receiver feeds, infer radar identity, find a site or aircraft, install a
service, change the dashboard, or grant any model authority.

## Measurement and dashboard contract

| Question | Measure and publish together | Existing evidence and missing inputs |
| --- | --- | --- |
| Was this lane usable? | Scheduled/covered duration, receiver up/down/unknown, current lane status unknown, traffic/geometry eligibility known or unknown, actively locked, holdover, unlocked. Report observed-eligible lock share beside eligible sync-telemetry coverage, and locked+holdover separately. | Go `RadarSync` in `radar-core/protocol/messages.go` sends `ri`, `cg`, `or`, `sp`, `su`, `nu`, `ho`, and model fields. `lanes.go` computes the usability verdict; `backend/main.py` admits known radar/code pairs before `RadarTiming` keeps a sampled, in-memory history. `HEALTH` is worker liveness, not reception. The reducer requires independent primary receiver uptime, expected per-radar intervals and actual state age/coverage; none can be filled with a current status snapshot. |
| How stable is rotation? | For the same receiver/source clock epoch and model/origin revision: median period, median absolute deviation from the median (ms and ppm), p90/p95 absolute deviation, number and elapsed span of distinctly observed samples. Keep lane periods and site-fitter periods separate. | `RadarSync.p` is the current lane estimate, not an individual antenna turn; worker and backend cadence and cached repeat samples are not independent observations. `SiteFit.p` is the accepted fit's candidate period. Do not assume a receiver timestamp from a wall timestamp or group rows in missing/implicit epochs. To measure turn-to-turn variation, estimator jumps or reacquisition after disruptions, add stable turn/transition IDs and explicit epochs. |
| Does performance vary with traffic? | Per-band eligible/observed duration, lock/holdover and held-out comparison coverage with counts. Start with distinct timely, direct-positioned aircraft plausibly observable by that radar in the pre-specified window. Show unknown traffic separately; display angular spread, supported turns/bursts and ambiguity/rejection reasons if measured. | `BURST_FIRED.ln` only includes lanes that were fed, `RADAR_SYNC.g/sd` are attribution/seed counters, and `SEARCH_STATUS.c` refers to a code, potentially several radars. None gives a per-radar opportunity denominator independent of the current lock/gate. An adapter needs pre-gate support, deduplication by aircraft, source/field freshness, coverage and use of traffic measured without the evaluated target. |
| How close to truth are predicted bearings? | Median, p90 and p95 absolute pre-update error, circular signed mean and resultant length, matched opportunities, unavailable/ambiguous/reference-missing counts. Split active vs holdover, origin, source/epoch, validation block, operational regime and, later, holdover age and provenance. | `BurstLane.r` is useful **in-loop diagnostic**: actual-minus-predicted pre-update for the lane, on allocated and sufficiently positioned bursts. `equal_lanes.go` can gate a sole-lane observation before scoring; prior bursts from the same aircraft may have influenced phase/period. `RadarTiming` retains the selected, bounded set, not independent truth. The offline A12 matched sync scorer specifies ungated rows and independent labels; no repository dependency is added here. No trustworthy holdout population follows from the current chart, phase residual EMA, accepted fits or jitter. |
| How well resolved is the site fit? | Per model and analysis cohort: supported opportunities, evaluated/refused/accepted counts and reasons, chronological-half separation and first-vs-second fit evidence, median/p90/p95 radial repeatability around the componentwise median. Separately show independently verified pin distance, own evidence count and pin revision. Future cards can add per-axis extent, date of latest accepted fit and evidence age (not just received time). | `SITE_FIT` carries usable fits only and no permanent ID on the wire; Python `RadarTracks.on_site_fit` associates after validation. Worker family log + `SEARCH_STATUS` include refusals/skips, but code/period or a transient family number alone does not reliably identify rejected per-radar fits. `spread_km` and `fit_offsets_km` are descriptive fit dispersion; models may currently be combined during a history transition. Operator pin placement does not verify surveyed, correct, independent truth. Do not use the active/pinned origin to score itself. |

Receiver/worker restart, host clock step, origin revision, disappearance of an
expected lane, and insufficient traffic are different reasons for changed
coverage. A receiver can be live through a quiet interval, and a ready lane can
have no eligible target. Use independent liveness signals from the input
rather than judging uptime from traffic counts or extrapolating
`HEALTH`. Worker/backend status coalescing and sampled UI timelines must not
be misinterpreted as downtime.

### Exposure and interpretation

The normalized exporter must construct one non-overlapping schedule per
radar/session, with intervals no longer than one minute and split at every
known state or eligibility change, telemetry freshness expiry, discontinuity,
and analysis-policy boundary. Use elapsed session time, not UTC deltas.
Scheduled receiver-outage intervals remain in overall exposure but not in
sync ratios. Windows without confirmed source or expected telemetry remain
unknown; explicit zero qualified aircraft is a separate observation. Missing
intervals between submitted rows are reported as gaps, neither planned missing
telemetry nor known downtime. Leading/trailing omissions cannot be discovered
without a complete schedule. A stale status is missing even if its last value
was locked. The prototype checks each interval's oldest state age represented
as its maximum over the interval; ambiguous boundaries must be split or
marked missing, never interpolated across gaps. If the exporter cannot
corroborate the whole interval, it cannot label that interval fresh.
The default 15 s threshold is **synthetic replay policy**, not a production
expiry or a recommendation.

The exclusive duration waterfall first partitions receiver down/unknown,
then missing sync, then independently assessed ineligible/eligibility unknown,
then unlocked, locked and holdover. Parallel receiver-up eligibility and
fresh lane-status axes ensure that e.g. an independently known ineligible
interval can also have missing sync. An unavailable lane status does not
manufacture ineligibility. In the observed-only lock rate, the denominator is
locked + holdover + unlocked among independently eligible, receiver-up,
freshly observed seconds. Show eligible telemetry coverage
(eligible observed / eligible receiver-up), raw receiver-up support and
both numerators next to it. No denominator returns null. An unqualified 100%
must not rank above 95% observed with much greater coverage. Fleet dashboard
views can show distributions across radars, and, if pooling later, label
seconds-weighted and typical-radar views separately. Shared code/receiver
statistics are not sums of independent measurements.

An eligibility policy must be set before validation and may use supported
direct cooperative ADS-B traffic, angular diversity, reference availability
and corresponding geometry; it must not use the outcome being scored or the
same track's own success to define the denominator. Counts cannot separate
geometry, traffic mix, same-code ambiguity and outages causally. Stratify on
these conditions rather than selecting a traffic threshold from this sample.
Holdover duration by age and time to acquire/reacquire require explicit,
qualified evidence defined below. The reducer does not derive them or
phase-reference changes from sparse windows.

Use A12 convention: signed error = independently measured true bearing minus
pre-update prediction, wrapped to (-180, 180] degrees. Use a fixed, frozen
civilian origin/reference and the same validated source/epoch and event
measurement time. Held-out cohorts must be disjoint by aircraft and time,
including updates to phase, period, attribution and upstream evidence choices;
the candidate must not use the target truth to choose a lane, and an
out-of-gate comparison may not be dropped. Independent positioning/attribution
and time alignment are required. Include every preregistered opportunity
once per radar/session, even if no truth, ambiguous or no prediction. Provide
matched comparisons only on explicitly verified holdout rows; the input
manifest producer **must** verify the actual exclusion provenance and
eligibility. The aggregate reducer cannot audit that from a boolean or
discover omitted opportunities. Circular mean without resultant length or
an independent holdout cannot justify calibration. Nearest-rank p90 and p95 are
descriptive and can be driven by one sample; block validation across
encounters and coverage conditions before fitting uncertainty or comparing
algorithms. Fit repeatability and model loss are not calibrated error
intervals. Compare pins only if genuinely independent, valid at the
observation time and the same physical civilian reference; report mismatch
by immutable pin version even if that pin later changes.

### Time and identity

Join by backend permanent radar identity and a receiver-session namespace.
II/SI, later lane routing guesses and provisional IDs are context, not stable
entities. Use an opaque `clock_source` plus receiver clock epoch for timed
series and a frozen `series_revision` (origin generation and, if relevant,
model/config version combined). Receiver session identifies one monotonic
analysis timeline with one stable cohort/policy, not simply an app name.
Shut down a series or create a distinct session when its evidence scope is not
comparable. Browser history cursor generations are also not physical receiver
source/epoch. Never bridge gaps or steps by subtracting unrelated clocks.
A joining adapter must document exact clock/epoch and revision derivation; a
scope key labels evidence but does not establish same physical site.

Keep three fit timestamps/intervals distinct:

- **Observation**: earliest/latest selected source measurements and their
  declared native or weaker wall time basis, or just a known coherent cohort
  span. A fit can describe substantially older data. Do not mix measurements
  of different epochs or use host receipt as a substitute for unavailable
  native timestamps.
- **Ready**: the end of the actual workflow for that result (including strict
  retry or phase refit) on the worker's process elapsed timeline. A queue time
  or an earlier intermediate fit time is not readiness.
- **Published/received**: when the worker result was committed and when the
  downstream peer actually received/accepted it; coalescing/reconnect can
  change this. Associate readiness and publication durations only where a
  common elapsed timeline is established; if not, leave the duration missing.

At this baseline the worker takes `familyRecord.At` after the first fit
and before phase splitting/refits, and copies it into `SiteFit.At`. It is a
worker wall stamp for the analysis/report, neither the observation time nor
proof of final publication or arrival. `SearchStatus.LastAt` names a
code-level search. Do not call time since either value a freshness watermark.
The prototype allows an explicitly derived `cohort_span_s` and optional
same-clock `ready_s` and `published_s`. A normalizer/production adapter
would need explicit source measurement bounds, separate readiness/publication
metadata, and backend receive sequence/age. `period.at_s` is a distinct
session-local observation index in elapsed seconds on the declared normalized
series grid; it must not be synthesized from `SiteFit.At` when that worker
wall stamp is the only evidence. This protocol does not reconstruct clock
offsets or event positions.

## Running and data contract

From the repository root:

```sh
python3 tools/radar_quality_offline.py backend/tests/fixtures/radar_quality_offline_synthetic.jsonl
python3 -m pytest -q backend/tests/test_radar_quality_offline.py
```

The CLI accepts a local file or stdin (`-`), optionally
`--max-sync-age-s SECONDS`, uses only the Python standard library and writes
one summary to stdout. Input v1 uses UTF-8 JSON Lines (one row per line,
at most 100,000 records and 16 KiB per line). Limit one report to 256 radar/session pairs
and 1,024 period, bearing, fit, pin-revision and optional diagnostic series combined; these bound the result layout,
including adversarially sparse groups. Split independent reports rather than
coalescing keys. Empty input has no radars and no estimates. Use only synthetic or authorized, anonymized civilian offline
records: no raw receivers, raw positions, aircraft identifiers, absolute
coordinates, addresses or credentials. IDs are opaque strings of up to 64
characters, not personal/call sign labels. The parser rejects schemas and
fields it does not know, obvious conflicting rows, and duplicate evidence
identities; it does not guarantee privacy if sensitive material is put in a
label. It reads the bounded dataset in memory for exact medians. No output is
written for an invalid dataset.

Every row supplies `schema:1`, `kind`, `radar_id` and `receiver_session`.
See the checked-in synthetic fixture for all variants. Omit optional fields
when unknown; `null` in the summary means no denominator or inadequate
support, not zero.

| kind | Required kind-specific fields | Optional |
| --- | --- | --- |
| `window` | `start_s`, `duration_s` (0.001–60 s), `receiver` (up/down/unknown), `eligibility` (eligible/ineligible/unknown) | `sync` (locked/holdover/unlocked) and `sync_max_age_s` together; `positioned_aircraft` (nonnegative distinct count). Down/unknown receiver rows require unknown eligibility and carry neither status nor counts. Optional holdover_start_age_s on holdover rows only. |
| `period` | `clock_source`, `clock_epoch`, `series_revision`, `at_s`, `period_s`, `period_kind` (lane/site_fit) | Optional validation_block. Inputs should be collected on a stable sampling/evidence policy per series; repeated copies do not count as new samples. |
| `bearing` | `clock_source`, `clock_epoch`, `series_revision`, `opportunity_id`, `outcome` (compared/no_prediction/no_truth/ambiguous), `holdout_verified` (boolean, independent audit) | `lane_mode` (locked/holdover) and `signed_error_deg` required only for compared rows and forbidden otherwise; optional `positioned_aircraft`, `validation_block` and (compared holdover only) `holdover_age_s`. Use no_prediction only if independent truth was actually eligible; no_truth and ambiguous stay explicit. |
| `fit` | `attempt_id`, `model`, `outcome` (accepted/refused/not_evaluated) | Reason token; `loss_ms`, `halves_m`, `cohort_span_s`, `ready_s`, `published_s`. Accepted only: paired `fit_east_m`, `fit_north_m` offsets in one fixed synthetic/normalized plane for the radar, plus an optional complete `pin_id`, `pin_kind` (verified_independent/unverified/fit_derived), `pin_distance_m` tuple. No unverified/fit-derived distance enters pin accuracy. Optional `fit_revision`, `validation_block` and `pin_revision`. To use offsets in repeatability, provide both `offset_frame_id` and `offset_revision`. |
| `transition` | `clock_source`, `clock_epoch`, `series_revision`, `validation_block`, `attempt_id`, `transition` (acquisition/reacquisition), `outcome` (locked/right_censored/unknown), `start_s` | Require `end_s` for locked/right_censored; forbid for unknown. |
| `lock_check` | `clock_source`, `clock_epoch`, `series_revision`, `validation_block`, `episode_id`, `outcome` (correct/false/unknown) | None. Each row represents one externally checked episode or explicit unknown judgement. |
| `restart_monitor` | `validation_block`, `monitor_id`, `resource` (receiver/worker), `start_s`, `duration_s`, `monitoring` (complete/unknown) | Require nonnegative integral `confirmed_restarts` with complete monitoring; forbid for unknown. |

### Evidence extensions and legacy compatibility

- `validation_block` is an opaque preregistered analysis block. Period and
  bearing series are partitioned by block, receiver clock source/epoch and
  origin/model revision. Fit series partition by model, fit revision and
  block. Missing legacy labels have a dedicated null-label cohort, separate
  from explicit labels. The reducer cannot establish actual independence.
- An offset frame identifies the abstract plane's origin, axes, units and
  normalization; its revision identifies the immutable realization. Mixed
  explicit frame IDs or revisions in one fit series, or half-labelled
  frames, are refused. Legacy offsets with neither label remain in attempt,
  loss, half-agreement and raw offset counts, but not radial repeatability.
  `accepted_with_unframed_offsets` makes that exclusion visible. Supply
  both labels only when the underlying frame is known.
- Verified pin mismatch partitions by pin identity and revision. In the
  legacy contract the original pin ID was already expected to be immutable
  and version-specific. A missing revision is labelled null and does not
  merge with any explicit revision. The old per-pin field retains IDs with
  one declared revision in that fit series; for mixed revisions use
  `verified_pin_mismatch_by_revision`. Conflicting verification labels for
  one version are refused. Unverified and fit-derived distances do not
  enter accuracy measures.
- Report p95 with its supporting count (`n`), using nearest rank as for p90.
  These are descriptive, not release thresholds. Period dispersion still
  requires two distinct samples; fit repeatability requires two offsets in
  the same labelled frame.
- Holdover age is elapsed time since the last confirming update under the
  same lane/epoch, not a packet or status age. Only eligible, fresh declared
  holdover windows contribute to age-stratified dwell. A continuous window
  with known start age may straddle bands; only its actual seconds in each
  band count. Held-out error by holdover age uses the verified compared
  subset separately. The 0–<5, 5–<15, 15–<30 and 30+ second bands are
  descriptive; absent age has its own unknown bin.
- Use acquisition start only when observed in independently eligible
  service; use reacquisition after a witnessed loss of lock. End a
  successful attempt at observed lock; right-censor when corroborated
  observation ends without known lock. Use unknown if the end/censor time
  cannot be established. Time-to-lock quantiles describe only successes;
  censored duration and unknown counts are separate.
- A false-lock fraction uses only distinct episodes adjudicated correct or
  false by a separately frozen truth check. Missing or inadequate truth is
  unknown, never a success or failure. Publish the total episode count and
  the judged fraction. Status changes or high residuals do not establish
  false locks by themselves.
- A restart monitor labels one actual resource/revision and fully observed
  nonoverlapping windows on the session elapsed timeline. Rates use only
  complete duration for that monitor. Keep known zero separate from unknown
  intervals or missing monitor rows. Changes in clock epoch, outages and
  telemetry gaps do not by themselves count as confirmed restarts. Do not
  pool receiver or worker rates across radar rows or monitor scopes.

With no optional transition, truth-check or restart rows, the corresponding
series is empty, not a zero-fault claim. These are synthetic/offline
diagnostics only; production collection, fit acceptance, thresholds and
authority are unchanged.

For example, training-a has 45 s of known eligible receiver-up exposure, only
35 s with fresh status. It was locked for 10 of those 35 s (~29%), and locked
or in holdover for 15 (~43%). A 10 s carried stale lock is missing. The
repeated fits are 30 m from their own centre, yet the independent pin mismatch
has median 340 m. These are invented values that exercise the denominator and
accuracy/repeatability distinction, not estimates of field performance.

## Next engineering and validation gates

1. Add an offline collector that proves independent receiver exposure and lane
   identity/revision, pre-gate traffic eligibility, evidence age and loss
   accounting; compare telemetry intervals against source replay. Use explicit
   sampling, bounded per-radar periodic summaries, and preserve unknowns even
   after process restart. Store only aggregated counts/quantiles under a
   reviewed retention policy; do not persist individual targets for this panel.
2. Show a population table with per-radar coverage, active/holdover/unlocked
   breakdown, period stability, fit dispersion/independent pin discrepancy and
   live vs historical evidence age. Drill down by recent period and traffic
   band, distinguish sparse and unknown rows; never treat blank as good/bad.
   Use named identity plus declared window/model/revision to join views.
3. Before any future civilian cooperative estimation experiment, demonstrate
   position-independent attribution, eligible current origin/source epoch,
   adequately fresh and validated lane state, independent leaveout bearing
   distribution with coverage in the operating regime and calibration versus
   withheld evidence. Physical site equivalence is separate from radar_id:
   multiple lanes from one physical perspective are not independent.
   Prefer explicit gate reasons and calibrated error weights conditional on
   age/geometry rather than a single persistent “radar score.” No automatic
   adoption, tuning, route selection or operating threshold is proposed here.
   There is no deployment or live/test-feed validation in this prototype.
