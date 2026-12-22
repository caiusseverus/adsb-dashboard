# Aircraft localisation: offline validation

This scores recorded candidate decisions against independent synthetic truth
or consented civilian ADS-B. It has no network, receiver, database, worker
control, live UI, estimator, or deployment path. The old Stage 3
localiser has been removed. The checked-in fixture uses hand-constructed candidate
answers; it tests the scoring contract, not candidate accuracy, radar
coverage, or Pi performance.

## Run the scorer

From the repository root (Python 3.10+, standard library only):

```bash
fixture=tools/tests/fixtures/aircraft_localisation_eval
python3 tools/aircraft_localisation_eval.py \
  --manifest "$fixture/manifest.json" \
  --candidate "$fixture/candidate.json" \
  --truth "$fixture/truth.json"
python3 -m unittest discover -s tools/tests -p test_aircraft_localisation_eval.py -v
```

The CLI writes only aggregate JSON to stdout. Invalid inputs report the
input kind and row number to stderr, without coordinates, identifiers, or
input paths; exit status is 2. It does not write, fetch, or upload input
files. Keep recordings and derived candidate/truth files local, access
controlled, and out of Git and web uploads. Do not treat aggregate statistics
on a small private cohort as anonymous. The repository fixture is synthetic.

## Frozen replay contract (schema version 1)

Each experiment fixes its receiver clock generation, warm-up, holdout
targets and dates, time windows, and evaluation opportunities before any
candidate is scored. Use a new local manifest if that cohort actually
changes, and label the result as a different experiment. Use synthetic
or explicitly consented civilian data only. All identifiers below are
replay-local opaque tokens; never use an unredacted ICAO, callsign, receiver
name, or site coordinate as an identifier.

- **manifest:** `schema_version: 1`, `scope: "synthetic" | "consented_civilian"`,
  `clock: {receiver_session, source, epoch}`, `encounters: [{id, start_us,
  end_us}]`, `opportunities: [{id, encounter, at_us}]`. An encounter is an
  independently enrolled target window, not a track selected because it
  yielded an estimate. A per-encounter opportunity time occurs only once,
  including at the boundaries. A preselected episode with no opportunities
  remains in the encounter denominator. Assign times from one positive-rate
  replay timeline anchored to native receiver timestamps, measured in exact
  integer microseconds; the output availability time must be on the same
  replay timeline. Split sessions and epochs into separate runs. Do not
  join by host wall time, replay CPU elapsed, or the latest coordinates.
- **candidate:** `schema_version`, `manifest_sha256` of the exact manifest
  bytes (e.g. `sha256sum manifest.json`), identical `clock`,
  `target_positions: "withheld"`, `candidate_build` (an opaque build token),
  `candidate_config_sha256` (64 lowercase hex digits, from the frozen
  configuration), `rows`. Each row has `opportunity_id`, exact same
  `at_us`, and `status`. A `fix` has `available_us`, `lat`, `lon` of the
  fix at `at_us`, and `physical_sites`, a unique list of two or more physical
  site tokens. `available_us` is when the candidate could first expose
  that fix, within `[at_us, end_us]`. Never replace an early fix with a
  later hindsight result; classify late-only outputs as `expired`.
  A `no_fix` has `reason`: `no_burst`, `no_independent_attribution`,
  `insufficient_sites`, `unsafe_sync`, `degenerate_geometry`, `expired`,
  or `other`. Export a decision for every opportunity where possible.
  Missing rows remain misses and are counted separately as exporter gaps.
  Distinct tokens are checked by the scorer; the exporter must attest that
  co-sited radars/code aliases map to the same token.
- **truth:** `schema_version`, `manifest_sha256`, identical `clock`,
  `source: "independent_synthetic" | "cooperative_adsb"` corresponding to
  the manifest scope, and `rows`. A row has `opportunity_id`, its exact
  `at_us`, and either `status: "position"` with `lat`, `lon`, or
  `status: "unavailable"` and `reason` (`no_exact_sample`,
  `position_unusable`, `clock_mismatch`, or `redacted`). Join on exact
  opportunity time; the scorer never picks a nearest fix or extrapolates.
  A future separate truth exporter may produce an explicitly documented
  bounded same-source/epoch interpolation at the exact evaluation time.
  For sparse samples or turns where a supportable error bound is absent,
  leave the truth unavailable. Cooperative ADS-B is an independent
  comparison reference, not a surveyed aircraft position.

Candidate and truth files are independently produced. A trusted offline
runner must freeze candidate decisions and configuration before revealing
the truth file to the scoring process. The manifest digest and clock detect
join mistakes. Labels for masking, consent, physical-site independence and
truth provenance are supplied by the replay operator, not verified by
this scorer.

## Read the results

Fix rate is against all preselected opportunities; missing candidate rows
do not escape the denominator. Truth-unavailable reasons, including missing
truth rows, do not affect fix rate. Accuracy uses only exact matched
fix/truth pairs; check its sample counts before drawing a conclusion.
Two distinct physical sites are a **tentative** cohort, reported separately
from three or more. Three or more does not itself establish quality.
Per-cohort elapsed to first available fix is relative to the encounter
start. This distribution uses encounters with a fix; the same cohort
reports encounters without a fix **within the window** separately (censored).
A no-truth fix still counts for availability and time to first fix.

Horizontal error is great-circle distance in metres using a mean radius
of 6,371,008.8 m. Signed east and north are the initial-displacement
components at truth, positive when the candidate lies east or north of
truth; axes at an exact pole or an antipodal direction are undefined and
excluded from signed counts only. Signed bias uses medians. The absolute
component and radial distributions give medians, nearest-rank p90 and sample
counts. A missing statistic is null, never zero. No error budget, uncertainty
calibration, IID assignment accuracy, or performance threshold is inferred.
As with the offline radar-sync comparison pilot, coverage and paired accuracy
are separate outcomes. If comparing candidates, use the same frozen inputs
and report coverage for each; a paired accuracy ranking also needs an
explicit common truth-matched intersection, which this CLI does not compute.

## Required data-plane work and leakage tests

The current diagnostic exports do not support a blind validation of the live
path just by deleting a position column. At base `cc3d1ff`:

- In Go `equal_lanes.go`, `gated`, `seeded` and `sole` routes can depend
  on the target's tracked position. A per-IID list with one radar is not
  independent attribution. A uniquely resolved spacing-sorter lane
  (`sorted`) may provide a coordinate-free attribution candidate; ambiguous
  or missing candidates must stay in the denominator. An observed assignment
  from a normal all-position replay is not a valid blind assignment.
- The old Stage 3 localiser (removed; see git history) used truth position for
  propagation correction, target motion for bearing adjustment, position age
  for weights, and code-level/training calibration. Do not bring those paths back.
  `BURST_FIRED`, `FRAME_READY`, and Python timing events can already contain
  position, range/bearing, or attribution derived from it; RadarTiming
  excludes unassigned bursts. Do not use that output as the raw blind
  observation or denominator.
- Keep an independently masked, clean candidate replay and an isolated
  truth-only decoder. Start with empty track/worker/calibration state; do
  not try to withdraw a target after warm-up. Withhold its direct ADS-B,
  CPR parity/anchors, speed and heading derived from its position, readsb
  positions, MLAT/Kalman/map caches, position messages, position-dependent
  calibration, and database/reconnect reseeds. Let non-target aircraft
  maintain radar sync. Coordinate-free target DF11 timing can still be
  evaluated; position-dependent lane/model updates cannot use that target.
- A future adapter needs private, replay-local target crosswalks, complete
  target burst/opportunity input including unassigned DF11, immutable
  per-radar pre-update prediction/support, explicit physical-site equivalence,
  and a causal ingress/replay clock. Carry radar ID, receiver session/source
  and epoch, model version and origin generation. Do not backfill with the
  latest phase, allow future sync inputs, substitute code-level sync, or
  reuse an earlier physical site/origin after a reset. Record reasons for
  losses at each gate; distinguish missing evidence from a rejected solution.

Before relying on real-capture scores, exercise the real ingress-to-fix
entry point with independent moving target truth and replayed calibrator
traffic:

1. With fixed blind inputs, permute, displace or erase the separate target
   truth. Attribution, gate reasons, model state and emitted candidates
   should be identical. Only the scorer's truth coverage/errors may change.
   The checked-in test demonstrates this split at the scorer boundary;
   it is not an integration test of the future replay adapter.
2. At each candidate data boundary, assert target position or position-backed
   evidence is absent, including during warm-up, reconnect, pin/origin
   change and receiver epoch change. Include a deliberately leaking control
   showing that the audit or poison-truth oracle catches the leak.
3. Include sparse truth and a turning target; test that invalid or unavailable
   truth leaves the opportunity in coverage, and that positions from the
   wrong epoch or time do not stand in for it. Intentionally reorder later
   calibrator events and verify candidate outputs before them do not change.
4. Test no target burst, unattributed/multi-lane burst, stale sync, a
   near-parallel two-site geometry, valid distinct two-site and valid
   three-plus-site cases, and expiry. Demonstrate honest end-to-end availability
   times and complete opportunity/rejection/adapter-gap accounting.

The agreed product direction remains **live estimates first, with
validation**, clearly tentative two-site fixes, and a bounded live buffer
plus manual export. Keep future localisation output source-labelled and
distinct from ADS-B/MLAT, with no feedback into radar calibration or receiver
coverage; map fallback and persistence are separate policy decisions.
This branch does not turn on or build that operational system, present
new location data, or exercise any external feed. A consented replay run,
independent calibration and UI/integration/Pi checks remain outstanding.

## Separate integration gate

This tool scores prepared results and cannot enforce that the estimator was
blinded. An actual replay must independently verify that the target's
position reports cannot influence its estimation inputs while unrelated
calibration traffic survives. This needs a suitable receiver-generation
and position-provenance path in the replay adapter; the scorer does not
add those capabilities or change live behaviour.
