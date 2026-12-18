# Offline radar sync controls

Base private dev 13a277d7f06d0f266b8da6338b2856ed318e674f
(tree aabf2b5c89b7658ef76b00c596622d2d852667ef). No operational changes.

Run from radar-core:

    go test ./cmd/radar-core -run '^TestOfflineSyncModelControls$' -count=1 -v

The fixture calls the production reference **submodel** (SyncState UpdateEpoch
and PredictBearing) and disciplinedModel.observe. It omits operational
routing, residual-based period refinement, phase smoothing, lane usability
and holdover logic. It cannot establish a model winner. In particular,
reference receives a fixed listed period, while the shadow adapts its rate.
The reference initial phase is known. The shadow starts from the first
eligible synthetic measurement. A rotating beam at 4.0008 s with a 4.0000 s
listed period gives exact time-aligned bearings at the model boundary; the
fixture does not model RF propagation or infer true bearings from a cache.

Validation uses every sixth receiver event; it is permanently withheld from
both update streams, evaluated before mutation with earlier state only, and
does not use beam residual to select rows. Validation truth and event count
are fixed across age/ID/offset arms (the silence arm separately adds the same
1801 s timestamp gap to the whole second half). Only training observations
receive synthetic noise. Age counts are declared admission controls, not
measurements of the production position cache. Predictions are counted
independently; error uses the same pair of predictions after the shadow's
600 s warmup. Raw reference projection is not operational readiness. A
count of post-warmup observations is not a holdover duration.

| Fixture arm vs 15 s base | Validation | Raw ref / shadow | Paired after warmup | Age excluded updates | Ref change / shadow restart | Ref p50/p95 ° | Shadow p50/p95 ° |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Base | 150 | 150 / 150 | 125 | 150 | 0 / 0 | 3.1829 / 3.2203 | .0578 / .1370 |
| Admit ages through 30 s | 150 | 150 / 150 | 125 | 0 | 0 / 0 | 3.1829 / 3.2203 | .1766 / .3191 |
| Change reference ID only | 150 | 150 / 150 | 125 | 150 | 1 / 0 | 3.1829 / 3.2203 | .0578 / .1370 |
| Add .65° to one reference input stream | 150 | 150 / 150 | 125 | 150 | 0 / 0 | 3.8107 / 3.8644 | .0578 / .1370 |
| Insert receiver-time silence over 30 min | 150 | 150 / 150 | 100 | 150 | 0 / 1 | 3.1894 / 3.4875 | .0578 / .1373 |

The offset arm is a deliberately asymmetric mechanism control, not a
same-input algorithm contest. All arms accepted 600 reference epochs;
admitting synthetic 20-second observations increased offered count, not
accepted epoch count, in this fixture. The shadow age sensitivity was
injected, so it does not imply that the production 15 s policy is optimal.
The silence arm isolates shadow restart and loss of 25 post-warmup scores;
it does not measure live readiness, false lock or deployment performance.

## London capture

The raw 29m11s Beast prefix used in the earlier Linux worker validation
does not contain the 58-pin starting catalogue, saved track association
or labelled pre-route observations. No authentic starting catalogue or
independently labelled event manifest was available with the local prefix.
A freshly fitted site or phase-gated burst assignment cannot substitute for
independent identity. The in-tree period diagnostics see scorePeriods only
after routing, and the sole-lane path excludes off-beam observations based
on the incumbent reference when usable. Software reproving the evaluator
on those aggregate logs would preserve that bias.

The worker's earlier expiry-only control remains the observed evidence:
19,046 fewer positioned bursts vs the original net difference of 19,084
(99.8% by magnitude, not per-burst attribution). IID 7/3 lost its 70–80
sampled usable seconds in the final run. The earlier by-track report already
contains one zero-second arm alongside 45–80 s on other paired arms, and
about 80 s in its expiry-only arm. Available aggregates do not isolate the
cause of the zero-second results. No new actual London replay or live test is claimed here.

For the field gate, pair authentic pre-capture IDs, verified origins and
saved patterns with a native recording. Before applying any model's beam
gate, export receiver-epoch/sequence, stable radar/track labels with
independent attribution, independent time-aligned truth, causal sample ages
and sources, and per-model pre-update raw predictions/state. Label refused
rows and disjoint validation blocks. Emit lane readiness on a separate
receiver-up grid; log position expiry vs withdrawal, chosen reference and
change reason, lock and holdover transition/restart reason and time. Use the
matched manifest scorer from the offline evaluation branch; include both
median and p95 on its matched set, prediction counts for each model, and
holdover/reacquisition and false-lock denominators. Compare expiry-only arms
with reference/holdover inputs fixed before comparing full operational
runs. None of these gates are passed by this synthetic experiment.
