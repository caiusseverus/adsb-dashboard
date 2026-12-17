# Current-position stream v1

The Python sender still uses POSITION_UPDATE (`t=2`) for normal positions. A
`pos` object carries the v1 revision and source. `ts` is the coordinate's
wall-clock time estimate, not the time the worker received the record.

- `beast_adsb` with `native_beast` carries the primary receiver instance,
  epoch and bridged 12 MHz ticks. It carries `receipt_ts` only if ingress
  supplied the actual host receipt time. Native positions arriving before
  their receiver epoch are held separately (at most 10,000 aircraft); until a
  matching event activates that exact source and epoch, they are unavailable
  to both live bearings and historical family searches. Withdrawals and
  disconnects retire queued positions too. If the receiver timestamp is absent,
  `host_receipt` carries only the host-based time, without native fields.
- `readsb_adsb` with `seen_pos_estimate` is an explicitly labelled wall
  estimate from `aircraft.json` generation time minus valid `seen_pos`. It
  supports the existing hybrid/readsb spatial and wall-time fit paths, but is
  not tied to Beast receiver time. The snapshot must carry a valid generation time as well as `seen_pos`;
  a new poll of an undated file cannot refresh worker authority. It does not change map display of cached readsb data.
- Barometric altitude is optional and dates separately from coordinates.
  Reducing the interval between a received message and its timestamp does
  not turn barometric altitude into geometric height.
- MLAT, forwarded/rebroadcast positions, uncertain provenance and positions
  that have lost confidence are ineligible for current authority.

A single socket sender coalesces commands and orders their monotonically
increasing revisions. A later command supersedes a drained command that has
not reached the writer. If the writer is already sending it, socket order
determines which command the worker has applied; the worker's high-water
mark rejects any repeat or regression after the newer revision. There is no
promise of zero delay from source withdrawal to worker application.

The source sends `POSITION_WITHDRAW_V1` as a CONFIG_UPDATE with a revision
and ICAO. At the 10,000 pending-command limit, a new upsert waits for a
subsequent source pass rather than resetting the cache or evicting accepted
commands. The source sends withdrawals first, then favours never-admitted
aircraft and aircraft with the oldest successful admission. Under sustained
overload, rows may be delayed past their freshness window; the protocol does
not guarantee service to arbitrary active counts. Runtime metrics expose
position queue depth, its limit, and upserts refused for capacity.
A withdrawal that cannot be stored uses `POSITION_RESET_V1` to clear all
current authority before subsequent commands. Tagged upserts have a source expiry. Disconnect
and reconnect clear current state on the worker and discard the sender's
stale pending v1 commands; the next periodic source pass reseeds current
positions. Neither withdrawal nor this connection reset erases valid past
family positions or stored radar sites.

An older worker ignores the two CONFIG_UPDATE keys and keeps its existing
30-second measurement-age expiry; it does not mistake a withdrawal for
coordinates at (0,0). An older sender has no revisions or explicit source
expiry; the new worker accepts that legacy format until a v1 command takes
authority on that connection.

## Historical family matching

Native positions and DF11 burst centroids use the same accepted physical
receiver source and epoch, in bridged 12 MHz ticks (the centroid is a
fractional value on that timeline). Native matching, fix age and burst
retention/settling do not use host wall time. After a host clock correction,
a native update can reproject live freshness and expiry without changing
its native history. The original optional `family_wall_ts` remains
compatible metadata, not an interpolation clock. Invalid hints continue to
exclude a history sample without affecting the valid live fix. Identical
or out-of-order samples cannot redate an earlier native run.

Legacy untagged fixes, `host_receipt` Beast fixes and readsb
`seen_pos_estimate` fixes remain weaker wall-time fallbacks, each in a
separate homogeneous run. A tagged burst can use that fallback in hybrid
mode if no compatible native run can bracket it. A pair must come from
one uninterrupted run, within the existing maximum gap. Basis changes
break the run; already placed bursts and coherent previous brackets are
retained within the existing caps. Ambiguous overlapping wall brackets
are withheld. A native bracket on the burst's clock takes precedence.

For a tagged burst, a snapshot can use a coherent wall bracket immediately
without fixing it permanently. A wall-clock cutover alone does not end the
30-second native settling grace; a later compatible native endpoint can
still improve subsequent snapshots and final settlement. If the native
watermark has not advanced, a sweep may settle the wall fallback early only
when one of its selected raw endpoints is about to expire by age. The
settled burst retains the bracket's source basis without increasing the
48-byte history record. The existing hard history caps still apply.

The worker uses a host receipt mapping revision for wall fallback. When
the wall-clock elapsed time differs from the host's monotonic elapsed by
at least one second, earlier and later wall mappings cannot form a single
bracket. If monotonic time is unavailable, the detector can see only a
sufficiently backward wall step. A delayed partial whose replies may
predate a detected cutover cannot use the newer fallback mapping; its
native association is unaffected. Backlogs and wall estimates still
introduce uncertainty; fallback is not equivalent to receiver-time
evidence and can have temporary gaps after a step or a source transition.

Old peers keep their known fallback/expiry behaviour; older workers need
not implement the native join or the wall mapping fence. The dashboard
still coalesces latest-value position updates rather than transporting
every accepted position sample. Bounded native history and a homogeneous
time domain cannot recover a denied, skipped, or missing bracket and do
not establish independent radar truth or change model authority.
