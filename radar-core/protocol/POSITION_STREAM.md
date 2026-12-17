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

Scope: current-position transport only. The existing bounded, wall-time family
sample store gains provenance for samples it does receive. The periodic source
scan, policy for supporting position gaps and separate bounded high-resolution
sample-history transport are follow-ups; do not infer that every native fix
survives the latest-value position queue.

After a host wall-clock correction, a native update can reproject the same
measured coordinate into the current wall time for live freshness and expiry.
Receiver clock/epoch/ticks and the actual read receipt remain unchanged.
The optional native-only `family_wall_ts` retains the original wall
coordinate used by historical family sampling. A worker accepts it only
when finite and positive; an invalid hint excludes the sample from
historical evidence without changing acceptance of the live fix. An
identical native fix does not append another historical point.

This does not retime existing family burst walls or make the legacy wall-time
association reliable across an NTP step. Older workers ignore this optional
hint, so use matching dashboard/worker versions if preserving historical
timestamps during a wall correction matters.
