# Paired offline Beast TCP replay (A01)

Run the same standalone harness against two **clean, disposable** checkouts.
With the project Python environment activated, use:

```sh
python tools/paired_beast_replay.py \
  --before /path/to/merged-dev --after /path/to/frozen-candidate \
  --native-library /path/to/identical-source/libdecode.so --runs 3 > paired-replay.json
```

The synthetic capture is the default; supply `--capture /path/to/capture.beast.gz` for an authorised offline sample. Distinct commit IDs are required; different commits with an equal tree are explicitly labelled a control. Its **uncompressed** bytes and SHA-256 must match in every process. File replay has no independent truth unless the capture has external labels; equal outputs are only parity. Run `--mode python` if the native binary is unavailable.

The harness starts the production Beast TCP receiver, frame queue/decoder and staged DF11 worker, not dashboard services. Its directed-reply sink counts event order in memory at the Python/worker boundary. There is no Go worker, Unix socket, GUI, live receiver, persistent DB or target Pi. Clock fields are counted and internally checked separately; they were deliberately added to the candidate ABI and are not required on the old revision. Selected semantic parity covers frame/rejection counts, parser exception counts, aircraft count and a directed-reply digest of relative arrival microseconds (to 0.001 μs), IID and ICAO in sequence. The digest does not cover signal levels, full decoded payloads, coordinates or eventual Go output. It is checked jointly across loss-free pacing and decoder modes before interpreting resource results. The synthetic fixture is independently labelled for frame count, DF type/rejection, escaped/malformed handling and reply sequence, not site/bearing accuracy.

Both checkouts are pinned by commit and tree, the harness is separately pinned, and a shared native library is only accepted if the native-source Git tree agrees. Fresh processes, isolated temporary DB/HOME, equal settings, alternating pair order, single-source Beast, no warmup. Nominal fixture hardware stamps run at 2,000 Hz; `--rate` controls bytes/sec on loopback, not receiver-clock scaling or historical network arrival timing. Paced and accelerated runs must agree without loss. Two separate accelerated overload runs deliberately limit the frame input or radar staging queue; The report counts runs where the relevant cap actually dropped an entry; an overload case with no positive drops is unexercised. Varying the retained subset and timing under overload is expected. Do not interpret their runtimes as comparable speed.

Queue peak is measured at every recorded admission mutation, in entries/frames, excluding stop markers during normal admission. Age is queue residence from actual insertion to dequeue, excluding decode or Go processing after extraction; P50/P95/P99 use the last 32,768 samples, max uses all. The meter adds overhead, identically configured in both arms. This is an offline comparison, not a capacity or Pi hardware claim. Peak RSS is whole fresh-process high-water memory and not a stage allocation profile.

For full A01 acceptance, repeat on recorded representative traffic with independent civilian site/aircraft truth, exercise actual Python–Go IPC and output quality, reconnect and stalls, and benchmark the same frozen workloads on a controlled Pi. No local service or production configuration needs changing for this harness.
