# Rolling fitted-place history

The orange series on pinned radar detail shows the distance of observed rolling
fit centres from the current operator pin. The purple series is still each
individual fit. Orange uses backend observation time, so a delayed fit can have
different purple and orange timestamps. This is inspection only; pins, beam
origins, sync and the rolling centre calculation are unchanged.

The history starts on a confirmed track's next usable fit, including an
unchanged observed centre. Existing fit dates and medians are not backfilled.
A chronological trail joins only close observations in the same segment.
First observation, backend restart, backward clock step, fit-model cohort
change and gaps over two hours break the line. Changing the pin reprojects
these same coordinates; it does not create a history observation. Removing a
pin hides the orange series until there is a reference.

Each saved track keeps up to 256 snapshots in its own row, in observation
order, on the same save schedule as its fits. Old databases receive a nullable
column and start with empty history. There is no new independent write loop,
retention clock, or remote data dependency. A crash can still lose unsaved
updates. Recording is independent of pin presence so a later pin can be used
to inspect the part actually observed after this code was installed.

The limit is a count rather than a time promise; coverage depends on fit
cadence. No A09 history is emitted or reconstructed.

The optional north-up trail is off by default. It uses the same observed
positions projected against the current pin, or the current fitted place
when unpinned. The outlined marker is still the current fitted place.
Turning the trail off restores the original scatter extent. The unpinned
trail uses signed spatial offsets only; no distance-to-pin series is drawn.
