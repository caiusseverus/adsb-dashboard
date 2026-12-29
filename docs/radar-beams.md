# Radar beams on the live map

**Map → Radar beams** shows where the located radars are looking. Each radar's beam turns in time with the real one, and an aircraft gets a ring in the radar's colour when it answers.

Select an aircraft to see only the radars it answered in the last minute. They are listed below the map.

## How long the beams are

Choose the length beside the **Radar beams** button:

- **As heard:** as far as the farthest aircraft seen answering that radar, from 60 to 250 nautical miles.
- **Line of sight at** an altitude: to where hills or the Earth's curve hide an aircraft at that altitude, up to 250 nautical miles. Only aircraft known to be at or below that altitude get a ring.

With an altitude chosen, point at a radar to see the outline of all it has in sight. **Click or tap a radar** to show only its beam, with rings only on the aircraft that answer it. Click it again, or an empty part of the map, to go back to all radars, or to those the selected aircraft answered.

With an aircraft selected, its own altitude is used, and the number of other located radars with a clear line to it is shown.

The first time you choose an altitude, the dashboard downloads elevation data for the ground around the radars and works out each one. The data can be several hundred megabytes, and the work takes some minutes, or longer on a small computer. Until a radar is ready, its beam is as long as heard. This needs terrain to be switched on in Settings.

The line of sight is a rough guide. At low altitude it is often too short: in a 25-minute test, over four in ten answers from aircraft below 3,000 feet, and two in ten from 3,000 to 6,000 feet, came from beyond it. An aircraft past the end of a beam may well be in sight.

Why it is rough:

- Radio waves are taken to bend as they usually do. In some weather they are carried much farther.
- Antennas are taken to stand 30 metres above the ground. Their real heights are not known.
- Buildings, trees, and the radar's power and range settings are left out.
- Aircraft report altitude by air pressure, which can differ from true height by some hundreds of feet.
- A radar without a pin may be placed on the wrong side of a nearby hill.

## What it does not show

- **Range.** How far a radar really sees is not known. Neither beam length is its range.
- **Every contact.** A radar can tell an aircraft to stop answering its general calls and then call it by its address. Those answers do not say which radar they are for, so the aircraft gets no ring although the radar still sees it.
- **Every radar.** Only radars that have been located and whose timing is being followed are drawn. Radars that do not ask aircraft to answer cannot be heard at all.

The receiver's position must be set, and the dashboard needs the raw Beast stream.
