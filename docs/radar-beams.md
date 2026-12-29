# Radar beams on the live map

**Map → Radar beams** shows where the located radars are looking. Each radar's beam turns in time with the real one, and an aircraft gets a ring in the radar's colour when it answers.

## Which radars an aircraft responds to

The rings that flash show answers to a radar's **general calls**. Once a radar knows an aircraft, it usually tells it to ignore those calls and asks it questions by its own address instead. Those answers do not say which radar asked. But a radar can only ask while its beam points at the aircraft, so if an answer comes nearly every time one radar's beam passes, that radar is asking.

**Click or tap a radar** to see how it stands with each aircraft:

| Mark | Meaning |
|---|---|
| Full ring | It answered the radar's general calls at least twice in the last minute |
| Dashed ring | The radar asks it questions by address |
| Grey dot | It is in clear sight of the radar, but no contact was found |

**Select an aircraft** to see only the beams of the radars in contact with it. They are listed below the map, with the same full or dashed ring.

- **It takes time.** The dashboard listens for this only while the map with radar beams is open. The first contacts by address appear after about a minute, and most within two or three. A contact that ends stays for about a minute.
- **About one contact by address in a hundred is wrong.** Many beams are turning, and an answer to one radar can fall in another's beam by chance.
- **No contact found does not mean unseen.** The answers may not have reached this receiver, or the radar may follow the aircraft without asking it anything.
- **Only aircraft that send their own position** can have contacts by address, and only with radars that have been located and whose timing is being followed.
- **Grey dots need lines of sight** (below). They are left out for a radar until those have been worked out, and for an aircraft where a contact could have been missed: one with so many answers that it could not be told from chance, one whose position is often missing, or one that was too near or too far a short while ago.
- This needs **Aircraft location** to be switched on in Settings.

## How long the beams are

Choose the length beside the **Radar beams** button:

- **As heard:** as far as the farthest aircraft seen answering that radar, from 60 to 250 nautical miles.
- **Line of sight at** an altitude: to where hills or the Earth's curve hide an aircraft at that altitude, up to 250 nautical miles. Only aircraft known to be at or below that altitude get a ring.

With an altitude chosen, point at a radar to see the outline of all it has in sight. Click a radar to show only its beam and how it stands with each aircraft. Click it again, or an empty part of the map, to go back to all radars, or to those in contact with the selected aircraft.

With an aircraft selected, its own altitude is used, and the number of other located radars with a clear line to it is shown.

The first time you choose an altitude, the dashboard downloads elevation data for the ground around the radars and works out each one. The data can be several hundred megabytes, and the work takes some minutes, or longer on a small computer. Until a radar is ready, its beam is as long as heard. This needs terrain to be switched on in Settings.

The line of sight is a rough guide. At low altitude it is often too short: in a 25-minute test, over four in ten answers from aircraft below 3,000 feet, and two in ten from 3,000 to 6,000 feet, came from beyond it. An aircraft past the end of a beam may well be in sight.

Why it is rough:

- Radio waves are taken to bend as they usually do. In some weather they are carried much farther.
- Antennas are taken to stand 30 metres above the ground. Their real heights are not known.
- Buildings, trees, and the radar's power and range settings are left out.
- Aircraft report altitude by air pressure, which can differ from true height by some hundreds of feet.
- A radar without a pin may be placed on the wrong side of a nearby hill.

## The radar floor

**Radar floor**, beside the beams, shades the map by the lowest altitude at which four located radars have a clear line of sight. Four is about as many as it takes to locate an aircraft well, so it shows where low aircraft are harder to locate. It works with or without the beams, up to 250 nautical miles from the receiver.

The stronger the colour, the higher the floor. Point at or tap the map to read the altitude for a place.

It says most where located radars are few, or hills hide them. Among many radars it is low nearly everywhere, and an aircraft's altitude alone says as much. In a six-hour test near San Francisco, with 11 located radars:

| Altitude | Four radars in contact, above the floor | Below the floor |
|---|---|---|
| 4,000–5,000 ft | 32% | 5% |
| 6,000–7,000 ft | 57% | 5% |
| 8,000–9,000 ft | 71% | 9% |

So above the floor four contacts are likely, not certain. It rests on the same calculation as the line of sight, with the same limits. It also:

- counts every located radar, whether or not its timing is being followed now;
- leaves out radars that have not been located, which can make the real floor lower;
- does not say that this receiver hears an aircraft there.

## What it does not show

- **Range.** How far a radar really sees is not known. Neither beam length is its range.
- **Every contact.** With all radars shown, rings flash for general calls only. Click a radar or an aircraft to see questions by address too.
- **Every radar.** Only radars that have been located and whose timing is being followed are drawn. Radars that do not ask aircraft to answer cannot be heard at all.

The receiver's position must be set, and the dashboard needs the raw Beast stream.
