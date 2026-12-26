# Wind and temperature aloft

**Map → Wind** shows the wind and temperature at a chosen height, for each half hour of the last 30 days. They are worked out from aircraft; no weather service is used.

## How it works

When a radar asks, many aircraft answer with their track, ground speed and airspeed (Comm-B register 5,0) and with their heading and Mach number (6,0). Movement over the ground less movement through the air is the wind. Airspeed and Mach number together give the temperature.

Headings are magnetic, and most aircraft have a small steady error in theirs. Both are learned from the traffic, by finding the corrections that make aircraft flying in different directions agree. The first winds appear when the first half hour is over, or later where few aircraft cross.

## How good it is

On recordings from five stations the wind was within about 3 knots (median) of a second estimate that uses no headings. It has not been compared with weather data.

A value is **less certain**, and drawn faint, when it comes from fewer than three aircraft, or when all flew the same way with none crossing nearby.

## When there is no wind

- The dashboard must read the raw Beast stream with its fast (native) decoder, and know where the receiver is.
- Aircraft answer only when a radar asks for these registers. In the United States almost none do.

Each value covers 2,000 ft of height by 1° of latitude by 1.5° of longitude. A busy station stores about 35 MB in 30 days.
