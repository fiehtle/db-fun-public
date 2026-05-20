# Inherited Delay Route Trace 2025-07

## Scope

- Target self-made codes: 31, 34, 36, 37, 38, 40, 49, 50, 64
- Target inherited codes: 43, 48, 51
- Extracted stop-level raw events after dedupe: 521,510
- Joined stop-level events with processed ride context: 254,312
- Rides with a visible self-made origin and downstream inherited delay: 5,177
- Unique origin point/reason combinations: 694
- Unique downstream route segments: 4,910

## Top Origin Points

| station_name | origin_label | ride_count |
| --- | --- | --- |
| München Ost | Signalstoerung | 130 |
| München Ost | Weichenstoerung | 90 |
| Hamburg Hbf | Signalstoerung | 83 |
| München-Pasing | Signalstoerung | 72 |
| Hamburg Hbf | Bauarbeiten | 71 |
| Hamburg-Altona | Signalstoerung | 66 |
| Frankfurt (Main) Hbf | Bauarbeiten | 60 |
| Köln Hbf | Bauarbeiten | 57 |
| München-Pasing | Weichenstoerung | 57 |
| Stuttgart Hbf | Bauarbeiten | 56 |

## Top Inherited Segments

| from_station_name | to_station_name | ride_count |
| --- | --- | --- |
| Köln Hbf | Köln Messe/Deutz | 270 |
| München Karlsplatz | München Hbf | 259 |
| München Marienplatz | München Karlsplatz | 259 |
| Köln Messe/Deutz | Köln Hbf | 254 |
| München Hbf | München Karlsplatz | 254 |
| München Isartor | München Rosenheimer Platz | 254 |
| München Rosenheimer Platz | München Ost | 254 |
| München Karlsplatz | München Marienplatz | 253 |
| München Marienplatz | München Isartor | 253 |
| München Isartor | München Marienplatz | 226 |

## Sample Ride Traces

| origin_station_name | origin_label | farthest_inherited_station_name | downstream_inherited_stop_count | dominant_inherited_label |
| --- | --- | --- | --- | --- |
| Kiel Hbf | Defekt an der Strecke | München Hbf | 24 | Verspaetetes Personal aus vorheriger Fahrt |
| München Hbf | Bauarbeiten | Kiel Hbf | 22 | Verspaetetes Personal aus vorheriger Fahrt |
| Berlin Ostbahnhof | Bauarbeiten | Offenburg | 22 | Verspaetung eines vorausfahrenden Zuges |
| Hamburg-Altona | Bauarbeiten | Frankfurt (Main) Hbf | 22 | Verspaetetes Personal aus vorheriger Fahrt |
| Frankfurt (Main) Hbf | Defekt am Zug | Hamburg-Altona | 20 | Verspaetung eines vorausfahrenden Zuges |
| Karlsruhe Hbf | Defekt am Zug | Rostock Hbf | 19 | Verspaetung eines vorausfahrenden Zuges |
| Kiel Hbf | Bauarbeiten | München Hbf | 19 | Verspaetung eines vorausfahrenden Zuges |
| Stuttgart Hbf | Defekt am Zug | Hamburg Dammtor | 18 | Verspaetung eines vorausfahrenden Zuges |
| Karlsruhe Hbf | Defekt am Zug | Rostock Hbf | 17 | Verspaetung eines vorausfahrenden Zuges |
| München Hbf | Bauarbeiten | Berlin Hauptbahnhof | 17 | Verspaetetes Personal aus vorheriger Fahrt |
| München Hbf | Bauarbeiten | Hamburg-Altona | 17 | Verspaetung eines vorausfahrenden Zuges |
| Hamburg-Altona | Bauarbeiten | München Hbf | 17 | Verspaetung eines vorausfahrenden Zuges |