# DB Wrapped Mock

This is a quick feel-test for whether the Deutsche Bahn data can support a funny, social, "Spotify Wrapped for train chaos" format.

## Verdict

Yes, it can work.

The strongest angle is not generic punctuality. It is "the train technically ran, but reality diverged from the promise in increasingly specific ways."

## Mock Cards

### Card 1

**You survived Deutsche Bahn 2025.**

49,014,033 train-stop events.
2,153,212 cancellations.
Average delay: 3.6 minutes.

"You did not miss the train. The train missed its own potential."

### Card 2

**Your main character reason was recursion.**

The top labeled reason was `Verspätung eines vorausfahrenden Zuges` with **5,621,005** occurrences.

"Your train was late because the train in front was late because the train in front of that train was also having a day."

### Card 3

**DB spent 8,468,511 messages blaming previous delays.**

Combined:
- `Verspätung eines vorausfahrenden Zuges`
- `Verspätung aus vorheriger Fahrt`
- `Verspätetes Personal aus vorheriger Fahrt`

That is **8.53%** of all raw `fchg` messages.

"German rail discovered the concept of inherited trauma."

### Card 4

**Your train often ran. Your carriage did not.**

Wagon / consist issues showed up **2,766,907** times:
- `Ein Wagen fehlt`: 1,102,255
- `Mehrere Wagen fehlen`: 790,554
- `Abweichende Wagenreihung`: 535,270
- `Fehlender Zugteil`: 272,714
- `Fahrzeugtausch`: 66,114

That is roughly **8,926 wagon-related problems per day** across the available 2025 raw archive.

"Congratulations, the train is here. Parts of the train are not."

### Card 5

**The evening commute was objectively more hostile.**

Compared with the morning peak:
- delays were **1.38x** worse
- cancellations were **1.27x** higher

"DB after 4pm: best of luck, commuter."

### Card 6

**October was your villain arc.**

Worst month by average delay: **2025-10**
- average delay: **4.89 min**
- p90 delay: **13 min**

"Not a collapse. Just a sustained commitment to inconvenience."

### Card 7

**Most cursed station: Köln Messe/Deutz.**

- average delay: **12.21 min**
- cancellation rate: **6.19%**
- pain score: **20.76**

"A station with strong final-boss energy."

### Card 8

**The funniest useful reasons are weirdly specific.**

Examples with real counts:
- `Warten auf weitere Reisende`: 495,687
- `Überholung durch anderen Zug`: 1,041,140
- `Defekt am Zug`: 1,570,792
- `Bauarbeiten`: 3,058,016
- `Signalstörung`: 775,894
- `Weichenstörung`: 588,854

"Sometimes the joke writes itself. Sometimes the switch does not."

### Card 9

**There is an unknown bucket, and we should not pretend otherwise.**

Unmapped high-volume codes:
- `0`: 23,135,899
- `1000`: 2,157,933
- `1001`: 48,880

These three alone account for **25,342,712** messages.

"This is why the app should say `top labeled reasons`, not `top reasons full stop`."

## Why This Could Actually Work

The dataset is funny when:
- the stat is specific
- the copy stays dry, not over-written
- we separate labeled reasons from the unknown bucket
- we lean into recurring absurdity: recursive lateness, phantom carriages, running-but-broken trains

The dataset is less funny when:
- we only show punctuality numbers
- we headline unmapped codes
- we act like every reason is official ground truth

## Recommended Product Framing

Best candidates:
- `DB Wrapped`
- `Running But Broken`
- `Your Year in Rail Excuses`
- `Phantom Carriage Report`

Best labeling rule:
- show `top labeled reasons`
- show `unknown / unmapped` as a separate quality bucket
