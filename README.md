# DB Fun

Deutsche Bahn delay analytics and map prototype for exploring 2025 disruption reason codes, inherited-delay traces, and playful "wrapped"-style storytelling.

## What's Included

- `map-app/`: local MapLibre/OpenStreetMap prototype centered on Germany.
- `analysis_output/`: generated aggregate summaries, charts, and reports used for prototyping.
- `*.py`: analysis scripts for reason-code summaries and inherited-delay path experiments.

## Run The Map

```bash
cd map-app
npm install
npm run dev
```

Then open `http://localhost:3000`.

## Data Notes

Raw source snapshots, local databases, `.jsonl` logs, and credential-bearing files are intentionally excluded from this public repo. The map uses OpenFreeMap/OpenStreetMap tiles through MapLibre.
