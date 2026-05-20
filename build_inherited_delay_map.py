#!/usr/bin/env python3
"""Build a pilot map for self-made vs inherited delay propagation."""

from __future__ import annotations

import argparse
import json
import math
import re
import time
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd
import requests
from huggingface_hub import hf_hub_download


HF_TREE_URL = "https://huggingface.co/api/datasets/piebro/deutsche-bahn-data/tree/main"
HF_REPO_ID = "piebro/deutsche-bahn-data"
PROCESSED_DB = Path("analysis_data/piebro_2025.duckdb")
COORD_CACHE_PATH = Path("analysis_data/station_coords_transport_rest.json")

SELF_CODES = {
    "31": "Bauarbeiten",
    "34": "Signalstoerung",
    "36": "Defekt am Zug",
    "37": "Defekt am Wagen",
    "38": "Defekt an der Strecke",
    "40": "Stellwerksstoerung/-ausfall",
    "49": "Kurzfristiger Personalausfall",
    "50": "Kurzfristige Erkrankung von Personal",
    "64": "Weichenstoerung",
}
INHERITED_CODES = {
    "43": "Verspaetung eines vorausfahrenden Zuges",
    "48": "Verspaetung aus vorheriger Fahrt",
    "51": "Verspaetetes Personal aus vorheriger Fahrt",
}
TARGET_CODES = set(SELF_CODES) | set(INHERITED_CODES)


def discover_daily_paths(year: int, month: int) -> list[str]:
    url = f"{HF_TREE_URL}/raw_data/year={year}/month={month}?recursive=true"
    resp = requests.get(url, timeout=120)
    resp.raise_for_status()
    items = resp.json()
    paths = sorted(x["path"] for x in items if x["path"].endswith("/data.parquet"))
    if not paths:
        raise RuntimeError(f"No daily raw parquet files found for {year}-{month:02d}")
    return paths


def cache_files(paths: list[str]) -> list[str]:
    local_files: list[str] = []
    for i, path in enumerate(paths, start=1):
        local_files.append(
            hf_hub_download(
                repo_id=HF_REPO_ID,
                repo_type="dataset",
                filename=path,
            )
        )
        if i % 5 == 0 or i == len(paths):
            print(f"Cached {i}/{len(paths)} raw files")
    return local_files


def iter_reason_events(local_files: list[str]) -> pd.DataFrame:
    con = duckdb.connect()
    rows: list[dict[str, Any]] = []

    for i, file_path in enumerate(local_files, start=1):
        file_rows = con.execute(
            """
            SELECT timestamp, response_data
            FROM read_parquet(?)
            WHERE api_name = 'timetables/v1/fchg'
              AND status_code = '200'
              AND response_data IS NOT NULL
            """,
            [file_path],
        ).fetchall()

        for snapshot_ts, xml_text in file_rows:
            try:
                root = ET.fromstring(xml_text)
            except ET.ParseError:
                continue

            station_eva = root.attrib.get("eva")
            for stop in root.findall("s"):
                stop_id = stop.attrib.get("id")
                stop_eva = stop.attrib.get("eva") or station_eva
                if not stop_id or not stop_eva:
                    continue

                for scope_name, scope_node in (
                    ("stop", stop),
                    ("arrival", stop.find("ar")),
                    ("departure", stop.find("dp")),
                ):
                    if scope_node is None:
                        continue
                    for m in scope_node.findall("m"):
                        code = m.attrib.get("c")
                        if code not in TARGET_CODES:
                            continue
                        rows.append(
                            {
                                "snapshot_ts": str(snapshot_ts),
                                "stop_id": stop_id,
                                "stop_eva": stop_eva,
                                "message_id": m.attrib.get("id"),
                                "code": code,
                                "scope": scope_name,
                                "message_type": m.attrib.get("t"),
                                "message_ts": m.attrib.get("ts"),
                            }
                        )

        if i % 5 == 0 or i == len(local_files):
            print(f"Parsed {i}/{len(local_files)} raw files")

    if not rows:
        raise RuntimeError("No target reason events found")

    df = pd.DataFrame(rows)
    before = len(df)
    df = df.drop_duplicates(subset=["stop_id", "message_id", "code"])
    print(f"Extracted {before:,} target events, {len(df):,} after stop/message dedupe")
    return df


def join_stop_context(events_df: pd.DataFrame) -> pd.DataFrame:
    con = duckdb.connect(str(PROCESSED_DB), read_only=True)
    con.register("events_df", events_df)
    joined = con.execute(
        """
        SELECT
            e.stop_id,
            e.stop_eva,
            e.message_id,
            e.code,
            e.scope,
            e.message_type,
            e.message_ts,
            e.snapshot_ts,
            p.station_name,
            p.train_name,
            p.train_type,
            p.train_line_ride_id,
            p.train_line_station_num,
            p.time,
            p.delay_in_min,
            p.is_canceled
        FROM events_df e
        JOIN data_2025 p
          ON p.id = e.stop_id
        WHERE p.train_line_ride_id IS NOT NULL
          AND p.train_line_ride_id != ''
          AND p.train_line_station_num IS NOT NULL
        """
    ).fetchdf()
    print(f"Joined {len(joined):,} stop-level reason events onto processed ride context")
    return joined


def fetch_routes(ride_ids: list[str]) -> pd.DataFrame:
    con = duckdb.connect(str(PROCESSED_DB), read_only=True)
    con.register("ride_ids_df", pd.DataFrame({"train_line_ride_id": ride_ids}))
    routes = con.execute(
        """
        SELECT
            p.train_line_ride_id,
            p.train_line_station_num,
            p.id AS stop_id,
            p.eva,
            p.station_name,
            p.time,
            p.delay_in_min,
            p.is_canceled
        FROM data_2025 p
        JOIN ride_ids_df r
          ON p.train_line_ride_id = r.train_line_ride_id
        WHERE p.train_line_ride_id IS NOT NULL
          AND p.train_line_ride_id != ''
          AND p.train_line_station_num IS NOT NULL
        ORDER BY p.train_line_ride_id, p.train_line_station_num, p.time
        """
    ).fetchdf()
    return routes


def normalize_route(route_df: pd.DataFrame) -> dict[str, list[dict[str, Any]]]:
    routes: dict[str, list[dict[str, Any]]] = {}
    for ride_id, group in route_df.groupby("train_line_ride_id", sort=False):
        group = group.sort_values(["train_line_station_num", "time"])
        deduped: list[dict[str, Any]] = []
        seen_station_nums: set[int] = set()
        for row in group.itertuples(index=False):
            station_num = int(row.train_line_station_num)
            if station_num in seen_station_nums:
                continue
            seen_station_nums.add(station_num)
            deduped.append(
                {
                    "station_num": station_num,
                    "stop_id": row.stop_id,
                    "eva": row.eva,
                    "station_name": row.station_name,
                    "time": str(row.time),
                    "delay_in_min": None if pd.isna(row.delay_in_min) else int(row.delay_in_min),
                    "is_canceled": bool(row.is_canceled) if not pd.isna(row.is_canceled) else None,
                }
            )
        routes[str(ride_id)] = deduped
    return routes


def compute_propagation(
    stop_events_df: pd.DataFrame, routes: dict[str, list[dict[str, Any]]]
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame, dict[str, Any]]:
    origins: Counter[tuple[str, str, str]] = Counter()
    segments: Counter[tuple[str, str, str, str]] = Counter()
    samples: list[dict[str, Any]] = []
    trace_segments_rows: list[dict[str, Any]] = []
    stats = Counter()

    for ride_id, group in stop_events_df.groupby("train_line_ride_id", sort=False):
        ride_id = str(ride_id)
        route = routes.get(ride_id)
        if not route or len(route) < 2:
            continue

        grouped_by_station_num = defaultdict(list)
        for row in group.itertuples(index=False):
            grouped_by_station_num[int(row.train_line_station_num)].append(row)

        self_station_nums = sorted(
            station_num
            for station_num, rows in grouped_by_station_num.items()
            if any(r.code in SELF_CODES for r in rows)
        )
        if not self_station_nums:
            continue

        origin_station_num = self_station_nums[0]
        inherited_station_nums = sorted(
            station_num
            for station_num, rows in grouped_by_station_num.items()
            if station_num > origin_station_num and any(r.code in INHERITED_CODES for r in rows)
        )
        if not inherited_station_nums:
            continue

        route_by_station_num = {stop["station_num"]: stop for stop in route}
        if origin_station_num not in route_by_station_num:
            continue

        origin_rows = [r for r in grouped_by_station_num[origin_station_num] if r.code in SELF_CODES]
        origin_code = Counter(r.code for r in origin_rows).most_common(1)[0][0]
        origin_stop = route_by_station_num[origin_station_num]
        origins[(origin_stop["eva"], origin_stop["station_name"], origin_code)] += 1

        last_inherited_station_num = max(inherited_station_nums)
        route_slice = [
            stop
            for stop in route
            if origin_station_num <= stop["station_num"] <= last_inherited_station_num
        ]
        if len(route_slice) < 2:
            continue

        ride_segments_seen: set[tuple[str, str]] = set()
        for segment_index, (left, right) in enumerate(zip(route_slice, route_slice[1:]), start=1):
            if left["eva"] == right["eva"]:
                continue
            ride_segments_seen.add((left["eva"], right["eva"]))
            segments[(left["eva"], right["eva"], left["station_name"], right["station_name"])] += 1

        inherited_codes = Counter(
            r.code
            for station_num in inherited_station_nums
            for r in grouped_by_station_num[station_num]
            if r.code in INHERITED_CODES
        )
        stats["rides_with_trace"] += 1
        stats["origin_stop_events"] += len(origin_rows)
        stats["downstream_inherited_stops"] += len(inherited_station_nums)
        stats["route_segments_drawn"] += len(ride_segments_seen)

        samples.append(
            {
                "train_line_ride_id": ride_id,
                "origin_station_num": origin_station_num,
                "origin_eva": origin_stop["eva"],
                "origin_station_name": origin_stop["station_name"],
                "origin_code": origin_code,
                "origin_label": SELF_CODES[origin_code],
                "farthest_inherited_station_num": last_inherited_station_num,
                "farthest_inherited_eva": route_by_station_num[last_inherited_station_num]["eva"],
                "farthest_inherited_station_name": route_by_station_num[last_inherited_station_num][
                    "station_name"
                ],
                "downstream_inherited_stop_count": len(inherited_station_nums),
                "route_segment_count": len(route_slice) - 1,
                "dominant_inherited_code": inherited_codes.most_common(1)[0][0],
                "dominant_inherited_label": INHERITED_CODES[inherited_codes.most_common(1)[0][0]],
            }
        )
        for left, right in zip(route_slice, route_slice[1:]):
            if left["eva"] == right["eva"]:
                continue
            trace_segments_rows.append(
                {
                    "train_line_ride_id": ride_id,
                    "origin_eva": origin_stop["eva"],
                    "origin_station_name": origin_stop["station_name"],
                    "origin_code": origin_code,
                    "origin_label": SELF_CODES[origin_code],
                    "farthest_inherited_eva": route_by_station_num[last_inherited_station_num]["eva"],
                    "farthest_inherited_station_name": route_by_station_num[last_inherited_station_num]["station_name"],
                    "downstream_inherited_stop_count": len(inherited_station_nums),
                    "dominant_inherited_code": inherited_codes.most_common(1)[0][0],
                    "dominant_inherited_label": INHERITED_CODES[inherited_codes.most_common(1)[0][0]],
                    "from_eva": left["eva"],
                    "from_station_name": left["station_name"],
                    "from_station_num": left["station_num"],
                    "to_eva": right["eva"],
                    "to_station_name": right["station_name"],
                    "to_station_num": right["station_num"],
                }
            )

    origins_df = pd.DataFrame(
        [
            {
                "eva": eva,
                "station_name": station_name,
                "origin_code": code,
                "origin_label": SELF_CODES[code],
                "ride_count": ride_count,
            }
            for (eva, station_name, code), ride_count in origins.items()
        ]
    ).sort_values(["ride_count", "station_name"], ascending=[False, True])

    segments_df = pd.DataFrame(
        [
            {
                "from_eva": from_eva,
                "to_eva": to_eva,
                "from_station_name": from_station_name,
                "to_station_name": to_station_name,
                "ride_count": ride_count,
            }
            for (from_eva, to_eva, from_station_name, to_station_name), ride_count in segments.items()
        ]
    ).sort_values(["ride_count", "from_station_name", "to_station_name"], ascending=[False, True, True])

    samples_df = pd.DataFrame(samples).sort_values(
        ["downstream_inherited_stop_count", "route_segment_count"], ascending=[False, False]
    )
    trace_segments_df = pd.DataFrame(trace_segments_rows)

    summary = {
        "rides_with_trace": int(stats["rides_with_trace"]),
        "origin_stop_events": int(stats["origin_stop_events"]),
        "downstream_inherited_stops": int(stats["downstream_inherited_stops"]),
        "route_segments_drawn": int(stats["route_segments_drawn"]),
        "unique_origin_points": int(len(origins_df)),
        "unique_segments": int(len(segments_df)),
    }
    return origins_df, segments_df, samples_df, trace_segments_df, summary


def load_coord_cache() -> dict[str, dict[str, Any]]:
    if COORD_CACHE_PATH.exists():
        return json.loads(COORD_CACHE_PATH.read_text(encoding="utf-8"))
    return {}


def save_coord_cache(cache: dict[str, dict[str, Any]]) -> None:
    COORD_CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
    COORD_CACHE_PATH.write_text(json.dumps(cache, indent=2), encoding="utf-8")


def fetch_station_coords(evas: list[str]) -> dict[str, dict[str, Any]]:
    cache = load_coord_cache()
    session = requests.Session()
    normalized_evas = [str(eva) for eva in evas]
    missing = [eva for eva in sorted(set(normalized_evas)) if eva not in cache]

    for i, eva in enumerate(missing, start=1):
        normalized = str(int(eva))
        url = f"https://v6.db.transport.rest/stations/{normalized}"
        entry: dict[str, Any] = {"source": "transport.rest", "ok": False}
        try:
            resp = session.get(url, timeout=20)
            if resp.status_code == 200:
                payload = resp.json()
                location = payload.get("location") or {}
                lat = location.get("latitude")
                lon = location.get("longitude")
                if isinstance(lat, (int, float)) and isinstance(lon, (int, float)):
                    entry = {
                        "source": "transport.rest",
                        "ok": True,
                        "latitude": float(lat),
                        "longitude": float(lon),
                        "name": payload.get("name"),
                    }
                else:
                    entry["status_code"] = resp.status_code
            else:
                entry["status_code"] = resp.status_code
        except Exception as exc:  # pragma: no cover - network variability
            entry["error"] = str(exc)
        cache[eva] = entry
        if i % 25 == 0 or i == len(missing):
            save_coord_cache(cache)
            print(f"Fetched coordinates for {i}/{len(missing)} stations")
        time.sleep(0.05)

    save_coord_cache(cache)
    return cache


def enrich_with_coords(origins_df: pd.DataFrame, segments_df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, Any]]:
    needed_evas = list(origins_df["eva"].unique()) + list(segments_df["from_eva"].unique()) + list(
        segments_df["to_eva"].unique()
    )
    coords = fetch_station_coords(needed_evas)

    origins_df = origins_df.copy()
    origins_df["latitude"] = origins_df["eva"].map(lambda eva: coords.get(eva, {}).get("latitude"))
    origins_df["longitude"] = origins_df["eva"].map(lambda eva: coords.get(eva, {}).get("longitude"))
    origins_df = origins_df.dropna(subset=["latitude", "longitude"])

    segments_df = segments_df.copy()
    segments_df["from_latitude"] = segments_df["from_eva"].map(lambda eva: coords.get(eva, {}).get("latitude"))
    segments_df["from_longitude"] = segments_df["from_eva"].map(lambda eva: coords.get(eva, {}).get("longitude"))
    segments_df["to_latitude"] = segments_df["to_eva"].map(lambda eva: coords.get(eva, {}).get("latitude"))
    segments_df["to_longitude"] = segments_df["to_eva"].map(lambda eva: coords.get(eva, {}).get("longitude"))
    segments_df = segments_df.dropna(
        subset=["from_latitude", "from_longitude", "to_latitude", "to_longitude"]
    )

    coord_summary = {
        "origin_points_with_coords": int(len(origins_df)),
        "segments_with_coords": int(len(segments_df)),
        "coord_cache_entries": int(len(coords)),
    }
    return origins_df, segments_df, coord_summary


def build_culprit_ranking(origins_df: pd.DataFrame) -> pd.DataFrame:
    return (
        origins_df.groupby(["station_name"], as_index=False)
        .agg(
            total_rides=("ride_count", "sum"),
            distinct_origin_reasons=("origin_code", "nunique"),
            representative_eva=("eva", "first"),
            latitude=("latitude", "first"),
            longitude=("longitude", "first"),
        )
        .sort_values(["total_rides", "distinct_origin_reasons", "station_name"], ascending=[False, False, True])
    )


def maplibre_shell_css(panel_width_px: int) -> str:
    return f"""
    @import url('https://fonts.googleapis.com/css2?family=Instrument+Sans:wght@400;500;600;700&display=swap');
    :root {{
      --bg: #f6efe6;
      --panel: rgba(255, 255, 255, 0.74);
      --panel-strong: rgba(255, 255, 255, 0.84);
      --ink: #121212;
      --muted: #6f6f6f;
      --origin: #c4552d;
      --origin-dark: #7d2814;
      --path: #4b7895;
      --path-glow: rgba(75, 120, 149, 0.22);
      --border: rgba(18, 18, 18, 0.08);
      --shadow: 0 12px 42px rgba(18, 18, 18, 0.12);
    }}
    html, body {{
      margin: 0;
      height: 100%;
      background: var(--bg);
      color: var(--ink);
      font-family: "Instrument Sans", "Avenir Next", "Helvetica Neue", Arial, sans-serif;
    }}
    body {{
      overflow: hidden;
    }}
    #map {{
      position: absolute;
      inset: 0;
      height: 100%;
      width: 100%;
      background: var(--bg);
    }}
    .top-bar {{
      position: absolute;
      top: 12px;
      left: 12px;
      z-index: 900;
      width: min({panel_width_px}px, calc(100vw - 24px));
      pointer-events: none;
    }}
    .top-bar-inner {{
      max-height: calc(100vh - 24px);
      overflow-y: auto;
      pointer-events: auto;
      padding: 10px 0 0;
      background: var(--panel);
      backdrop-filter: blur(16px);
      -webkit-backdrop-filter: blur(16px);
      border: 1px solid var(--border);
      border-radius: 14px;
      box-shadow: var(--shadow);
    }}
    .top-bar-header {{
      padding: 0 16px 12px;
      border-bottom: 1px solid rgba(18, 18, 18, 0.06);
      display: flex;
      align-items: baseline;
      justify-content: space-between;
      gap: 10px;
    }}
    .eyebrow {{
      text-transform: uppercase;
      letter-spacing: 0.08em;
      font-size: 10px;
      color: var(--muted);
      margin-bottom: 6px;
    }}
    .top-bar-title {{
      margin: 0;
      font-size: 18px;
      line-height: 1.08;
      letter-spacing: -0.03em;
      font-weight: 600;
      color: #000;
    }}
    .top-bar-meta {{
      font-size: 11px;
      color: #999;
      white-space: nowrap;
      flex-shrink: 0;
    }}
    h1 {{
      margin: 0 0 8px;
      font-size: 22px;
      line-height: 1.08;
      letter-spacing: -0.03em;
      font-weight: 600;
    }}
    p {{
      margin: 0 0 12px;
      font-size: 13px;
      line-height: 1.45;
      color: #444;
    }}
    .chip-grid {{
      display: grid;
      grid-template-columns: repeat(3, minmax(0, 1fr));
      gap: 8px;
      margin: 12px 16px;
    }}
    .chip {{
      padding: 10px 12px;
      background: var(--panel-strong);
      border: 1px solid var(--border);
      border-radius: 10px;
    }}
    .chip strong {{
      display: block;
      font-size: 20px;
      line-height: 1;
      margin-bottom: 3px;
      color: #111;
    }}
    .chip span {{
      display: block;
      font-size: 11px;
      line-height: 1.3;
      color: #555;
    }}
    .legend {{
      display: grid;
      gap: 8px;
      margin: 12px 16px 20px;
    }}
    .legend div {{
      display: flex;
      gap: 10px;
      align-items: center;
      font-size: 12px;
      color: #343434;
    }}
    .swatch {{
      width: 14px;
      height: 14px;
      border-radius: 999px;
    }}
    .line-swatch {{
      width: 18px;
      height: 4px;
      border-radius: 99px;
    }}
    .section-title {{
      margin: 18px 16px 6px;
      font-size: 11px;
      font-weight: 600;
      letter-spacing: 0.06em;
      text-transform: uppercase;
      color: var(--muted);
    }}
    .sample, .item {{
      padding: 10px 16px;
      border-top: 1px solid rgba(18, 18, 18, 0.06);
      font-size: 12px;
      color: #333;
    }}
    .city-row {{
      display: flex;
      align-items: center;
      gap: 0;
      padding-bottom: 10px;
    }}
    .row-label {{
      font-size: 10px;
      text-transform: uppercase;
      letter-spacing: 0.08em;
      color: #999;
      writing-mode: vertical-lr;
      transform: rotate(180deg);
      padding: 0 6px 0 10px;
      flex-shrink: 0;
      user-select: none;
    }}
    .city-scroll {{
      display: flex;
      gap: 4px;
      overflow-x: auto;
      overflow-y: hidden;
      padding: 2px 12px 2px 0;
      scrollbar-width: none;
      -ms-overflow-style: none;
    }}
    .city-scroll::-webkit-scrollbar {{
      display: none;
    }}
    .city-card {{
      flex-shrink: 0;
      display: flex;
      flex-direction: column;
      gap: 3px;
      padding: 8px 10px;
      border-radius: 8px;
      border: 2px solid transparent;
      min-width: 110px;
      background: rgba(0, 0, 0, 0.04);
    }}
    .city-card.active {{
      border-color: #000;
      background: rgba(0, 0, 0, 0.04);
    }}
    .city-card-value {{
      font-size: 18px;
      font-weight: 600;
      color: #000;
      line-height: 1.1;
    }}
    .city-card-name {{
      font-size: 10px;
      font-weight: 600;
      color: #000;
      white-space: nowrap;
      line-height: 1.1;
    }}
    .city-card-region {{
      font-size: 9px;
      color: #999;
      line-height: 1.2;
      letter-spacing: 0;
    }}
    .item-grid {{
      display: grid;
      grid-template-columns: 1fr 1fr;
      gap: 0;
    }}
    .sample strong, .item strong {{
      display: block;
      margin-bottom: 4px;
      font-size: 13px;
      color: #111;
    }}
    .muted {{
      color: var(--muted);
    }}
    .attribution {{
      position: absolute;
      right: 12px;
      bottom: 12px;
      z-index: 900;
      padding: 5px 8px;
      border-radius: 10px;
      background: rgba(255, 255, 255, 0.74);
      backdrop-filter: blur(12px);
      -webkit-backdrop-filter: blur(12px);
      border: 1px solid var(--border);
      color: var(--muted);
      font-size: 10px;
    }}
    .maplibregl-ctrl-logo,
    .maplibregl-ctrl-attrib {{
      display: none !important;
    }}
    .maplibregl-popup-content {{
      border-radius: 10px;
      padding: 12px 14px;
      font-family: "Instrument Sans", "Avenir Next", "Helvetica Neue", Arial, sans-serif;
      box-shadow: 0 8px 28px rgba(18, 18, 18, 0.14);
    }}
    .popup-title {{
      margin: 0 0 4px;
      font-size: 14px;
      font-weight: 600;
      color: #111;
    }}
    .popup-sub {{
      margin: 0;
      font-size: 12px;
      color: #5f5f5f;
      line-height: 1.4;
    }}
    .maplibregl-ctrl-top-right {{
      top: 12px;
      right: 12px;
    }}
    .maplibregl-ctrl-group {{
      border-radius: 12px;
      overflow: hidden;
      box-shadow: 0 8px 28px rgba(18, 18, 18, 0.12);
      border: 1px solid var(--border);
      background: rgba(255, 255, 255, 0.82);
      backdrop-filter: blur(16px);
      -webkit-backdrop-filter: blur(16px);
    }}
    .maplibregl-ctrl-group button {{
      width: 34px;
      height: 34px;
    }}
    @media (max-width: 960px) {{
      .top-bar {{
        width: calc(100vw - 24px);
      }}
      .chip-grid {{
        grid-template-columns: 1fr;
      }}
      .item-grid {{
        grid-template-columns: 1fr;
      }}
    }}
    """


def maplibre_basemap_style_expr() -> str:
    return """
    const STYLE = {
      version: 8,
      sources: {
        cartoBase: {
          type: 'raster',
          tiles: [
            'https://a.basemaps.cartocdn.com/rastertiles/voyager_nolabels/{z}/{x}/{y}@2x.png',
            'https://b.basemaps.cartocdn.com/rastertiles/voyager_nolabels/{z}/{x}/{y}@2x.png',
            'https://c.basemaps.cartocdn.com/rastertiles/voyager_nolabels/{z}/{x}/{y}@2x.png',
            'https://d.basemaps.cartocdn.com/rastertiles/voyager_nolabels/{z}/{x}/{y}@2x.png'
          ],
          tileSize: 256,
          maxzoom: 20
        },
        cartoLabels: {
          type: 'raster',
          tiles: [
            'https://a.basemaps.cartocdn.com/rastertiles/voyager_only_labels/{z}/{x}/{y}@2x.png',
            'https://b.basemaps.cartocdn.com/rastertiles/voyager_only_labels/{z}/{x}/{y}@2x.png',
            'https://c.basemaps.cartocdn.com/rastertiles/voyager_only_labels/{z}/{x}/{y}@2x.png',
            'https://d.basemaps.cartocdn.com/rastertiles/voyager_only_labels/{z}/{x}/{y}@2x.png'
          ],
          tileSize: 256,
          maxzoom: 20
        }
      },
      layers: [
        {
          id: 'background',
          type: 'background',
          paint: { 'background-color': '#f6efe6' }
        },
        {
          id: 'carto-base',
          type: 'raster',
          source: 'cartoBase',
          paint: { 'raster-opacity': 1 }
        }
      ]
    };
    """


def render_culprit_station_map(
    station_name: str,
    culprit_ranking_df: pd.DataFrame,
    origins_df: pd.DataFrame,
    trace_segments_df: pd.DataFrame,
    out_path: Path,
    year: int,
    month: int,
) -> None:
    culprit_row = culprit_ranking_df[culprit_ranking_df["station_name"] == station_name].iloc[0]
    station_traces = trace_segments_df[trace_segments_df["origin_station_name"] == station_name].copy()
    station_segments = (
        station_traces.groupby(
            ["from_eva", "to_eva", "from_station_name", "to_station_name"], as_index=False
        )
        .agg(
            ride_count=("train_line_ride_id", "nunique"),
            dominant_inherited_label=("dominant_inherited_label", lambda s: Counter(s).most_common(1)[0][0]),
        )
        .sort_values(["ride_count", "from_station_name", "to_station_name"], ascending=[False, True, True])
    )

    needed_evas = list(station_segments["from_eva"].unique()) + list(station_segments["to_eva"].unique())
    coords = fetch_station_coords(needed_evas)
    station_segments["from_latitude"] = station_segments["from_eva"].map(lambda eva: coords.get(eva, {}).get("latitude"))
    station_segments["from_longitude"] = station_segments["from_eva"].map(lambda eva: coords.get(eva, {}).get("longitude"))
    station_segments["to_latitude"] = station_segments["to_eva"].map(lambda eva: coords.get(eva, {}).get("latitude"))
    station_segments["to_longitude"] = station_segments["to_eva"].map(lambda eva: coords.get(eva, {}).get("longitude"))
    station_segments = station_segments.dropna(
        subset=["from_latitude", "from_longitude", "to_latitude", "to_longitude"]
    )

    origin_reasons_df = (
        origins_df[origins_df["station_name"] == station_name]
        .groupby(["origin_label"], as_index=False)
        .agg(ride_count=("ride_count", "sum"))
        .sort_values(["ride_count", "origin_label"], ascending=[False, True])
    )
    top_destinations_df = (
        station_traces.groupby(["farthest_inherited_station_name"], as_index=False)
        .agg(ride_count=("train_line_ride_id", "nunique"))
        .sort_values(["ride_count", "farthest_inherited_station_name"], ascending=[False, True])
    )

    segment_max = float(station_segments["ride_count"].max()) if len(station_segments) else 1.0
    segment_features = [
        {
            "type": "Feature",
            "geometry": {
                "type": "LineString",
                "coordinates": [
                    [float(row.from_longitude), float(row.from_latitude)],
                    [float(row.to_longitude), float(row.to_latitude)],
                ],
            },
            "properties": {
                "fromStation": row.from_station_name,
                "toStation": row.to_station_name,
                "rideCount": int(row.ride_count),
                "dominantInheritedLabel": row.dominant_inherited_label,
                "weight": round(1.4 + 7.2 * math.sqrt(float(row.ride_count) / segment_max), 3),
                "glowWeight": round(4.4 + 10.5 * math.sqrt(float(row.ride_count) / segment_max), 3),
                "opacity": round(0.28 + 0.58 * math.sqrt(float(row.ride_count) / segment_max), 3),
            },
        }
        for row in station_segments.itertuples(index=False)
    ]
    culprit_feature = {
        "type": "Feature",
        "geometry": {
            "type": "Point",
            "coordinates": [float(culprit_row.longitude), float(culprit_row.latitude)],
        },
        "properties": {
            "station": station_name,
            "rides": int(culprit_row.total_rides),
            "radius": 17,
        },
    }
    bounds = []
    for feature in segment_features:
        bounds.extend(feature["geometry"]["coordinates"])
    bounds.append(culprit_feature["geometry"]["coordinates"])

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Hauptschuldiger Bahnhof {station_name}</title>
  <link
    href="https://unpkg.com/maplibre-gl@4.7.1/dist/maplibre-gl.css"
    rel="stylesheet"
  />
  <style>
    {maplibre_shell_css(520)}
  </style>
</head>
<body>
  <main id="map"></main>
  <div class="top-bar">
    <div class="top-bar-inner">
      <div class="top-bar-header">
        <div>
          <div class="eyebrow">Hauptschuldiger Bahnhof {year}-{month:02d}</div>
          <div class="top-bar-title">{station_name}</div>
        </div>
        <div class="top-bar-meta">first visible origin in later inherited delay traces</div>
      </div>
      <div class="city-row">
        <span class="row-label">Facts</span>
        <div class="city-scroll">
          <div class="city-card active"><span class="city-card-value">{int(culprit_row.total_rides):,}</span><span class="city-card-name">Traced rides</span><span class="city-card-region">started here</span></div>
          <div class="city-card"><span class="city-card-value">{int(culprit_row.distinct_origin_reasons)}</span><span class="city-card-name">Reason families</span><span class="city-card-region">origin codes visible here</span></div>
          <div class="city-card"><span class="city-card-value">{len(station_segments):,}</span><span class="city-card-name">Segments</span><span class="city-card-region">carrying inherited delay</span></div>
        </div>
      </div>
      <div class="city-row">
        <span class="row-label">Origin</span>
        <div class="city-scroll">
          {''.join(f'<div class="city-card{" active" if idx == 0 else ""}"><span class="city-card-value">{int(row.ride_count):,}</span><span class="city-card-name">{row.origin_label}</span><span class="city-card-region">rides beginning here</span></div>' for idx, row in enumerate(origin_reasons_df.head(8).itertuples(index=False)))}
        </div>
      </div>
      <div class="city-row">
        <span class="row-label">Traces</span>
        <div class="city-scroll">
          {''.join(f'<div class="city-card{" active" if idx == 0 else ""}"><span class="city-card-value">{int(row.ride_count):,}</span><span class="city-card-name">{row.farthest_inherited_station_name}</span><span class="city-card-region">farthest inherited destination</span></div>' for idx, row in enumerate(top_destinations_df.head(8).itertuples(index=False)))}
        </div>
      </div>
      <div class="item">
        <strong>About this view</strong>
        <div class="muted">First visible origin on a ride, then downstream route segments on that same ride where inherited-delay codes appear. It is not a proven physical root-cause graph.</div>
      </div>
    </div>
  </div>
  <div class="attribution">&copy; OpenStreetMap &middot; CARTO &middot; MapLibre</div>
  <script
    src="https://unpkg.com/maplibre-gl@4.7.1/dist/maplibre-gl.js"
  ></script>
  <script>
    {maplibre_basemap_style_expr()}
    const SEGMENTS = {{
      type: 'FeatureCollection',
      features: {json.dumps(segment_features, ensure_ascii=False)}
    }};
    const CULPRIT = {{
      type: 'FeatureCollection',
      features: [{json.dumps(culprit_feature, ensure_ascii=False)}]
    }};
    const FIT_BOUNDS = {json.dumps(bounds, ensure_ascii=False)};

    const map = new maplibregl.Map({{
      container: 'map',
      style: STYLE,
      center: [{float(culprit_row.longitude)}, {float(culprit_row.latitude)}],
      zoom: 7,
      minZoom: 4,
      maxZoom: 18,
      renderWorldCopies: false,
      attributionControl: false
    }});

    map.addControl(new maplibregl.NavigationControl({{ showCompass: false }}), 'top-right');

    let popup = null;

    map.on('load', () => {{
      map.addSource('segments', {{ type: 'geojson', data: SEGMENTS }});
      map.addSource('culprit', {{ type: 'geojson', data: CULPRIT }});

      map.addLayer({{
        id: 'segments-glow',
        type: 'line',
        source: 'segments',
        paint: {{
          'line-color': '#9ab7ca',
          'line-opacity': ['*', ['get', 'opacity'], 0.22],
          'line-width': ['get', 'glowWeight'],
          'line-blur': 2
        }}
      }});

      map.addLayer({{
        id: 'segments-core',
        type: 'line',
        source: 'segments',
        paint: {{
          'line-color': '#4b7895',
          'line-opacity': ['get', 'opacity'],
          'line-width': ['get', 'weight']
        }}
      }});

      map.addLayer({{
        id: 'carto-labels',
        type: 'raster',
        source: 'cartoLabels',
        paint: {{ 'raster-opacity': 1 }}
      }});

      map.addLayer({{
        id: 'culprit-point',
        type: 'circle',
        source: 'culprit',
        paint: {{
          'circle-radius': ['get', 'radius'],
          'circle-color': '#c4552d',
          'circle-stroke-color': '#7d2814',
          'circle-stroke-width': 1.4,
          'circle-opacity': 0.9
        }}
      }});

      const bounds = FIT_BOUNDS.reduce((acc, coord) => acc.extend(coord), new maplibregl.LngLatBounds(FIT_BOUNDS[0], FIT_BOUNDS[0]));
      map.fitBounds(bounds, {{
        padding: {{ top: 48, right: 48, bottom: 48, left: 580 }},
        duration: 0
      }});
    }});

    function openPopup(lngLat, html) {{
      if (popup) popup.remove();
      popup = new maplibregl.Popup({{ closeButton: false, closeOnClick: false, offset: 12 }})
        .setLngLat(lngLat)
        .setHTML(html)
        .addTo(map);
    }}

    map.on('mouseenter', 'segments-core', (event) => {{
      map.getCanvas().style.cursor = 'pointer';
      const feature = event.features && event.features[0];
      if (!feature) return;
      openPopup(event.lngLat, `
        <div class="popup-title">${{feature.properties.fromStation}} -> ${{feature.properties.toStation}}</div>
        <p class="popup-sub">${{Number(feature.properties.rideCount).toLocaleString()}} culprit rides carried inherited delay here</p>
        <p class="popup-sub">Dominant inherited label: ${{feature.properties.dominantInheritedLabel}}</p>
      `);
    }});

    map.on('mouseleave', 'segments-core', () => {{
      map.getCanvas().style.cursor = '';
      if (popup) popup.remove();
      popup = null;
    }});

    map.on('mouseenter', 'culprit-point', (event) => {{
      map.getCanvas().style.cursor = 'pointer';
      const feature = event.features && event.features[0];
      if (!feature) return;
      openPopup(event.lngLat, `
        <div class="popup-title">${{feature.properties.station}}</div>
        <p class="popup-sub">${{Number(feature.properties.rides).toLocaleString()}} traced rides started here</p>
      `);
    }});

    map.on('mouseleave', 'culprit-point', () => {{
      map.getCanvas().style.cursor = '';
      if (popup) popup.remove();
      popup = null;
    }});
  </script>
</body>
</html>
"""
    out_path.write_text(html, encoding="utf-8")


def render_map_html(
    origins_df: pd.DataFrame,
    segments_df: pd.DataFrame,
    samples_df: pd.DataFrame,
    summary: dict[str, Any],
    out_path: Path,
    year: int,
    month: int,
    top_origins: int,
    top_segments: int,
) -> None:
    top_origins_df = origins_df.head(top_origins).copy()
    top_segments_df = segments_df.head(top_segments).copy()
    top_samples_df = samples_df.head(12).copy()

    origin_max = float(top_origins_df["ride_count"].max()) if len(top_origins_df) else 1.0
    segment_max = float(top_segments_df["ride_count"].max()) if len(top_segments_df) else 1.0

    origin_features = [
        {
            "type": "Feature",
            "geometry": {
                "type": "Point",
                "coordinates": [float(row.longitude), float(row.latitude)],
            },
            "properties": {
                "station": row.station_name,
                "eva": row.eva,
                "originCode": row.origin_code,
                "originLabel": row.origin_label,
                "rideCount": int(row.ride_count),
                "radius": round(4.5 + 12.5 * math.sqrt(float(row.ride_count) / origin_max), 3),
            },
        }
        for row in top_origins_df.itertuples(index=False)
    ]
    segment_features = [
        {
            "type": "Feature",
            "geometry": {
                "type": "LineString",
                "coordinates": [
                    [float(row.from_longitude), float(row.from_latitude)],
                    [float(row.to_longitude), float(row.to_latitude)],
                ],
            },
            "properties": {
                "fromStation": row.from_station_name,
                "toStation": row.to_station_name,
                "fromEva": row.from_eva,
                "toEva": row.to_eva,
                "rideCount": int(row.ride_count),
                "weight": round(1.1 + 6.8 * math.sqrt(float(row.ride_count) / segment_max), 3),
                "glowWeight": round(3.8 + 9.0 * math.sqrt(float(row.ride_count) / segment_max), 3),
                "opacity": round(0.24 + 0.56 * math.sqrt(float(row.ride_count) / segment_max), 3),
            },
        }
        for row in top_segments_df.itertuples(index=False)
    ]
    samples_payload = top_samples_df.to_dict(orient="records")
    bounds = [feature["geometry"]["coordinates"] for feature in origin_features]
    for feature in segment_features:
        bounds.extend(feature["geometry"]["coordinates"])

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Inherited Delay Map {year}-{month:02d}</title>
  <link
    href="https://unpkg.com/maplibre-gl@4.7.1/dist/maplibre-gl.css"
    rel="stylesheet"
  />
  <style>
    {maplibre_shell_css(520)}
  </style>
</head>
<body>
  <main id="map"></main>
  <div class="top-bar">
    <div class="top-bar-inner">
      <div class="top-bar-header">
        <div>
          <div class="eyebrow">Pilot Map {year}-{month:02d}</div>
          <div class="top-bar-title">Where delay starts, and where it gets inherited.</div>
        </div>
        <div class="top-bar-meta">self-made origin point + downstream inherited traces</div>
      </div>
      <div class="city-row">
        <span class="row-label">Facts</span>
        <div class="city-scroll">
          <div class="city-card active"><span class="city-card-value">{summary['rides_with_trace']:,}</span><span class="city-card-name">Traced rides</span><span class="city-card-region">origin then inherited delay</span></div>
          <div class="city-card"><span class="city-card-value">{summary['unique_origin_points']:,}</span><span class="city-card-name">Origin points</span><span class="city-card-region">station / reason combinations</span></div>
          <div class="city-card"><span class="city-card-value">{summary['unique_segments']:,}</span><span class="city-card-name">Segments</span><span class="city-card-region">inherited route traces</span></div>
        </div>
      </div>
      <div class="legend">
        <div><span class="swatch" style="background: var(--origin);"></span> first visible self-made stop on a ride</div>
        <div><span class="line-swatch" style="background: var(--path);"></span> downstream ride path carrying inherited delay</div>
      </div>
      <div class="city-row">
        <span class="row-label">Samples</span>
        <div class="city-scroll">
        {''.join(
            f'''<div class="city-card{" active" if idx == 0 else ""}"><span class="city-card-value">{sample["downstream_inherited_stop_count"]}</span><span class="city-card-name">{sample["origin_station_name"]} -> {sample["farthest_inherited_station_name"]}</span><span class="city-card-region">{sample["origin_label"]}; dominant inherited: {sample["dominant_inherited_label"]}</span></div>'''
            for idx, sample in enumerate(samples_payload[:10])
        )}
        </div>
      </div>
      <div class="item">
        <strong>About this view</strong>
        <div class="muted">
          First visible self-made problem on a ride, then later route segments on that same ride with inherited-delay codes.
          It is a ride-level propagation view, not a proven physical root-cause graph.
        </div>
      </div>
    </div>
  </div>
  <div class="attribution">&copy; OpenStreetMap &middot; CARTO &middot; MapLibre</div>
  <script
    src="https://unpkg.com/maplibre-gl@4.7.1/dist/maplibre-gl.js"
  ></script>
  <script>
    {maplibre_basemap_style_expr()}
    const ORIGINS = {{
      type: 'FeatureCollection',
      features: {json.dumps(origin_features, ensure_ascii=False)}
    }};
    const SEGMENTS = {{
      type: 'FeatureCollection',
      features: {json.dumps(segment_features, ensure_ascii=False)}
    }};
    const FIT_BOUNDS = {json.dumps(bounds, ensure_ascii=False)};

    const map = new maplibregl.Map({{
      container: 'map',
      style: STYLE,
      center: [10.3, 51.0],
      zoom: 6,
      minZoom: 4,
      maxZoom: 18,
      renderWorldCopies: false,
      attributionControl: false
    }});

    map.addControl(new maplibregl.NavigationControl({{ showCompass: false }}), 'top-right');

    let popup = null;

    map.on('load', () => {{
      map.addSource('segments', {{ type: 'geojson', data: SEGMENTS }});
      map.addSource('origins', {{ type: 'geojson', data: ORIGINS }});

      map.addLayer({{
        id: 'segments-glow',
        type: 'line',
        source: 'segments',
        paint: {{
          'line-color': '#9ab7ca',
          'line-opacity': ['*', ['get', 'opacity'], 0.22],
          'line-width': ['get', 'glowWeight'],
          'line-blur': 2
        }}
      }});

      map.addLayer({{
        id: 'segments-core',
        type: 'line',
        source: 'segments',
        paint: {{
          'line-color': '#4b7895',
          'line-opacity': ['get', 'opacity'],
          'line-width': ['get', 'weight']
        }}
      }});

      map.addLayer({{
        id: 'carto-labels',
        type: 'raster',
        source: 'cartoLabels',
        paint: {{ 'raster-opacity': 1 }}
      }});

      map.addLayer({{
        id: 'origins-points',
        type: 'circle',
        source: 'origins',
        paint: {{
          'circle-radius': ['get', 'radius'],
          'circle-color': '#c4552d',
          'circle-stroke-color': '#7d2814',
          'circle-stroke-width': 1,
          'circle-opacity': 0.86
        }}
      }});

      if (FIT_BOUNDS.length > 0) {{
        const bounds = FIT_BOUNDS.reduce((acc, coord) => acc.extend(coord), new maplibregl.LngLatBounds(FIT_BOUNDS[0], FIT_BOUNDS[0]));
        map.fitBounds(bounds, {{
          padding: {{ top: 48, right: 48, bottom: 48, left: 580 }},
          duration: 0
        }});
      }}
    }});

    function openPopup(lngLat, html) {{
      if (popup) popup.remove();
      popup = new maplibregl.Popup({{ closeButton: false, closeOnClick: false, offset: 12 }})
        .setLngLat(lngLat)
        .setHTML(html)
        .addTo(map);
    }}

    map.on('mouseenter', 'segments-core', (event) => {{
      map.getCanvas().style.cursor = 'pointer';
      const feature = event.features && event.features[0];
      if (!feature) return;
      openPopup(event.lngLat, `
        <div class="popup-title">${{feature.properties.fromStation}} -> ${{feature.properties.toStation}}</div>
        <p class="popup-sub">${{Number(feature.properties.rideCount).toLocaleString()}} rides carried inherited delay here</p>
      `);
    }});

    map.on('mouseleave', 'segments-core', () => {{
      map.getCanvas().style.cursor = '';
      if (popup) popup.remove();
      popup = null;
    }});

    map.on('mouseenter', 'origins-points', (event) => {{
      map.getCanvas().style.cursor = 'pointer';
      const feature = event.features && event.features[0];
      if (!feature) return;
      openPopup(event.lngLat, `
        <div class="popup-title">${{feature.properties.station}}</div>
        <p class="popup-sub">First visible origin: ${{feature.properties.originLabel}}</p>
        <p class="popup-sub">${{Number(feature.properties.rideCount).toLocaleString()}} rides</p>
      `);
    }});

    map.on('mouseleave', 'origins-points', () => {{
      map.getCanvas().style.cursor = '';
      if (popup) popup.remove();
      popup = null;
    }});
  </script>
</body>
</html>
"""
    out_path.write_text(html, encoding="utf-8")


def write_summary_report(
    out_path: Path,
    year: int,
    month: int,
    raw_event_count: int,
    joined_event_count: int,
    origin_df: pd.DataFrame,
    segments_df: pd.DataFrame,
    samples_df: pd.DataFrame,
    summary: dict[str, Any],
) -> None:
    top_origins = origin_df.head(10)
    top_segments = segments_df.head(10)
    lines = [
        f"# Inherited Delay Route Trace {year}-{month:02d}",
        "",
        "## Scope",
        "",
        f"- Target self-made codes: {', '.join(sorted(SELF_CODES))}",
        f"- Target inherited codes: {', '.join(sorted(INHERITED_CODES))}",
        f"- Extracted stop-level raw events after dedupe: {raw_event_count:,}",
        f"- Joined stop-level events with processed ride context: {joined_event_count:,}",
        f"- Rides with a visible self-made origin and downstream inherited delay: {summary['rides_with_trace']:,}",
        f"- Unique origin point/reason combinations: {summary['unique_origin_points']:,}",
        f"- Unique downstream route segments: {summary['unique_segments']:,}",
        "",
        "## Top Origin Points",
        "",
    ]
    if len(top_origins):
        lines.append("| station_name | origin_label | ride_count |")
        lines.append("| --- | --- | --- |")
        for row in top_origins.itertuples(index=False):
            lines.append(f"| {row.station_name} | {row.origin_label} | {row.ride_count} |")
    else:
        lines.append("No origin points found.")

    lines.extend(["", "## Top Inherited Segments", ""])
    if len(top_segments):
        lines.append("| from_station_name | to_station_name | ride_count |")
        lines.append("| --- | --- | --- |")
        for row in top_segments.itertuples(index=False):
            lines.append(f"| {row.from_station_name} | {row.to_station_name} | {row.ride_count} |")
    else:
        lines.append("No inherited segments found.")

    lines.extend(["", "## Sample Ride Traces", ""])
    if len(samples_df):
        lines.append(
            "| origin_station_name | origin_label | farthest_inherited_station_name | downstream_inherited_stop_count | dominant_inherited_label |"
        )
        lines.append("| --- | --- | --- | --- | --- |")
        for row in samples_df.head(12).itertuples(index=False):
            lines.append(
                f"| {row.origin_station_name} | {row.origin_label} | {row.farthest_inherited_station_name} | "
                f"{row.downstream_inherited_stop_count} | {row.dominant_inherited_label} |"
            )
    else:
        lines.append("No sample rides found.")

    out_path.write_text("\n".join(lines), encoding="utf-8")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--year", type=int, default=2025)
    parser.add_argument("--month", type=int, default=7)
    parser.add_argument("--out-dir", type=Path, default=Path("analysis_output"))
    parser.add_argument("--top-origins", type=int, default=250)
    parser.add_argument("--top-segments", type=int, default=600)
    parser.add_argument("--culprit-station", default="auto")
    return parser.parse_args()


def slugify_ascii(value: str) -> str:
    replacements = {
        "ä": "ae",
        "ö": "oe",
        "ü": "ue",
        "Ä": "ae",
        "Ö": "oe",
        "Ü": "ue",
        "ß": "ss",
    }
    for src, dst in replacements.items():
        value = value.replace(src, dst)
    value = value.lower()
    value = re.sub(r"[^a-z0-9]+", "_", value)
    value = value.strip("_")
    return value


def main() -> None:
    args = parse_args()
    args.out_dir.mkdir(parents=True, exist_ok=True)

    daily_paths = discover_daily_paths(args.year, args.month)
    local_files = cache_files(daily_paths)
    raw_events_df = iter_reason_events(local_files)
    joined_df = join_stop_context(raw_events_df)
    ride_ids = joined_df["train_line_ride_id"].dropna().astype(str).unique().tolist()
    routes_df = fetch_routes(ride_ids)
    routes = normalize_route(routes_df)
    origins_df, segments_df, samples_df, trace_segments_df, summary = compute_propagation(joined_df, routes)
    origins_df, segments_df, coord_summary = enrich_with_coords(origins_df, segments_df)
    culprit_ranking_df = build_culprit_ranking(origins_df)
    summary.update(coord_summary)

    prefix = f"inherited_delay_trace_{args.year}_{args.month:02d}"
    origins_path = args.out_dir / f"{prefix}_origins.csv"
    segments_path = args.out_dir / f"{prefix}_segments.csv"
    samples_path = args.out_dir / f"{prefix}_samples.csv"
    trace_segments_path = args.out_dir / f"{prefix}_trace_segments.csv"
    culprit_ranking_path = args.out_dir / f"{prefix}_culprit_ranking.csv"
    summary_path = args.out_dir / f"{prefix}_summary.json"
    report_path = args.out_dir / f"{prefix}_report.md"
    html_path = args.out_dir / f"{prefix}_map.html"
    culprit_station_name = (
        culprit_ranking_df.iloc[0]["station_name"] if args.culprit_station == "auto" else args.culprit_station
    )
    culprit_slug = slugify_ascii(culprit_station_name)
    culprit_html_path = args.out_dir / f"{prefix}_culprit_{culprit_slug}.html"

    origins_df.to_csv(origins_path, index=False)
    segments_df.to_csv(segments_path, index=False)
    samples_df.to_csv(samples_path, index=False)
    trace_segments_df.to_csv(trace_segments_path, index=False)
    culprit_ranking_df.to_csv(culprit_ranking_path, index=False)
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    write_summary_report(
        report_path,
        args.year,
        args.month,
        raw_event_count=len(raw_events_df),
        joined_event_count=len(joined_df),
        origin_df=origins_df,
        segments_df=segments_df,
        samples_df=samples_df,
        summary=summary,
    )
    render_map_html(
        origins_df,
        segments_df,
        samples_df,
        summary,
        html_path,
        args.year,
        args.month,
        top_origins=args.top_origins,
        top_segments=args.top_segments,
    )
    render_culprit_station_map(
        culprit_station_name,
        culprit_ranking_df,
        origins_df,
        trace_segments_df,
        culprit_html_path,
        args.year,
        args.month,
    )

    print(f"Wrote origins to {origins_path}")
    print(f"Wrote segments to {segments_path}")
    print(f"Wrote samples to {samples_path}")
    print(f"Wrote trace segments to {trace_segments_path}")
    print(f"Wrote culprit ranking to {culprit_ranking_path}")
    print(f"Wrote summary to {summary_path}")
    print(f"Wrote report to {report_path}")
    print(f"Wrote map to {html_path}")
    print(f"Wrote culprit station map to {culprit_html_path}")


if __name__ == "__main__":
    main()
