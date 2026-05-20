#!/usr/bin/env python3
"""Build an interactive map from live route connectivity samples."""

from __future__ import annotations

import argparse
import json
import math
import statistics
import time
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb


GERMANY_CENTER = [51.1657, 10.4515]


def parse_timestamp(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def decode_sample(raw: str) -> dict[str, Any] | None:
    try:
        sample = json.loads(raw)
    except json.JSONDecodeError:
        return None
    sample["_timestamp"] = parse_timestamp(sample.get("sampled_at_utc"))
    sample["_sort_key"] = sample["_timestamp"].timestamp() if sample["_timestamp"] else float("-inf")
    return sample


def load_samples_from_jsonl(path: Path) -> list[dict[str, Any]]:
    samples: list[dict[str, Any]] = []
    if not path.exists():
        return samples
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        sample = decode_sample(line)
        if sample:
            samples.append(sample)
    samples.sort(key=lambda row: row.get("_sort_key", float("-inf")))
    return samples


def load_samples_from_duckdb(path: Path, table: str) -> list[dict[str, Any]]:
    samples: list[dict[str, Any]] = []
    if not path.exists():
        return samples
    con = duckdb.connect(str(path), read_only=True)
    try:
        table_exists = con.execute(
            """
            SELECT COUNT(*) > 0
            FROM information_schema.tables
            WHERE table_schema = 'main' AND table_name = ?
            """,
            [table],
        ).fetchone()[0]
        if not table_exists:
            return samples
        rows = con.execute(
            f'SELECT raw_json FROM "{table.replace("\"", "\"\"")}" ORDER BY sampled_at_utc'
        ).fetchall()
        for (raw_json,) in rows:
            if not raw_json:
                continue
            sample = decode_sample(raw_json)
            if sample:
                samples.append(sample)
    finally:
        con.close()
    samples.sort(key=lambda row: row.get("_sort_key", float("-inf")))
    return samples


def ping_summary(sample: dict[str, Any]) -> dict[str, Any]:
    avg_ms: list[float] = []
    packet_loss_pct: list[float] = []
    host_metrics: list[dict[str, Any]] = []
    for ping in sample.get("ping") or []:
        metrics = ping.get("metrics") or {}
        host_entry = {
            "host": ping.get("host"),
            "avg_ms": metrics.get("avg_ms"),
            "packet_loss_pct": metrics.get("packet_loss_pct"),
            "min_ms": metrics.get("min_ms"),
            "max_ms": metrics.get("max_ms"),
            "jitter_ms": metrics.get("jitter_ms"),
        }
        host_metrics.append(host_entry)
        if isinstance(metrics.get("avg_ms"), (int, float)):
            avg_ms.append(float(metrics["avg_ms"]))
        if isinstance(metrics.get("packet_loss_pct"), (int, float)):
            packet_loss_pct.append(float(metrics["packet_loss_pct"]))
    return {
        "ping_avg_ms": round(statistics.mean(avg_ms), 2) if avg_ms else None,
        "packet_loss_pct": round(statistics.mean(packet_loss_pct), 2) if packet_loss_pct else None,
        "hosts": host_metrics,
    }


def normalize(value: float | None, good: float, ok: float, weak: float, bad: float) -> float | None:
    if value is None:
        return None
    if value >= good:
        return 100.0
    if value >= ok:
        return 75.0
    if value >= weak:
        return 50.0
    if value >= bad:
        return 25.0
    return 0.0


def normalize_inverse(value: float | None, good: float, ok: float, weak: float, bad: float) -> float | None:
    if value is None:
        return None
    if value <= good:
        return 100.0
    if value <= ok:
        return 75.0
    if value <= weak:
        return 50.0
    if value <= bad:
        return 25.0
    return 0.0


def compute_quality_score(point: dict[str, Any]) -> float | None:
    scores: list[float] = []
    download = point.get("download_mbps")
    upload = point.get("upload_mbps")
    ping = point.get("ping_avg_ms")
    packet_loss = point.get("packet_loss_pct")
    internet_state = point.get("internet_state")

    for score in (
        normalize(download, good=20.0, ok=8.0, weak=2.0, bad=0.5),
        normalize(upload, good=5.0, ok=2.0, weak=0.5, bad=0.1),
        normalize_inverse(ping, good=60.0, ok=120.0, weak=250.0, bad=500.0),
        normalize_inverse(packet_loss, good=0.5, ok=2.0, weak=10.0, bad=25.0),
    ):
        if score is not None:
            scores.append(score)

    if internet_state == "HIGH":
        scores.append(90.0)
    elif internet_state == "MIDDLE":
        scores.append(60.0)
    elif internet_state == "LOW":
        scores.append(25.0)
    elif internet_state == "NONE":
        scores.append(0.0)

    if not scores:
        return None
    return round(statistics.mean(scores), 1)


def sample_to_point(sample: dict[str, Any]) -> dict[str, Any] | None:
    portal = sample.get("portal_status") or {}
    trip = sample.get("trip_context") or {}
    lat = portal.get("latitude")
    lon = portal.get("longitude")
    if not isinstance(lat, (int, float)) or not isinstance(lon, (int, float)):
        return None

    ping = ping_summary(sample)
    point = {
        "timestamp": sample.get("sampled_at_utc"),
        "label": sample.get("label"),
        "lat": float(lat),
        "lon": float(lon),
        "segment_label": trip.get("segment_label"),
        "next_stop_name": trip.get("next_stop_name"),
        "final_station_name": trip.get("final_station_name"),
        "segment_progress_pct": trip.get("segment_progress_pct"),
        "route_progress_pct": trip.get("route_progress_pct"),
        "train_speed_kmh": portal.get("speed_kmh"),
        "internet_state": portal.get("internet"),
        "connectivity_current_state": portal.get("connectivity_current_state"),
        "connectivity_next_state": portal.get("connectivity_next_state"),
        "connectivity_remaining_seconds": portal.get("connectivity_remaining_seconds"),
        "download_mbps": (sample.get("download") or {}).get("mbps"),
        "upload_mbps": (sample.get("upload") or {}).get("mbps"),
        "ping_avg_ms": ping.get("ping_avg_ms"),
        "packet_loss_pct": ping.get("packet_loss_pct"),
        "ping_hosts": ping.get("hosts"),
        "ssid": (sample.get("network") or {}).get("ssid"),
        "tzn": portal.get("tzn"),
        "errors": sample.get("errors") or [],
    }
    point["quality_score"] = compute_quality_score(point)
    return point


def haversine_km(a: dict[str, Any], b: dict[str, Any]) -> float:
    lat1 = math.radians(a["lat"])
    lon1 = math.radians(a["lon"])
    lat2 = math.radians(b["lat"])
    lon2 = math.radians(b["lon"])
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    h = (
        math.sin(dlat / 2) ** 2
        + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2) ** 2
    )
    return 6371.0 * 2 * math.asin(math.sqrt(h))


def mean_or_none(values: list[float | None], digits: int = 2) -> float | None:
    cleaned = [float(value) for value in values if isinstance(value, (int, float))]
    if not cleaned:
        return None
    return round(statistics.mean(cleaned), digits)


def build_segments(points: list[dict[str, Any]], max_gap_minutes: float) -> list[dict[str, Any]]:
    segments: list[dict[str, Any]] = []
    max_gap_seconds = max_gap_minutes * 60.0

    for left, right in zip(points, points[1:]):
        left_ts = parse_timestamp(left.get("timestamp"))
        right_ts = parse_timestamp(right.get("timestamp"))
        if left_ts is None or right_ts is None:
            continue
        gap_seconds = (right_ts - left_ts).total_seconds()
        if gap_seconds <= 0 or gap_seconds > max_gap_seconds:
            continue
        if left.get("tzn") and right.get("tzn") and left["tzn"] != right["tzn"]:
            continue

        distance_km = round(haversine_km(left, right), 3)
        segment = {
            "coords": [[left["lat"], left["lon"]], [right["lat"], right["lon"]]],
            "timestamp_start": left.get("timestamp"),
            "timestamp_end": right.get("timestamp"),
            "label": left.get("label") or right.get("label"),
            "segment_label": right.get("segment_label") or left.get("segment_label"),
            "download_mbps": mean_or_none([left.get("download_mbps"), right.get("download_mbps")], 3),
            "upload_mbps": mean_or_none([left.get("upload_mbps"), right.get("upload_mbps")], 3),
            "ping_ms": mean_or_none([left.get("ping_avg_ms"), right.get("ping_avg_ms")], 1),
            "packet_loss_pct": mean_or_none([left.get("packet_loss_pct"), right.get("packet_loss_pct")], 1),
            "quality_score": mean_or_none([left.get("quality_score"), right.get("quality_score")], 1),
            "internet_state": right.get("internet_state") or left.get("internet_state"),
            "connectivity_current_state": right.get("connectivity_current_state") or left.get("connectivity_current_state"),
            "connectivity_next_state": right.get("connectivity_next_state") or left.get("connectivity_next_state"),
            "train_speed_kmh": mean_or_none([left.get("train_speed_kmh"), right.get("train_speed_kmh")], 1),
            "distance_km": distance_km,
            "ssid": right.get("ssid") or left.get("ssid"),
            "errors": (left.get("errors") or []) + (right.get("errors") or []),
            "from_segment_progress_pct": left.get("segment_progress_pct"),
            "to_segment_progress_pct": right.get("segment_progress_pct"),
            "from_route_progress_pct": left.get("route_progress_pct"),
            "to_route_progress_pct": right.get("route_progress_pct"),
        }
        segments.append(segment)
    return segments


def filter_points(
    samples: list[dict[str, Any]],
    label: str | None,
    route_contains: str | None,
) -> list[dict[str, Any]]:
    points: list[dict[str, Any]] = []
    for sample in samples:
        if label and sample.get("label") != label:
            continue
        point = sample_to_point(sample)
        if not point:
            continue
        if route_contains:
            text = " ".join(
                str(value or "")
                for value in (
                    point.get("segment_label"),
                    point.get("next_stop_name"),
                    point.get("final_station_name"),
                )
            ).casefold()
            if route_contains.casefold() not in text:
                continue
        points.append(point)
    return points


def build_title(points: list[dict[str, Any]], explicit_title: str | None) -> str:
    if explicit_title:
        return explicit_title
    if not points:
        return "DB Connectivity Map"
    first = points[0]
    last = points[-1]
    label = first.get("label") or "route"
    segment = last.get("segment_label") or first.get("segment_label") or "DB route"
    destination = last.get("final_station_name") or first.get("final_station_name") or ""
    return f"{label}: {segment} -> {destination}".strip(" ->")


def render_html(
    title: str,
    input_label: str,
    output_path: Path,
    points: list[dict[str, Any]],
    segments: list[dict[str, Any]],
    refresh_seconds: int | None,
) -> str:
    refresh_tag = (
        f'<meta http-equiv="refresh" content="{refresh_seconds}">\n'
        if refresh_seconds and refresh_seconds > 0
        else ""
    )
    payload = {
        "title": title,
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "input_path": input_label,
        "output_path": str(output_path.resolve()),
        "point_count": len(points),
        "segment_count": len(segments),
        "points": points,
        "segments": segments,
    }
    data_json = json.dumps(payload, ensure_ascii=True)
    return f"""<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8">
    <title>{title}</title>
    <meta name="viewport" content="width=device-width, initial-scale=1">
    {refresh_tag}<link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css" integrity="sha256-p4NxAoJBhIIN+hmNHrzRCf9tD/miZyoHS5obTRR9BMY=" crossorigin="">
    <style>
      :root {{
        --bg: #f5f1e8;
        --panel: rgba(255, 252, 245, 0.92);
        --ink: #1d2a33;
        --muted: #57656f;
        --accent: #c0392b;
        --border: rgba(29, 42, 51, 0.12);
      }}
      html, body {{
        margin: 0;
        height: 100%;
        font-family: "Avenir Next", "Segoe UI", sans-serif;
        color: var(--ink);
        background:
          radial-gradient(circle at 20% 20%, rgba(192,57,43,0.14), transparent 28%),
          radial-gradient(circle at 80% 30%, rgba(35,87,137,0.10), transparent 24%),
          linear-gradient(180deg, #f9f4ea 0%, #efe6d7 100%);
      }}
      body {{
        display: grid;
        grid-template-rows: auto 1fr;
      }}
      .topbar {{
        display: flex;
        gap: 16px;
        align-items: center;
        justify-content: space-between;
        padding: 14px 18px;
        background: var(--panel);
        backdrop-filter: blur(14px);
        border-bottom: 1px solid var(--border);
      }}
      .titleblock h1 {{
        margin: 0;
        font-size: 1.15rem;
        line-height: 1.2;
      }}
      .titleblock p {{
        margin: 4px 0 0;
        color: var(--muted);
        font-size: 0.9rem;
      }}
      .controls {{
        display: flex;
        gap: 10px;
        align-items: center;
        flex-wrap: wrap;
      }}
      .controls label {{
        font-size: 0.85rem;
        color: var(--muted);
      }}
      select {{
        border: 1px solid var(--border);
        background: white;
        padding: 8px 10px;
        border-radius: 999px;
        font: inherit;
      }}
      #map {{
        width: 100%;
        height: 100%;
      }}
      .leaflet-tooltip.route-tooltip {{
        background: rgba(22, 28, 34, 0.92);
        border: 0;
        color: white;
        box-shadow: 0 8px 30px rgba(0, 0, 0, 0.22);
        border-radius: 12px;
        padding: 10px 12px;
      }}
      .legend, .summary {{
        background: var(--panel);
        border: 1px solid var(--border);
        border-radius: 14px;
        box-shadow: 0 10px 24px rgba(0, 0, 0, 0.08);
      }}
      .legend {{
        padding: 12px;
        line-height: 1.4;
      }}
      .legend h3, .summary h3 {{
        margin: 0 0 8px;
        font-size: 0.9rem;
      }}
      .legend-row {{
        display: flex;
        align-items: center;
        gap: 8px;
        font-size: 0.82rem;
        color: var(--muted);
        margin: 4px 0;
      }}
      .swatch {{
        width: 14px;
        height: 14px;
        border-radius: 999px;
      }}
      .summary {{
        padding: 12px;
        max-width: 260px;
      }}
      .summary p {{
        margin: 4px 0;
        font-size: 0.82rem;
        color: var(--muted);
      }}
      .leaflet-control-attribution {{
        font-size: 10px;
      }}
      @media (max-width: 840px) {{
        .topbar {{
          flex-direction: column;
          align-items: flex-start;
        }}
      }}
    </style>
  </head>
  <body>
    <div class="topbar">
      <div class="titleblock">
        <h1>{title}</h1>
        <p>Input: {input_label} | Segments: {len(segments)} | Generated: {datetime.now().isoformat(timespec="seconds")}</p>
      </div>
      <div class="controls">
        <label for="colorBy">Color by</label>
        <select id="colorBy">
          <option value="quality_score">Overall quality</option>
          <option value="download_mbps">Download Mbps</option>
          <option value="upload_mbps">Upload Mbps</option>
          <option value="ping_ms">Ping ms</option>
          <option value="packet_loss_pct">Packet loss %</option>
        </select>
      </div>
    </div>
    <div id="map"></div>

    <script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js" integrity="sha256-20nQCchB9co0qIjJZRGuk2/Z9VM+kNiyxNV1lvTlZBo=" crossorigin=""></script>
    <script>
      const DATA = {data_json};
      const map = L.map('map', {{ zoomControl: true }});
      const tileLayer = L.tileLayer(
        'https://{{s}}.tile.openstreetmap.org/{{z}}/{{x}}/{{y}}.png',
        {{
          maxZoom: 18,
          attribution: '&copy; OpenStreetMap contributors'
        }}
      ).addTo(map);

      const germanyCenter = {json.dumps(GERMANY_CENTER)};
      const segmentLayer = L.layerGroup().addTo(map);
      const pointLayer = L.layerGroup().addTo(map);

      function fmt(value, suffix = '', digits = 1) {{
        if (value === null || value === undefined || Number.isNaN(value)) return 'n/a';
        return `${{Number(value).toFixed(digits)}}${{suffix}}`;
      }}

      function getColor(metric, colorBy) {{
        const palette = ['#8e1b1b', '#d35400', '#f1c40f', '#7cb342', '#1b8f4d'];
        if (metric === null || metric === undefined) return '#808b96';
        if (colorBy === 'quality_score') {{
          if (metric >= 85) return palette[4];
          if (metric >= 65) return palette[3];
          if (metric >= 45) return palette[2];
          if (metric >= 25) return palette[1];
          return palette[0];
        }}
        if (colorBy === 'download_mbps') {{
          if (metric >= 20) return palette[4];
          if (metric >= 8) return palette[3];
          if (metric >= 2) return palette[2];
          if (metric >= 0.5) return palette[1];
          return palette[0];
        }}
        if (colorBy === 'upload_mbps') {{
          if (metric >= 5) return palette[4];
          if (metric >= 2) return palette[3];
          if (metric >= 0.5) return palette[2];
          if (metric >= 0.1) return palette[1];
          return palette[0];
        }}
        if (colorBy === 'ping_ms') {{
          if (metric <= 60) return palette[4];
          if (metric <= 120) return palette[3];
          if (metric <= 250) return palette[2];
          if (metric <= 500) return palette[1];
          return palette[0];
        }}
        if (colorBy === 'packet_loss_pct') {{
          if (metric <= 0.5) return palette[4];
          if (metric <= 2) return palette[3];
          if (metric <= 10) return palette[2];
          if (metric <= 25) return palette[1];
          return palette[0];
        }}
        return '#57656f';
      }}

      function tooltipHtml(segment) {{
        const errorText = segment.errors && segment.errors.length
          ? `<p><strong>Warnings:</strong> ${{segment.errors.join(' | ')}}</p>`
          : '';
        return `
          <div>
            <div style="font-weight:700; margin-bottom:6px;">${{segment.segment_label || 'Unknown segment'}}</div>
            <div>${{segment.timestamp_start}} to ${{segment.timestamp_end}}</div>
            <div>Download: <strong>${{fmt(segment.download_mbps, ' Mbps', 2)}}</strong></div>
            <div>Upload: <strong>${{fmt(segment.upload_mbps, ' Mbps', 2)}}</strong></div>
            <div>Ping: <strong>${{fmt(segment.ping_ms, ' ms', 1)}}</strong></div>
            <div>Packet loss: <strong>${{fmt(segment.packet_loss_pct, '%', 1)}}</strong></div>
            <div>Train speed: <strong>${{fmt(segment.train_speed_kmh, ' km/h', 0)}}</strong></div>
            <div>Internet state: <strong>${{segment.internet_state || 'n/a'}}</strong></div>
            <div>Connectivity radar: <strong>${{segment.connectivity_current_state || 'n/a'}}</strong> next <strong>${{segment.connectivity_next_state || 'n/a'}}</strong></div>
            <div>Distance covered: <strong>${{fmt(segment.distance_km, ' km', 2)}}</strong></div>
            ${{errorText}}
          </div>
        `;
      }}

      function pointTooltip(point) {{
        const errors = point.errors && point.errors.length ? point.errors.join(' | ') : 'none';
        return `
          <div>
            <div style="font-weight:700; margin-bottom:6px;">${{point.segment_label || 'Sample point'}}</div>
            <div>${{point.timestamp}}</div>
            <div>Download: <strong>${{fmt(point.download_mbps, ' Mbps', 2)}}</strong></div>
            <div>Upload: <strong>${{fmt(point.upload_mbps, ' Mbps', 2)}}</strong></div>
            <div>Ping: <strong>${{fmt(point.ping_avg_ms, ' ms', 1)}}</strong></div>
            <div>Loss: <strong>${{fmt(point.packet_loss_pct, '%', 1)}}</strong></div>
            <div>Quality score: <strong>${{fmt(point.quality_score, '', 0)}}</strong></div>
            <div>Warnings: <strong>${{errors}}</strong></div>
          </div>
        `;
      }}

      function summaryControl() {{
        const control = L.control({{ position: 'topright' }});
        control.onAdd = function() {{
          const div = L.DomUtil.create('div', 'summary');
          const points = DATA.points;
          const segments = DATA.segments;
          const first = points[0];
          const last = points[points.length - 1];
          div.innerHTML = `
            <h3>Run summary</h3>
            <p><strong>Points:</strong> ${{points.length}}</p>
            <p><strong>Segments:</strong> ${{segments.length}}</p>
            <p><strong>Started:</strong> ${{first ? first.timestamp : 'n/a'}}</p>
            <p><strong>Latest:</strong> ${{last ? last.timestamp : 'n/a'}}</p>
            <p><strong>SSID:</strong> ${{last && last.ssid ? last.ssid : 'n/a'}}</p>
            <p><strong>Label:</strong> ${{first && first.label ? first.label : 'n/a'}}</p>
          `;
          return div;
        }};
        return control;
      }}

      function legendControl(colorBy) {{
        const control = L.control({{ position: 'bottomright' }});
        control.onAdd = function() {{
          const div = L.DomUtil.create('div', 'legend');
          const legendMap = {{
            quality_score: ['Excellent', 'Good', 'Okay', 'Weak', 'Bad'],
            download_mbps: ['20+', '8+', '2+', '0.5+', '<0.5'],
            upload_mbps: ['5+', '2+', '0.5+', '0.1+', '<0.1'],
            ping_ms: ['<=60', '<=120', '<=250', '<=500', '>500'],
            packet_loss_pct: ['<=0.5', '<=2', '<=10', '<=25', '>25'],
          }};
          const colors = ['#1b8f4d', '#7cb342', '#f1c40f', '#d35400', '#8e1b1b'];
          div.innerHTML = `<h3>${{colorBy.replace('_', ' ')}}</h3>`;
          legendMap[colorBy].forEach((label, index) => {{
            div.innerHTML += `
              <div class="legend-row">
                <span class="swatch" style="background:${{colors[index]}}"></span>
                <span>${{label}}</span>
              </div>
            `;
          }});
          return div;
        }};
        return control;
      }}

      let activeLegend = null;
      function render(colorBy) {{
        segmentLayer.clearLayers();
        pointLayer.clearLayers();
        if (activeLegend) map.removeControl(activeLegend);
        activeLegend = legendControl(colorBy);
        activeLegend.addTo(map);

        DATA.segments.forEach(segment => {{
          const metric = segment[colorBy];
          const polyline = L.polyline(segment.coords, {{
            color: getColor(metric, colorBy),
            weight: 7,
            opacity: 0.88,
            lineJoin: 'round'
          }});
          polyline.bindTooltip(tooltipHtml(segment), {{
            sticky: true,
            direction: 'top',
            className: 'route-tooltip'
          }});
          polyline.addTo(segmentLayer);
        }});

        DATA.points.forEach(point => {{
          const marker = L.circleMarker([point.lat, point.lon], {{
            radius: 4,
            stroke: false,
            fillOpacity: 0.9,
            fillColor: getColor(point[colorBy], colorBy)
          }});
          marker.bindTooltip(pointTooltip(point), {{
            sticky: true,
            direction: 'right',
            className: 'route-tooltip'
          }});
          marker.addTo(pointLayer);
        }});
      }}

      if (DATA.points.length) {{
        const bounds = L.latLngBounds(DATA.points.map(point => [point.lat, point.lon]));
        map.fitBounds(bounds.pad(0.2));
      }} else {{
        map.setView(germanyCenter, 6);
      }}

      summaryControl().addTo(map);
      render('quality_score');

      document.getElementById('colorBy').addEventListener('change', event => {{
        render(event.target.value);
      }});
    </script>
  </body>
</html>
"""


def write_map(args: argparse.Namespace) -> tuple[int, int, str]:
    if args.duckdb_path:
        samples = load_samples_from_duckdb(args.duckdb_path, args.duckdb_table)
        input_label = f"{args.duckdb_path.resolve()}::{args.duckdb_table}"
    else:
        samples = load_samples_from_jsonl(args.input)
        input_label = str(args.input.resolve())
    points = filter_points(samples, args.label, args.route_contains)
    segments = build_segments(points, args.max_gap_minutes)
    title = build_title(points, args.title)
    html = render_html(
        title=title,
        input_label=input_label,
        output_path=args.output,
        points=points,
        segments=segments,
        refresh_seconds=args.auto_refresh_seconds,
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(html, encoding="utf-8")
    return len(points), len(segments), title


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("analysis_output/connectivity_samples.jsonl"),
        help="Input JSONL file from route_connectivity_probe.py. Ignored when --duckdb-path is set.",
    )
    parser.add_argument(
        "--duckdb-path",
        type=Path,
        default=None,
        help="Optional DuckDB file to read samples from.",
    )
    parser.add_argument(
        "--duckdb-table",
        default="connectivity_samples",
        help="DuckDB table to read samples from.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("analysis_output/connectivity_map.html"),
        help="Output HTML map file.",
    )
    parser.add_argument(
        "--label",
        default=None,
        help="Only include samples with this label.",
    )
    parser.add_argument(
        "--route-contains",
        default=None,
        help="Loose text filter applied to segment/destination labels.",
    )
    parser.add_argument(
        "--title",
        default=None,
        help="Optional explicit map title.",
    )
    parser.add_argument(
        "--max-gap-minutes",
        type=float,
        default=10.0,
        help="Skip line segments across bigger time gaps than this.",
    )
    parser.add_argument(
        "--auto-refresh-seconds",
        type=int,
        default=0,
        help="Add a browser auto-refresh tag to the HTML.",
    )
    parser.add_argument(
        "--follow",
        action="store_true",
        help="Rebuild the HTML in a loop until interrupted.",
    )
    parser.add_argument(
        "--follow-interval-seconds",
        type=float,
        default=30.0,
        help="Refresh interval when --follow is enabled.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    try:
        while True:
            point_count, segment_count, title = write_map(args)
            print(
                f"Wrote {args.output.resolve()} with {point_count} points and "
                f"{segment_count} segments for '{title}'"
            )
            if not args.follow:
                break
            time.sleep(args.follow_interval_seconds)
    except KeyboardInterrupt:
        print("Interrupted by user.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
