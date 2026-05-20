#!/usr/bin/env python3
"""Probe ICE connectivity quality along a Deutsche Bahn route.

This script is designed for live collection during a trip. It samples:
- ICE Portal route metadata from ``https://iceportal.de/api1/rs/``
- ICMP ping latency to one or more public targets
- Approximate download throughput against a configurable URL
- Approximate upload throughput against a configurable URL

The recorder persists only meaningful samples by default:
- when the train has moved about 1 km since the last saved point
- or 90 seconds have passed since the last saved point
- or the current route segment changes

Each persisted sample is appended to JSONL and inserted into DuckDB so the
trip can survive interruptions and resume cleanly.
"""

from __future__ import annotations

import argparse
import json
import math
import platform
import re
import socket
import subprocess
import sys
import time
import unicodedata
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import requests


DEFAULT_STATUS_URL = "https://iceportal.de/api1/rs/status"
DEFAULT_TRIP_URL = "https://iceportal.de/api1/rs/tripInfo/trip"
DEFAULT_DOWNLOAD_URL = "https://speed.cloudflare.com/__down?bytes=5000000"
DEFAULT_UPLOAD_URL = "https://speed.cloudflare.com/__up"


def utc_now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def parse_timestamp(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def fetch_json(url: str, timeout_seconds: float) -> dict[str, Any]:
    resp = requests.get(url, timeout=timeout_seconds)
    resp.raise_for_status()
    return resp.json()


def fold_text(value: str | None) -> str:
    if not value:
        return ""
    normalized = unicodedata.normalize("NFKD", value)
    ascii_text = normalized.encode("ascii", "ignore").decode("ascii")
    return ascii_text.casefold()


def route_text_matches(expected: str | None, actual: str | None) -> bool:
    expected_folded = fold_text(expected)
    actual_folded = fold_text(actual)
    if not expected_folded or not actual_folded:
        return False
    if expected_folded in actual_folded:
        return True

    aliases = {
        "munich": ["munchen", "muenchen"],
        "cologne": ["koln", "koeln"],
        "nuremberg": ["nurnberg", "nuernberg"],
        "brunswick": ["braunschweig"],
        "aachen": ["aachen"],
    }
    for alias in aliases.get(expected_folded, []):
        if alias in actual_folded:
            return True
    return False


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    h = (
        math.sin(dphi / 2) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2) ** 2
    )
    return 6371000.0 * 2 * math.asin(math.sqrt(h))


def seconds_between_iso(left: str | None, right: str | None) -> float | None:
    left_ts = parse_timestamp(left)
    right_ts = parse_timestamp(right)
    if left_ts is None or right_ts is None:
        return None
    return (right_ts - left_ts).total_seconds()


def summarize_ping_results(ping_results: list[dict[str, Any]]) -> dict[str, Any]:
    avg_ms_values: list[float] = []
    packet_loss_values: list[float] = []
    for ping in ping_results:
        metrics = ping.get("metrics") or {}
        avg_ms = metrics.get("avg_ms")
        packet_loss_pct = metrics.get("packet_loss_pct")
        if isinstance(avg_ms, (int, float)):
            avg_ms_values.append(float(avg_ms))
        if isinstance(packet_loss_pct, (int, float)):
            packet_loss_values.append(float(packet_loss_pct))
    return {
        "ping_avg_ms": round(sum(avg_ms_values) / len(avg_ms_values), 2)
        if avg_ms_values
        else None,
        "packet_loss_pct": round(sum(packet_loss_values) / len(packet_loss_values), 2)
        if packet_loss_values
        else None,
    }


def resolve_stop_name(stops: list[dict[str, Any]], eva: str | None) -> str | None:
    if not eva:
        return None
    for stop in stops:
        station = stop.get("station") or {}
        if station.get("evaNr") == eva:
            return station.get("name")
    return None


def extract_trip_context(trip_payload: dict[str, Any]) -> dict[str, Any]:
    trip = trip_payload.get("trip") or {}
    stop_info = trip.get("stopInfo") or {}
    stops = trip.get("stops") or []

    actual_position = trip.get("actualPosition")
    total_distance = trip.get("totalDistance")
    route_progress_pct = None
    if isinstance(actual_position, (int, float)) and isinstance(total_distance, (int, float)) and total_distance:
        route_progress_pct = round(actual_position * 100.0 / total_distance, 2)

    actual_last = stop_info.get("actualLast")
    actual_next = stop_info.get("actualNext") or stop_info.get("scheduledNext")
    last_name = resolve_stop_name(stops, actual_last)
    next_name = resolve_stop_name(stops, actual_next)
    origin_station_name = ((stops[0] or {}).get("station") or {}).get("name") if stops else None
    origin_station_eva = ((stops[0] or {}).get("station") or {}).get("evaNr") if stops else None

    segment_lengths = {
        (stop.get("station") or {}).get("evaNr"): (stop.get("info") or {}).get("distance")
        for stop in stops
    }
    segment_progress_pct = None
    distance_from_last_stop = trip.get("distanceFromLastStop")
    segment_length = segment_lengths.get(actual_next)
    if (
        isinstance(distance_from_last_stop, (int, float))
        and isinstance(segment_length, (int, float))
        and segment_length > 0
    ):
        segment_progress_pct = round(distance_from_last_stop * 100.0 / segment_length, 2)

    return {
        "trip_date": trip.get("tripDate"),
        "train_type": trip.get("trainType"),
        "vzn": trip.get("vzn"),
        "origin_station_name": origin_station_name,
        "origin_station_eva": origin_station_eva,
        "route_progress_pct": route_progress_pct,
        "distance_from_last_stop_m": distance_from_last_stop,
        "actual_position_m": actual_position,
        "total_distance_m": total_distance,
        "final_station_name": stop_info.get("finalStationName"),
        "final_station_eva": stop_info.get("finalStationEvaNr"),
        "last_stop_eva": actual_last,
        "last_stop_name": last_name,
        "next_stop_eva": actual_next,
        "next_stop_name": next_name,
        "segment_length_m": segment_length,
        "segment_progress_pct": segment_progress_pct,
        "segment_label": f"{last_name} -> {next_name}" if last_name or next_name else None,
        "stop_count": len(stops),
    }


def extract_portal_status(status_payload: dict[str, Any]) -> dict[str, Any]:
    connectivity = status_payload.get("connectivity") or {}
    return {
        "connection": status_payload.get("connection"),
        "service_level": status_payload.get("serviceLevel"),
        "gps_status": status_payload.get("gpsStatus"),
        "internet": status_payload.get("internet"),
        "latitude": status_payload.get("latitude"),
        "longitude": status_payload.get("longitude"),
        "speed_kmh": status_payload.get("speed"),
        "train_type": status_payload.get("trainType"),
        "tzn": status_payload.get("tzn"),
        "wagon_class": status_payload.get("wagonClass"),
        "server_time_ms": status_payload.get("serverTime"),
        "connectivity_current_state": connectivity.get("currentState"),
        "connectivity_next_state": connectivity.get("nextState"),
        "connectivity_remaining_seconds": connectivity.get("remainingTimeSeconds"),
    }


def measure_download(url: str, max_bytes: int, timeout_seconds: float) -> dict[str, Any]:
    started = time.monotonic()
    total_bytes = 0
    try:
        with requests.get(url, stream=True, timeout=(5, timeout_seconds)) as resp:
            resp.raise_for_status()
            for chunk in resp.iter_content(chunk_size=64 * 1024):
                if not chunk:
                    continue
                total_bytes += len(chunk)
                if total_bytes >= max_bytes:
                    break
                if time.monotonic() - started >= timeout_seconds:
                    break
    except Exception as exc:
        return {"ok": False, "error": str(exc), "url": url}

    elapsed = max(time.monotonic() - started, 0.001)
    return {
        "ok": True,
        "url": url,
        "bytes_downloaded": total_bytes,
        "elapsed_seconds": round(elapsed, 3),
        "mbps": round((total_bytes * 8.0) / elapsed / 1_000_000.0, 3),
    }


def measure_upload(url: str, total_bytes: int, timeout_seconds: float) -> dict[str, Any]:
    payload = b"x" * total_bytes
    started = time.monotonic()
    try:
        resp = requests.post(
            url,
            data=payload,
            timeout=(5, timeout_seconds),
            headers={"Content-Type": "application/octet-stream"},
        )
        resp.raise_for_status()
    except Exception as exc:
        return {"ok": False, "error": str(exc), "url": url}

    elapsed = max(time.monotonic() - started, 0.001)
    return {
        "ok": True,
        "url": url,
        "bytes_uploaded": total_bytes,
        "elapsed_seconds": round(elapsed, 3),
        "mbps": round((total_bytes * 8.0) / elapsed / 1_000_000.0, 3),
    }


def parse_ping(stdout: str) -> dict[str, Any]:
    packets_match = re.search(
        r"(?P<sent>\d+)\s+packets transmitted,\s+(?P<received>\d+)\s+(?:packets )?received",
        stdout,
    )
    loss_match = re.search(r"(?P<loss>[0-9.]+)%\s+packet loss", stdout)
    rtt_match = re.search(
        r"(?:round-trip|rtt)\s+min/avg/max(?:/stddev|/mdev)?\s*=\s*"
        r"(?P<min>[0-9.]+)/(?P<avg>[0-9.]+)/(?P<max>[0-9.]+)(?:/(?P<jitter>[0-9.]+))?",
        stdout,
    )
    result: dict[str, Any] = {}
    if packets_match:
        result["sent"] = int(packets_match.group("sent"))
        result["received"] = int(packets_match.group("received"))
    if loss_match:
        result["packet_loss_pct"] = float(loss_match.group("loss"))
    if rtt_match:
        result["min_ms"] = float(rtt_match.group("min"))
        result["avg_ms"] = float(rtt_match.group("avg"))
        result["max_ms"] = float(rtt_match.group("max"))
        jitter = rtt_match.group("jitter")
        if jitter is not None:
            result["jitter_ms"] = float(jitter)
    return result


def measure_ping(host: str, count: int) -> dict[str, Any]:
    cmd = ["ping", "-c", str(count), "-n", host]
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    parsed = parse_ping(proc.stdout)
    return {
        "host": host,
        "ok": proc.returncode == 0 and bool(parsed),
        "returncode": proc.returncode,
        "command": cmd,
        "metrics": parsed,
        "stderr": proc.stderr.strip() or None,
    }


def current_ssid() -> str | None:
    system = platform.system()
    if system == "Darwin":
        ports = subprocess.run(
            ["networksetup", "-listallhardwareports"],
            capture_output=True,
            text=True,
            check=False,
        )
        device = None
        blocks = ports.stdout.split("\n\n")
        for block in blocks:
            if "Hardware Port: Wi-Fi" in block:
                match = re.search(r"Device:\s+(\S+)", block)
                if match:
                    device = match.group(1)
                    break
        if not device:
            return None
        ssid = subprocess.run(
            ["networksetup", "-getairportnetwork", device],
            capture_output=True,
            text=True,
            check=False,
        )
        if ssid.returncode != 0:
            return None
        match = re.search(r"Current Wi-Fi Network:\s+(.+)$", ssid.stdout.strip())
        return match.group(1) if match else None
    if system == "Linux":
        proc = subprocess.run(["iwgetid", "-r"], capture_output=True, text=True, check=False)
        value = proc.stdout.strip()
        return value or None
    return None


def collect_context(args: argparse.Namespace) -> dict[str, Any]:
    errors: list[str] = []
    status_payload = None
    trip_payload = None
    ssid = current_ssid()

    try:
        status_payload = fetch_json(args.status_url, args.http_timeout_seconds)
    except Exception as exc:
        errors.append(f"status fetch failed: {exc}")

    try:
        trip_payload = fetch_json(args.trip_url, args.http_timeout_seconds)
    except Exception as exc:
        errors.append(f"trip fetch failed: {exc}")

    trip_context = extract_trip_context(trip_payload) if trip_payload else None
    portal_status = extract_portal_status(status_payload) if status_payload else None

    if args.require_ssid and ssid != args.require_ssid:
        errors.append(f"SSID mismatch: expected '{args.require_ssid}', got '{ssid}'")
    if args.expect_origin and trip_context:
        if not route_text_matches(args.expect_origin, trip_context.get("origin_station_name")):
            errors.append(
                f"Route mismatch: expected origin containing '{args.expect_origin}', "
                f"got '{trip_context.get('origin_station_name')}'"
            )
    if args.expect_destination and trip_context:
        if not route_text_matches(args.expect_destination, trip_context.get("final_station_name")):
            errors.append(
                f"Route mismatch: expected destination containing '{args.expect_destination}', "
                f"got '{trip_context.get('final_station_name')}'"
            )

    return {
        "sampled_at_utc": utc_now_iso(),
        "label": args.label,
        "hostname": socket.gethostname(),
        "platform": {
            "system": platform.system(),
            "release": platform.release(),
            "python": platform.python_version(),
        },
        "network": {
            "ssid": ssid,
        },
        "portal_status": portal_status,
        "trip_context": trip_context,
        "errors": errors,
    }


def position_from_record(record: dict[str, Any]) -> tuple[float, float] | None:
    portal_status = record.get("portal_status") or {}
    lat = portal_status.get("latitude")
    lon = portal_status.get("longitude")
    if isinstance(lat, (int, float)) and isinstance(lon, (int, float)):
        return float(lat), float(lon)
    return None


def segment_key_from_record(record: dict[str, Any]) -> tuple[str | None, str | None]:
    trip = record.get("trip_context") or {}
    return trip.get("last_stop_eva"), trip.get("next_stop_eva")


def should_persist_context(
    context: dict[str, Any],
    last_persisted: dict[str, Any] | None,
    args: argparse.Namespace,
) -> tuple[bool, list[str], float | None, float | None]:
    if last_persisted is None:
        return True, ["first_sample"], None, None

    reasons: list[str] = []
    distance_m = None
    elapsed_seconds = seconds_between_iso(
        last_persisted.get("sampled_at_utc"),
        context.get("sampled_at_utc"),
    )

    last_position = position_from_record(last_persisted)
    current_position = position_from_record(context)
    if last_position and current_position:
        distance_m = haversine_m(
            last_position[0],
            last_position[1],
            current_position[0],
            current_position[1],
        )
        if distance_m >= args.persist_min_distance_m:
            reasons.append("distance_threshold")

    if elapsed_seconds is not None and elapsed_seconds >= args.persist_max_seconds:
        reasons.append("time_threshold")

    if segment_key_from_record(last_persisted) != segment_key_from_record(context):
        reasons.append("segment_change")

    return bool(reasons), reasons, distance_m, elapsed_seconds


def enrich_with_measurements(
    args: argparse.Namespace,
    context: dict[str, Any],
    persist_reason: list[str],
    distance_from_previous_m: float | None,
    seconds_from_previous: float | None,
) -> dict[str, Any]:
    ping_results = [measure_ping(host, args.ping_count) for host in args.ping_host]
    ping_summary = summarize_ping_results(ping_results)
    download_result = None if args.skip_download else measure_download(
        args.download_url,
        args.download_max_bytes,
        args.download_timeout_seconds,
    )
    upload_result = None if args.skip_upload else measure_upload(
        args.upload_url,
        args.upload_bytes,
        args.upload_timeout_seconds,
    )

    record = dict(context)
    record["sample_id"] = str(uuid.uuid4())
    record["persist_reason"] = persist_reason
    record["distance_from_previous_m"] = (
        round(distance_from_previous_m, 1) if isinstance(distance_from_previous_m, (int, float)) else None
    )
    record["seconds_from_previous"] = (
        round(seconds_from_previous, 1) if isinstance(seconds_from_previous, (int, float)) else None
    )
    record["ping"] = ping_results
    record["ping_summary"] = ping_summary
    record["download"] = download_result
    record["upload"] = upload_result
    record["measurement_summary"] = {
        "download_mbps": (download_result or {}).get("mbps"),
        "upload_mbps": (upload_result or {}).get("mbps"),
        "ping_avg_ms": ping_summary.get("ping_avg_ms"),
        "packet_loss_pct": ping_summary.get("packet_loss_pct"),
    }
    return record


def ensure_duckdb_table(con: duckdb.DuckDBPyConnection, table_name: str) -> None:
    table_ident = quote_ident(table_name)
    con.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {table_ident} (
            sample_id VARCHAR PRIMARY KEY,
            sampled_at_utc TIMESTAMP WITH TIME ZONE,
            label VARCHAR,
            hostname VARCHAR,
            ssid VARCHAR,
            origin_station_name VARCHAR,
            final_station_name VARCHAR,
            segment_label VARCHAR,
            next_stop_name VARCHAR,
            route_progress_pct DOUBLE,
            segment_progress_pct DOUBLE,
            latitude DOUBLE,
            longitude DOUBLE,
            train_speed_kmh DOUBLE,
            internet_state VARCHAR,
            connectivity_current_state VARCHAR,
            connectivity_next_state VARCHAR,
            download_mbps DOUBLE,
            upload_mbps DOUBLE,
            ping_avg_ms DOUBLE,
            packet_loss_pct DOUBLE,
            persist_reason_json VARCHAR,
            distance_from_previous_m DOUBLE,
            seconds_from_previous DOUBLE,
            error_count INTEGER,
            raw_json VARCHAR
        )
        """
    )


def append_sample_to_duckdb(
    con: duckdb.DuckDBPyConnection,
    table_name: str,
    record: dict[str, Any],
) -> None:
    table_ident = quote_ident(table_name)
    trip = record.get("trip_context") or {}
    portal = record.get("portal_status") or {}
    summary = record.get("measurement_summary") or {}
    raw_json = json.dumps(record, ensure_ascii=True)
    con.execute(
        f"""
        INSERT INTO {table_ident} (
            sample_id,
            sampled_at_utc,
            label,
            hostname,
            ssid,
            origin_station_name,
            final_station_name,
            segment_label,
            next_stop_name,
            route_progress_pct,
            segment_progress_pct,
            latitude,
            longitude,
            train_speed_kmh,
            internet_state,
            connectivity_current_state,
            connectivity_next_state,
            download_mbps,
            upload_mbps,
            ping_avg_ms,
            packet_loss_pct,
            persist_reason_json,
            distance_from_previous_m,
            seconds_from_previous,
            error_count,
            raw_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            record.get("sample_id"),
            parse_timestamp(record.get("sampled_at_utc")),
            record.get("label"),
            record.get("hostname"),
            (record.get("network") or {}).get("ssid"),
            trip.get("origin_station_name"),
            trip.get("final_station_name"),
            trip.get("segment_label"),
            trip.get("next_stop_name"),
            trip.get("route_progress_pct"),
            trip.get("segment_progress_pct"),
            portal.get("latitude"),
            portal.get("longitude"),
            portal.get("speed_kmh"),
            portal.get("internet"),
            portal.get("connectivity_current_state"),
            portal.get("connectivity_next_state"),
            summary.get("download_mbps"),
            summary.get("upload_mbps"),
            summary.get("ping_avg_ms"),
            summary.get("packet_loss_pct"),
            json.dumps(record.get("persist_reason") or [], ensure_ascii=True),
            record.get("distance_from_previous_m"),
            record.get("seconds_from_previous"),
            len(record.get("errors") or []),
            raw_json,
        ],
    )


def load_last_jsonl_record(path: Path, label: str) -> dict[str, Any] | None:
    if not path.exists():
        return None
    lines = path.read_text(encoding="utf-8").splitlines()
    for line in reversed(lines):
        line = line.strip()
        if not line:
            continue
        try:
            record = json.loads(line)
        except json.JSONDecodeError:
            continue
        if record.get("label") == label:
            return record
    return None


def load_last_persisted_record(args: argparse.Namespace) -> dict[str, Any] | None:
    if not args.skip_duckdb and args.duckdb_path.exists():
        con = duckdb.connect(str(args.duckdb_path), read_only=True)
        try:
            table_exists = con.execute(
                """
                SELECT COUNT(*) > 0
                FROM information_schema.tables
                WHERE table_schema = 'main' AND table_name = ?
                """,
                [args.duckdb_table],
            ).fetchone()[0]
            if table_exists:
                table_ident = quote_ident(args.duckdb_table)
                row = con.execute(
                    f"""
                    SELECT raw_json
                    FROM {table_ident}
                    WHERE label = ?
                    ORDER BY sampled_at_utc DESC
                    LIMIT 1
                    """,
                    [args.label],
                ).fetchone()
                if row and row[0]:
                    return json.loads(row[0])
        finally:
            con.close()

    return load_last_jsonl_record(args.output, args.label)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("analysis_output/connectivity_samples.jsonl"),
        help="JSONL file to append persisted samples to.",
    )
    parser.add_argument(
        "--duckdb-path",
        type=Path,
        default=Path("analysis_output/connectivity_samples.duckdb"),
        help="DuckDB file for persistent trip samples.",
    )
    parser.add_argument(
        "--duckdb-table",
        default="connectivity_samples",
        help="DuckDB table to insert samples into.",
    )
    parser.add_argument(
        "--skip-duckdb",
        action="store_true",
        help="Disable DuckDB persistence and only write JSONL.",
    )
    parser.add_argument(
        "--label",
        default="unlabeled",
        help="Free-form run label such as berlin_munich_wifi.",
    )
    parser.add_argument(
        "--interval-seconds",
        type=float,
        default=15.0,
        help="Polling cadence for cheap route checks between saved samples.",
    )
    parser.add_argument(
        "--duration-seconds",
        type=float,
        default=0.0,
        help="Stop after this many seconds. Use 0 to run until interrupted.",
    )
    parser.add_argument(
        "--persist-min-distance-m",
        type=float,
        default=1000.0,
        help="Persist once the train has moved at least this far since the last saved point.",
    )
    parser.add_argument(
        "--persist-max-seconds",
        type=float,
        default=90.0,
        help="Persist even without much movement once this many seconds have elapsed.",
    )
    parser.add_argument(
        "--log-skips",
        action="store_true",
        help="Print status for skipped polling cycles.",
    )
    parser.add_argument(
        "--ping-host",
        action="append",
        default=None,
        help="Ping target. Repeat the flag to add more than one host.",
    )
    parser.add_argument(
        "--ping-count",
        type=int,
        default=2,
        help="ICMP echo count per saved sample and host.",
    )
    parser.add_argument(
        "--download-url",
        default=DEFAULT_DOWNLOAD_URL,
        help="URL used for the download-throughput probe.",
    )
    parser.add_argument(
        "--download-max-bytes",
        type=int,
        default=100_000,
        help="Maximum bytes to download per saved sample.",
    )
    parser.add_argument(
        "--download-timeout-seconds",
        type=float,
        default=4.0,
        help="Download probe budget per saved sample.",
    )
    parser.add_argument(
        "--upload-url",
        default=DEFAULT_UPLOAD_URL,
        help="URL used for the upload-throughput probe.",
    )
    parser.add_argument(
        "--upload-bytes",
        type=int,
        default=50_000,
        help="Bytes to upload per saved sample.",
    )
    parser.add_argument(
        "--upload-timeout-seconds",
        type=float,
        default=4.0,
        help="Upload probe budget per saved sample.",
    )
    parser.add_argument(
        "--skip-download",
        action="store_true",
        help="Disable the throughput download probe.",
    )
    parser.add_argument(
        "--skip-upload",
        action="store_true",
        help="Disable the upload probe.",
    )
    parser.add_argument(
        "--require-ssid",
        default=None,
        help="If set, append an error when the current Wi-Fi SSID does not match.",
    )
    parser.add_argument(
        "--expect-origin",
        default=None,
        help="Loose text check for the route origin.",
    )
    parser.add_argument(
        "--expect-destination",
        default=None,
        help="Loose text check for the route destination.",
    )
    parser.add_argument(
        "--status-url",
        default=DEFAULT_STATUS_URL,
        help="ICE Portal status endpoint.",
    )
    parser.add_argument(
        "--trip-url",
        default=DEFAULT_TRIP_URL,
        help="ICE Portal trip endpoint.",
    )
    parser.add_argument(
        "--http-timeout-seconds",
        type=float,
        default=8.0,
        help="Timeout for portal requests.",
    )
    args = parser.parse_args()
    if args.ping_host is None:
        args.ping_host = ["1.1.1.1", "8.8.8.8"]
    return args


def main() -> int:
    args = parse_args()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    if not args.skip_duckdb:
        args.duckdb_path.parent.mkdir(parents=True, exist_ok=True)

    last_persisted = load_last_persisted_record(args)

    duckdb_con: duckdb.DuckDBPyConnection | None = None
    if not args.skip_duckdb:
        duckdb_con = duckdb.connect(str(args.duckdb_path))
        ensure_duckdb_table(duckdb_con, args.duckdb_table)

    if last_persisted:
        print(
            f"Resuming after {last_persisted.get('sampled_at_utc')} for label {args.label}",
            file=sys.stderr,
        )

    started = time.monotonic()
    polls = 0
    persisted = 0
    jsonl_path = args.output.resolve()
    duckdb_path = args.duckdb_path.resolve()
    print(f"Appending persisted samples to {jsonl_path}", file=sys.stderr)
    if not args.skip_duckdb:
        print(
            f"Persisting table rows to {duckdb_path}::{args.duckdb_table}",
            file=sys.stderr,
        )

    try:
        while True:
            cycle_started = time.monotonic()
            context = collect_context(args)
            polls += 1
            should_persist, reasons, distance_m, elapsed_seconds = should_persist_context(
                context,
                last_persisted,
                args,
            )

            if should_persist:
                record = enrich_with_measurements(
                    args,
                    context,
                    reasons,
                    distance_m,
                    elapsed_seconds,
                )
                with args.output.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps(record, ensure_ascii=True) + "\n")
                if duckdb_con is not None:
                    append_sample_to_duckdb(duckdb_con, args.duckdb_table, record)

                trip = record.get("trip_context") or {}
                summary = record.get("measurement_summary") or {}
                segment = trip.get("segment_label") or "unknown segment"
                down = summary.get("download_mbps")
                up = summary.get("upload_mbps")
                ping = summary.get("ping_avg_ms")
                down_text = f"{down:.2f} Mbps" if isinstance(down, (int, float)) else "n/a"
                up_text = f"{up:.2f} Mbps" if isinstance(up, (int, float)) else "n/a"
                ping_text = f"{ping:.1f} ms" if isinstance(ping, (int, float)) else "n/a"
                print(
                    f"[{record['sampled_at_utc']}] saved {segment} | "
                    f"reason={','.join(reasons)} | down={down_text} | up={up_text} | ping={ping_text}",
                    file=sys.stderr,
                )
                last_persisted = record
                persisted += 1
            elif args.log_skips:
                segment = ((context.get("trip_context") or {}).get("segment_label")) or "unknown segment"
                dist_text = f"{distance_m:.0f}m" if isinstance(distance_m, (int, float)) else "n/a"
                elapsed_text = (
                    f"{elapsed_seconds:.0f}s" if isinstance(elapsed_seconds, (int, float)) else "n/a"
                )
                print(
                    f"[{context['sampled_at_utc']}] waiting {segment} | "
                    f"distance={dist_text} | elapsed={elapsed_text}",
                    file=sys.stderr,
                )

            if args.duration_seconds > 0 and time.monotonic() - started >= args.duration_seconds:
                break

            sleep_for = args.interval_seconds - (time.monotonic() - cycle_started)
            if sleep_for > 0:
                time.sleep(sleep_for)
    except KeyboardInterrupt:
        print("Interrupted by user.", file=sys.stderr)
    finally:
        if duckdb_con is not None:
            duckdb_con.close()

    print(
        f"Finished after {polls} polls with {persisted} saved samples.",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
