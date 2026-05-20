#!/usr/bin/env python3
"""Analyze 2025 Deutsche Bahn historical data from piebro/deutsche-bahn-data."""

from __future__ import annotations

import csv
import json
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import requests
from huggingface_hub import hf_hub_download


HF_API_TREE = (
    "https://huggingface.co/api/datasets/piebro/deutsche-bahn-data/tree/main/"
    "monthly_processed_data?recursive=false"
)
HF_DATASET_PREFIX = "hf://datasets/piebro/deutsche-bahn-data/"
HF_REPO_ID = "piebro/deutsche-bahn-data"


@dataclass
class QueryResult:
    name: str
    columns: list[str]
    rows: list[tuple[Any, ...]]


def fetch_2025_file_metadata() -> list[dict[str, Any]]:
    resp = requests.get(HF_API_TREE, timeout=60)
    resp.raise_for_status()
    items = resp.json()
    paths = sorted(
        (
            x
            for x in items
            if x["path"].startswith("monthly_processed_data/data-2025-")
            and x["path"].endswith(".parquet")
        ),
        key=lambda x: x["path"],
    )
    if len(paths) != 12:
        raise RuntimeError(
            f"Expected 12 monthly files for 2025, found {len(paths)}: {paths}"
        )
    return paths


def build_hf_2025_files(meta: list[dict[str, Any]]) -> list[str]:
    return [f"{HF_DATASET_PREFIX}{item['path']}" for item in meta]


def download_2025_files(meta: list[dict[str, Any]]) -> list[str]:
    local_files: list[str] = []
    for idx, item in enumerate(meta, start=1):
        filename = item["path"]
        for attempt in range(1, 6):
            try:
                print(
                    f"Downloading [{idx:02d}/{len(meta)}] {filename} "
                    f"(attempt {attempt})"
                )
                local_path = hf_hub_download(
                    repo_id=HF_REPO_ID,
                    repo_type="dataset",
                    filename=filename,
                )
                local_files.append(local_path)
                break
            except Exception as exc:
                if attempt == 5:
                    raise RuntimeError(
                        f"Failed to download {filename} after 5 attempts"
                    ) from exc
                print(f"  transient download error: {exc}")
                time.sleep(2 * attempt)
    return local_files


def ensure_materialized_table(
    con: duckdb.DuckDBPyConnection, table_name: str, files: list[str]
) -> int:
    exists = (
        con.execute(
            """
            SELECT COUNT(*) > 0
            FROM information_schema.tables
            WHERE table_schema = 'main' AND table_name = ?
            """,
            [table_name],
        ).fetchone()[0]
    )
    if exists:
        row_count = con.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
        if row_count > 0:
            print(f"Using cached table `{table_name}` ({row_count:,} rows)")
            return row_count
        print(f"Cached table `{table_name}` is empty, rebuilding...")

    print(f"Materializing `{table_name}` from Hugging Face parquet files...")
    con.execute(f"DROP TABLE IF EXISTS {table_name}")
    con.execute(
        f"CREATE TABLE {table_name} AS SELECT * FROM read_parquet(?) LIMIT 0", [files[0]]
    )
    for idx, file_path in enumerate(files, start=1):
        for attempt in range(1, 6):
            try:
                print(f"  [{idx:02d}/{len(files)}] Loading {file_path} (attempt {attempt})")
                con.execute(
                    f"INSERT INTO {table_name} SELECT * FROM read_parquet(?)", [file_path]
                )
                break
            except Exception as exc:
                if attempt == 5:
                    raise RuntimeError(
                        f"Failed ingesting {file_path} after 5 attempts"
                    ) from exc
                print(f"    transient read error: {exc}")
                time.sleep(2 * attempt)
    row_count = con.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
    print(f"Materialized `{table_name}` ({row_count:,} rows)")
    return row_count


def run_query(con: duckdb.DuckDBPyConnection, name: str, sql: str) -> QueryResult:
    res = con.execute(sql)
    cols = [desc[0] for desc in res.description]
    rows = res.fetchall()
    return QueryResult(name=name, columns=cols, rows=rows)


def write_csv(path: Path, columns: list[str], rows: list[tuple[Any, ...]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        writer.writerows(rows)


def fmt_cell(v: Any) -> str:
    if v is None:
        return ""
    if isinstance(v, float):
        return f"{v:.4f}"
    return str(v)


def to_markdown_table(columns: list[str], rows: list[tuple[Any, ...]]) -> str:
    header = "| " + " | ".join(columns) + " |"
    sep = "| " + " | ".join("---" for _ in columns) + " |"
    body = "\n".join("| " + " | ".join(fmt_cell(v) for v in row) + " |" for row in rows)
    return "\n".join([header, sep, body]) if rows else "\n".join([header, sep])


def build_report(
    out_path: Path,
    summary: QueryResult,
    monthly: QueryResult,
    weekday: QueryResult,
    hour_of_day: QueryResult,
    worst_days: QueryResult,
    station_pain: QueryResult,
    train_type: QueryResult,
    day_hour_heatmap: QueryResult,
    impact_buckets: QueryResult,
    data_volume_quality: QueryResult,
    commute_windows: QueryResult,
) -> None:
    s = summary.rows[0]
    monthly_best = min(monthly.rows, key=lambda r: r[3])
    monthly_worst = max(monthly.rows, key=lambda r: r[3])
    monthly_most_canceled = max(monthly.rows, key=lambda r: r[5])
    weekday_worst = max(weekday.rows, key=lambda r: r[3])
    hour_worst = max(hour_of_day.rows, key=lambda r: r[1])
    worst_day = worst_days.rows[0]
    highest_volume = max(data_volume_quality.rows, key=lambda r: r[1])
    lowest_volume = min(data_volume_quality.rows, key=lambda r: r[1])
    largest_bucket = max(impact_buckets.rows, key=lambda r: r[2])
    roughest_station = station_pain.rows[0]
    roughest_train_type = train_type.rows[0]

    lines: list[str] = []
    lines.append("# Deutsche Bahn 2025 Analytics (piebro dataset)")
    lines.append("")
    lines.append("## Key Findings")
    lines.append(
        f"- Analyzed **{int(s[0]):,}** train-stop events across 2025 "
        f"from monthly processed parquet files."
    )
    lines.append(
        f"- Overall cancellation rate: **{s[2] * 100:.2f}%** "
        f"({int(s[1]):,} canceled events)."
    )
    lines.append(
        f"- Average delay: **{s[3]:.2f} min** "
        f"(p50={s[4]:.2f}, p90={s[5]:.2f}, p99={s[6]:.2f})."
    )
    lines.append(
        f"- Share of >15 minute delays: **{s[8] * 100:.2f}%**; "
        f"share of >30 minute delays: **{s[9] * 100:.2f}%**."
    )
    lines.append(
        f"- Worst month by average delay: **{monthly_worst[0]}** "
        f"({monthly_worst[3]:.2f} min)."
    )
    lines.append(
        f"- Best month by average delay: **{monthly_best[0]}** "
        f"({monthly_best[3]:.2f} min)."
    )
    lines.append(
        f"- Highest cancellation month: **{monthly_most_canceled[0]}** "
        f"({monthly_most_canceled[5] * 100:.2f}%)."
    )
    lines.append(
        f"- Most delay-prone weekday: **{weekday_worst[0]}** "
        f"({weekday_worst[3]:.2f} min average)."
    )
    lines.append(
        f"- Most delay-prone hour: **{int(hour_worst[0]):02d}:00** "
        f"({hour_worst[1]:.2f} min average)."
    )
    lines.append(
        f"- Worst day with robust sample: **{worst_day[0]}** "
        f"(avg delay {worst_day[1]:.2f} min, cancel {worst_day[2] * 100:.2f}%)."
    )
    lines.append(
        f"- Largest operational bucket: **{largest_bucket[0]}** "
        f"({largest_bucket[2] * 100:.2f}% of all events)."
    )
    lines.append(
        f"- Roughest high-volume station (pain score): **{roughest_station[0]} ({roughest_station[1]})** "
        f"with avg delay {roughest_station[3]:.2f} min and "
        f"{roughest_station[4] * 100:.2f}% cancellations."
    )
    lines.append(
        f"- Roughest train type by average delay: **{roughest_train_type[0]}** "
        f"({roughest_train_type[2]:.2f} min delay, {roughest_train_type[3] * 100:.2f}% canceled)."
    )
    lines.append(
        f"- Data volume anomaly: from **{lowest_volume[0]}** ({int(lowest_volume[1]):,} rows) "
        f"to **{highest_volume[0]}** ({int(highest_volume[1]):,} rows). "
        "Use rate metrics (not raw counts) for fair month-to-month comparisons."
    )
    lines.append("")

    lines.append("## Year Summary")
    lines.append("")
    lines.append(to_markdown_table(summary.columns, summary.rows))
    lines.append("")

    lines.append("## Monthly Trend")
    lines.append("")
    lines.append(to_markdown_table(monthly.columns, monthly.rows))
    lines.append("")

    lines.append("## Weekday Pattern")
    lines.append("")
    lines.append(to_markdown_table(weekday.columns, weekday.rows))
    lines.append("")

    lines.append("## Hour-of-Day Pattern")
    lines.append("")
    lines.append(to_markdown_table(hour_of_day.columns, hour_of_day.rows))
    lines.append("")

    lines.append("## Worst Days (by average delay)")
    lines.append("")
    lines.append(to_markdown_table(worst_days.columns, worst_days.rows))
    lines.append("")

    lines.append("## Station Pain Index (high-volume only)")
    lines.append("")
    lines.append(to_markdown_table(station_pain.columns, station_pain.rows))
    lines.append("")

    lines.append("## Train Type Breakdown")
    lines.append("")
    lines.append(to_markdown_table(train_type.columns, train_type.rows))
    lines.append("")

    lines.append("## Delay Impact Buckets")
    lines.append("")
    lines.append(to_markdown_table(impact_buckets.columns, impact_buckets.rows))
    lines.append("")

    lines.append("## Commute Window Comparison")
    lines.append("")
    lines.append(to_markdown_table(commute_windows.columns, commute_windows.rows))
    lines.append("")

    lines.append("## Data Volume / Quality Signals")
    lines.append("")
    lines.append(to_markdown_table(data_volume_quality.columns, data_volume_quality.rows))
    lines.append("")

    lines.append("## Day-Hour Heatmap Data (avg delay / cancel rate)")
    lines.append("")
    lines.append(to_markdown_table(day_hour_heatmap.columns, day_hour_heatmap.rows))
    lines.append("")

    lines.append("## Delay Reason Field Availability")
    lines.append("")
    lines.append(
        "- `monthly_processed_data` does **not** include a textual reason/cause field for delay or cancellation."
    )
    lines.append(
        "- For reason-level analysis, use raw transport API snapshots (if available) or another source storing `remarks/messages`."
    )
    lines.append("")

    out_path.write_text("\n".join(lines), encoding="utf-8")


def main() -> None:
    out_dir = Path("analysis_output")
    out_dir.mkdir(exist_ok=True)
    data_root = Path("analysis_data")
    data_root.mkdir(exist_ok=True)

    meta = fetch_2025_file_metadata()
    hf_files = build_hf_2025_files(meta)
    local_files = download_2025_files(meta)
    (out_dir / "data_files_2025.json").write_text(
        json.dumps(
            {"source_hf_files": hf_files, "local_cache_files": local_files}, indent=2
        ),
        encoding="utf-8",
    )

    db_path = data_root / "piebro_2025.duckdb"
    con = duckdb.connect(str(db_path))
    con.execute("SET threads TO 8")
    con.execute("SET enable_progress_bar TO true")
    con.execute("SET memory_limit='8GB'")
    ensure_materialized_table(con, table_name="data_2025", files=local_files)

    queries = [
        (
            "summary",
            """
            SELECT
                COUNT(*) AS n_events,
                SUM(CAST(is_canceled AS INTEGER)) AS n_canceled,
                AVG(CAST(is_canceled AS DOUBLE)) AS cancel_rate,
                AVG(delay_in_min) AS avg_delay_min,
                quantile_cont(delay_in_min, 0.5) AS p50_delay_min,
                quantile_cont(delay_in_min, 0.9) AS p90_delay_min,
                quantile_cont(delay_in_min, 0.99) AS p99_delay_min,
                AVG(CASE WHEN delay_in_min > 5 THEN 1 ELSE 0 END) AS over_5m_rate,
                AVG(CASE WHEN delay_in_min > 15 THEN 1 ELSE 0 END) AS over_15m_rate,
                AVG(CASE WHEN delay_in_min > 30 THEN 1 ELSE 0 END) AS over_30m_rate,
                AVG(CASE WHEN delay_in_min < 0 THEN 1 ELSE 0 END) AS early_event_rate,
                COUNT(DISTINCT eva) AS unique_eva,
                COUNT(DISTINCT train_type) AS unique_train_types
            FROM data_2025
            """,
        ),
        (
            "monthly",
            """
            SELECT
                strftime(time, '%Y-%m') AS month,
                COUNT(*) AS n_events,
                COUNT(*)::DOUBLE / COUNT(DISTINCT CAST(time AS DATE)) AS events_per_day,
                AVG(delay_in_min) AS avg_delay_min,
                quantile_cont(delay_in_min, 0.9) AS p90_delay_min,
                AVG(CAST(is_canceled AS DOUBLE)) AS cancel_rate,
                AVG(CASE WHEN delay_in_min > 5 THEN 1 ELSE 0 END) AS over_5m_rate,
                AVG(CASE WHEN delay_in_min > 15 THEN 1 ELSE 0 END) AS over_15m_rate
            FROM data_2025
            GROUP BY 1
            ORDER BY 1
            """,
        ),
        (
            "weekday",
            """
            SELECT
                dayname(time) AS weekday,
                EXTRACT('dow' FROM time) AS dow,
                COUNT(*) AS n_events,
                AVG(delay_in_min) AS avg_delay_min,
                AVG(CAST(is_canceled AS DOUBLE)) AS cancel_rate
            FROM data_2025
            GROUP BY 1, 2
            ORDER BY 2
            """,
        ),
        (
            "hour_of_day",
            """
            SELECT
                EXTRACT('hour' FROM time) AS hour,
                AVG(delay_in_min) AS avg_delay_min,
                AVG(CAST(is_canceled AS DOUBLE)) AS cancel_rate,
                AVG(CASE WHEN delay_in_min > 10 THEN 1 ELSE 0 END) AS over_10m_rate,
                COUNT(*) AS n_events
            FROM data_2025
            GROUP BY 1
            ORDER BY 1
            """,
        ),
        (
            "worst_days",
            """
            SELECT
                CAST(time AS DATE) AS day,
                AVG(delay_in_min) AS avg_delay_min,
                AVG(CAST(is_canceled AS DOUBLE)) AS cancel_rate,
                AVG(CASE WHEN delay_in_min > 15 THEN 1 ELSE 0 END) AS over_15m_rate,
                COUNT(*) AS n_events
            FROM data_2025
            GROUP BY 1
            HAVING COUNT(*) >= 20000
            ORDER BY avg_delay_min DESC
            LIMIT 15
            """,
        ),
        (
            "station_pain",
            """
            SELECT
                COALESCE(station_name, xml_station_name) AS station,
                eva,
                COUNT(*) AS n_events,
                AVG(delay_in_min) AS avg_delay_min,
                AVG(CAST(is_canceled AS DOUBLE)) AS cancel_rate,
                AVG(CASE WHEN delay_in_min > 15 THEN 1 ELSE 0 END) AS over_15m_rate,
                AVG(delay_in_min) + 60 * AVG(CAST(is_canceled AS DOUBLE))
                    + 20 * AVG(CASE WHEN delay_in_min > 15 THEN 1 ELSE 0 END) AS pain_score
            FROM data_2025
            GROUP BY 1, 2
            HAVING COUNT(*) >= 20000
            ORDER BY pain_score DESC
            LIMIT 20
            """,
        ),
        (
            "train_type",
            """
            SELECT
                train_type,
                COUNT(*) AS n_events,
                AVG(delay_in_min) AS avg_delay_min,
                AVG(CAST(is_canceled AS DOUBLE)) AS cancel_rate,
                quantile_cont(delay_in_min, 0.9) AS p90_delay_min
            FROM data_2025
            GROUP BY 1
            HAVING COUNT(*) >= 5000
            ORDER BY avg_delay_min DESC
            """,
        ),
        (
            "day_hour_heatmap",
            """
            SELECT
                EXTRACT('dow' FROM time) AS dow,
                dayname(time) AS weekday,
                EXTRACT('hour' FROM time) AS hour,
                AVG(delay_in_min) AS avg_delay_min,
                AVG(CAST(is_canceled AS DOUBLE)) AS cancel_rate,
                COUNT(*) AS n_events
            FROM data_2025
            GROUP BY 1, 2, 3
            HAVING COUNT(*) >= 5000
            ORDER BY 1, 3
            """,
        ),
        (
            "impact_buckets",
            """
            WITH tagged AS (
                SELECT
                    CASE
                        WHEN is_canceled THEN 'Canceled'
                        WHEN delay_in_min <= 0 THEN 'On-time / Early'
                        WHEN delay_in_min <= 5 THEN '1-5 min delay'
                        WHEN delay_in_min <= 15 THEN '6-15 min delay'
                        WHEN delay_in_min <= 30 THEN '16-30 min delay'
                        ELSE '30+ min delay'
                    END AS bucket,
                    CASE
                        WHEN is_canceled THEN 1
                        WHEN delay_in_min <= 0 THEN 2
                        WHEN delay_in_min <= 5 THEN 3
                        WHEN delay_in_min <= 15 THEN 4
                        WHEN delay_in_min <= 30 THEN 5
                        ELSE 6
                    END AS bucket_order
                FROM data_2025
            )
            SELECT
                bucket,
                COUNT(*) AS n_events,
                COUNT(*)::DOUBLE / SUM(COUNT(*)) OVER () AS share
            FROM tagged
            GROUP BY bucket, bucket_order
            ORDER BY bucket_order
            """,
        ),
        (
            "commute_windows",
            """
            WITH w AS (
                SELECT
                    CASE
                        WHEN EXTRACT('hour' FROM time) BETWEEN 6 AND 9 THEN 'Morning peak (06-09)'
                        WHEN EXTRACT('hour' FROM time) BETWEEN 16 AND 19 THEN 'Evening peak (16-19)'
                        ELSE 'Off peak'
                    END AS time_window,
                    delay_in_min,
                    is_canceled
                FROM data_2025
            )
            SELECT
                time_window,
                COUNT(*) AS n_events,
                AVG(delay_in_min) AS avg_delay_min,
                quantile_cont(delay_in_min, 0.9) AS p90_delay_min,
                AVG(CAST(is_canceled AS DOUBLE)) AS cancel_rate
            FROM w
            GROUP BY 1
            ORDER BY CASE time_window
                WHEN 'Morning peak (06-09)' THEN 1
                WHEN 'Evening peak (16-19)' THEN 2
                ELSE 3
            END
            """,
        ),
        (
            "data_volume_quality",
            """
            SELECT
                strftime(time, '%Y-%m') AS month,
                COUNT(*) AS n_events,
                approx_count_distinct(id) AS approx_unique_ids,
                COUNT(*)::DOUBLE / NULLIF(approx_count_distinct(id), 0) AS rows_per_unique_id,
                AVG(CASE WHEN id IS NULL OR id = '' THEN 1 ELSE 0 END) AS missing_id_rate
            FROM data_2025
            GROUP BY 1
            ORDER BY 1
            """,
        ),
    ]

    results: dict[str, QueryResult] = {}
    for name, sql in queries:
        print(f"Running query: {name}")
        results[name] = run_query(con, name, sql)
        write_csv(out_dir / f"{name}.csv", results[name].columns, results[name].rows)

    build_report(
        out_path=out_dir / "report_2025.md",
        summary=results["summary"],
        monthly=results["monthly"],
        weekday=results["weekday"],
        hour_of_day=results["hour_of_day"],
        worst_days=results["worst_days"],
        station_pain=results["station_pain"],
        train_type=results["train_type"],
        day_hour_heatmap=results["day_hour_heatmap"],
        impact_buckets=results["impact_buckets"],
        data_volume_quality=results["data_volume_quality"],
        commute_windows=results["commute_windows"],
    )

    print(f"Wrote analysis artifacts to: {out_dir.resolve()}")
    print(f"DuckDB cache/materialization: {db_path.resolve()}")


if __name__ == "__main__":
    main()
