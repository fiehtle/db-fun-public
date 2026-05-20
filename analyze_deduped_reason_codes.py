#!/usr/bin/env python3
"""Analyze deduped DB IRIS reason codes from raw historical data."""

from __future__ import annotations

import argparse
import csv
import json
import re
from pathlib import Path
from typing import Any

import duckdb
import requests
from huggingface_hub import hf_hub_download


HF_TREE_URL = "https://huggingface.co/api/datasets/piebro/deutsche-bahn-data/tree/main"
HF_REPO_ID = "piebro/deutsche-bahn-data"
CODEBOOK_URL = (
    "https://raw.githubusercontent.com/klegul/db-iris/main/src/main/kotlin/"
    "dev/gregyyy/dbtimetables/model/Model.kt"
)
UNMAPPED_PLACEHOLDER_CODES = {"0", "1000", "1001"}
MESSAGE_TAG_REGEX = r'<m[^>]*\bid="[^"]+"[^>]*\bc="[0-9]+"[^>]*>'


def discover_daily_paths(year: int) -> list[str]:
    url = f"{HF_TREE_URL}/raw_data/year={year}?recursive=true"
    resp = requests.get(url, timeout=120)
    resp.raise_for_status()
    items = resp.json()
    paths = sorted(
        (x["path"] for x in items if x["path"].endswith("/data.parquet")),
        key=lambda path: (
            int(path.split("month=")[1].split("/")[0]),
            int(path.split("day=")[1].split("/")[0]),
        ),
    )
    if not paths:
        raise RuntimeError(f"No daily raw parquet files found for year={year}")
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
        if i % 50 == 0 or i == len(paths):
            print(f"Cached {i}/{len(paths)} daily raw files")
    return local_files


def fetch_codebook() -> dict[str, str]:
    resp = requests.get(CODEBOOK_URL, timeout=60)
    resp.raise_for_status()
    pattern = re.compile(
        r'^\s*[A-Z0-9_]+\("([0-9]+)"\s*,\s*"([^"]+)"\),?\s*$',
        re.M,
    )
    return dict(pattern.findall(resp.text))


def run_queries(con: duckdb.DuckDBPyConnection, files: list[str]) -> tuple[dict[str, Any], list[tuple]]:
    base_cte = f"""
    WITH raw AS (
        SELECT response_data
        FROM read_parquet(?)
        WHERE api_name='timetables/v1/fchg'
          AND status_code='200'
          AND response_data IS NOT NULL
    ),
    tags AS (
        SELECT unnest(regexp_extract_all(response_data, '{MESSAGE_TAG_REGEX}')) AS tag
        FROM raw
    ),
    parsed AS (
        SELECT
            regexp_extract(tag, 'id="([^"]+)"', 1) AS message_id,
            regexp_extract(tag, 'c="([0-9]+)"', 1) AS code
        FROM tags
    )
    """

    summary_query = (
        base_cte
        + """
        SELECT
            COUNT(*) AS total_occurrences,
            COUNT(DISTINCT message_id) AS total_unique_message_ids,
            COUNT(DISTINCT code) AS unique_codes
        FROM parsed
        """
    )
    total_occurrences, total_unique_message_ids, unique_codes = con.execute(
        summary_query, [files]
    ).fetchone()

    conflicts_query = (
        base_cte
        + """
        SELECT COUNT(*)
        FROM (
            SELECT message_id
            FROM parsed
            GROUP BY 1
            HAVING COUNT(DISTINCT code) > 1
        )
        """
    )
    message_id_code_conflicts = con.execute(conflicts_query, [files]).fetchone()[0]

    per_code_query = (
        base_cte
        + """
        SELECT
            code,
            COUNT(*) AS occurrences,
            COUNT(DISTINCT message_id) AS unique_message_ids
        FROM parsed
        GROUP BY 1
        ORDER BY unique_message_ids DESC, occurrences DESC, code
        """
    )
    per_code_rows = con.execute(per_code_query, [files]).fetchall()

    summary = {
        "total_occurrences": int(total_occurrences),
        "total_unique_message_ids": int(total_unique_message_ids),
        "unique_codes": int(unique_codes),
        "message_id_code_conflicts": int(message_id_code_conflicts),
    }
    return summary, per_code_rows


def to_markdown_table(columns: list[str], rows: list[tuple[Any, ...]]) -> str:
    header = "| " + " | ".join(columns) + " |"
    sep = "| " + " | ".join("---" for _ in columns) + " |"
    body = "\n".join("| " + " | ".join(str(v) for v in row) + " |" for row in rows)
    return "\n".join([header, sep, body]) if rows else "\n".join([header, sep])


def write_outputs(
    out_dir: Path,
    year: int,
    paths: list[str],
    summary: dict[str, Any],
    codebook: dict[str, str],
    per_code_rows: list[tuple],
) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)

    available_months = sorted({int(path.split("month=")[1].split("/")[0]) for path in paths})
    summary["available_months"] = available_months
    summary["first_path"] = paths[0]
    summary["last_path"] = paths[-1]

    all_rows: list[dict[str, Any]] = []
    for code, occurrences, unique_message_ids in per_code_rows:
        mapped_text = codebook.get(code, "")
        row = {
            "code": code,
            "mapped_text_de": mapped_text,
            "occurrences": int(occurrences),
            "unique_message_ids": int(unique_message_ids),
            "avg_exposures_per_message": (
                float(occurrences) / float(unique_message_ids) if unique_message_ids else 0.0
            ),
            "share_of_occurrences": (
                float(occurrences) / float(summary["total_occurrences"])
                if summary["total_occurrences"]
                else 0.0
            ),
            "share_of_unique_message_ids": (
                float(unique_message_ids) / float(summary["total_unique_message_ids"])
                if summary["total_unique_message_ids"]
                else 0.0
            ),
            "is_mapped": bool(mapped_text),
            "is_placeholder_unknown": code in UNMAPPED_PLACEHOLDER_CODES,
        }
        all_rows.append(row)

    all_csv = out_dir / f"all_codes_deduped_{year}.csv"
    with all_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(all_rows[0].keys()))
        writer.writeheader()
        writer.writerows(all_rows)

    labeled_rows = [
        row
        for row in all_rows
        if row["is_mapped"] and not row["is_placeholder_unknown"]
    ]
    labeled_csv = out_dir / f"top_labeled_reasons_deduped_{year}.csv"
    with labeled_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(labeled_rows[0].keys()))
        writer.writeheader()
        writer.writerows(labeled_rows)

    (out_dir / f"deduped_reason_summary_{year}.json").write_text(
        json.dumps(summary, indent=2), encoding="utf-8"
    )

    top_labeled = labeled_rows[:15]
    top_placeholders = [
        row for row in all_rows if row["code"] in UNMAPPED_PLACEHOLDER_CODES
    ]
    report_lines = [
        f"# Deduped Reason Codes {year}",
        "",
        "## Scope",
        "",
        f"- Available raw months in dataset: {', '.join(f'{month:02d}' for month in available_months)}",
        f"- Total coded message appearances: {summary['total_occurrences']:,}",
        f"- Total distinct message ids: {summary['total_unique_message_ids']:,}",
        f"- Average repeats per message id: "
        f"{summary['total_occurrences'] / summary['total_unique_message_ids']:.2f}",
        f"- Message id / code conflicts: {summary['message_id_code_conflicts']:,}",
        "",
        "## Top Labeled Reasons By Distinct Message Id",
        "",
        to_markdown_table(
            [
                "code",
                "mapped_text_de",
                "unique_message_ids",
                "occurrences",
                "avg_exposures_per_message",
            ],
            [
                (
                    row["code"],
                    row["mapped_text_de"],
                    row["unique_message_ids"],
                    row["occurrences"],
                    f"{row['avg_exposures_per_message']:.2f}",
                )
                for row in top_labeled
            ],
        ),
        "",
        "## Placeholder Unknown Codes",
        "",
        to_markdown_table(
            [
                "code",
                "unique_message_ids",
                "occurrences",
                "share_of_occurrences",
            ],
            [
                (
                    row["code"],
                    row["unique_message_ids"],
                    row["occurrences"],
                    f"{row['share_of_occurrences'] * 100:.2f}%",
                )
                for row in top_placeholders
            ],
        ),
    ]
    (out_dir / f"deduped_reason_report_{year}.md").write_text(
        "\n".join(report_lines), encoding="utf-8"
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--year", type=int, default=2025)
    parser.add_argument("--out-dir", type=Path, default=Path("analysis_output"))
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    print(f"Discovering raw files for year={args.year}")
    paths = discover_daily_paths(args.year)
    local_files = cache_files(paths)

    print("Fetching public codebook mapping")
    codebook = fetch_codebook()

    print("Running deduped reason code queries")
    con = duckdb.connect()
    con.execute("SET threads TO 8")
    con.execute("SET memory_limit='8GB'")
    summary, per_code_rows = run_queries(con, local_files)

    print("Writing outputs")
    write_outputs(args.out_dir, args.year, paths, summary, codebook, per_code_rows)
    print(f"Wrote deduped outputs to: {args.out_dir.resolve()}")


if __name__ == "__main__":
    main()
