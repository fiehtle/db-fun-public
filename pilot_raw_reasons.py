#!/usr/bin/env python3
"""Pilot extractor for disruption/cancellation reason signals from raw DB data."""

from __future__ import annotations

import argparse
import csv
import json
import xml.etree.ElementTree as ET
from collections import Counter
from pathlib import Path

import duckdb
import requests
from huggingface_hub import hf_hub_download


HF_TREE_URL = "https://huggingface.co/api/datasets/piebro/deutsche-bahn-data/tree/main"
HF_REPO_ID = "piebro/deutsche-bahn-data"


def discover_daily_paths(year: int, month: int) -> list[str]:
    url = f"{HF_TREE_URL}/raw_data/year={year}/month={month}?recursive=true"
    resp = requests.get(url, timeout=120)
    resp.raise_for_status()
    items = resp.json()
    paths = sorted(x["path"] for x in items if x["path"].endswith("/data.parquet"))
    if not paths:
        raise RuntimeError(f"No daily raw parquet files found for {year}-{month:02d}")
    return paths


def run_pilot(year: int, month: int, out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)

    daily_paths = discover_daily_paths(year, month)
    local_files: list[str] = []
    for i, path in enumerate(daily_paths, start=1):
        local_path = hf_hub_download(
            repo_id=HF_REPO_ID,
            repo_type="dataset",
            filename=path,
        )
        local_files.append(local_path)
        if i % 5 == 0 or i == len(daily_paths):
            print(f"Downloaded {i}/{len(daily_paths)} daily raw files")

    con = duckdb.connect()
    type_counter: Counter[str] = Counter()
    cat_counter: Counter[str] = Counter()
    code_counter: Counter[str] = Counter()
    code_cat_counter: Counter[tuple[str, str]] = Counter()

    total_messages = 0
    total_fchg_docs = 0
    cat_count = 0
    code_count = 0
    parse_errors = 0

    for i, file_path in enumerate(local_files, start=1):
        rows = con.execute(
            """
            SELECT response_data
            FROM read_parquet(?)
            WHERE api_name = 'timetables/v1/fchg'
              AND status_code = '200'
              AND response_data IS NOT NULL
            """,
            [file_path],
        ).fetchall()
        total_fchg_docs += len(rows)

        for (xml_text,) in rows:
            try:
                root = ET.fromstring(xml_text)
            except Exception:
                parse_errors += 1
                continue

            for m in root.findall(".//m"):
                total_messages += 1
                t = m.attrib.get("t")
                if t:
                    type_counter[t] += 1

                cat = m.attrib.get("cat")
                if cat:
                    cat_count += 1
                    cat_counter[cat] += 1

                code = m.attrib.get("c")
                if code:
                    code_count += 1
                    code_counter[code] += 1
                    if cat:
                        code_cat_counter[(code, cat)] += 1

        if i % 5 == 0 or i == len(local_files):
            print(f"Parsed {i}/{len(local_files)} files")

    summary = {
        "year": year,
        "month": month,
        "daily_files": len(daily_paths),
        "fchg_documents": total_fchg_docs,
        "messages_total": total_messages,
        "message_types_unique": len(type_counter),
        "reason_categories_unique": len(cat_counter),
        "reason_codes_unique": len(code_counter),
        "pct_with_category": (cat_count / total_messages) if total_messages else 0.0,
        "pct_with_code": (code_count / total_messages) if total_messages else 0.0,
        "xml_parse_errors": parse_errors,
    }

    (out_dir / f"pilot_summary_{year}_{month:02d}.json").write_text(
        json.dumps(summary, indent=2), encoding="utf-8"
    )

    def write_counter_csv(path: Path, header: list[str], rows: list[tuple]) -> None:
        with path.open("w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(header)
            writer.writerows(rows)

    write_counter_csv(
        out_dir / f"pilot_message_types_{year}_{month:02d}.csv",
        ["message_type", "count"],
        type_counter.most_common(),
    )
    write_counter_csv(
        out_dir / f"pilot_categories_{year}_{month:02d}.csv",
        ["category", "count"],
        cat_counter.most_common(),
    )
    write_counter_csv(
        out_dir / f"pilot_codes_{year}_{month:02d}.csv",
        ["code", "count"],
        code_counter.most_common(),
    )
    write_counter_csv(
        out_dir / f"pilot_code_category_pairs_{year}_{month:02d}.csv",
        ["code", "category", "count"],
        [(code, cat, count) for (code, cat), count in code_cat_counter.most_common()],
    )

    print("Summary:")
    print(json.dumps(summary, indent=2))
    print(f"Wrote pilot artifacts to: {out_dir.resolve()}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--year", type=int, default=2025)
    parser.add_argument("--month", type=int, default=7)
    parser.add_argument("--out-dir", type=Path, default=Path("analysis_output"))
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    run_pilot(args.year, args.month, args.out_dir)


if __name__ == "__main__":
    main()
