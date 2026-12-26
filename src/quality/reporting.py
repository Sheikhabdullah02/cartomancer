"""Stage 10 helpers - human-readable artefacts (feature dictionary, quality & validation reports)."""
from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import List

from src.features.registry import REGISTRY


def write_feature_dictionary(reports_dir: Path) -> None:
    reports_dir.mkdir(parents=True, exist_ok=True)
    rows = [s.as_row() for s in REGISTRY]
    cols = ["name", "entity", "source_events", "window", "aggregation", "kind", "dtype",
            "leakage_rule", "description", "distinct_of", "expression"]
    with open(reports_dir / "feature_dictionary.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        w.writerows({c: r[c] for c in cols} for r in rows)
    lines = [
        "# Feature Dictionary", "",
        f"{len(rows)} model features, generated from the declarative registry (`src/features/registry.py`).", "",
        "**Temporal rule for every historical feature:** for an anchor at time *T* a window of length *W* "
        "covers source events with `T - W <= ts <= T - 1 ms`; the anchor event and every other event sharing "
        "timestamp *T* are excluded. 'all' = unbounded history before *T*. Count features are 0 when there is no "
        "history; recency/ratio features are null when undefined.", "",
        "| Feature | Level | Source events | Window | Aggregation | Kind | Type | Business interpretation |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for r in rows:
        lines.append(f"| `{r['name']}` | {r['entity']} | {r['source_events'] or '-'} | {r['window']} | "
                     f"{r['aggregation']} | {r['kind']} | {r['dtype']} | {r['description']} |")
    lines += ["", "## Non-feature columns in the table", "",
              "| Column | Role |", "|---|---|",
              "| `anchor_id` | SHA-256 of visitorid\\|itemid\\|prediction_ts_ms - unique row key |",
              "| `visitorid`, `itemid` | identifiers (do not use as model inputs) |",
              "| `prediction_ts_ms`, `prediction_time` | anchor time: Unix ms and UTC timestamp |",
              "| `target` | 1 if the same visitor bought the same item in (T, T+24h], else 0 |",
              "| `split` | train / validation / test / purged (purged = within 24h before a boundary; not in any partition) |", "",
              "## Deliberately excluded", "",
              "* Prior add-to-cart count of the same visitor-item pair: always 0, because the anchor is the first add-to-cart.",
              "* Number of purchases inside the 24h target window (`n_qualifying_purchases`): future information, "
              "used only to build and audit the label and not stored in the table.",
              "* Anything computed over the whole dataset (global popularity, final totals) - would leak the future."]
    (reports_dir / "feature_dictionary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_data_quality_report(reports_dir: Path, quality_rows: List[tuple], cleaning_rows: List[tuple],
                              notes: dict) -> None:
    q = dict(quality_rows)
    lines = ["# Data Quality Report - Retailrocket `events.csv`", "",
             "## Headline metrics", "", "| Metric | Value |", "|---|---|"]
    lines += [f"| {k} | {v} |" for k, v in quality_rows]
    lines += ["", "## Cleaning log", "", "| Step | Rows | Cumulative rows removed |", "|---|---:|---:|"]
    lines += [f"| {a} | {b:,} | {c:,} |" for a, b, c in cleaning_rows]
    lines += ["", "## Findings and decisions", ""]
    lines += [f"* {x}" for x in notes["findings"]]
    (reports_dir / "data_quality_report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_validation_report(reports_dir: Path, summary: dict) -> None:
    lines = ["# Validation Report", "",
             f"Run completed: {summary['run_timestamp_utc']} UTC | Spark {summary['spark_version']} | "
             f"Python {summary['python_version']} | total wall time {summary['total_seconds']:.1f}s", "",
             "## Row counts", "", "| Item | Rows |", "|---|---:|"]
    for k, v in summary["counts"].items():
        lines.append(f"| {k} | {v:,} |")
    lines += ["", "## Class distribution", "", "| Partition | Rows | Positives | Positive rate | Anchor time range (UTC) |",
              "|---|---:|---:|---:|---|"]
    for r in summary["class_distribution"]:
        lines.append(f"| {r['split']} | {r['rows']:,} | {r['positives']:,} | {r['rate']:.4f} | {r['from']} -> {r['to']} |")
    lines += ["", "## Integrity and leakage checks", "", "| # | Check | Result | Detail |", "|---|---|---|---|"]
    for i, c in enumerate(summary["checks"], 1):
        lines.append(f"| {i} | {c['check']} | {'PASS' if c['passed'] else 'FAIL'} | {c['detail']} |")
    lines += ["", f"**Overall: {'ALL CHECKS PASSED' if summary['all_passed'] else 'FAILURES PRESENT'}** "
              f"({sum(c['passed'] for c in summary['checks'])}/{len(summary['checks'])})", "",
              "## Stage timings (seconds)", "", "| Stage | Seconds |", "|---|---:|"]
    lines += [f"| {k} | {v:.1f} |" for k, v in summary["stage_seconds"].items()]
    lines += ["", "## Split boundaries", "", f"* train/validation boundary: {summary['boundaries']['b1_utc']} UTC",
              f"* validation/test boundary: {summary['boundaries']['b2_utc']} UTC",
              f"* log ends: {summary['boundaries']['log_end_utc']} UTC", "",
              "## Limitations", ""] + [f"* {x}" for x in summary["limitations"]]
    (reports_dir / "validation_report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    (reports_dir / "validation_summary.json").write_text(json.dumps(summary, indent=2, default=str), encoding="utf-8")
