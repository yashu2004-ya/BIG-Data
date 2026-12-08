from __future__ import annotations

import hashlib
import struct
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
from pyspark.sql import DataFrame, SparkSession, functions as F

from src.spark_session import create_spark_session


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATASET_PATH = (
    PROJECT_ROOT
    / "output"
    / "cleaned_indian_tech_jobs"
    / "cleaned_indian_tech_jobs.csv"
)
REPORT_PATH = (
    PROJECT_ROOT
    / "reports"
    / "step6_4_location_and_work_mode_analysis.md"
)
CHART_DIRECTORY = PROJECT_ROOT / "visualizations" / "step6_4"
EXPECTED_ROWS = 23_201
EXPECTED_COLUMNS = 32
ROLE_CATEGORIES = (
    "Data Scientist",
    "Data Analyst",
    "Business Analyst",
    "Machine Learning Engineer",
    "Data Engineer",
    "Python Developer",
)
WORK_MODES = ("On-site", "Hybrid", "Remote")


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _percent(value: int, denominator: int) -> float:
    return 100 * value / denominator if denominator else 0.0


def _fmt_percent(value: float) -> str:
    return f"{value:.2f}%"


def _cell(value: Any) -> str:
    if value is None:
        return "N/A"
    return str(value).replace("|", r"\|").replace("\r", " ").replace("\n", " ")


def _table(
    lines: list[str], headers: tuple[str, ...], rows: list[tuple[Any, ...]]
) -> None:
    lines.extend(
        [
            "| " + " | ".join(headers) + " |",
            "|" + "|".join("---" for _ in headers) + "|",
        ]
    )
    lines.extend(
        "| " + " | ".join(_cell(value) for value in row) + " |"
        for row in rows
    )
    lines.append("")


def _canonical_mode() -> F.Column:
    lowered = F.lower(F.trim(F.col("work_mode")))
    return (
        F.when(lowered == "on-site", "On-site")
        .when(lowered == "hybrid", "Hybrid")
        .when(lowered == "remote", "Remote")
        .otherwise("Unclassified")
    )


def _physical_city_filter() -> F.Column:
    city = F.trim(F.col("primary_city"))
    return (
        F.col("primary_city").isNotNull()
        & (city != "")
        & (F.lower(city) != "remote")
    )


def _top_physical_cities(dataframe: DataFrame) -> list[dict[str, Any]]:
    rows = (
        dataframe.filter(_physical_city_filter())
        .groupBy(F.trim(F.col("primary_city")).alias("city"))
        .count()
        .orderBy(F.desc("count"), F.asc("city"))
        .limit(10)
        .collect()
    )
    return [
        {"city": str(row["city"]), "listings": int(row["count"])}
        for row in rows
    ]


def _mode_distribution(dataframe: DataFrame) -> dict[str, int]:
    rows = (
        dataframe.withColumn("_mode", _canonical_mode())
        .groupBy("_mode")
        .count()
        .collect()
    )
    return {str(row["_mode"]): int(row["count"]) for row in rows}


def _unclassified_mode_values(dataframe: DataFrame) -> list[tuple[str, int]]:
    rows = (
        dataframe.withColumn("_mode", _canonical_mode())
        .filter(F.col("_mode") == "Unclassified")
        .groupBy("work_mode")
        .count()
        .orderBy(F.desc("count"), F.asc("work_mode"))
        .limit(10)
        .collect()
    )
    return [(str(row["work_mode"]), int(row["count"])) for row in rows]


def _remote_location_mode_summary(dataframe: DataFrame) -> dict[str, int]:
    city = F.lower(F.trim(F.col("primary_city")))
    mode = _canonical_mode()
    rows = (
        dataframe.withColumn(
            "_location_group",
            F.when(city == "remote", "Remote city label").otherwise(
                "Physical city"
            ),
        )
        .withColumn("_mode", mode)
        .groupBy("_location_group")
        .agg(
            F.count(F.lit(1)).alias("listings"),
            F.sum(F.when(F.col("_mode") == "Remote", 1).otherwise(0)).alias(
                "remote_mode"
            ),
        )
        .collect()
    )
    return {
        str(row["_location_group"]): {
            "listings": int(row["listings"]),
            "remote_mode": int(row["remote_mode"]),
        }
        for row in rows
    }


def _role_mode_rows(
    dataframe: DataFrame, total_by_role: dict[str, int]
) -> list[dict[str, Any]]:
    rows = (
        dataframe.filter(F.trim(F.col("role_category")).isin(*ROLE_CATEGORIES))
        .withColumn("_mode", _canonical_mode())
        .groupBy(F.trim(F.col("role_category")).alias("role"), "_mode")
        .count()
        .collect()
    )
    counts = {
        (str(row["role"]), str(row["_mode"])): int(row["count"])
        for row in rows
    }
    return [
        {
            "role": role,
            "total": total_by_role.get(role, 0),
            **{
                mode: counts.get((role, mode), 0)
                for mode in (*WORK_MODES, "Unclassified")
            },
        }
        for role in ROLE_CATEGORIES
    ]


def _major_city_mode_rows(
    dataframe: DataFrame, cities: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    city_names = [row["city"] for row in cities]
    if not city_names:
        return []

    rows = (
        dataframe.filter(_physical_city_filter())
        .withColumn("_city", F.trim(F.col("primary_city")))
        .filter(F.col("_city").isin(*city_names))
        .withColumn("_mode", _canonical_mode())
        .groupBy("_city")
        .agg(
            F.count(F.lit(1)).alias("total"),
            F.sum(F.when(F.col("_mode") == "Remote", 1).otherwise(0)).alias(
                "remote"
            ),
            F.sum(F.when(F.col("_mode") == "Hybrid", 1).otherwise(0)).alias(
                "hybrid"
            ),
        )
        .collect()
    )
    by_city = {
        str(row["_city"]): {
            "city": str(row["_city"]),
            "total": int(row["total"]),
            "remote": int(row["remote"]),
            "hybrid": int(row["hybrid"]),
        }
        for row in rows
    }
    return [by_city[city] for city in city_names if city in by_city]


def _save_chart(path: Path) -> None:
    plt.savefig(path, dpi=160, bbox_inches="tight")
    plt.close()


def _create_charts(
    total_rows: int,
    city_rows: list[dict[str, Any]],
    mode_counts: dict[str, int],
    role_rows: list[dict[str, Any]],
    major_city_rows: list[dict[str, Any]],
) -> list[Path]:
    CHART_DIRECTORY.mkdir(parents=True, exist_ok=True)
    output_paths: list[Path] = []

    cities = [row["city"] for row in city_rows]
    city_counts = [row["listings"] for row in city_rows]
    fig, axis = plt.subplots(figsize=(11, 6))
    positions = list(range(len(cities)))
    axis.hlines(
        positions,
        0,
        city_counts,
        color="#9bb7cb",
        linewidth=1.8,
    )
    axis.scatter(city_counts, positions, color="#245c7a", s=42, zorder=2)
    axis.set_yticks(positions, cities)
    axis.invert_yaxis()
    axis.set_title("Top 10 Physical Cities by Job Listings")
    axis.set_xlabel("Job listings (count)")
    axis.set_ylabel("Primary city")
    axis.grid(axis="x", alpha=0.25)
    maximum_count = max(city_counts, default=0)
    axis.set_xlim(0, maximum_count * 1.18 if maximum_count else 1)
    for position, count in zip(positions, city_counts):
        axis.text(
            count + maximum_count * 0.015,
            position,
            f"{count:,}",
            va="center",
            fontsize=9,
        )
    fig.tight_layout()
    path = CHART_DIRECTORY / "top_10_physical_cities.png"
    _save_chart(path)
    output_paths.append(path)

    mode_labels = [mode for mode in WORK_MODES if mode_counts.get(mode, 0)]
    if mode_counts.get("Unclassified", 0):
        mode_labels.append("Unclassified")
    mode_values = [mode_counts[label] for label in mode_labels]
    mode_colors = {
        "On-site": "#3977a8",
        "Hybrid": "#e6a23c",
        "Remote": "#4c9a6a",
        "Unclassified": "#888888",
    }
    fig, axis = plt.subplots(figsize=(9, 5))
    wedges, _, _ = axis.pie(
        mode_values,
        colors=[mode_colors[label] for label in mode_labels],
        startangle=90,
        counterclock=False,
        wedgeprops={"width": 0.42, "edgecolor": "white"},
        autopct=lambda percent: f"{percent:.1f}%" if percent >= 3 else "",
        pctdistance=0.82,
        textprops={"fontsize": 9},
    )
    axis.legend(
        wedges,
        [
            f"{label}: {count:,} ({_percent(count, total_rows):.1f}%)"
            for label, count in zip(mode_labels, mode_values)
        ],
        title="Work mode",
        loc="center left",
        bbox_to_anchor=(1, 0.5),
        frameon=False,
    )
    axis.set_title("Job Listings by Work Mode")
    axis.axis("equal")
    fig.tight_layout()
    path = CHART_DIRECTORY / "overall_work_mode_distribution.png"
    _save_chart(path)
    output_paths.append(path)

    role_labels = [row["role"] for row in role_rows]
    fig, axis = plt.subplots(figsize=(11, 6))
    left = [0.0] * len(role_rows)
    role_colors = {
        "On-site": "#3977a8",
        "Hybrid": "#e6a23c",
        "Remote": "#4c9a6a",
        "Unclassified": "#888888",
    }
    chart_modes = list(WORK_MODES)
    if any(row["Unclassified"] for row in role_rows):
        chart_modes.append("Unclassified")
    for mode in chart_modes:
        values = [
            _percent(row[mode], row["total"]) if row["total"] else 0.0
            for row in role_rows
        ]
        axis.barh(
            role_labels,
            values,
            left=left,
            label=mode,
            color=role_colors[mode],
        )
        left = [start + value for start, value in zip(left, values)]
    axis.set_xlim(0, 100)
    axis.set_title("Work Mode Mix Within Each Job Role")
    axis.set_xlabel("Share of listings within role (%)")
    axis.set_ylabel("Broad role category")
    axis.legend(title="Work mode", loc="lower right")
    axis.grid(axis="x", alpha=0.2)
    fig.tight_layout()
    path = CHART_DIRECTORY / "work_mode_by_role_category.png"
    _save_chart(path)
    output_paths.append(path)

    city_labels = [row["city"] for row in major_city_rows]
    y = list(range(len(major_city_rows)))
    remote_pct = [
        _percent(row["remote"], row["total"]) for row in major_city_rows
    ]
    hybrid_pct = [
        _percent(row["hybrid"], row["total"]) for row in major_city_rows
    ]
    fig, axis = plt.subplots(figsize=(11, 7))
    axis.hlines(y, remote_pct, hybrid_pct, color="#c7cdd1", linewidth=2)
    axis.scatter(
        remote_pct,
        [position - 0.08 for position in y],
        label="Remote",
        color=role_colors["Remote"],
        s=44,
        zorder=3,
    )
    axis.scatter(
        hybrid_pct,
        [position + 0.08 for position in y],
        label="Hybrid",
        color=role_colors["Hybrid"],
        s=44,
        zorder=3,
    )
    axis.set_yticks(y, city_labels)
    axis.invert_yaxis()
    axis.set_title("Remote and Hybrid Share in the 10 Largest Physical-City Groups")
    axis.set_xlabel("Share of listings within city (%)")
    axis.set_ylabel("Primary city")
    axis.legend(title="Work mode")
    axis.grid(axis="x", alpha=0.25)
    axis.set_xlim(0, 100)
    for position, remote_value, hybrid_value in zip(y, remote_pct, hybrid_pct):
        axis.annotate(
            f"{remote_value:.1f}%",
            (remote_value, position - 0.08),
            xytext=(0, -9),
            textcoords="offset points",
            ha="center",
            va="top",
            fontsize=8,
        )
        axis.annotate(
            f"{hybrid_value:.1f}%",
            (hybrid_value, position + 0.08),
            xytext=(0, 9),
            textcoords="offset points",
            ha="center",
            va="bottom",
            fontsize=8,
        )
    fig.tight_layout()
    path = CHART_DIRECTORY / "remote_hybrid_by_major_city.png"
    _save_chart(path)
    output_paths.append(path)

    for chart_path in output_paths:
        _validate_png(chart_path)
    return output_paths


def _validate_png(path: Path) -> None:
    contents = path.read_bytes()
    if len(contents) < 24 or contents[:8] != b"\x89PNG\r\n\x1a\n":
        raise ValueError(f"Chart is not a valid PNG: {path}")
    width, height = struct.unpack(">II", contents[16:24])
    if width <= 0 or height <= 0:
        raise ValueError(f"Chart has invalid dimensions: {path}")


def _build_report(
    total_rows: int,
    total_columns: int,
    source_hash_before: str,
    source_hash_after: str,
    physical_total: int,
    remote_location_count: int,
    city_rows: list[dict[str, Any]],
    mode_counts: dict[str, int],
    unclassified_mode_count: int,
    remote_location_mode_summary: dict[str, dict[str, int]],
    role_rows: list[dict[str, Any]],
    major_city_rows: list[dict[str, Any]],
    missing_counts: dict[str, int],
    unclassified_mode_values: list[tuple[str, int]],
    charts: list[Path],
) -> str:
    physical_top5 = sum(row["listings"] for row in city_rows[:5])
    physical_top10 = sum(row["listings"] for row in city_rows)
    physical_top5_pct = _percent(physical_top5, physical_total)
    physical_top10_pct = _percent(physical_top10, physical_total)
    remote_count = mode_counts.get("Remote", 0)
    hybrid_count = mode_counts.get("Hybrid", 0)
    onsite_count = mode_counts.get("On-site", 0)
    non_onsite = remote_count + hybrid_count
    remote_city_summary = remote_location_mode_summary.get(
        "Remote city label", {"listings": 0, "remote_mode": 0}
    )
    physical_city_summary = remote_location_mode_summary.get(
        "Physical city", {"listings": 0, "remote_mode": 0}
    )
    top10_remote_mode = sum(row["remote"] for row in major_city_rows)
    top_city = city_rows[0] if city_rows else {"city": "N/A", "listings": 0}
    largest_remote_share = max(
        major_city_rows,
        key=lambda row: _percent(row["remote"], row["total"]),
        default=None,
    )
    largest_hybrid_share = max(
        major_city_rows,
        key=lambda row: _percent(row["hybrid"], row["total"]),
        default=None,
    )
    highest_remote_role = max(
        role_rows,
        key=lambda row: _percent(row["Remote"], row["total"]),
        default=None,
    )
    highest_hybrid_role = max(
        role_rows,
        key=lambda row: _percent(row["Hybrid"], row["total"]),
        default=None,
    )

    lines = [
        "# Step 6.4 – Location and Work Mode Analysis",
        "",
        "## Scope and methodology",
        "",
        "- Project: Indian IT Job Market Analysis and Skill Demand Insights Using PySpark.",
        "- Input: `output/cleaned_indian_tech_jobs/cleaned_indian_tech_jobs.csv` (read-only).",
        f"- Dataset size verified: {total_rows:,} listings and {total_columns} columns.",
        "- PySpark was used to read, group, count, filter and compare the listing records.",
        "- Percentages in the overall city and work-mode tables use all dataset listings as the denominator.",
        "- City rankings exclude the `Remote` value in `primary_city`, which is a location/work-arrangement label, not a physical city. City shares in the top-city table use all listings; top-five/top-ten concentration uses only listings with a physical city.",
        "- Major cities for the remote/hybrid comparison are defined as the 10 physical-city groups with the most listings. Within-city percentages use each city's listing count.",
        "- Work-mode labels are normalized for case and surrounding whitespace. Unrecognized or missing work modes are counted as `Unclassified` rather than silently discarded.",
        "",
        "## Location distribution",
        "",
        f"Physical-city listings: **{physical_total:,} ({_fmt_percent(_percent(physical_total, total_rows))} of all listings)**. Listings labeled `Remote` in `primary_city`: **{remote_location_count:,} ({_fmt_percent(_percent(remote_location_count, total_rows))})**.",
        "",
        "### Top 10 physical cities",
        "",
    ]
    _table(
        lines,
        ("Rank", "Physical city", "Listings", "Share of all listings"),
        [
            (
                rank,
                row["city"],
                f'{row["listings"]:,}',
                _fmt_percent(_percent(row["listings"], total_rows)),
            )
            for rank, row in enumerate(city_rows, 1)
        ],
    )
    lines.extend(
        [
            f"The five largest physical-city groups account for **{physical_top5:,} listings ({_fmt_percent(physical_top5_pct)} of physical-city listings)**; the top ten account for **{physical_top10:,} ({_fmt_percent(physical_top10_pct)})**. {top_city['city']} is the largest physical-city group with {top_city['listings']:,} listings.",
            "",
            "### What this means",
            "",
            f"- **What we found:** {top_city['city']} has the largest listing count among physical cities in this dataset.",
            f"- **What the numbers tell us:** The top five physical-city groups represent {_fmt_percent(physical_top5_pct)} of listings with a physical city; the other physical cities collectively represent the remaining {_fmt_percent(100 - physical_top5_pct)}.",
            "- **Why it matters:** Location filters can strongly affect the opportunities visible to a job seeker, while remote-labeled rows should not be mistaken for another city.",
            "- **Key takeaway:** Use this dataset's city counts to guide further location-specific searching, not as a measure of all hiring in India.",
            "",
            "## Work-mode distribution",
            "",
        ]
    )
    mode_rows = [
        (
            mode,
            f"{mode_counts.get(mode, 0):,}",
            _fmt_percent(_percent(mode_counts.get(mode, 0), total_rows)),
        )
        for mode in WORK_MODES
    ]
    if unclassified_mode_count:
        mode_rows.append(
            (
                "Unclassified",
                f"{unclassified_mode_count:,}",
                _fmt_percent(_percent(unclassified_mode_count, total_rows)),
            )
        )
    _table(
        lines,
        ("Work mode", "Listings", "Share of all listings"),
        mode_rows,
    )
    lines.extend(
        [
            f"On-site listings make up **{_fmt_percent(_percent(onsite_count, total_rows))}** of the dataset. Hybrid and remote listings together account for **{non_onsite:,} ({_fmt_percent(_percent(non_onsite, total_rows))})**.",
            "",
        ]
    )
    if unclassified_mode_count:
        sample_labels = ", ".join(
            f"`{label}` ({count:,})"
            for label, count in unclassified_mode_values[:5]
        )
        lines.extend(
            [
                f"**Data-quality note:** {unclassified_mode_count:,} records ({_fmt_percent(_percent(unclassified_mode_count, total_rows))}) contain non-standard `work_mode` values. Examples include {sample_labels}. They are kept as `Unclassified`; they are not assigned to On-site, Hybrid, or Remote.",
                "",
            ]
        )
    lines.extend(
        [
            "### What this means",
            "",
            f"- **What we found:** On-site is the largest work-mode group; hybrid and remote together account for {_fmt_percent(_percent(non_onsite, total_rows))} of all listings.",
            f"- **What the numbers tell us:** There are {onsite_count:,} on-site listings compared with {non_onsite:,} hybrid or remote listings combined.",
            "- **Why it matters:** Work-mode preferences can materially narrow the set of listings a candidate considers.",
            "- **Key takeaway:** Candidates who require remote or hybrid work should search those modes explicitly; this sample contains fewer such listings than on-site ones.",
            "",
            "## Work mode by broad job role",
            "",
            "Each percentage is within that role category; the row total is the denominator. Non-standard work-mode values, if any, are shown separately as `Unclassified`.",
            "",
        ]
    )
    role_table_rows = []
    for row in role_rows:
        role_table_rows.append(
            (
                row["role"],
                f'{row["total"]:,}',
                f'{row["On-site"]:,} ({_fmt_percent(_percent(row["On-site"], row["total"]))})',
                f'{row["Hybrid"]:,} ({_fmt_percent(_percent(row["Hybrid"], row["total"]))})',
                f'{row["Remote"]:,} ({_fmt_percent(_percent(row["Remote"], row["total"]))})',
                f'{row["Unclassified"]:,} ({_fmt_percent(_percent(row["Unclassified"], row["total"]))})',
            )
        )
    _table(
        lines,
        (
            "Role category",
            "All listings",
            "On-site listings (role share)",
            "Hybrid listings (role share)",
            "Remote listings (role share)",
            "Unclassified listings (role share)",
        ),
        role_table_rows,
    )
    if highest_remote_role and highest_hybrid_role:
        lines.extend(
            [
                f"Among the six roles, **{highest_remote_role['role']}** has the highest remote share ({_fmt_percent(_percent(highest_remote_role['Remote'], highest_remote_role['total']))}; {highest_remote_role['Remote']:,} of {highest_remote_role['total']:,}), while **{highest_hybrid_role['role']}** has the highest hybrid share ({_fmt_percent(_percent(highest_hybrid_role['Hybrid'], highest_hybrid_role['total']))}; {highest_hybrid_role['Hybrid']:,} of {highest_hybrid_role['total']:,}). These are descriptive differences in this dataset, not evidence that a role determines work arrangement.",
                "",
            ]
        )
    lines.extend(
        [
            "## Remote and hybrid listings across major cities",
            "",
            "Major cities are the top 10 physical-city groups by total listing count. Percentages use all listings in the given city, not just remote and hybrid listings.",
            "",
        ]
    )
    _table(
        lines,
        (
            "Physical city",
            "All listings",
            "Remote listings",
            "Remote share",
            "Hybrid listings",
            "Hybrid share",
        ),
        [
            (
                row["city"],
                f'{row["total"]:,}',
                f'{row["remote"]:,}',
                _fmt_percent(_percent(row["remote"], row["total"])),
                f'{row["hybrid"]:,}',
                _fmt_percent(_percent(row["hybrid"], row["total"])),
            )
            for row in major_city_rows
        ],
    )
    if largest_remote_share and largest_hybrid_share:
        lines.extend(
            [
                f"Within these ten cities, **{largest_remote_share['city']}** has the highest remote share ({_fmt_percent(_percent(largest_remote_share['remote'], largest_remote_share['total']))}; {largest_remote_share['remote']:,} listings), and **{largest_hybrid_share['city']}** has the highest hybrid share ({_fmt_percent(_percent(largest_hybrid_share['hybrid'], largest_hybrid_share['total']))}; {largest_hybrid_share['hybrid']:,} listings).",
                "",
                "These comparisons show how the work-mode mix varies among high-volume cities in this file. City-level differences may reflect the roles and employers represented; the analysis does not isolate a location effect.",
                "",
            ]
        )
    lines.extend(
        [
            f"Of {remote_count:,} listings marked Remote in `work_mode`, {remote_city_summary['remote_mode']:,} ({_fmt_percent(_percent(remote_city_summary['remote_mode'], remote_count))}) also have `primary_city` set to `Remote`; the remaining {physical_city_summary['remote_mode']:,} ({_fmt_percent(_percent(physical_city_summary['remote_mode'], remote_count))}) use a physical-city value. The ten largest physical-city groups contain {top10_remote_mode:,} of those {physical_city_summary['remote_mode']:,} physically located Remote-mode listings.",
            "",
            "This distinction matters: `primary_city = Remote` is not a physical city. The city-level remote percentages above describe only records whose `primary_city` contains a physical city, not the full Remote-mode total.",
            "",
        ]
    )
    lines.extend(
        [
            "## Practical interpretation",
            "",
            "- **Students and fresh graduates:** Compare role-specific and city-specific mode mixes before setting a location or work-mode preference; counts here describe this dataset, not the full set of available openings.",
            "- **Job seekers:** Search remote and hybrid listings separately and consider the within-city shares alongside raw counts. A larger city may have more such listings simply because it has more listings overall.",
            "- **Employers:** The role-by-mode table can be used as a descriptive benchmark for the roles represented in this dataset, not as a target or causal estimate.",
            "",
            "## Charts",
            "",
            "| File | Description |",
            "|---|---|",
            "| `top_10_physical_cities.png` | Listing counts in the ten largest physical-city groups. |",
            "| `overall_work_mode_distribution.png` | Overall work-mode counts, with percentages of all listings. |",
            "| `work_mode_by_role_category.png` | 100% stacked work-mode shares within each broad role. |",
            "| `remote_hybrid_by_major_city.png` | Remote and hybrid shares within each of the ten largest physical-city groups. |",
            "",
            "## Limitations and validation",
            "",
            "- These are counts of records in the provided cleaned dataset; they do not establish total demand across the Indian IT job market.",
            "- The `Remote` value in `primary_city` is a dataset location label and was excluded from physical-city rankings.",
            "- Work-mode and city comparisons are descriptive. This analysis does not control for role, company, experience, or other listing characteristics.",
            f"- Null or blank `primary_city` values: {missing_counts['primary_city']:,}; null or blank `work_mode` values: {missing_counts['work_mode']:,}; null or blank `role_category` values: {missing_counts['role_category']:,}.",
            f"- Unclassified work-mode records: {unclassified_mode_count:,}.",
            f"- Source CSV SHA-256 before analysis: `{source_hash_before}`.",
            f"- Source CSV SHA-256 after analysis: `{source_hash_after}`.",
            f"- Row/column validation: {'PASS' if total_rows == EXPECTED_ROWS and total_columns == EXPECTED_COLUMNS else 'FAIL'} ({total_rows:,} rows, {total_columns} columns).",
            f"- Source unchanged during analysis: {'PASS' if source_hash_before == source_hash_after else 'FAIL'}.",
            f"- Chart validation: PASS ({len(charts)} PNG files checked for signature and dimensions).",
            "- SparkSession was stopped in the script's `finally` block.",
            "",
            "No salary analysis is repeated in this report. Step 6.5 has not been started.",
            "",
        ]
    )
    return "\n".join(lines)


def main() -> None:
    if not DATASET_PATH.is_file():
        raise FileNotFoundError(f"Cleaned dataset not found: {DATASET_PATH}")
    source_hash_before = _sha256(DATASET_PATH)
    spark: SparkSession = create_spark_session()
    try:
        dataframe = (
            spark.read.option("header", "true")
            .option("inferSchema", "true")
            .csv(str(DATASET_PATH))
        )
        total_rows = dataframe.count()
        total_columns = len(dataframe.columns)
        if total_rows != EXPECTED_ROWS or total_columns != EXPECTED_COLUMNS:
            raise ValueError(
                "Unexpected cleaned CSV shape: "
                f"{total_rows:,} rows x {total_columns} columns."
            )
        required_columns = {"job_id", "primary_city", "work_mode", "role_category"}
        missing_columns = required_columns.difference(dataframe.columns)
        if missing_columns:
            raise ValueError(f"Required columns are missing: {sorted(missing_columns)}")

        missing_counts: dict[str, int] = {}
        for column in ("primary_city", "work_mode", "role_category"):
            missing_counts[column] = dataframe.filter(
                F.col(column).isNull() | (F.trim(F.col(column)) == "")
            ).count()

        physical_total = dataframe.filter(_physical_city_filter()).count()
        remote_location_count = dataframe.filter(
            F.lower(F.trim(F.col("primary_city"))) == "remote"
        ).count()
        remote_location_mode_summary = _remote_location_mode_summary(dataframe)
        city_rows = _top_physical_cities(dataframe)
        mode_counts = _mode_distribution(dataframe)
        unclassified_mode_count = mode_counts.get("Unclassified", 0)
        unclassified_mode_values = _unclassified_mode_values(dataframe)

        role_total_rows = (
            dataframe.filter(F.trim(F.col("role_category")).isin(*ROLE_CATEGORIES))
            .groupBy(F.trim(F.col("role_category")).alias("role"))
            .count()
            .collect()
        )
        total_by_role = {
            str(row["role"]): int(row["count"]) for row in role_total_rows
        }
        role_rows = _role_mode_rows(dataframe, total_by_role)
        major_city_rows = _major_city_mode_rows(dataframe, city_rows)

        charts = _create_charts(
            total_rows,
            city_rows,
            mode_counts,
            role_rows,
            major_city_rows,
        )
        source_hash_after = _sha256(DATASET_PATH)
        if source_hash_before != source_hash_after:
            raise RuntimeError("The source CSV hash changed during analysis.")

        report = _build_report(
            total_rows=total_rows,
            total_columns=total_columns,
            source_hash_before=source_hash_before,
            source_hash_after=source_hash_after,
            physical_total=physical_total,
            remote_location_count=remote_location_count,
            city_rows=city_rows,
            mode_counts=mode_counts,
            unclassified_mode_count=unclassified_mode_count,
            remote_location_mode_summary=remote_location_mode_summary,
            role_rows=role_rows,
            major_city_rows=major_city_rows,
            missing_counts=missing_counts,
            unclassified_mode_values=unclassified_mode_values,
            charts=charts,
        )
        REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
        REPORT_PATH.write_text(report, encoding="utf-8")

        print(f"Dataset: {DATASET_PATH}")
        print(f"Rows: {total_rows:,}; columns: {total_columns}")
        print("Top 10 physical cities:")
        for rank, row in enumerate(city_rows, 1):
            print(
                f"  {rank:>2}. {row['city']}: {row['listings']:,} "
                f"({_percent(row['listings'], total_rows):.2f}% of all listings)"
            )
        print("Work-mode distribution:")
        for mode in (*WORK_MODES, "Unclassified"):
            count = mode_counts.get(mode, 0)
            if count:
                print(
                    f"  {mode}: {count:,} "
                    f"({_percent(count, total_rows):.2f}%)"
                )
        print(f"Report: {REPORT_PATH}")
        print(f"Charts: {CHART_DIRECTORY}")
        print("Source CSV SHA-256 unchanged.")
    finally:
        spark.stop()
        print("SparkSession stopped.")


if __name__ == "__main__":
    main()
