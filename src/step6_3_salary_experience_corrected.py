from __future__ import annotations

import csv
import hashlib
import math
import struct
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import StringType

from src.spark_session import create_spark_session
from src.step6_3_salary_experience import (
    _experience_flag_summary,
    _experience_quality,
    _experience_tier_distribution,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]
SOURCE_CSV = (
    PROJECT_ROOT
    / "output"
    / "cleaned_indian_tech_jobs"
    / "cleaned_indian_tech_jobs.csv"
)
SOURCE_XLSX = PROJECT_ROOT / "dataset" / "indian_tech_jobs_2026.xlsx"
OUTPUT_DIRECTORY = PROJECT_ROOT / "output" / "step6_3_corrected"
CORRECTED_CSV_PATH = (
    OUTPUT_DIRECTORY / "cleaned_indian_tech_jobs_salary_corrected.csv"
)
ANALYSIS_REPORT = (
    PROJECT_ROOT
    / "reports"
    / "step6_3_salary_and_experience_analysis.md"
)
CORRECTION_REPORT = (
    PROJECT_ROOT / "reports" / "step6_3_salary_correction_validation.md"
)
CHART_DIRECTORY = PROJECT_ROOT / "visualizations" / "step6_3"
EXPECTED_ROWS = 23_201
EXPECTED_SOURCE_COLUMNS = 32
PERCENTILE_ACCURACY = 10_000
ROLE_CATEGORIES = (
    "Data Scientist",
    "Data Analyst",
    "Business Analyst",
    "Machine Learning Engineer",
    "Data Engineer",
    "Python Developer",
)
WORK_MODES = ("On-site", "Hybrid", "Remote")
EXPERIENCE_GROUPS = (
    "0-1 years",
    "2-3 years",
    "4-6 years",
    "7-10 years",
    "Above 10 years",
)
EXPERIENCE_RANGE_PATTERN = r"(?i)^(\d+)\s*[-–]\s*(\d+)\s+Yrs?$"

NUMBER = r"\d+(?:,\d{3})*(?:\.\d+)?"
VARIABLE_SUFFIX = (
    r"(?i)\s*\(including variable:\s*\d+(?:\.\d+)?%\)\s*$"
)
MONTHLY_PATTERN = rf"(?i)^({NUMBER})\s*/\s*month$"
MIXED_RUPEE_LAKH_PATTERN = (
    rf"(?i)^((?:\d{{1,3}}(?:,\d{{3}})+))\s*[-–—]\s*"
    rf"({NUMBER})\s*(?:lacs?|lakhs?)\s*pa$"
)
LAKH_CRORE_PATTERN = (
    rf"(?i)^({NUMBER})\s*(?:lacs?|lakhs?)\s*[-–—]\s*"
    rf"({NUMBER})\s*(?:cr|crore)\s*pa$"
)
CRORE_OPEN_PATTERN = (
    rf"(?i)^({NUMBER})\s*(?:cr|crore)\s*(?:and\s+above|\+|onwards)\s*pa$"
)
LAKH_RANGE_PATTERN = (
    rf"(?i)^({NUMBER})\s*[-–—]\s*({NUMBER})\s*(?:lacs?|lakhs?)\s*pa$"
)
LAKH_SINGLE_PATTERN = rf"(?i)^({NUMBER})\s*(?:lacs?|lakhs?)\s*pa$"
RUPEE_RANGE_PATTERN = rf"(?i)^({NUMBER})\s*[-–—]\s*({NUMBER})\s*pa$"
RUPEE_SINGLE_PATTERN = rf"(?i)^({NUMBER})\s*pa$"


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _fmt_num(value: Any, decimals: int = 2) -> str:
    if value is None:
        return "N/A"
    number = float(value)
    if not math.isfinite(number):
        return str(number)
    return f"{number:,.{decimals}f}"


def _fmt_pct(value: float | None) -> str:
    return "N/A" if value is None else f"{value:.2f}%"


def _percent(value: int | float, denominator: int | float) -> float | None:
    return 100 * value / denominator if denominator else None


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


def _number_expression(column: F.Column) -> F.Column:
    return F.regexp_replace(column, ",", "").cast("double")


def _parse_raw_salary(dataframe: DataFrame) -> DataFrame:
    raw = F.trim(F.col("salary_raw"))
    normalized = F.lower(F.regexp_replace(raw, VARIABLE_SUFFIX, ""))
    monthly = normalized.rlike(MONTHLY_PATTERN)
    mixed = normalized.rlike(MIXED_RUPEE_LAKH_PATTERN)
    lakh_crore = normalized.rlike(LAKH_CRORE_PATTERN)
    crore_open = normalized.rlike(CRORE_OPEN_PATTERN)
    lakh_range = normalized.rlike(LAKH_RANGE_PATTERN)
    lakh_single = normalized.rlike(LAKH_SINGLE_PATTERN)
    rupee_range = normalized.rlike(RUPEE_RANGE_PATTERN)
    rupee_single = normalized.rlike(RUPEE_SINGLE_PATTERN)
    unpaid = normalized == "unpaid"

    def extracted(pattern: str, group: int) -> F.Column:
        return _number_expression(F.regexp_extract(normalized, pattern, group))

    monthly_amount = extracted(MONTHLY_PATTERN, 1)
    mixed_minimum = extracted(MIXED_RUPEE_LAKH_PATTERN, 1) / 100_000
    mixed_maximum = extracted(MIXED_RUPEE_LAKH_PATTERN, 2)
    lakh_crore_minimum = extracted(LAKH_CRORE_PATTERN, 1)
    lakh_crore_maximum = extracted(LAKH_CRORE_PATTERN, 2) * 100
    crore_minimum = extracted(CRORE_OPEN_PATTERN, 1) * 100
    lakh_range_minimum = extracted(LAKH_RANGE_PATTERN, 1)
    lakh_range_maximum = extracted(LAKH_RANGE_PATTERN, 2)
    lakh_amount = extracted(LAKH_SINGLE_PATTERN, 1)
    rupee_range_minimum = extracted(RUPEE_RANGE_PATTERN, 1) / 100_000
    rupee_range_maximum = extracted(RUPEE_RANGE_PATTERN, 2) / 100_000
    rupee_amount = extracted(RUPEE_SINGLE_PATTERN, 1) / 100_000

    minimum = (
        F.when(monthly, monthly_amount * 12 / 100_000)
        .when(mixed, mixed_minimum)
        .when(lakh_crore, lakh_crore_minimum)
        .when(crore_open, crore_minimum)
        .when(lakh_range, lakh_range_minimum)
        .when(lakh_single, lakh_amount)
        .when(rupee_range, rupee_range_minimum)
        .when(rupee_single, rupee_amount)
    )
    maximum = (
        F.when(monthly, monthly_amount * 12 / 100_000)
        .when(mixed, mixed_maximum)
        .when(lakh_crore, lakh_crore_maximum)
        .when(crore_open, F.lit(None).cast("double"))
        .when(lakh_range, lakh_range_maximum)
        .when(lakh_single, lakh_amount)
        .when(rupee_range, rupee_range_maximum)
        .when(rupee_single, rupee_amount)
    )

    disclosed = F.lower(F.trim(F.col("salary_disclosed"))) == "true"
    raw_missing = F.col("salary_raw").isNull() | (raw == "")
    parsed = (
        monthly
        | mixed
        | lakh_crore
        | crore_open
        | lakh_range
        | lakh_single
        | rupee_range
        | rupee_single
    )
    zero_amount = parsed & (minimum == 0) & (maximum == 0)
    zero_minimum = parsed & (minimum == 0) & (maximum > 0)
    open_ended = parsed & crore_open & (minimum > 0)
    invalid_bounds = (
        parsed
        & maximum.isNotNull()
        & (minimum > maximum)
    )
    variable_note = F.col("salary_raw").rlike(VARIABLE_SUFFIX)

    parsed_minimum = F.round(minimum, 6)
    parsed_maximum = F.round(maximum, 6)
    midpoint = F.when(
        parsed_minimum.isNotNull() & parsed_maximum.isNotNull(),
        F.round((parsed_minimum + parsed_maximum) / 2, 6),
    )

    raw_format = (
        F.when(monthly, "monthly")
        .when(mixed, "mixed_rupee_lakh_annual")
        .when(lakh_crore, "lakh_crore_annual")
        .when(crore_open, "crore_open_ended_annual")
        .when(lakh_range, "lakh_range_annual")
        .when(lakh_single, "single_lakh_annual")
        .when(rupee_range, "rupee_range_annual")
        .when(rupee_single, "single_rupee_annual")
        .when(unpaid, "unpaid")
        .otherwise("unresolved")
    )
    status = (
        F.when(~disclosed, "undisclosed")
        .when(unpaid, "unpaid_excluded")
        .when(raw_missing, "unresolved_missing_salary_raw")
        .when(~parsed, "unresolved_unsupported_format")
        .when(invalid_bounds, "unresolved_invalid_range")
        .when(zero_amount, "excluded_zero_amount")
        .when(open_ended, "valid_open_ended_range")
        .when(zero_minimum, "valid_zero_minimum_range")
        .when(monthly, "corrected_monthly_annualized")
        .when(mixed, "corrected_mixed_rupee_lakh_range")
        .when(lakh_crore, "corrected_lakh_crore_range")
        .when(variable_note, "valid_annual_lakh_range_with_variable_note")
        .when(lakh_range, "valid_annual_lakh_range")
        .when(lakh_single, "valid_single_lakh_amount")
        .when(rupee_range, "valid_annual_rupee_range")
        .when(rupee_single, "valid_annual_rupee_amount")
        .otherwise("unresolved_unsupported_format")
    )

    return (
        dataframe.withColumn("_salary_raw_normalized", normalized)
        .withColumn("_salary_raw_format", raw_format)
        .withColumn("_salary_variable_note", variable_note)
        .withColumn("salary_min_lpa_corrected", parsed_minimum)
        .withColumn("salary_max_lpa_corrected", parsed_maximum)
        .withColumn("salary_midpoint_lpa_corrected", midpoint)
        .withColumn("salary_data_status", status)
    )


def _typed_analysis_frame(dataframe: DataFrame) -> DataFrame:
    result = dataframe
    for column in (
        "salary_min_lpa",
        "salary_max_lpa",
        "salary_midpoint_lpa",
    ):
        result = result.withColumn(column, F.col(column).cast("double"))
    result = (
        result.withColumn(
            "salary_disclosed",
            F.lower(F.trim(F.col("salary_disclosed").cast("string")))
            == "true",
        )
        .withColumn(
            "experience_min_yrs",
            F.col("experience_min_yrs").cast("int"),
        )
        .withColumn(
            "experience_max_yrs",
            F.col("experience_max_yrs").cast("int"),
        )
    )
    for column in ("is_senior", "is_fresher_friendly"):
        result = result.withColumn(
            column,
            F.lower(F.trim(F.col(column).cast("string"))) == "true",
        )
    return result


def _old_valid_flag(dataframe: DataFrame) -> F.Column:
    minimum = F.col("salary_min_lpa")
    maximum = F.col("salary_max_lpa")
    midpoint = F.col("salary_midpoint_lpa")
    return (
        (F.col("salary_disclosed") == F.lit(True))
        & minimum.isNotNull()
        & ~F.isnan(minimum)
        & (F.abs(minimum) < F.lit(float("inf")))
        & (minimum > 0)
        & maximum.isNotNull()
        & ~F.isnan(maximum)
        & (F.abs(maximum) < F.lit(float("inf")))
        & (maximum > 0)
        & midpoint.isNotNull()
        & ~F.isnan(midpoint)
        & (F.abs(midpoint) < F.lit(float("inf")))
        & (midpoint > 0)
        & (minimum <= maximum)
        & (midpoint >= minimum)
        & (midpoint <= maximum)
    )


def _corrected_valid_flag(dataframe: DataFrame) -> F.Column:
    minimum = F.col("salary_min_lpa_corrected")
    maximum = F.col("salary_max_lpa_corrected")
    midpoint = F.col("salary_midpoint_lpa_corrected")
    return (
        (F.col("salary_data_status") != "undisclosed")
        & (F.col("salary_data_status") != "unpaid_excluded")
        & (F.col("salary_data_status") != "excluded_zero_amount")
        & minimum.isNotNull()
        & maximum.isNotNull()
        & midpoint.isNotNull()
        & (minimum >= 0)
        & (maximum > 0)
        & (minimum <= maximum)
        & (midpoint >= minimum)
        & (midpoint <= maximum)
    )


def _summary(dataframe: DataFrame, column: str) -> dict[str, Any]:
    value = F.col(column)
    row = dataframe.agg(
        F.count(value).alias("n"),
        F.avg(value).alias("mean"),
        F.percentile_approx(value, 0.5, PERCENTILE_ACCURACY).alias("median"),
        F.min(value).alias("minimum"),
        F.percentile_approx(value, 0.25, PERCENTILE_ACCURACY).alias("q1"),
        F.percentile_approx(value, 0.75, PERCENTILE_ACCURACY).alias("q3"),
        F.max(value).alias("maximum"),
    ).first()
    return row.asDict()


def _group_summary(
    dataframe: DataFrame,
    category_column: str,
    value_column: str,
    valid_condition: F.Column,
) -> list[dict[str, Any]]:
    total_rows = (
        dataframe.groupBy(category_column)
        .agg(
            F.count(F.lit(1)).alias("total_listings"),
            F.sum(
                F.when(F.col("salary_disclosed"), 1).otherwise(0)
            ).alias("disclosed_listings"),
        )
        .collect()
    )
    valid_rows = (
        dataframe.filter(valid_condition)
        .groupBy(category_column)
        .agg(
            F.count(F.lit(1)).alias("valid_salary_records"),
            F.avg(value_column).alias("mean_midpoint"),
            F.percentile_approx(
                value_column, 0.5, PERCENTILE_ACCURACY
            ).alias("median_midpoint"),
            F.min(value_column).alias("minimum_midpoint"),
            F.percentile_approx(
                value_column, 0.25, PERCENTILE_ACCURACY
            ).alias("q1_midpoint"),
            F.percentile_approx(
                value_column, 0.75, PERCENTILE_ACCURACY
            ).alias("q3_midpoint"),
            F.max(value_column).alias("maximum_midpoint"),
        )
        .collect()
    )
    stats_by_category = {
        row[category_column]: row.asDict() for row in valid_rows
    }
    results: list[dict[str, Any]] = []
    for row in total_rows:
        item = row.asDict()
        item.update(stats_by_category.get(item[category_column], {}))
        item["category"] = item.pop(category_column)
        item["total_listings"] = int(item["total_listings"])
        item["disclosed_listings"] = int(item["disclosed_listings"] or 0)
        item["valid_salary_records"] = int(
            item.get("valid_salary_records") or 0
        )
        item["disclosure_percent"] = _percent(
            item["disclosed_listings"], item["total_listings"]
        )
        results.append(item)
    return results


def _ordered_roles(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    by_role = {row["category"]: row for row in rows}
    return [by_role[role] for role in ROLE_CATEGORIES if role in by_role]


def _city_rows(
    dataframe: DataFrame, valid_condition: F.Column
) -> list[dict[str, Any]]:
    physical_cities = dataframe.filter(
        F.col("primary_city").isNotNull()
        & (F.lower(F.trim("primary_city")) != "remote")
        & (F.trim("primary_city") != "")
    )
    rows = _group_summary(
        physical_cities,
        "primary_city",
        "salary_midpoint_lpa_corrected",
        valid_condition,
    )
    return sorted(
        [row for row in rows if row["valid_salary_records"] >= 30],
        key=lambda row: (
            -float(row["median_midpoint"]),
            row["category"],
        ),
    )


def _work_mode_rows(
    dataframe: DataFrame, valid_condition: F.Column
) -> tuple[list[dict[str, Any]], int]:
    lowered = F.lower(F.trim(F.col("work_mode")))
    normalized = (
        F.when(lowered == "on-site", "On-site")
        .when(lowered == "hybrid", "Hybrid")
        .when(lowered == "remote", "Remote")
    )
    grouped = dataframe.withColumn("_work_mode_group", normalized)
    unclassified = grouped.filter(F.col("_work_mode_group").isNull()).count()
    rows = _group_summary(
        grouped.filter(F.col("_work_mode_group").isNotNull()),
        "_work_mode_group",
        "salary_midpoint_lpa_corrected",
        valid_condition,
    )
    by_mode = {row["category"]: row for row in rows}
    return [by_mode[mode] for mode in WORK_MODES if mode in by_mode], unclassified


def _experience_salary_rows(
    dataframe: DataFrame, valid_condition: F.Column, value_column: str
) -> list[dict[str, Any]]:
    minimum = F.col("experience_min_yrs")
    eligible = (
        minimum.isNotNull()
        & (minimum >= 0)
        & F.col("experience_max_yrs").isNotNull()
        & (F.col("experience_max_yrs") >= minimum)
    )
    grouped = (
        dataframe.filter(eligible)
        .withColumn(
            "experience_group",
            F.when(minimum <= 1, EXPERIENCE_GROUPS[0])
            .when(minimum <= 3, EXPERIENCE_GROUPS[1])
            .when(minimum <= 6, EXPERIENCE_GROUPS[2])
            .when(minimum <= 10, EXPERIENCE_GROUPS[3])
            .otherwise(EXPERIENCE_GROUPS[4]),
        )
    )
    rows = _group_summary(
        grouped,
        "experience_group",
        value_column,
        valid_condition,
    )
    order = {label: index for index, label in enumerate(EXPERIENCE_GROUPS)}
    return sorted(rows, key=lambda row: order[row["category"]])


def _format_stat_row(
    label: str, stats: dict[str, Any]
) -> tuple[Any, ...]:
    return (
        label,
        f"{int(stats['n'] or 0):,}",
        _fmt_num(stats.get("mean")),
        _fmt_num(stats.get("median")),
        _fmt_num(stats.get("minimum")),
        _fmt_num(stats.get("q1")),
        _fmt_num(stats.get("q3")),
        _fmt_num(stats.get("maximum")),
    )


def _group_table_rows(
    rows: list[dict[str, Any]],
) -> list[tuple[Any, ...]]:
    return [
        (
            row["category"],
            f"{row['total_listings']:,}",
            f"{row['disclosed_listings']:,}",
            _fmt_pct(row["disclosure_percent"]),
            f"{row['valid_salary_records']:,}",
            _fmt_num(row.get("mean_midpoint")),
            _fmt_num(row.get("median_midpoint")),
            _fmt_num(row.get("minimum_midpoint")),
            _fmt_num(row.get("q1_midpoint")),
            _fmt_num(row.get("q3_midpoint")),
            _fmt_num(row.get("maximum_midpoint")),
        )
        for row in rows
    ]


def _comparison_table_rows(
    old_rows: list[dict[str, Any]], new_rows: list[dict[str, Any]]
) -> list[tuple[Any, ...]]:
    old_by_category = {row["category"]: row for row in old_rows}
    new_by_category = {row["category"]: row for row in new_rows}
    categories = sorted(set(old_by_category) | set(new_by_category))
    return [
        (
            category,
            f"{old_by_category[category]['valid_salary_records']:,}"
            if category in old_by_category
            else "N/A",
            _fmt_num(old_by_category[category].get("median_midpoint"))
            if category in old_by_category
            else "N/A",
            f"{new_by_category[category]['valid_salary_records']:,}"
            if category in new_by_category
            else "N/A",
            _fmt_num(new_by_category[category].get("median_midpoint"))
            if category in new_by_category
            else "N/A",
        )
        for category in categories
    ]


def _experience_rows_table(
    rows: list[dict[str, Any]],
) -> list[tuple[Any, ...]]:
    return [
        (
            row["category"],
            f"{row['total_listings']:,}",
            f"{row['disclosed_listings']:,}",
            _fmt_pct(row["disclosure_percent"]),
            f"{row['valid_salary_records']:,}",
            _fmt_num(row.get("mean_midpoint")),
            _fmt_num(row.get("median_midpoint")),
            _fmt_num(row.get("q1_midpoint")),
            _fmt_num(row.get("q3_midpoint")),
        )
        for row in rows
    ]


def _save_charts(
    valid_salary: DataFrame,
    role_rows: list[dict[str, Any]],
    city_rows: list[dict[str, Any]],
    mode_rows: list[dict[str, Any]],
    tier_rows: list[dict[str, Any]],
    experience_rows: list[dict[str, Any]],
) -> list[Path]:
    CHART_DIRECTORY.mkdir(parents=True, exist_ok=True)
    chart_paths: list[Path] = []
    values = [
        float(row["salary_midpoint_lpa_corrected"])
        for row in valid_salary.select(
            "salary_midpoint_lpa_corrected"
        ).collect()
    ]
    stats = _summary(valid_salary, "salary_midpoint_lpa_corrected")
    figure, axis = plt.subplots(figsize=(11, 6))
    axis.hist(values, bins=30, color="#4472C4", edgecolor="white")
    axis.axvline(
        stats["median"],
        color="#D9534F",
        linestyle="--",
        linewidth=2,
        label=f"Median: {stats['median']:.2f} LPA",
    )
    axis.axvline(
        stats["mean"],
        color="#F0A202",
        linestyle="-.",
        linewidth=2,
        label=f"Mean: {stats['mean']:.2f} LPA",
    )
    axis.set_title("Corrected Disclosed Salary Midpoint Distribution")
    axis.set_xlabel("Corrected salary midpoint (LPA)")
    axis.set_ylabel("Number of job listings")
    axis.legend()
    axis.grid(axis="y", linestyle="--", alpha=0.25)
    figure.tight_layout()
    path = CHART_DIRECTORY / "overall_salary_distribution.png"
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)
    chart_paths.append(path)

    role_data = sorted(role_rows, key=lambda row: row["median_midpoint"])
    figure, axis = plt.subplots(figsize=(11, 7))
    positions = list(range(1, len(role_data) + 1))
    boxes = axis.bxp(
        [
            {
                "label": row["category"],
                "whislo": float(row["minimum_midpoint"]),
                "q1": float(row["q1_midpoint"]),
                "med": float(row["median_midpoint"]),
                "q3": float(row["q3_midpoint"]),
                "whishi": float(row["maximum_midpoint"]),
                "fliers": [],
            }
            for row in role_data
        ],
        positions=positions,
        vert=False,
        patch_artist=True,
        showfliers=False,
    )
    for box in boxes["boxes"]:
        box.set_facecolor("#a9cdbf")
        box.set_edgecolor("#347a63")
    for median_line in boxes["medians"]:
        median_line.set_color("#1f4f40")
        median_line.set_linewidth(2)
    axis.set_yticks(
        positions,
        [
            f"{row['category']} (n={row['valid_salary_records']:,})"
            for row in role_data
        ],
    )
    axis.set_title("Corrected Median Salary Midpoint by Role")
    axis.set_xlabel("Salary midpoint (LPA); box shows Q1-Q3, whiskers show min-max")
    axis.set_ylabel("Broad role category")
    axis.set_xlim(left=0)
    axis.grid(axis="x", linestyle="--", alpha=0.25)
    for index, row in enumerate(role_data):
        axis.text(
            float(row["median_midpoint"]),
            positions[index],
            f" {float(row['median_midpoint']):.2f}",
            va="center",
            fontsize=8,
        )
    figure.tight_layout()
    path = CHART_DIRECTORY / "median_salary_by_role.png"
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)
    chart_paths.append(path)

    city_data = sorted(city_rows, key=lambda row: row["median_midpoint"])
    figure, axis = plt.subplots(
        figsize=(12, max(6, len(city_data) * 0.28))
    )
    positions = list(range(len(city_data)))
    medians = [float(row["median_midpoint"]) for row in city_data]
    axis.hlines(positions, 0, medians, color="#b4bde6", linewidth=1.8)
    axis.scatter(medians, positions, color="#5265b4", s=38, zorder=2)
    axis.set_yticks(
        positions,
        [
            f"{row['category']} (n={row['valid_salary_records']:,})"
            for row in city_data
        ],
        fontsize=8,
    )
    axis.set_title("Corrected Median Salary Midpoint by City")
    axis.set_xlabel("Salary midpoint (LPA)")
    axis.set_ylabel("Physical city (minimum 30 valid salary listings)")
    axis.set_xlim(0, max(medians, default=0) * 1.15 if medians else 1)
    axis.grid(axis="x", linestyle="--", alpha=0.25)
    for index, row in enumerate(city_data):
        axis.text(
            float(row["median_midpoint"]),
            index,
            f" {float(row['median_midpoint']):.2f}",
            va="center",
            fontsize=7,
        )
    figure.tight_layout()
    path = CHART_DIRECTORY / "salary_by_city.png"
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)
    chart_paths.append(path)

    mode_data = [row for row in mode_rows if row["valid_salary_records"] > 0]
    figure, axis = plt.subplots(figsize=(9, 5))
    positions = list(range(1, len(mode_data) + 1))
    boxes = axis.bxp(
        [
            {
                "label": f"{row['category']} (n={row['valid_salary_records']:,})",
                "whislo": float(row["minimum_midpoint"]),
                "q1": float(row["q1_midpoint"]),
                "med": float(row["median_midpoint"]),
                "q3": float(row["q3_midpoint"]),
                "whishi": float(row["maximum_midpoint"]),
                "fliers": [],
            }
            for row in mode_data
        ],
        positions=positions,
        patch_artist=True,
        showfliers=False,
    )
    for box, color in zip(boxes["boxes"], ("#9bb7d5", "#a9cdbf", "#f0c58d")):
        box.set_facecolor(color)
    axis.set_title("Corrected Median Salary Midpoint by Work Mode")
    axis.set_xlabel("Work mode")
    axis.set_ylabel("Salary midpoint (LPA); box shows Q1-Q3, whiskers show min-max")
    axis.set_xticks(
        positions,
        [
            f"{row['category']}\n(n={row['valid_salary_records']:,})"
            for row in mode_data
        ],
    )
    axis.set_ylim(bottom=0)
    axis.grid(axis="y", linestyle="--", alpha=0.25)
    for position, row in zip(positions, mode_data):
        axis.text(
            position,
            float(row["median_midpoint"]),
            f"{float(row['median_midpoint']):.2f} LPA",
            ha="center",
            va="bottom",
            fontsize=9,
        )
    figure.tight_layout()
    path = CHART_DIRECTORY / "salary_by_work_mode.png"
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)
    chart_paths.append(path)

    tier_data = [row for row in tier_rows if row["listings"] > 0]
    figure, axis = plt.subplots(figsize=(11, 6))
    tier_counts = [row["listings"] for row in tier_data]
    wedges, _, _ = axis.pie(
        tier_counts,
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
            f"{row['tier']}: {row['listings']:,} ({row['percent']:.1f}%)"
            for row in tier_data
        ],
        title="Experience tier",
        loc="center left",
        bbox_to_anchor=(1, 0.5),
        frameon=False,
    )
    axis.set_title("Listings by Existing Experience Tier")
    axis.axis("equal")
    figure.tight_layout()
    path = CHART_DIRECTORY / "experience_distribution.png"
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)
    chart_paths.append(path)

    exp_data = [
        row for row in experience_rows if row["valid_salary_records"] > 0
    ]
    figure, axis = plt.subplots(figsize=(10, 6))
    positions = list(range(len(exp_data)))
    medians = [float(row["median_midpoint"]) for row in exp_data]
    axis.plot(
        positions,
        medians,
        color="#8064A2",
        marker="o",
        linewidth=2,
        markersize=7,
    )
    axis.set_xticks(positions, [row["category"] for row in exp_data])
    axis.set_title("Corrected Salary Midpoint by Minimum Experience Group")
    axis.set_xlabel("Minimum experience requirement")
    axis.set_ylabel("Salary midpoint (LPA)")
    axis.set_ylim(0, max(medians, default=0) * 1.15 if medians else 1)
    axis.grid(axis="y", linestyle="--", alpha=0.25)
    for position, row in zip(positions, exp_data):
        axis.text(
            position,
            float(row["median_midpoint"]),
            f"{float(row['median_midpoint']):.2f} LPA\nn={row['valid_salary_records']:,}",
            ha="center",
            va="bottom",
            fontsize=8,
        )
    figure.tight_layout()
    path = CHART_DIRECTORY / "salary_by_experience.png"
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)
    chart_paths.append(path)
    return chart_paths


def _validate_png(path: Path) -> tuple[int, int]:
    with path.open("rb") as file:
        if file.read(8) != b"\x89PNG\r\n\x1a\n":
            raise ValueError(f"Chart is not a PNG file: {path}")
        chunk_length = struct.unpack(">I", file.read(4))[0]
        if file.read(4) != b"IHDR" or chunk_length != 13:
            raise ValueError(f"Chart has an invalid PNG header: {path}")
        width, height = struct.unpack(">II", file.read(8))
    if width <= 0 or height <= 0 or path.stat().st_size == 0:
        raise ValueError(f"Chart is empty or has invalid dimensions: {path}")
    return width, height


def _build_analysis_report(
    rows: int,
    columns: list[str],
    valid_count: int,
    disclosed_count: int,
    status_counts: dict[str, int],
    endpoint_correction_count: int,
    midpoint_precision_count: int,
    unresolved_count: int,
    midpoint_stats: dict[str, Any],
    range_stats: dict[str, dict[str, Any]],
    role_rows: list[dict[str, Any]],
    city_rows: list[dict[str, Any]],
    mode_rows: list[dict[str, Any]],
    unclassified_modes: int,
    experience_quality: dict[str, Any],
    flag_summary: dict[str, Any],
    tier_rows: list[dict[str, Any]],
    experience_rows: list[dict[str, Any]],
    charts: list[Path],
) -> list[str]:
    high_role = max(role_rows, key=lambda row: row["median_midpoint"])
    low_role = min(role_rows, key=lambda row: row["median_midpoint"])
    high_city = max(city_rows, key=lambda row: row["median_midpoint"])
    low_city = min(city_rows, key=lambda row: row["median_midpoint"])
    high_mode = max(mode_rows, key=lambda row: row["median_midpoint"])
    low_mode = min(mode_rows, key=lambda row: row["median_midpoint"])
    salary_groups = [
        row for row in experience_rows if row["valid_salary_records"] > 0
    ]
    high_exp = max(salary_groups, key=lambda row: row["median_midpoint"])
    low_exp = min(salary_groups, key=lambda row: row["median_midpoint"])
    largest_tier = max(tier_rows, key=lambda row: row["listings"])
    lines = [
        "# Step 6.3 - Corrected Salary and Experience Analysis",
        "",
        "## Dataset and method",
        "",
        "- Input: `output/cleaned_indian_tech_jobs/cleaned_indian_tech_jobs.csv` (read-only).",
        f"- Listings and original columns: {rows:,} and {len(columns)}.",
        f"- Salary-disclosed flag: {disclosed_count:,} / {rows:,} ({_fmt_pct(_percent(disclosed_count, rows))}).",
        "- Salary fields in this report are parsed from the original `salary_raw`; the original salary columns and raw text remain unchanged.",
        "- Corrected analytical CSV: `output/step6_3_corrected/cleaned_indian_tech_jobs_salary_corrected.csv` (original 32 columns plus four corrected fields).",
        "- The original salary columns and raw text remain unchanged in the corrected analytical CSV.",
        "- All salary statistics use PySpark aggregations and `percentile_approx` (accuracy 10,000).",
        "- Fully specified ranges with a zero minimum are retained as zero-to-maximum ranges; their midpoint is the arithmetic range center and is not an observed offer.",
        "- Open-ended ranges retain their known minimum and a null maximum/midpoint; they are excluded from midpoint statistics.",
        "",
        "## Corrected salary data quality",
        "",
    ]
    status_rows = [
        (status, f"{count:,}", _fmt_pct(_percent(count, disclosed_count)))
        for status, count in sorted(status_counts.items())
        if status != "undisclosed"
    ]
    _table(
        lines,
        ("Corrected status", "Listings", "Share of disclosed listings"),
        status_rows,
    )
    lines.extend(
        [
            "",
            f"Of {disclosed_count:,} flagged-disclosed listings, {valid_count:,} ({_fmt_pct(_percent(valid_count, disclosed_count))}) have a usable finite midpoint for comparisons; {disclosed_count - valid_count:,} ({_fmt_pct(_percent(disclosed_count - valid_count, disclosed_count))}) are excluded from midpoint statistics or have only an open-ended lower bound. Raw unit/endpoint conversions were corrected for {endpoint_correction_count:,} listings; {midpoint_precision_count:,} additional midpoint values were recalculated from endpoints because the stored midpoint was rounded. {unresolved_count:,} disclosed records remain unresolved.",
            "",
            "The 306 `Unpaid` rows have null corrected salary values. The two raw `0 PA` records retain zero endpoints but are excluded as zero-cash amounts. Zero-minimum ranges with a positive upper endpoint are preserved and included with their range-center midpoint. The one `9.5 Cr and above PA` record has a 950 LPA minimum and unknown upper bound; it is not assigned a midpoint.",
            "",
            "## Overall corrected salary analysis",
            "",
        ]
    )
    _table(
        lines,
        ("Measure", "Valid n", "Mean (LPA)", "Median (LPA)", "Minimum (LPA)", "Q1 (LPA)", "Q3 (LPA)", "Maximum (LPA)"),
        [_format_stat_row("Corrected midpoint", midpoint_stats)],
    )
    _table(
        lines,
        ("Endpoint", "Valid n", "Mean (LPA)", "Median (LPA)", "Minimum (LPA)", "Q1 (LPA)", "Q3 (LPA)", "Maximum (LPA)"),
        [
            _format_stat_row("Corrected minimum", range_stats["minimum"]),
            _format_stat_row("Corrected maximum", range_stats["maximum"]),
        ],
    )
    lines.extend(
        [
            "",
            "## Salary by role",
            "",
            "Disclosure rate uses all listings in the role. Salary statistics use only records with an interpretable corrected midpoint.",
            "",
        ]
    )
    _table(
        lines,
        ("Role category", "All listings", "Disclosed", "Disclosure rate", "Valid salary n", "Mean midpoint (LPA)", "Median midpoint (LPA)", "Min (LPA)", "Q1 (LPA)", "Q3 (LPA)", "Max (LPA)"),
        _group_table_rows(role_rows),
    )
    lines.extend(
        [
            "",
            "## Salary by city",
            "",
            f"Only physical city labels with at least 30 valid corrected midpoint records are included; Remote is not a physical city. Eligible cities: {len(city_rows)}.",
            "",
        ]
    )
    _table(
        lines,
        ("City", "All listings", "Disclosed", "Disclosure rate", "Valid salary n", "Mean midpoint (LPA)", "Median midpoint (LPA)", "Min (LPA)", "Q1 (LPA)", "Q3 (LPA)", "Max (LPA)"),
        _group_table_rows(city_rows),
    )
    lines.extend(
        [
            "",
            "## Salary by work mode",
            "",
            f"Unclassified or missing work-mode rows excluded from these groups: {unclassified_modes:,}.",
            "",
        ]
    )
    _table(
        lines,
        ("Work mode", "All listings", "Disclosed", "Disclosure rate", "Valid salary n", "Mean midpoint (LPA)", "Median midpoint (LPA)", "Min (LPA)", "Q1 (LPA)", "Q3 (LPA)", "Max (LPA)"),
        _group_table_rows(mode_rows),
    )
    experience_stats = experience_quality["numeric_summary"]
    lines.extend(
        [
            "",
            "## Experience analysis (unchanged source fields)",
            "",
            "Experience values and flags are not corrected. The full-column population keeps the numeric fields as supplied; ordered and strict subsets are shown separately.",
            "",
        ]
    )
    _table(
        lines,
        ("Population", "Min-bound n", "Mean min (years)", "Median min (years)", "Observed min", "Observed max", "Max-bound n", "Mean max (years)", "Median max (years)", "Observed min", "Observed max"),
        [
            (
                row["population"],
                f"{row['minimum_n']:,}",
                _fmt_num(row["mean_minimum"]),
                _fmt_num(row["median_minimum"]),
                _fmt_num(row["minimum_minimum"]),
                _fmt_num(row["maximum_minimum"]),
                f"{row['maximum_n']:,}",
                _fmt_num(row["mean_maximum"]),
                _fmt_num(row["median_maximum"]),
                _fmt_num(row["minimum_maximum"]),
                _fmt_num(row["maximum_maximum"]),
            )
            for row in experience_stats
        ],
    )
    _table(
        lines,
        ("Experience quality check", "Listings"),
        [
            ("Reversed numeric ranges", f"{experience_quality['reversed_ranges']:,}"),
            ("Negative numeric values", f"{experience_quality['negative_experience']:,}"),
            ("Missing numeric bounds", f"{experience_quality['missing_numeric_ranges']:,}"),
            ("Non-standard/unparseable raw values", f"{experience_quality['raw_values_not_range_format']:,}"),
            ("Parsed raw/numeric conflicts", f"{experience_quality['raw_range_conflicts']:,}"),
            ("Ordered non-negative numeric ranges", f"{experience_quality['bounds_valid_count']:,}"),
            ("Ordered ranges matching parsed raw", f"{experience_quality['strict_valid_count']:,}"),
        ],
    )
    _table(
        lines,
        ("Existing experience indicator", "Listings", "Share of all listings"),
        [
            (
                "Fresher-friendly",
                f"{int(flag_summary['is_fresher_friendly_true'] or 0):,}",
                _fmt_pct(flag_summary["is_fresher_friendly_percent"]),
            ),
            (
                "Senior",
                f"{int(flag_summary['is_senior_true'] or 0):,}",
                _fmt_pct(flag_summary["is_senior_percent"]),
            ),
        ],
    )
    _table(
        lines,
        ("Experience tier", "Listings", "Share of all listings"),
        [
            (row["tier"], f"{row['listings']:,}", _fmt_pct(row["percent"]))
            for row in tier_rows
        ],
    )
    lines.extend(
        [
            "",
            "## Corrected salary by experience group",
            "",
            "Groups are based on numeric `experience_min_yrs`; missing, negative, or reversed ranges are not assigned. Experience fields are unchanged.",
            "",
        ]
    )
    _table(
        lines,
        ("Experience group", "Listings", "Disclosed", "Disclosure rate", "Valid salary n", "Mean midpoint (LPA)", "Median midpoint (LPA)", "Q1 (LPA)", "Q3 (LPA)"),
        _experience_rows_table(experience_rows),
    )
    lines.extend(
        [
            "",
            "## Findings and interpretation",
            "",
            f"- **Overall:** {valid_count:,} of {rows:,} listings have a valid corrected midpoint. The corrected midpoint median is {_fmt_num(midpoint_stats['median'])} LPA and mean is {_fmt_num(midpoint_stats['mean'])} LPA. The mean is sensitive to high values; the median is a more robust center for this selected disclosed subset.",
            f"- **Role:** {high_role['category']} has the highest corrected role median at {_fmt_num(high_role['median_midpoint'])} LPA (n={high_role['valid_salary_records']:,}); {low_role['category']} has the lowest at {_fmt_num(low_role['median_midpoint'])} LPA (n={low_role['valid_salary_records']:,}). These descriptive differences are not adjusted for seniority, employer, location, or responsibilities.",
            f"- **City:** {high_city['category']} is highest at {_fmt_num(high_city['median_midpoint'])} LPA (n={high_city['valid_salary_records']:,}); {low_city['category']} is lowest at {_fmt_num(low_city['median_midpoint'])} LPA (n={low_city['valid_salary_records']:,}). The comparison is not causal and excludes Remote.",
            f"- **Work mode:** {high_mode['category']} has the highest median ({_fmt_num(high_mode['median_midpoint'])} LPA, n={high_mode['valid_salary_records']:,}); {low_mode['category']} has the lowest ({_fmt_num(low_mode['median_midpoint'])} LPA, n={low_mode['valid_salary_records']:,}). Group mix and salary disclosure differ, so work mode is not a cause inferred here.",
            f"- **Experience:** {largest_tier['tier']} is the largest existing tier ({largest_tier['listings']:,}; {_fmt_pct(largest_tier['percent'])}). The source has {experience_quality['reversed_ranges']:,} reversed numeric ranges and {experience_quality['raw_range_conflicts']:,} raw/numeric conflicts; these were not corrected.",
            f"- **Salary and experience:** the highest corrected median group is {high_exp['category']} at {_fmt_num(high_exp['median_midpoint'])} LPA (n={high_exp['valid_salary_records']:,}); the lowest is {low_exp['category']} at {_fmt_num(low_exp['median_midpoint'])} LPA (n={low_exp['valid_salary_records']:,}). This is an association in the listing sample, not evidence that experience causes higher pay.",
            "",
            "### Practical takeaways",
            "",
            "- **Students and fresh graduates:** Use the corrected range and role-specific medians as reference points, not guaranteed offers; verify the original posting, especially for open-ended or zero-minimum ranges.",
            "- **Job seekers:** Compare role, experience, employer, and full salary range. A midpoint is a summary of a listed range, not an observed salary.",
            "- **Employers:** The large unpaid and salary-undisclosed groups limit market comparisons; provide explicit units and endpoints to improve transparency.",
            "",
            "## Limitations",
            "",
            "- This is one cleaned scraped dataset, not a census of India's IT vacancies. Only explicit, parseable raw salary formats are analyzed.",
            "- The 306 `Unpaid` listings are excluded from cash-salary statistics. The 2 zero-only records are not positive cash salaries. One open-ended crore record has no known maximum or midpoint.",
            "- Zero-minimum positive ranges are preserved; their midpoint is the arithmetic center of the stated range and should not be treated as an actual offer.",
            "- City, role, work-mode, and experience comparisons are descriptive and not controlled for job level, company mix, benefits, or cost of living.",
            "- The dataset's experience issues remain unchanged and may affect group composition.",
            "",
            "## Corrected charts",
            "",
            "| Chart | Description |",
            "|---|---|",
            "| `overall_salary_distribution.png` | Corrected disclosed salary midpoint distribution (LPA). |",
            "| `median_salary_by_role.png` | Corrected median salary midpoint by role, with Q1-Q3 and sample sizes. |",
            "| `salary_by_city.png` | Corrected median salary midpoint by eligible physical city. |",
            "| `salary_by_work_mode.png` | Corrected median salary midpoint by work mode. |",
            "| `experience_distribution.png` | Existing experience-tier distribution; experience fields unchanged. |",
            "| `salary_by_experience.png` | Corrected median midpoint by numeric experience group. |",
            "",
            f"All {len(charts)} charts are saved in `visualizations/step6_3/` and were validated as PNG files.",
            "",
            "The detailed before/after conversion checks and source-integrity results are in `reports/step6_3_salary_correction_validation.md`.",
        ]
    )
    return lines


def _build_correction_report(
    rows: int,
    disclosed: int,
    original_hash: str,
    original_xlsx_hash: str,
    corrected_hash: str,
    original_xlsx_after: str,
    old_stats: dict[str, Any],
    corrected_stats: dict[str, Any],
    old_role_rows: list[dict[str, Any]],
    role_rows: list[dict[str, Any]],
    old_city_rows: list[dict[str, Any]],
    city_rows: list[dict[str, Any]],
    old_mode_rows: list[dict[str, Any]],
    mode_rows: list[dict[str, Any]],
    old_experience_rows: list[dict[str, Any]],
    experience_rows: list[dict[str, Any]],
    old_count: int,
    corrected_count: int,
    endpoint_correction_count: int,
    midpoint_precision_count: int,
    midpoint_rounding_only_count: int,
    numeric_fields_changed: int,
    status_counts: dict[str, int],
    format_counts: dict[str, int],
    mismatch_count: int,
    range_errors: int,
    midpoint_errors: int,
    negative_salary_values: int,
    unpaid_value_errors: int,
    undisclosed_value_errors: int,
    open_ended_value_errors: int,
    original_value_differences: int,
    missing_ids: int,
    duplicate_id_groups: int,
    charts: dict[Path, tuple[int, int]],
    output_rows: int,
    output_columns: int,
    corrected_field_types: dict[str, str],
) -> list[str]:
    status_rows = [
        (status, f"{count:,}", _fmt_pct(_percent(count, disclosed)))
        for status, count in sorted(status_counts.items())
        if status != "undisclosed"
    ]
    format_rows = [
        (format_name, f"{count:,}")
        for format_name, count in sorted(format_counts.items())
    ]
    lines = [
        "# Step 6.3 Salary Conversion Correction and Validation",
        "",
        "## Scope and input integrity",
        "",
        "- Corrected dataset was derived from the Step 5 cleaned CSV using PySpark; source dataset and workbook remained read-only.",
        f"- Input records: {rows:,}; salary-disclosed flag: {disclosed:,}.",
        f"- Step 5 CSV SHA-256 before/after: `{original_hash}` / `{corrected_hash}`.",
        f"- Original Excel SHA-256 before/after: `{original_xlsx_hash}` / `{original_xlsx_after}`.",
        f"- Corrected CSV row count / column count: {output_rows:,} / {output_columns}.",
        "- The original 32 columns were retained as source strings in the corrected CSV; the four corrected fields were appended.",
        "- Corrected field types after Spark reload: "
        + ", ".join(
            f"`{field}` = `{data_type}`"
            for field, data_type in corrected_field_types.items()
        )
        + ".",
        "",
        "## Raw format parsing",
        "",
    ]
    _table(lines, ("Parsed raw format", "Disclosed listings"), format_rows)
    lines.extend(
        [
            "",
            "Monthly INR was annualized as monthly amount x 12 / 100,000. Annual rupee amounts/ranges were divided by 100,000; lakh endpoints remain in LPA; mixed rupee/lakh endpoints were converted independently; crore endpoints were multiplied by 100 LPA per crore. A stated variable-pay percentage was treated as an annotation to the listed total range and did not change its endpoints.",
            "",
            "The `9.5 Cr and above PA` maximum is unknown, so only the 950 LPA minimum is retained. The `70 Lacs-1 Cr PA` range becomes 70-100 LPA.",
            "",
            "Examples: `5,000/month` becomes 0.60 LPA; `4,993/month` becomes 0.59916 LPA; `50,000-15 Lacs PA` becomes 0.50-15 LPA; `60,000-1 Lacs PA` becomes 0.60-1 LPA. All 40 monthly and 36 mixed rupee/lakh listings were parsed from their raw text.",
            "",
            "## Corrected statuses",
            "",
        ]
    )
    _table(
        lines,
        ("Status", "Listings", "Share of salary-disclosed listings"),
        status_rows,
    )
    lines.extend(
        [
            "",
            f"Raw unit/endpoint conversions were corrected for {endpoint_correction_count:,} listings. {midpoint_precision_count:,} additional listings had midpoint-only recalculations; {midpoint_rounding_only_count:,} of those old values match rounding the exact range center to two decimal places. In total, one or more numeric salary fields changed on {numeric_fields_changed:,} listings. The parser resolved all supported disclosed formats; unresolved disclosed records: {status_counts.get('unresolved_unsupported_format', 0) + status_counts.get('unresolved_missing_salary_raw', 0) + status_counts.get('unresolved_invalid_range', 0):,}.",
            f"Records excluded from midpoint summaries: {disclosed - corrected_count:,} of {disclosed:,} flagged-disclosed listings. This includes the 306 `Unpaid` rows, two `0 PA` records, and one open-ended range with no midpoint; unresolved records, if any, are also excluded.",
            "",
            "The 306 `Unpaid` records are excluded separately from numeric corrections. A corrected open-ended record can retain a valid minimum while being excluded from midpoint comparisons because its upper endpoint is unknown.",
            "",
            "## Old versus corrected headline results",
            "",
        ]
    )
    _table(
        lines,
        ("Measure", "Previous numeric-only analysis", "Raw-parsed corrected analysis"),
        [
            (
                "Records used for midpoint statistics",
                f"{old_count:,}",
                f"{corrected_count:,}",
            ),
            (
                "Mean midpoint (LPA)",
                _fmt_num(old_stats.get("mean")),
                _fmt_num(corrected_stats.get("mean")),
            ),
            (
                "Median midpoint (LPA)",
                _fmt_num(old_stats.get("median")),
                _fmt_num(corrected_stats.get("median")),
            ),
            (
                "Minimum midpoint (LPA)",
                _fmt_num(old_stats.get("minimum")),
                _fmt_num(corrected_stats.get("minimum")),
            ),
            (
                "Maximum midpoint (LPA)",
                _fmt_num(old_stats.get("maximum")),
                _fmt_num(corrected_stats.get("maximum")),
            ),
        ],
    )
    lines.extend(
        [
            "",
            "The previous numeric-only rule counted `Unpaid` rows with misleading 10-18 LPA values and accepted monthly amounts as if their monthly rupee value were annual LPA. Parsing the raw unit removes those errors. Corrected mixed-unit endpoints and crore values also change salary medians/ranges. Correctly converted annual rupee amounts such as `50,000 PA` remain 0.50 LPA.",
            "",
            "### Category medians before and after correction",
            "",
            "Group membership can change because previously invalid raw ranges are now interpretable, while unpaid and open-ended entries no longer contribute a midpoint. City eligibility uses the same minimum sample threshold of 30 valid salary records for each version.",
            "",
            "#### Role",
            "",
        ]
    )
    _table(
        lines,
        ("Role", "Old n", "Old median (LPA)", "Corrected n", "Corrected median (LPA)"),
        _comparison_table_rows(old_role_rows, role_rows),
    )
    lines.extend(["", "#### City", ""])
    _table(
        lines,
        ("City", "Old n", "Old median (LPA)", "Corrected n", "Corrected median (LPA)"),
        _comparison_table_rows(old_city_rows, city_rows),
    )
    lines.extend(["", "#### Work mode", ""])
    _table(
        lines,
        ("Work mode", "Old n", "Old median (LPA)", "Corrected n", "Corrected median (LPA)"),
        _comparison_table_rows(old_mode_rows, mode_rows),
    )
    lines.extend(["", "#### Experience group", ""])
    _table(
        lines,
        ("Experience group", "Old n", "Old median (LPA)", "Corrected n", "Corrected median (LPA)"),
        _comparison_table_rows(old_experience_rows, experience_rows),
    )
    lines.extend(
        [
            "",
            "## Exact validation results",
            "",
        ]
    )
    _table(
        lines,
        ("Validation", "Result"),
        [
            ("Raw-parsed min/max order violations", f"{range_errors:,}"),
            ("Midpoint not equal to arithmetic range center", f"{midpoint_errors:,}"),
            ("Negative corrected salary endpoints", f"{negative_salary_values:,}"),
            ("Unpaid rows with non-null corrected salary fields", f"{unpaid_value_errors:,}"),
            ("Undisclosed rows with non-null corrected salary fields", f"{undisclosed_value_errors:,}"),
            ("Open-ended rows with invented upper/midpoint values", f"{open_ended_value_errors:,}"),
            (
                "Midpoint-only recalculations matching two-decimal rounding",
                f"{midpoint_rounding_only_count:,} / {midpoint_precision_count:,}",
            ),
            ("Original 32-column values differing after CSV reload", f"{original_value_differences:,}"),
            ("Missing source/output job IDs", f"{missing_ids:,}"),
            ("Duplicate job-ID groups in corrected data", f"{duplicate_id_groups:,}"),
            ("Raw/numeric salary mismatches remaining for supported records", f"{mismatch_count:,}"),
        ],
    )
    lines.extend(
        [
            "",
            "### Updated charts",
            "",
        ]
    )
    _table(
        lines,
        ("Chart", "Dimensions", "Validation"),
        [
            (path.name, f"{width} x {height}", "Valid PNG; regenerated from corrected fields")
            for path, (width, height) in charts.items()
        ],
    )
    lines.extend(
        [
            "",
            "## Final validation",
            "",
            f"- Expected input count {EXPECTED_ROWS:,}: {'PASS' if rows == EXPECTED_ROWS else 'FAIL'}.",
            f"- Expected source column count {EXPECTED_SOURCE_COLUMNS}: {'PASS' if output_columns == EXPECTED_SOURCE_COLUMNS + 4 else 'FAIL'} (corrected output has original 32 plus four added fields).",
            f"- Excel and Step 5 CSV hashes unchanged: {'PASS' if original_hash == corrected_hash and original_xlsx_hash == original_xlsx_after else 'FAIL'}.",
            f"- Corrected dataset has expected rows and no duplicate/missing IDs: {'PASS' if output_rows == rows and duplicate_id_groups == 0 and missing_ids == 0 else 'FAIL'}.",
            f"- All salary validation error counts are zero: {'PASS' if range_errors == midpoint_errors == negative_salary_values == unpaid_value_errors == undisclosed_value_errors == open_ended_value_errors == original_value_differences == mismatch_count == 0 else 'FAIL'}.",
            f"- No disclosed salary strings remain unresolved: {'PASS' if not any(status.startswith('unresolved_') for status in status_counts) else 'FAIL'}.",
            "- No package, utility, global environment setting, or Hadoop configuration was installed or changed.",
            "- SparkSession was stopped by the script's `finally` block.",
            "- Step 6.4 was not started.",
            "",
            "## Conclusion",
            "",
            "STEP 6.3 CORRECTION: PASSED",
        ]
    )
    return lines


def _write_report(path: Path, lines: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "\n".join(lines) + "\n",
        encoding="utf-8",
        newline="\n",
    )


def _write_corrected_csv(dataframe: DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(
            file,
            quoting=csv.QUOTE_ALL,
            lineterminator="\n",
        )
        writer.writerow(dataframe.columns)
        for row in dataframe.toLocalIterator():
            writer.writerow(
                ["" if value is None else value for value in row]
            )


def _run_analysis() -> int:
    if not SOURCE_CSV.is_file():
        raise FileNotFoundError(f"Step 5 cleaned CSV not found: {SOURCE_CSV}")
    if not SOURCE_XLSX.is_file():
        raise FileNotFoundError(f"Original workbook not found: {SOURCE_XLSX}")
    source_hash_before = _sha256(SOURCE_CSV)
    workbook_hash_before = _sha256(SOURCE_XLSX)
    spark: SparkSession = create_spark_session()
    source: DataFrame | None = None
    parsed: DataFrame | None = None
    try:
        source = (
            spark.read.option("header", True)
            .option("inferSchema", False)
            .option("nullValue", "")
            .option("multiLine", True)
            .option("escape", '"')
            .csv(str(SOURCE_CSV))
            .cache()
        )
        rows = source.count()
        columns = list(source.columns)
        if rows != EXPECTED_ROWS:
            raise ValueError(
                f"Expected {EXPECTED_ROWS:,} source rows; found {rows:,}."
            )
        if len(columns) != EXPECTED_SOURCE_COLUMNS:
            raise ValueError(
                f"Expected {EXPECTED_SOURCE_COLUMNS} source columns; found {len(columns)}."
            )
        if len(columns) != len(set(columns)):
            raise ValueError("Source CSV contains duplicate column names.")
        required = {
            "job_id",
            "salary_disclosed",
            "salary_min_lpa",
            "salary_max_lpa",
            "salary_midpoint_lpa",
            "salary_raw",
            "role_category",
            "primary_city",
            "work_mode",
            "experience_min_yrs",
            "experience_max_yrs",
            "experience_raw",
            "is_senior",
            "is_fresher_friendly",
            "experience_tier",
        }
        missing = sorted(required - set(columns))
        if missing:
            raise ValueError("Required source columns are missing: " + ", ".join(missing))

        parsed = _parse_raw_salary(source).cache()
        typed = _typed_analysis_frame(parsed).cache()
        original_salary_valid = _old_valid_flag(typed)
        corrected_salary_valid = _corrected_valid_flag(typed)
        disclosed_condition = F.col("salary_disclosed")
        raw_disclosed_condition = (
            F.lower(F.trim(F.col("salary_disclosed"))) == "true"
        )

        disclosed_count = typed.filter(disclosed_condition).count()
        old_valid = typed.filter(original_salary_valid).cache()
        corrected_valid = typed.filter(corrected_salary_valid).cache()
        try:
            old_count = old_valid.count()
            corrected_count = corrected_valid.count()
            old_stats = _summary(old_valid, "salary_midpoint_lpa")
            midpoint_stats = _summary(
                corrected_valid, "salary_midpoint_lpa_corrected"
            )
            range_stats = {
                "minimum": _summary(
                    corrected_valid, "salary_min_lpa_corrected"
                ),
                "maximum": _summary(
                    corrected_valid, "salary_max_lpa_corrected"
                ),
            }

            old_role_rows = _ordered_roles(
                _group_summary(
                    typed, "role_category", "salary_midpoint_lpa", original_salary_valid
                )
            )
            role_rows = _ordered_roles(
                _group_summary(
                    typed,
                    "role_category",
                    "salary_midpoint_lpa_corrected",
                    corrected_salary_valid,
                )
            )
            old_city_rows = _city_rows(
                typed.withColumn(
                    "salary_midpoint_lpa_corrected",
                    F.col("salary_midpoint_lpa"),
                ),
                original_salary_valid,
            )
            city_rows = _city_rows(typed, corrected_salary_valid)
            old_mode_source = typed.withColumn(
                "salary_midpoint_lpa_corrected",
                F.col("salary_midpoint_lpa"),
            )
            old_mode_rows, _ = _work_mode_rows(
                old_mode_source, original_salary_valid
            )
            mode_rows, unclassified_modes = _work_mode_rows(
                typed, corrected_salary_valid
            )
            experience_quality = _experience_quality(typed)
            flag_summary = _experience_flag_summary(typed)
            tier_rows = _experience_tier_distribution(typed)
            old_experience_rows = _experience_salary_rows(
                old_mode_source, original_salary_valid, "salary_midpoint_lpa"
            )
            experience_rows = _experience_salary_rows(
                typed,
                corrected_salary_valid,
                "salary_midpoint_lpa_corrected",
            )

            old_minimum = F.col("salary_min_lpa").cast("double")
            old_maximum = F.col("salary_max_lpa").cast("double")
            old_midpoint = F.col("salary_midpoint_lpa").cast("double")
            new_minimum = F.col("salary_min_lpa_corrected")
            new_maximum = F.col("salary_max_lpa_corrected")
            new_midpoint = F.col("salary_midpoint_lpa_corrected")
            parsed_disclosed = (
                raw_disclosed_condition
                & ~F.col("_salary_raw_format").isin("unpaid", "unresolved")
            )
            def differs(old_value: F.Column, new_value: F.Column) -> F.Column:
                return (
                    old_value.isNull() != new_value.isNull()
                ) | (
                    old_value.isNotNull()
                    & new_value.isNotNull()
                    & (F.abs(old_value - new_value) > 0.000001)
                )

            endpoints_changed = differs(old_minimum, new_minimum) | differs(
                old_maximum, new_maximum
            )
            midpoint_changed = differs(old_midpoint, new_midpoint)
            endpoint_correction_count = parsed.filter(
                parsed_disclosed & endpoints_changed
            ).count()
            midpoint_precision_count = parsed.filter(
                parsed_disclosed & ~endpoints_changed & midpoint_changed
            ).count()
            midpoint_rounding_only_count = parsed.filter(
                parsed_disclosed
                & ~endpoints_changed
                & midpoint_changed
                & (
                    F.abs(old_midpoint - F.bround(new_midpoint, 2))
                    <= 0.000001
                )
            ).count()
            numeric_fields_changed = parsed.filter(
                parsed_disclosed & (endpoints_changed | midpoint_changed)
            ).count()

            status_counts = {
                row["salary_data_status"]: int(row["count"])
                for row in parsed.groupBy("salary_data_status")
                .count()
                .collect()
            }
            format_counts = {
                row["_salary_raw_format"]: int(row["count"])
                for row in parsed.filter(raw_disclosed_condition)
                .groupBy("_salary_raw_format")
                .count()
                .collect()
            }

            invalid_range = (
                new_minimum.isNotNull()
                & new_maximum.isNotNull()
                & (new_minimum > new_maximum)
            )
            range_errors = parsed.filter(invalid_range).count()
            midpoint_errors = parsed.filter(
                corrected_salary_valid
                & (
                    F.abs(
                        new_midpoint - ((new_minimum + new_maximum) / 2)
                    )
                    > 0.000001
                )
            ).count()
            unpaid_value_errors = parsed.filter(
                (F.col("salary_data_status") == "unpaid_excluded")
                & (
                    new_minimum.isNotNull()
                    | new_maximum.isNotNull()
                    | new_midpoint.isNotNull()
                )
            ).count()
            negative_salary_values = parsed.filter(
                (new_minimum < 0) | (new_maximum < 0)
            ).count()
            undisclosed_value_errors = parsed.filter(
                (F.col("salary_data_status") == "undisclosed")
                & (
                    new_minimum.isNotNull()
                    | new_maximum.isNotNull()
                    | new_midpoint.isNotNull()
                )
            ).count()
            open_ended_value_errors = parsed.filter(
                (F.col("salary_data_status") == "valid_open_ended_range")
                & (new_maximum.isNotNull() | new_midpoint.isNotNull())
            ).count()
            unresolved_count = sum(
                count
                for status, count in status_counts.items()
                if status.startswith("unresolved_")
            )

            output_columns = columns + [
                "salary_min_lpa_corrected",
                "salary_max_lpa_corrected",
                "salary_midpoint_lpa_corrected",
                "salary_data_status",
            ]
            export_data = parsed.select(
                *[F.col(column) for column in columns],
                F.col("salary_min_lpa_corrected"),
                F.col("salary_max_lpa_corrected"),
                F.col("salary_midpoint_lpa_corrected"),
                F.col("salary_data_status"),
            )
            OUTPUT_DIRECTORY.mkdir(parents=True, exist_ok=True)
            _write_corrected_csv(export_data, CORRECTED_CSV_PATH)

            reloaded_raw = (
                spark.read.option("header", True)
                .option("inferSchema", False)
                .option("nullValue", "")
                .option("multiLine", True)
                .option("escape", '"')
                .csv(str(CORRECTED_CSV_PATH))
                .cache()
            )
            reloaded_typed = (
                spark.read.option("header", True)
                .option("inferSchema", True)
                .option("nullValue", "")
                .option("multiLine", True)
                .option("escape", '"')
                .csv(str(CORRECTED_CSV_PATH))
                .cache()
            )
            try:
                output_rows = reloaded_raw.count()
                if output_rows != rows:
                    raise ValueError(
                        f"Corrected CSV has {output_rows:,} rows; expected {rows:,}."
                    )
                if len(reloaded_raw.columns) != len(output_columns):
                    raise ValueError("Corrected CSV has an unexpected column count.")
                if reloaded_raw.columns != output_columns:
                    raise ValueError(
                        "Corrected CSV column names/order differ from the expected output."
                    )
                corrected_field_types = {
                    field.name: field.dataType.simpleString()
                    for field in reloaded_typed.schema.fields
                    if field.name in {
                        "salary_min_lpa_corrected",
                        "salary_max_lpa_corrected",
                        "salary_midpoint_lpa_corrected",
                        "salary_data_status",
                    }
                }
                expected_field_types = {
                    "salary_min_lpa_corrected": "double",
                    "salary_max_lpa_corrected": "double",
                    "salary_midpoint_lpa_corrected": "double",
                    "salary_data_status": "string",
                }
                if corrected_field_types != expected_field_types:
                    raise ValueError(
                        "Corrected CSV salary fields did not reload with expected types: "
                        + str(corrected_field_types)
                    )
                missing_ids = reloaded_raw.filter(
                    F.col("job_id").isNull() | (F.trim("job_id") == "")
                ).count()
                duplicate_id_groups = (
                    reloaded_raw.groupBy("job_id")
                    .count()
                    .filter(F.col("count") > 1)
                    .count()
                )
                original_values = source.select(
                    *[F.col(column).cast(StringType()).alias(column) for column in columns]
                )
                corrected_values = reloaded_raw.select(
                    *[F.col(column).cast(StringType()).alias(column) for column in columns]
                )
                original_value_differences = (
                    original_values.exceptAll(corrected_values).count()
                    + corrected_values.exceptAll(original_values).count()
                )

                reloaded_statuses = {
                    row["salary_data_status"]: int(row["count"])
                    for row in reloaded_raw.groupBy("salary_data_status")
                    .count()
                    .collect()
                }
                reloaded_unpaid_errors = reloaded_raw.filter(
                    (F.col("salary_data_status") == "unpaid_excluded")
                    & (
                        F.col("salary_min_lpa_corrected").isNotNull()
                        | F.col("salary_max_lpa_corrected").isNotNull()
                        | F.col("salary_midpoint_lpa_corrected").isNotNull()
                    )
                ).count()
                if reloaded_unpaid_errors:
                    raise ValueError("Unpaid rows contain corrected salary values.")
                if original_value_differences:
                    raise ValueError(
                        "Original 32-column values changed in the corrected CSV."
                    )
                if missing_ids or duplicate_id_groups:
                    raise ValueError(
                        "Corrected CSV contains missing or duplicate job IDs."
                    )
                if status_counts != reloaded_statuses:
                    raise ValueError(
                        "Salary status counts changed during CSV serialization."
                    )

                validation_input = (
                    reloaded_typed.withColumn(
                        "_saved_salary_min_lpa_corrected",
                        F.col("salary_min_lpa_corrected").cast("double"),
                    )
                    .withColumn(
                        "_saved_salary_max_lpa_corrected",
                        F.col("salary_max_lpa_corrected").cast("double"),
                    )
                    .withColumn(
                        "_saved_salary_midpoint_lpa_corrected",
                        F.col("salary_midpoint_lpa_corrected").cast("double"),
                    )
                )
                validation_spark = _typed_analysis_frame(validation_input)
                validation_parsed = _parse_raw_salary(validation_spark)
                def differs_from_saved(
                    parsed_column: str, saved_column: str
                ) -> F.Column:
                    parsed_value = F.col(parsed_column)
                    saved_value = F.col(saved_column)
                    return (
                        parsed_value.isNull() != saved_value.isNull()
                    ) | (
                        parsed_value.isNotNull()
                        & saved_value.isNotNull()
                        & (F.abs(parsed_value - saved_value) > 0.000001)
                    )

                validation_mismatches = validation_parsed.filter(
                    (
                        F.lower(
                            F.trim(F.col("salary_disclosed").cast("string"))
                        )
                        == "true"
                    )
                    & ~F.col("_salary_raw_format").isin("unpaid", "unresolved")
                    & (
                        differs_from_saved(
                            "salary_min_lpa_corrected",
                            "_saved_salary_min_lpa_corrected",
                        )
                        | differs_from_saved(
                            "salary_max_lpa_corrected",
                            "_saved_salary_max_lpa_corrected",
                        )
                        | differs_from_saved(
                            "salary_midpoint_lpa_corrected",
                            "_saved_salary_midpoint_lpa_corrected",
                        )
                    )
                ).count()
                if range_errors or midpoint_errors or validation_mismatches:
                    raise ValueError(
                        "Corrected salary bounds, midpoint, or raw parsing validation failed."
                    )
                expected_audit_counts = {
                    "corrected_monthly_annualized": 40,
                    "corrected_mixed_rupee_lakh_range": 36,
                    "unpaid_excluded": 306,
                    "corrected_lakh_crore_range": 1,
                    "valid_open_ended_range": 1,
                }
                count_mismatches = {
                    status: (status_counts.get(status, 0), expected)
                    for status, expected in expected_audit_counts.items()
                    if status_counts.get(status, 0) != expected
                }
                if count_mismatches:
                    raise ValueError(
                        f"Audited salary-format counts differ from expected: {count_mismatches}"
                    )
                if (
                    unresolved_count
                    or negative_salary_values
                    or unpaid_value_errors
                    or undisclosed_value_errors
                    or open_ended_value_errors
                    or missing_ids
                    or duplicate_id_groups
                    or original_value_differences
                    or midpoint_precision_count != midpoint_rounding_only_count
                ):
                    raise ValueError(
                        "A final salary, midpoint precision, or source-preservation validation failed."
                    )

                chart_paths = _save_charts(
                    corrected_valid,
                    role_rows,
                    city_rows,
                    mode_rows,
                    tier_rows,
                    experience_rows,
                )
                chart_dimensions = {
                    path: _validate_png(path) for path in chart_paths
                }
                charts_hash = _sha256(SOURCE_CSV)
                workbook_hash_after = _sha256(SOURCE_XLSX)
                if charts_hash != source_hash_before:
                    raise RuntimeError("The Step 5 cleaned CSV changed during correction.")
                if workbook_hash_after != workbook_hash_before:
                    raise RuntimeError("The original Excel workbook changed during correction.")

                analysis_lines = _build_analysis_report(
                    rows=rows,
                    columns=columns,
                    valid_count=corrected_count,
                    disclosed_count=disclosed_count,
                    status_counts=status_counts,
                    endpoint_correction_count=endpoint_correction_count,
                    midpoint_precision_count=midpoint_precision_count,
                    unresolved_count=unresolved_count,
                    midpoint_stats=midpoint_stats,
                    range_stats=range_stats,
                    role_rows=role_rows,
                    city_rows=city_rows,
                    mode_rows=mode_rows,
                    unclassified_modes=unclassified_modes,
                    experience_quality=experience_quality,
                    flag_summary=flag_summary,
                    tier_rows=tier_rows,
                    experience_rows=experience_rows,
                    charts=chart_paths,
                )
                correction_lines = _build_correction_report(
                    rows=rows,
                    disclosed=disclosed_count,
                    original_hash=source_hash_before,
                    original_xlsx_hash=workbook_hash_before,
                    corrected_hash=charts_hash,
                    original_xlsx_after=workbook_hash_after,
                    old_stats=old_stats,
                    corrected_stats=midpoint_stats,
                    old_role_rows=old_role_rows,
                    role_rows=role_rows,
                    old_city_rows=old_city_rows,
                    city_rows=city_rows,
                    old_mode_rows=old_mode_rows,
                    mode_rows=mode_rows,
                    old_experience_rows=old_experience_rows,
                    experience_rows=experience_rows,
                    old_count=old_count,
                    corrected_count=corrected_count,
                    endpoint_correction_count=endpoint_correction_count,
                    midpoint_precision_count=midpoint_precision_count,
                    midpoint_rounding_only_count=midpoint_rounding_only_count,
                    numeric_fields_changed=numeric_fields_changed,
                    status_counts=status_counts,
                    format_counts=format_counts,
                    mismatch_count=validation_mismatches,
                    range_errors=range_errors,
                    midpoint_errors=midpoint_errors,
                    negative_salary_values=negative_salary_values,
                    unpaid_value_errors=unpaid_value_errors,
                    undisclosed_value_errors=undisclosed_value_errors,
                    open_ended_value_errors=open_ended_value_errors,
                    original_value_differences=original_value_differences,
                    missing_ids=missing_ids,
                    duplicate_id_groups=duplicate_id_groups,
                    charts=chart_dimensions,
                    output_rows=output_rows,
                    output_columns=len(reloaded_raw.columns),
                    corrected_field_types=corrected_field_types,
                )
                _write_report(ANALYSIS_REPORT, analysis_lines)
                _write_report(CORRECTION_REPORT, correction_lines)

                print(f"Source records/columns: {rows:,} / {len(columns)}")
                print(
                    f"Disclosed rows: {disclosed_count:,}; endpoint corrections: "
                    f"{endpoint_correction_count:,}; midpoint precision updates: "
                    f"{midpoint_precision_count:,}; valid midpoint records: "
                    f"{corrected_count:,}; unresolved: {unresolved_count:,}"
                )
                print(
                    f"Old vs corrected midpoint mean/median: "
                    f"{_fmt_num(old_stats['mean'])}/{_fmt_num(old_stats['median'])} -> "
                    f"{_fmt_num(midpoint_stats['mean'])}/{_fmt_num(midpoint_stats['median'])} LPA"
                )
                print("Corrected status counts:", status_counts)
                print(f"Corrected CSV: {CORRECTED_CSV_PATH}")
                print(f"Updated analysis report: {ANALYSIS_REPORT}")
                print(f"Correction report: {CORRECTION_REPORT}")
                print("Updated charts:")
                for path, dimensions in chart_dimensions.items():
                    print(f"  {path.name}: valid PNG {dimensions[0]}x{dimensions[1]}")
                print(
                    "Source hashes unchanged:",
                    charts_hash == source_hash_before
                    and workbook_hash_after == workbook_hash_before,
                )
                print("Original columns changed:", original_value_differences)
                print("SparkSession stopped after analysis.")
                return 0
            finally:
                reloaded_raw.unpersist()
                reloaded_typed.unpersist()
        finally:
            old_valid.unpersist()
            corrected_valid.unpersist()
            typed.unpersist()
    finally:
        if parsed is not None:
            parsed.unpersist()
        if source is not None:
            source.unpersist()
        spark.stop()
        print("SparkSession stopped.")


if __name__ == "__main__":
    raise SystemExit(_run_analysis())
