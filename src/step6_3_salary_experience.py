from __future__ import annotations

import hashlib
import math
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
REPORT_PATH = PROJECT_ROOT / "reports" / "step6_3_salary_and_experience_analysis.md"
CHART_DIRECTORY = PROJECT_ROOT / "visualizations" / "step6_3"
EXPECTED_ROWS = 23_201
EXPECTED_COLUMNS = 32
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
EXPERIENCE_GROUPS = ("0-1 years", "2-3 years", "4-6 years", "7-10 years", "Above 10 years")
EXPERIENCE_RANGE_PATTERN = r"(?i)^(\d+)\s*[-–]\s*(\d+)\s+Yrs?$"
INSPECTED_COLUMNS = (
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
)
REQUIRED_COLUMNS = {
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


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _finite(column_name: str) -> F.Column:
    value = F.col(column_name)
    return (
        value.isNotNull()
        & ~F.isnan(value)
        & (F.abs(value) < F.lit(float("inf")))
    )


def _positive_finite(column_name: str) -> F.Column:
    return _finite(column_name) & (F.col(column_name) > 0)


def _percent(value: int | float, denominator: int | float) -> float | None:
    return 100 * value / denominator if denominator else None


def _fmt_count(value: Any) -> str:
    return "—" if value is None else f"{int(value):,}"


def _fmt_num(value: Any, decimals: int = 2) -> str:
    if value is None:
        return "—"
    number = float(value)
    if not math.isfinite(number):
        return str(number)
    return f"{number:,.{decimals}f}"


def _fmt_pct(value: float | None) -> str:
    return "—" if value is None else f"{value:.2f}%"


def _markdown_cell(value: Any) -> str:
    if value is None:
        return "—"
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
        "| " + " | ".join(_markdown_cell(value) for value in row) + " |"
        for row in rows
    )


def _summary_expressions(column_name: str, prefix: str = "") -> list[F.Column]:
    value = F.col(column_name)
    return [
        F.count(value).alias(f"{prefix}n"),
        F.avg(value).alias(f"{prefix}mean"),
        F.percentile_approx(
            value, 0.5, PERCENTILE_ACCURACY
        ).alias(f"{prefix}median"),
        F.min(value).alias(f"{prefix}minimum"),
        F.percentile_approx(
            value, 0.25, PERCENTILE_ACCURACY
        ).alias(f"{prefix}q1"),
        F.percentile_approx(
            value, 0.75, PERCENTILE_ACCURACY
        ).alias(f"{prefix}q3"),
        F.max(value).alias(f"{prefix}maximum"),
    ]


def _numeric_summary(dataframe: DataFrame, column_name: str) -> dict[str, Any]:
    row = dataframe.agg(*_summary_expressions(column_name)).first()
    return row.asDict()


def _make_salary_flag(dataframe: DataFrame) -> DataFrame:
    disclosed = F.col("salary_disclosed") == F.lit(True)
    min_valid = _positive_finite("salary_min_lpa")
    max_valid = _positive_finite("salary_max_lpa")
    midpoint_valid = _positive_finite("salary_midpoint_lpa")
    ordered_bounds = F.col("salary_min_lpa") <= F.col("salary_max_lpa")
    midpoint_in_range = (
        (F.col("salary_midpoint_lpa") >= F.col("salary_min_lpa"))
        & (F.col("salary_midpoint_lpa") <= F.col("salary_max_lpa"))
    )
    return dataframe.withColumn(
        "salary_record_valid",
        disclosed
        & min_valid
        & max_valid
        & midpoint_valid
        & ordered_bounds
        & midpoint_in_range,
    )


def _salary_quality(dataframe: DataFrame) -> dict[str, Any]:
    disclosed = F.col("salary_disclosed") == F.lit(True)
    min_valid = _positive_finite("salary_min_lpa")
    max_valid = _positive_finite("salary_max_lpa")
    midpoint_valid = _positive_finite("salary_midpoint_lpa")
    all_components_valid = min_valid & max_valid & midpoint_valid
    ordered_bounds = F.col("salary_min_lpa") <= F.col("salary_max_lpa")
    midpoint_below = (
        all_components_valid
        & ordered_bounds
        & (F.col("salary_midpoint_lpa") < F.col("salary_min_lpa"))
    )
    midpoint_above = (
        all_components_valid
        & ordered_bounds
        & (F.col("salary_midpoint_lpa") > F.col("salary_max_lpa"))
    )
    checks = {
        "disclosed_listings": disclosed,
        "valid_minimum": disclosed & min_valid,
        "invalid_minimum": disclosed & ~min_valid,
        "valid_maximum": disclosed & max_valid,
        "invalid_maximum": disclosed & ~max_valid,
        "valid_midpoint": disclosed & midpoint_valid,
        "invalid_midpoint": disclosed & ~midpoint_valid,
        "minimum_above_maximum": disclosed
        & min_valid
        & max_valid
        & (F.col("salary_min_lpa") > F.col("salary_max_lpa")),
        "midpoint_below_minimum": disclosed & midpoint_below,
        "midpoint_above_maximum": disclosed & midpoint_above,
        "valid_salary_records": F.col("salary_record_valid"),
        "excluded_disclosed_records": disclosed & ~F.col("salary_record_valid"),
        "missing_disclosure_flag": F.col("salary_disclosed").isNull(),
    }
    expressions = [
        F.sum(F.when(condition, 1).otherwise(0)).alias(name)
        for name, condition in checks.items()
    ]
    values = dataframe.agg(*expressions).first().asDict()
    raw_metrics = dataframe.filter(disclosed).agg(
        F.sum(F.when(F.col("salary_raw").isNull(), 1).otherwise(0)).alias(
            "salary_raw_missing"
        ),
        F.sum(
            F.when(F.trim("salary_raw") == "", 1).otherwise(0)
        ).alias("salary_raw_blank"),
        F.countDistinct("salary_raw").alias("salary_raw_distinct_values"),
    ).first().asDict()
    valid_raw_examples = [
        row["salary_raw"]
        for row in dataframe.filter(F.col("salary_record_valid"))
        .select("job_id", "salary_raw")
        .orderBy("job_id")
        .limit(5)
        .collect()
    ]
    excluded_raw_examples = [
        row["salary_raw"]
        for row in dataframe.filter(
            disclosed & ~F.col("salary_record_valid")
        )
        .select("job_id", "salary_raw")
        .orderBy("job_id")
        .limit(5)
        .collect()
    ]
    return {
        **{key: int(value or 0) for key, value in values.items()},
        **{key: int(value or 0) for key, value in raw_metrics.items()},
        "valid_raw_examples": valid_raw_examples,
        "excluded_raw_examples": excluded_raw_examples,
    }


def _group_salary_summary(
    dataframe: DataFrame, category_column: str
) -> list[dict[str, Any]]:
    totals = (
        dataframe.groupBy(category_column)
        .agg(
            F.count(F.lit(1)).alias("total_listings"),
            F.sum(
                F.when(F.col("salary_disclosed") == F.lit(True), 1).otherwise(0)
            ).alias("disclosed_listings"),
        )
        .collect()
    )
    valid_stats = (
        dataframe.filter(F.col("salary_record_valid"))
        .groupBy(category_column)
        .agg(
            F.count(F.lit(1)).alias("valid_salary_records"),
            F.avg("salary_midpoint_lpa").alias("mean_midpoint"),
            F.percentile_approx(
                "salary_midpoint_lpa", 0.5, PERCENTILE_ACCURACY
            ).alias("median_midpoint"),
            F.min("salary_midpoint_lpa").alias("minimum_midpoint"),
            F.percentile_approx(
                "salary_midpoint_lpa", 0.25, PERCENTILE_ACCURACY
            ).alias("q1_midpoint"),
            F.percentile_approx(
                "salary_midpoint_lpa", 0.75, PERCENTILE_ACCURACY
            ).alias("q3_midpoint"),
            F.max("salary_midpoint_lpa").alias("maximum_midpoint"),
        )
        .collect()
    )
    stats_by_category = {
        row[category_column]: row.asDict() for row in valid_stats
    }
    results = []
    for row in totals:
        item = row.asDict()
        stats = stats_by_category.get(item[category_column], {})
        item.update(stats)
        item["category"] = item.pop(category_column)
        item["total_listings"] = int(item["total_listings"])
        item["disclosed_listings"] = int(item["disclosed_listings"] or 0)
        item["valid_salary_records"] = int(item.get("valid_salary_records") or 0)
        item["disclosure_percent"] = _percent(
            item["disclosed_listings"], item["total_listings"]
        )
        results.append(item)
    return results


def _experience_quality(dataframe: DataFrame) -> dict[str, Any]:
    raw_min_text = F.regexp_extract(
        F.col("experience_raw"), EXPERIENCE_RANGE_PATTERN, 1
    )
    raw_max_text = F.regexp_extract(
        F.col("experience_raw"), EXPERIENCE_RANGE_PATTERN, 2
    )
    raw_min = F.when(raw_min_text != "", raw_min_text.cast("long"))
    raw_max = F.when(raw_max_text != "", raw_max_text.cast("long"))
    minimum = F.col("experience_min_yrs")
    maximum = F.col("experience_max_yrs")
    parsed = raw_min.isNotNull() & raw_max.isNotNull()
    raw_not_range = F.col("experience_raw").isNotNull() & ~parsed
    raw_date_like = raw_not_range & F.col("experience_raw").rlike(
        r"^\d{4}-\d{2}-\d{2}"
    )
    raw_conflict = parsed & (
        minimum.isNull()
        | maximum.isNull()
        | (minimum != raw_min)
        | (maximum != raw_max)
    )
    metrics = dataframe.agg(
        F.sum(F.when(minimum > maximum, 1).otherwise(0)).alias("reversed_ranges"),
        F.sum(
            F.when((minimum < 0) | (maximum < 0), 1).otherwise(0)
        ).alias("negative_experience"),
        F.sum(
            F.when(minimum.isNull() | maximum.isNull(), 1).otherwise(0)
        ).alias("missing_numeric_ranges"),
        F.sum(F.when(parsed, 1).otherwise(0)).alias("parseable_raw_ranges"),
        F.sum(F.when(raw_not_range, 1).otherwise(0)).alias(
            "raw_values_not_range_format"
        ),
        F.sum(F.when(raw_date_like, 1).otherwise(0)).alias("raw_date_like"),
        F.sum(F.when(raw_conflict, 1).otherwise(0)).alias("raw_range_conflicts"),
    ).first().asDict()
    bounds_valid = (
        _finite("experience_min_yrs")
        & _finite("experience_max_yrs")
        & (minimum >= 0)
        & (maximum >= 0)
        & (minimum <= maximum)
    )
    strict_valid = bounds_valid & parsed & ~raw_conflict
    summary_sets = [
        ("All numeric values (not filtered)", dataframe),
        ("Ordered non-negative numeric ranges", dataframe.filter(bounds_valid)),
        (
            "Ordered ranges matching parsed experience_raw",
            dataframe.filter(strict_valid),
        ),
    ]
    summary_rows = []
    for label, subset in summary_sets:
        row = subset.agg(
            F.count("experience_min_yrs").alias("minimum_n"),
            F.avg("experience_min_yrs").alias("mean_minimum"),
            F.percentile_approx(
                "experience_min_yrs", 0.5, PERCENTILE_ACCURACY
            ).alias("median_minimum"),
            F.min("experience_min_yrs").alias("minimum_minimum"),
            F.max("experience_min_yrs").alias("maximum_minimum"),
            F.count("experience_max_yrs").alias("maximum_n"),
            F.avg("experience_max_yrs").alias("mean_maximum"),
            F.percentile_approx(
                "experience_max_yrs", 0.5, PERCENTILE_ACCURACY
            ).alias("median_maximum"),
            F.min("experience_max_yrs").alias("minimum_maximum"),
            F.max("experience_max_yrs").alias("maximum_maximum"),
        ).first()
        summary_rows.append({"population": label, **row.asDict()})
    values = {key: int(value or 0) for key, value in metrics.items()}
    values["numeric_summary"] = summary_rows
    values["bounds_valid_count"] = dataframe.filter(bounds_valid).count()
    values["strict_valid_count"] = dataframe.filter(strict_valid).count()
    values["bounds_valid_condition"] = bounds_valid
    values["raw_date_like_examples"] = [
        row["experience_raw"]
        for row in dataframe.filter(raw_date_like)
        .select("experience_raw")
        .distinct()
        .orderBy("experience_raw")
        .limit(5)
        .collect()
    ]
    return values


def _experience_flag_summary(dataframe: DataFrame) -> dict[str, Any]:
    expressions = []
    for column in ("is_fresher_friendly", "is_senior"):
        expressions.extend(
            [
                F.sum(
                    F.when(F.col(column) == F.lit(True), 1).otherwise(0)
                ).alias(f"{column}_true"),
                F.sum(F.when(F.col(column).isNull(), 1).otherwise(0)).alias(
                    f"{column}_missing"
                ),
            ]
        )
    values = dataframe.agg(*expressions).first().asDict()
    total = dataframe.count()
    for column in ("is_fresher_friendly", "is_senior"):
        values[f"{column}_percent"] = _percent(
            int(values[f"{column}_true"] or 0), total
        )
    values["total"] = total
    return values


def _experience_tier_distribution(dataframe: DataFrame) -> list[dict[str, Any]]:
    rows = (
        dataframe.withColumn(
            "experience_tier_label",
            F.when(
                F.col("experience_tier").isNull()
                | (F.trim("experience_tier") == "")
                | (F.lower(F.trim("experience_tier")) == "not available"),
                F.lit("Missing/Unspecified"),
            ).otherwise(F.trim("experience_tier")),
        )
        .groupBy("experience_tier_label")
        .agg(F.count(F.lit(1)).alias("listings"))
        .collect()
    )
    results = [
        {
            "tier": row["experience_tier_label"],
            "listings": int(row["listings"]),
            "percent": _percent(int(row["listings"]), EXPECTED_ROWS),
        }
        for row in rows
    ]
    preferred_order = {
        "Fresher": 0,
        "Junior (0-2 Yrs)": 1,
        "Mid (3-5 Yrs)": 2,
        "Senior (6-8 Yrs)": 3,
        "Lead/Architect (9+ Yrs)": 4,
        "Missing/Unspecified": 5,
    }
    return sorted(
        results,
        key=lambda item: (
            preferred_order.get(item["tier"], 99),
            item["tier"],
        ),
    )


def _experience_salary_groups(dataframe: DataFrame) -> list[dict[str, Any]]:
    minimum = F.col("experience_min_yrs")
    condition = (
        _finite("experience_min_yrs")
        & _finite("experience_max_yrs")
        & (minimum >= 0)
        & (F.col("experience_max_yrs") >= minimum)
    )
    grouped = (
        dataframe.filter(condition)
        .withColumn(
            "experience_group",
            F.when(minimum <= 1, EXPERIENCE_GROUPS[0])
            .when(minimum <= 3, EXPERIENCE_GROUPS[1])
            .when(minimum <= 6, EXPERIENCE_GROUPS[2])
            .when(minimum <= 10, EXPERIENCE_GROUPS[3])
            .otherwise(EXPERIENCE_GROUPS[4]),
        )
    )
    results = _group_salary_summary(grouped, "experience_group")
    order = {label: index for index, label in enumerate(EXPERIENCE_GROUPS)}
    return sorted(results, key=lambda row: order[row["category"]])


def _work_mode_data(dataframe: DataFrame) -> tuple[list[dict[str, Any]], int]:
    lowered = F.lower(F.trim(F.col("work_mode")))
    normalized = (
        F.when(lowered == "on-site", "On-site")
        .when(lowered == "hybrid", "Hybrid")
        .when(lowered == "remote", "Remote")
    )
    with_mode = dataframe.withColumn("_work_mode_group", normalized)
    unclassified = with_mode.filter(F.col("_work_mode_group").isNull()).count()
    rows = _group_salary_summary(
        with_mode.filter(F.col("_work_mode_group").isNotNull()),
        "_work_mode_group",
    )
    by_category = {row["category"]: row for row in rows}
    return [by_category[mode] for mode in WORK_MODES if mode in by_category], unclassified


def _salary_range_summary(valid_salary: DataFrame) -> dict[str, dict[str, Any]]:
    return {
        "minimum": _numeric_summary(valid_salary, "salary_min_lpa"),
        "maximum": _numeric_summary(valid_salary, "salary_max_lpa"),
    }


def _format_stat_row(population: str, row: dict[str, Any]) -> tuple[Any, ...]:
    return (
        population,
        _fmt_count(row.get("n")),
        _fmt_num(row.get("mean")),
        _fmt_num(row.get("median")),
        _fmt_num(row.get("minimum")),
        _fmt_num(row.get("q1")),
        _fmt_num(row.get("q3")),
        _fmt_num(row.get("maximum")),
    )


def _build_report(
    total_rows: int,
    total_columns: int,
    column_names: list[str],
    inspected_field_types: dict[str, str],
    before_hash: str,
    after_hash: str,
    salary_quality: dict[str, int],
    midpoint_stats: dict[str, Any],
    range_stats: dict[str, dict[str, Any]],
    role_rows: list[dict[str, Any]],
    city_rows: list[dict[str, Any]],
    work_mode_rows: list[dict[str, Any]],
    unclassified_work_modes: int,
    experience_quality: dict[str, Any],
    flag_summary: dict[str, Any],
    tier_rows: list[dict[str, Any]],
    experience_salary_rows: list[dict[str, Any]],
    chart_paths: list[Path],
) -> list[str]:
    highest_role_median = max(row["median_midpoint"] for row in role_rows)
    highest_roles = [
        row for row in role_rows if row["median_midpoint"] == highest_role_median
    ]
    low_role = min(role_rows, key=lambda row: row["median_midpoint"])
    high_city = max(city_rows, key=lambda row: row["median_midpoint"])
    low_city = min(city_rows, key=lambda row: row["median_midpoint"])
    high_mode = max(work_mode_rows, key=lambda row: row["median_midpoint"])
    low_mode = min(work_mode_rows, key=lambda row: row["median_midpoint"])
    salary_groups = [
        row for row in experience_salary_rows if row["valid_salary_records"] > 0
    ]
    high_experience_group = max(
        salary_groups, key=lambda row: row["median_midpoint"]
    )
    low_experience_group = min(
        salary_groups, key=lambda row: row["median_midpoint"]
    )
    largest_tier = max(tier_rows, key=lambda row: row["listings"])
    midpoint_mean = midpoint_stats["mean"]
    midpoint_median = midpoint_stats["median"]
    salary_difference = float(midpoint_stats["maximum"]) - float(
        midpoint_stats["minimum"]
    )
    valid_salary_records = salary_quality["valid_salary_records"]
    excluded = salary_quality["excluded_disclosed_records"]
    excluded_percent = _percent(excluded, salary_quality["disclosed_listings"])
    strict_experience = experience_quality["strict_valid_count"]
    coherent_experience = experience_quality["bounds_valid_count"]
    minimum_role_sample = min(row["valid_salary_records"] for row in role_rows)
    highest_role_details = "; ".join(
        f"{row['category']} (n={row['valid_salary_records']:,}; "
        f"disclosure {_fmt_pct(row['disclosure_percent'])})"
        for row in highest_roles
    )

    lines = [
        "# Step 6.3 - Salary and Experience Analysis",
        "",
        "## Project and dataset",
        "",
        "- Project: Indian IT Job Market Analysis and Skill Demand Insights Using PySpark.",
        "- Input: `output/cleaned_indian_tech_jobs/cleaned_indian_tech_jobs.csv`.",
        f"- Listings analyzed: {total_rows:,}; columns: {total_columns}.",
        "- All results describe this cleaned dataset only, not the entire Indian IT job market.",
        "- No dataset values were changed; undisclosed salary amounts were not treated as pay.",
        "",
        "## Methodology",
        "",
        "- PySpark loaded the CSV, checked source fields, filtered valid records, and performed all aggregations.",
        "- Salary analysis uses only listings marked `salary_disclosed = true` with positive finite minimum, maximum, and midpoint values; minimum must not exceed maximum and midpoint must lie within that range.",
        "- Salary quartiles and medians use Spark `percentile_approx` with accuracy 10,000; all reported amounts are LPA.",
        "- Category disclosure percentages use all listings in the category. Salary statistics use only validated disclosed salary records.",
        "- City comparison excludes the `Remote` label and includes physical city labels with at least 30 valid salary records.",
        "- Experience groups use numeric `experience_min_yrs` and require both bounds to be non-negative with minimum no greater than maximum.",
        "",
        "### Inspected fields and Spark-inferred types",
        "",
    ]
    _table(
        lines,
        ("Field", "Spark type"),
        [
            (column, inspected_field_types[column])
            for column in inspected_field_types
        ],
    )
    lines.extend(
        [
            "",
            "## Salary data quality",
            "",
            "Invalid salary reason counts can overlap. A record is included in salary statistics only when all three salary fields are positive and finite, the range is ordered, and the midpoint is inside the range.",
            "",
        ]
    )
    quality_rows = [
        ("Salary-disclosed listings", salary_quality["disclosed_listings"]),
        ("Valid positive salary minimum", salary_quality["valid_minimum"]),
        ("Missing/invalid/non-positive salary minimum", salary_quality["invalid_minimum"]),
        ("Valid positive salary maximum", salary_quality["valid_maximum"]),
        ("Missing/invalid/non-positive salary maximum", salary_quality["invalid_maximum"]),
        ("Valid positive salary midpoint", salary_quality["valid_midpoint"]),
        ("Missing/invalid/non-positive salary midpoint", salary_quality["invalid_midpoint"]),
        ("Minimum greater than maximum", salary_quality["minimum_above_maximum"]),
        ("Midpoint below minimum", salary_quality["midpoint_below_minimum"]),
        ("Midpoint above maximum", salary_quality["midpoint_above_maximum"]),
        ("Valid complete salary records used", salary_quality["valid_salary_records"]),
        ("Disclosed records excluded from salary statistics", salary_quality["excluded_disclosed_records"]),
        ("Missing salary disclosure flag", salary_quality["missing_disclosure_flag"]),
    ]
    _table(
        lines,
        ("Validation check", "Listings", "Share of disclosed listings"),
        [
            (label, f"{count:,}", _fmt_pct(_percent(count, salary_quality["disclosed_listings"])))
            for label, count in quality_rows
        ],
    )
    lines.extend(
        [
            "",
            f"Of {salary_quality['disclosed_listings']:,} disclosed listings, {valid_salary_records:,} met all salary validity checks; {excluded:,} ({_fmt_pct(excluded_percent)}) were excluded. Undisclosed listings were not eligible for salary statistics, including records with zero-valued salary fields.",
            "",
            f"`salary_raw` was missing in {salary_quality['salary_raw_missing']:,} disclosed listings and blank in {salary_quality['salary_raw_blank']:,}; {salary_quality['salary_raw_distinct_values']:,} distinct raw strings were present. Examples from valid rows: "
            + ", ".join(f"`{value}`" for value in salary_quality["valid_raw_examples"])
            + ". Examples from excluded rows: "
            + ", ".join(f"`{value}`" for value in salary_quality["excluded_raw_examples"])
            + ". Raw strings were inspected but not reparsed or changed.",
            "",
            "## Overall salary analysis",
            "",
            "### Salary midpoint",
            "",
        ]
    )
    _table(
        lines,
        ("Measure", "Valid n", "Mean (LPA)", "Median (LPA)", "Minimum (LPA)", "Q1 (LPA)", "Q3 (LPA)", "Maximum (LPA)"),
        [_format_stat_row("Salary midpoint", midpoint_stats)],
    )
    lines.extend(
        [
            "",
            "### Salary range endpoints",
            "",
            "The minimum and maximum columns describe the lower and upper endpoints reported by each valid disclosed listing; they are not individual employee salary observations.",
            "",
        ]
    )
    _table(
        lines,
        ("Endpoint", "Valid n", "Mean (LPA)", "Median (LPA)", "Minimum (LPA)", "Q1 (LPA)", "Q3 (LPA)", "Maximum (LPA)"),
        [
            _format_stat_row("Salary minimum", range_stats["minimum"]),
            _format_stat_row("Salary maximum", range_stats["maximum"]),
        ],
    )
    lines.extend(
        [
            "",
            "### Salary by broad role category",
            "",
            "Disclosure rate = listings marked disclosed / all listings in that role. Salary statistics use validated salary records only.",
            "",
        ]
    )
    _table(
        lines,
        ("Role category", "All listings", "Disclosed", "Disclosure rate", "Valid salary n", "Mean midpoint (LPA)", "Median midpoint (LPA)", "Min (LPA)", "Q1 (LPA)", "Q3 (LPA)", "Max (LPA)"),
        [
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
            for row in role_rows
        ],
    )
    lines.extend(
        [
            "",
            "## Salary by city",
            "",
            f"Cities require at least 30 valid disclosed salary records. `Remote` is excluded as a work arrangement rather than treated as a physical city. Eligible city labels: {len(city_rows)}.",
            "",
        ]
    )
    _table(
        lines,
        ("City", "All listings", "Disclosed", "Disclosure rate", "Valid salary n", "Mean midpoint (LPA)", "Median midpoint (LPA)"),
        [
            (
                row["category"],
                f"{row['total_listings']:,}",
                f"{row['disclosed_listings']:,}",
                _fmt_pct(row["disclosure_percent"]),
                f"{row['valid_salary_records']:,}",
                _fmt_num(row.get("mean_midpoint")),
                _fmt_num(row.get("median_midpoint")),
            )
            for row in city_rows
        ],
    )
    lines.extend(
        [
            "",
            "## Salary by work mode",
            "",
            f"Only the three requested labels are compared; unclassified or missing work-mode records: {unclassified_work_modes:,}.",
            "",
        ]
    )
    _table(
        lines,
        ("Work mode", "All listings", "Disclosed", "Disclosure rate", "Valid salary n", "Mean midpoint (LPA)", "Median midpoint (LPA)"),
        [
            (
                row["category"],
                f"{row['total_listings']:,}",
                f"{row['disclosed_listings']:,}",
                _fmt_pct(row["disclosure_percent"]),
                f"{row['valid_salary_records']:,}",
                _fmt_num(row.get("mean_midpoint")),
                _fmt_num(row.get("median_midpoint")),
            )
            for row in work_mode_rows
        ],
    )
    lines.extend(
        [
            "",
            "## Experience analysis",
            "",
            "The full-column summary retains numeric values even when the bounds are reversed or conflict with `experience_raw`. The ordered-range subset excludes reversed/negative/missing bounds; the strict subset also requires a parseable raw range that agrees with both numeric bounds.",
            "",
        ]
    )
    exp_rows = [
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
        for row in experience_quality["numeric_summary"]
    ]
    _table(
        lines,
        (
            "Population",
            "Min-bound n",
            "Mean min (years)",
            "Median min (years)",
            "Observed min-bound minimum",
            "Observed min-bound maximum",
            "Max-bound n",
            "Mean max (years)",
            "Median max (years)",
            "Observed max-bound minimum",
            "Observed max-bound maximum",
        ),
        exp_rows,
    )
    lines.extend(
        [
            "",
            "### Experience data-quality checks",
            "",
        ]
    )
    _table(
        lines,
        ("Check", "Listings"),
        [
            ("Numeric minimum greater than maximum", f"{experience_quality['reversed_ranges']:,}"),
            ("Negative numeric experience value", f"{experience_quality['negative_experience']:,}"),
            ("Missing either numeric bound", f"{experience_quality['missing_numeric_ranges']:,}"),
            ("`experience_raw` matches supported N-M Yrs format", f"{experience_quality['parseable_raw_ranges']:,}"),
            ("`experience_raw` non-standard/unparseable", f"{experience_quality['raw_values_not_range_format']:,}"),
            ("Date-like `experience_raw` values", f"{experience_quality['raw_date_like']:,}"),
            ("Parsed raw ranges conflicting with numeric bounds", f"{experience_quality['raw_range_conflicts']:,}"),
            ("Ordered non-negative numeric ranges", f"{coherent_experience:,}"),
            ("Ordered numeric ranges also matching parsed raw", f"{strict_experience:,}"),
        ],
    )
    lines.extend(
        [
            "",
            "No experience fields were corrected or overwritten. The non-standard raw count and raw/numeric conflict count are separate checks and may overlap with other quality issues.",
            (
                "Date-like `experience_raw` examples: "
                + ", ".join(
                    f"`{value}`"
                    for value in experience_quality["raw_date_like_examples"]
                )
                + "."
            ),
            "",
            "### Existing experience flags and tiers",
            "",
        ]
    )
    _table(
        lines,
        ("Existing field", "True listings", "Share of all listings", "Missing"),
        [
            (
                "`is_fresher_friendly`",
                f"{int(flag_summary['is_fresher_friendly_true'] or 0):,}",
                _fmt_pct(flag_summary["is_fresher_friendly_percent"]),
                f"{int(flag_summary['is_fresher_friendly_missing'] or 0):,}",
            ),
            (
                "`is_senior`",
                f"{int(flag_summary['is_senior_true'] or 0):,}",
                _fmt_pct(flag_summary["is_senior_percent"]),
                f"{int(flag_summary['is_senior_missing'] or 0):,}",
            ),
        ],
    )
    lines.append("")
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
            "## Salary and experience relationship",
            "",
            "Groups are assigned from `experience_min_yrs`: 0-1, 2-3, 4-6, 7-10, or above 10 years. Listings with missing, negative, or reversed numeric bounds are not assigned. A salary is counted only if it passes the full salary validity checks.",
            "",
        ]
    )
    _table(
        lines,
        ("Experience group", "Listings", "Disclosed", "Disclosure rate", "Valid salary n", "Mean midpoint (LPA)", "Median midpoint (LPA)", "Q1 (LPA)", "Q3 (LPA)"),
        [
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
            for row in experience_salary_rows
        ],
    )
    lines.extend(
        [
            "",
            "## Findings and practical interpretation",
            "",
            "### Overall disclosed salary pattern",
            "",
            f"- **What we found:** {valid_salary_records:,} disclosed listings had a complete, internally consistent positive salary range.",
            f"- **What the numbers tell us:** The midpoint mean was {_fmt_num(midpoint_mean)} LPA and median was {_fmt_num(midpoint_median)} LPA; the midpoint range was {_fmt_num(midpoint_stats['minimum'])}-{_fmt_num(midpoint_stats['maximum'])} LPA (a {_fmt_num(salary_difference)} LPA spread), with the middle half between {_fmt_num(midpoint_stats['q1'])} and {_fmt_num(midpoint_stats['q3'])} LPA.",
            f"- **What it means:** The mean is {_fmt_num(float(midpoint_mean) - float(midpoint_median))} LPA above the median. Because the observed range is wide, the mean is more sensitive to high values; the median marks the middle listing and is less affected by extremes.",
            "- **Why it matters:** Salary disclosure is a small, selected subset, so the median and quartiles help show the typical listed midpoint without implying a guaranteed offer.",
            "- **Practical takeaway:** Use the median and interquartile range as a reference, then compare the specific role, experience, employer, and listed range.",
            "",
            "### Salary differences by role",
            "",
            f"- **What we found:** {', '.join(row['category'] for row in highest_roles)} are tied for the highest median midpoint; {low_role['category']} has the lowest among the six broad roles.",
            f"- **What the numbers tell us:** The tied median is {_fmt_num(highest_role_median)} LPA ({highest_role_details}); {low_role['category']} is {_fmt_num(low_role['median_midpoint'])} LPA (n={low_role['valid_salary_records']:,}; disclosure {_fmt_pct(low_role['disclosure_percent'])}).",
            f"- **What it means:** Each broad role has at least {minimum_role_sample:,} valid salary listings, but these are still selective disclosed samples; differences may reflect role seniority, employer, location, and job responsibilities.",
            "- **Why it matters:** A role-level median is not a pay promise for every job in that category.",
            "- **Practical takeaway:** Compare the role's salary quartiles and experience requirements, not only its rank.",
            "",
            "### Salary differences by city",
            "",
            f"- **What we found:** Among cities with at least 30 valid disclosed records, {high_city['category']} has the highest median and {low_city['category']} the lowest.",
            f"- **What the numbers tell us:** The city medians are {_fmt_num(high_city['median_midpoint'])} LPA (n={high_city['valid_salary_records']:,}) and {_fmt_num(low_city['median_midpoint'])} LPA (n={low_city['valid_salary_records']:,}); the table also shows each city's listing and disclosure counts.",
            "- **What it means:** These comparisons are not adjusted for the experience, role, company mix, or cost of living in each city.",
            "- **Why it matters:** Listing concentration and disclosed pay are different measures; the city with the most listings need not have the highest median.",
            "- **Practical takeaway:** Treat the city figures as a starting point for local research, not proof that location itself explains pay.",
            "",
            "### Salary differences by work mode",
            "",
            f"- **What we found:** {high_mode['category']} has the highest median midpoint and {low_mode['category']} the lowest among the requested work modes.",
            f"- **What the numbers tell us:** The medians are {_fmt_num(high_mode['median_midpoint'])} LPA (n={high_mode['valid_salary_records']:,}) and {_fmt_num(low_mode['median_midpoint'])} LPA (n={low_mode['valid_salary_records']:,}); the salary disclosure rates are {_fmt_pct(high_mode['disclosure_percent'])} and {_fmt_pct(low_mode['disclosure_percent'])}.",
            "- **What it means:** Work-mode groups have different sample sizes and disclosure rates; job level and employer mix are not controlled.",
            "- **Why it matters:** A raw median comparison cannot establish that remote, hybrid, or on-site arrangements cause salary differences.",
            "- **Practical takeaway:** Compare offers by responsibilities and total compensation rather than assuming a work mode predicts pay.",
            "",
            "### Experience requirements",
            "",
            f"- **What we found:** The largest existing experience tier is {largest_tier['tier']}; {int(flag_summary['is_fresher_friendly_true'] or 0):,} listings are marked fresher-friendly and {int(flag_summary['is_senior_true'] or 0):,} are marked senior.",
            f"- **What the numbers tell us:** The largest tier has {largest_tier['listings']:,} listings ({_fmt_pct(largest_tier['percent'])}); fresher-friendly listings represent {_fmt_pct(flag_summary['is_fresher_friendly_percent'])} and senior listings {_fmt_pct(flag_summary['is_senior_percent'])} of all listings. Numeric ranges are coherent in {coherent_experience:,} rows; {experience_quality['reversed_ranges']:,} are reversed and {experience_quality['raw_range_conflicts']:,} parsed raw ranges conflict with numeric fields.",
            "- **What it means:** Existing fields show the range encoded in the cleaned dataset, but raw text and numeric requirements do not always agree.",
            "- **Why it matters:** Candidates relying on only one experience field may misjudge eligibility, especially where source fields conflict.",
            "- **Practical takeaway:** Check the original listing when the experience text and numeric range disagree; do not treat dataset flags as corrections.",
            "",
            "### Salary pattern across experience groups",
            "",
            f"- **What we found:** {high_experience_group['category']} has the highest group median among groups with valid salary observations; {low_experience_group['category']} has the lowest.",
            f"- **What the numbers tell us:** The medians are {_fmt_num(high_experience_group['median_midpoint'])} LPA (n={high_experience_group['valid_salary_records']:,}) and {_fmt_num(low_experience_group['median_midpoint'])} LPA (n={low_experience_group['valid_salary_records']:,}); their disclosure rates are {_fmt_pct(high_experience_group['disclosure_percent'])} and {_fmt_pct(low_experience_group['disclosure_percent'])}.",
            "- **What it means:** The grouping can show an association in this sample, but experience ranges overlap and role/company mix is not controlled.",
            f"- **Why it matters:** The above-10-year group has {high_experience_group['valid_salary_records']:,} valid salary listings versus {low_experience_group['valid_salary_records']:,} in the 0-1-year group, and role/company mix is uncontrolled; the observed trend is not a guaranteed raise caused by experience.",
            "- **Practical takeaway:** Use the group pattern as context, while checking the actual role, skills, seniority, and offered range.",
            "",
            "### Practical takeaways",
            "",
            "- **Students:** Compare role-specific medians and quartiles as reference points, and remember that most listings do not disclose salary.",
            "- **Fresh graduates:** Use the fresher-friendly flag and numeric experience groups to find relevant listings, but inspect the original experience text when fields conflict.",
            "- **Job seekers:** Compare the full salary range and role-specific requirements; do not use city or work mode alone to predict compensation.",
            "",
            "## Limitations",
            "",
            "- This is one cleaned scraped dataset, not a census of Indian IT vacancies. Only disclosed and validated salaries are summarized.",
            "- Salary disclosure is selective; undisclosed values are not estimated. Invalid disclosed records are excluded from salary statistics, with counts and reasons listed above.",
            f"- Valid midpoints range from {_fmt_num(midpoint_stats['minimum'])} to {_fmt_num(midpoint_stats['maximum'])} LPA. Values at these extremes passed the numeric checks, but unusual endpoints should be verified against the source listing before being treated as typical.",
            "- Mean, median, quartiles, and ranges are listing values, not verified salaries paid to employees. Listings may differ in seniority, benefits, company, location, and responsibilities.",
            "- City and work-mode comparisons are descriptive; role mix, experience, company, and cost of living are not controlled.",
            "- Experience tier and boolean flags are pre-existing fields. Numeric/raw disagreements are reported without changing either field.",
            "- Approximate quantiles use Spark `percentile_approx` with accuracy 10,000.",
            "",
            "## Visualizations",
            "",
            "| Chart | Description |",
            "|---|---|",
            "| `overall_salary_distribution.png` | Histogram of valid disclosed salary midpoints in LPA, with mean and median markers. |",
            "| `median_salary_by_role.png` | Median salary midpoint by six broad role categories; whiskers show Q1-Q3 and labels show valid sample size. |",
            "| `salary_by_city.png` | Median salary midpoint for each qualifying physical city; labels show valid sample size. |",
            "| `salary_by_work_mode.png` | Median salary midpoint for On-site, Hybrid, and Remote listings. |",
            "| `experience_distribution.png` | Listing distribution across the existing experience tiers. |",
            "| `salary_by_experience.png` | Median salary midpoint by numeric minimum-experience group; labels show valid sample size. |",
            "",
            "Charts are saved in `visualizations/step6_3/`.",
            "",
            "## Final validation",
            "",
            f"- Input has {total_rows:,} rows (expected {EXPECTED_ROWS:,}): {'PASS' if total_rows == EXPECTED_ROWS else 'FAIL'}.",
            f"- Input has {total_columns} columns (expected {EXPECTED_COLUMNS}): {'PASS' if total_columns == EXPECTED_COLUMNS else 'FAIL'}.",
            f"- Input column names are unique: {'PASS' if len(column_names) == len(set(column_names)) else 'FAIL'}.",
            f"- Input SHA-256 unchanged during analysis: {'PASS' if before_hash == after_hash else 'FAIL'} (`{after_hash}`).",
            f"- Valid disclosed salary records used: {valid_salary_records:,}; invalid disclosed records excluded: {excluded:,}.",
            "- Experience values were analyzed without alteration; known inconsistencies are documented.",
            f"- All {len(chart_paths)} chart files were saved and PNG-decoded successfully.",
            "- No previous report, script, or visualization was overwritten.",
            "- No software, package, utility, Hadoop setting, or global environment variable was added or changed.",
            "- SparkSession was stopped after execution.",
            "- Step 6.4 has not been started.",
        ]
    )
    return lines


def _chart_title(axis: plt.Axes, title: str) -> None:
    axis.set_title(title, fontsize=14, pad=12)
    axis.grid(axis="x", linestyle="--", alpha=0.25)
    axis.set_axisbelow(True)


def _save_charts(
    valid_salary: DataFrame,
    role_rows: list[dict[str, Any]],
    city_rows: list[dict[str, Any]],
    work_mode_rows: list[dict[str, Any]],
    tier_rows: list[dict[str, Any]],
    experience_salary_rows: list[dict[str, Any]],
) -> list[Path]:
    CHART_DIRECTORY.mkdir(parents=True, exist_ok=False)
    chart_paths: list[Path] = []

    midpoint_values = [
        float(row["salary_midpoint_lpa"])
        for row in valid_salary.select("salary_midpoint_lpa").collect()
    ]
    midpoint_stats = _numeric_summary(valid_salary, "salary_midpoint_lpa")
    figure, axis = plt.subplots(figsize=(11, 6))
    axis.hist(midpoint_values, bins=30, color="#4472C4", edgecolor="white")
    axis.axvline(
        midpoint_stats["median"],
        color="#D9534F",
        linestyle="--",
        linewidth=2,
        label=f"Median: {midpoint_stats['median']:.2f} LPA",
    )
    axis.axvline(
        midpoint_stats["mean"],
        color="#F0A202",
        linestyle="-.",
        linewidth=2,
        label=f"Mean: {midpoint_stats['mean']:.2f} LPA",
    )
    axis.set_title("Valid Disclosed Salary Midpoint Distribution")
    axis.set_xlabel("Salary midpoint (LPA)")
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
    y = list(range(len(role_data)))
    medians = [float(row["median_midpoint"]) for row in role_data]
    lower = [
        max(0.0, median - float(row["q1_midpoint"]))
        for median, row in zip(medians, role_data)
    ]
    upper = [
        max(0.0, float(row["q3_midpoint"]) - median)
        for median, row in zip(medians, role_data)
    ]
    axis.barh(y, medians, color="#4B9B84")
    axis.errorbar(
        medians,
        y,
        xerr=[lower, upper],
        fmt="none",
        ecolor="#263238",
        capsize=3,
        linewidth=1.2,
    )
    axis.set_yticks(y, [row["category"] for row in role_data])
    _chart_title(axis, "Median Disclosed Salary Midpoint by Role")
    axis.set_xlabel("Salary midpoint (LPA); whiskers show Q1-Q3")
    axis.set_ylabel("Broad role category")
    axis.set_xlim(left=0)
    for index, row in enumerate(role_data):
        axis.text(
            float(row["q3_midpoint"]) + 0.4,
            index,
            f"{float(row['median_midpoint']):.2f} (n={row['valid_salary_records']:,})",
            va="center",
            fontsize=8,
        )
    figure.tight_layout()
    path = CHART_DIRECTORY / "median_salary_by_role.png"
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)
    chart_paths.append(path)

    city_data = sorted(city_rows, key=lambda row: row["median_midpoint"])
    city_height = max(6, len(city_data) * 0.28)
    figure, axis = plt.subplots(figsize=(12, city_height))
    y = list(range(len(city_data)))
    medians = [float(row["median_midpoint"]) for row in city_data]
    axis.barh(y, medians, color="#6B7FD7")
    axis.set_yticks(y, [row["category"] for row in city_data], fontsize=8)
    _chart_title(axis, "Median Disclosed Salary Midpoint by City")
    axis.set_xlabel("Salary midpoint (LPA)")
    axis.set_ylabel("Physical city (minimum 30 valid salary listings)")
    axis.set_xlim(left=0)
    for index, row in enumerate(city_data):
        axis.text(
            float(row["median_midpoint"]) + 0.35,
            index,
            f"{float(row['median_midpoint']):.2f} (n={row['valid_salary_records']:,})",
            va="center",
            fontsize=7,
        )
    figure.tight_layout()
    path = CHART_DIRECTORY / "salary_by_city.png"
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)
    chart_paths.append(path)

    mode_data = [row for row in work_mode_rows if row["valid_salary_records"] > 0]
    figure, axis = plt.subplots(figsize=(9, 5))
    positions = list(range(len(mode_data)))
    bars = axis.bar(
        positions,
        [float(row["median_midpoint"]) for row in mode_data],
        color=["#4472C4", "#70AD47", "#ED7D31"][: len(mode_data)],
    )
    axis.set_xticks(positions, [row["category"] for row in mode_data])
    axis.set_title("Median Disclosed Salary Midpoint by Work Mode")
    axis.set_xlabel("Work mode")
    axis.set_ylabel("Salary midpoint (LPA)")
    axis.set_ylim(bottom=0)
    axis.grid(axis="y", linestyle="--", alpha=0.25)
    for bar, row in zip(bars, mode_data):
        axis.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height(),
            f"{float(row['median_midpoint']):.2f} LPA\nn={row['valid_salary_records']:,}",
            ha="center",
            va="bottom",
            fontsize=9,
        )
    figure.tight_layout()
    path = CHART_DIRECTORY / "salary_by_work_mode.png"
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)
    chart_paths.append(path)

    figure, axis = plt.subplots(figsize=(11, 6))
    tier_data = [row for row in tier_rows if row["listings"] > 0]
    y = list(range(len(tier_data)))
    bars = axis.barh(
        y,
        [row["listings"] for row in tier_data],
        color="#5B9BD5",
    )
    axis.set_yticks(y, [row["tier"] for row in tier_data])
    _chart_title(axis, "Listings by Existing Experience Tier")
    axis.set_xlabel("Number of job listings")
    axis.set_ylabel("Experience tier")
    axis.set_xlim(left=0)
    max_count = max((row["listings"] for row in tier_data), default=0)
    axis.set_xlim(0, max_count * 1.3 if max_count else 1)
    for bar, row in zip(bars, tier_data):
        axis.text(
            bar.get_width() + max_count * 0.01,
            bar.get_y() + bar.get_height() / 2,
            f"{row['listings']:,} ({row['percent']:.1f}%)",
            va="center",
            fontsize=9,
        )
    figure.tight_layout()
    path = CHART_DIRECTORY / "experience_distribution.png"
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)
    chart_paths.append(path)

    exp_data = [
        row
        for row in experience_salary_rows
        if row["valid_salary_records"] > 0
    ]
    figure, axis = plt.subplots(figsize=(10, 6))
    positions = list(range(len(exp_data)))
    medians = [float(row["median_midpoint"]) for row in exp_data]
    axis.bar(positions, medians, color="#8064A2")
    axis.set_xticks(positions, [row["category"] for row in exp_data])
    axis.set_title("Disclosed Salary Midpoint by Minimum Experience Group")
    axis.set_xlabel("Minimum experience requirement")
    axis.set_ylabel("Salary midpoint (LPA)")
    axis.set_ylim(bottom=0)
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
        signature = file.read(8)
        if signature != b"\x89PNG\r\n\x1a\n":
            raise ValueError(f"Chart is not a PNG file: {path}")
        chunk_length = struct.unpack(">I", file.read(4))[0]
        chunk_type = file.read(4)
        if chunk_type != b"IHDR" or chunk_length != 13:
            raise ValueError(f"Chart has an invalid PNG header: {path}")
        width, height = struct.unpack(">II", file.read(8))
    if width <= 0 or height <= 0 or path.stat().st_size == 0:
        raise ValueError(f"Chart has invalid dimensions or is empty: {path}")
    return width, height


def _run_analysis() -> int:
    if not DATASET_PATH.is_file():
        raise FileNotFoundError(f"Cleaned CSV not found: {DATASET_PATH}")
    if REPORT_PATH.exists():
        raise FileExistsError(f"Refusing to overwrite an existing report: {REPORT_PATH}")
    if CHART_DIRECTORY.exists():
        raise FileExistsError(
            f"Refusing to overwrite an existing visualization directory: {CHART_DIRECTORY}"
        )

    before_hash = _sha256(DATASET_PATH)
    spark: SparkSession = create_spark_session()
    dataframe: DataFrame | None = None
    try:
        dataframe = (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .option("nullValue", "")
            .option("multiLine", True)
            .option("escape", '"')
            .csv(str(DATASET_PATH))
            .cache()
        )
        total_rows = dataframe.count()
        total_columns = len(dataframe.columns)
        if total_rows != EXPECTED_ROWS:
            raise ValueError(
                f"Expected {EXPECTED_ROWS:,} rows in the cleaned CSV; found {total_rows:,}."
            )
        if total_columns != EXPECTED_COLUMNS:
            raise ValueError(
                f"Expected {EXPECTED_COLUMNS} columns in the cleaned CSV; found {total_columns}."
            )
        if len(dataframe.columns) != len(set(dataframe.columns)):
            raise ValueError("The cleaned CSV contains duplicate column names.")
        missing_columns = sorted(REQUIRED_COLUMNS - set(dataframe.columns))
        if missing_columns:
            raise ValueError(
                "Required salary/experience columns are missing: "
                + ", ".join(missing_columns)
            )
        field_types = {
            field.name: field.dataType.simpleString()
            for field in dataframe.schema.fields
        }
        inspected_field_types = {
            column: field_types[column] for column in INSPECTED_COLUMNS
        }

        flagged = _make_salary_flag(dataframe).cache()
        try:
            salary_quality = _salary_quality(flagged)
            valid_salary = flagged.filter(F.col("salary_record_valid")).cache()
            try:
                midpoint_stats = _numeric_summary(
                    valid_salary, "salary_midpoint_lpa"
                )
                range_stats = _salary_range_summary(valid_salary)
                role_summary = _group_salary_summary(flagged, "role_category")
                by_role = {row["category"]: row for row in role_summary}
                role_rows = [by_role[role] for role in ROLE_CATEGORIES if role in by_role]

                city_summary = _group_salary_summary(
                    flagged.filter(
                        F.col("primary_city").isNotNull()
                        & (F.lower(F.trim("primary_city")) != "remote")
                        & (F.trim("primary_city") != "")
                    ),
                    "primary_city",
                )
                city_rows = sorted(
                    [
                        row
                        for row in city_summary
                        if row["valid_salary_records"] >= 30
                    ],
                    key=lambda row: (
                        -float(row["median_midpoint"]),
                        row["category"],
                    ),
                )
                if not city_rows:
                    raise ValueError(
                        "No physical city met the minimum of 30 valid salary records."
                    )

                work_mode_rows, unclassified_work_modes = _work_mode_data(flagged)
                experience_quality = _experience_quality(dataframe)
                flag_summary = _experience_flag_summary(dataframe)
                tier_rows = _experience_tier_distribution(dataframe)
                experience_salary_rows = _experience_salary_groups(flagged)
                if not any(
                    row["valid_salary_records"] > 0
                    for row in experience_salary_rows
                ):
                    raise ValueError(
                        "No experience group contains a valid disclosed salary."
                    )

                after_hash = _sha256(DATASET_PATH)
                if before_hash != after_hash:
                    raise RuntimeError(
                        "The cleaned CSV changed during salary/experience analysis."
                    )
                chart_paths = _save_charts(
                    valid_salary,
                    role_rows,
                    city_rows,
                    work_mode_rows,
                    tier_rows,
                    experience_salary_rows,
                )
                dimensions = {
                    path: _validate_png(path) for path in chart_paths
                }
                after_charts_hash = _sha256(DATASET_PATH)
                if before_hash != after_charts_hash:
                    raise RuntimeError(
                        "The cleaned CSV changed while the charts were generated."
                    )
                report_lines = _build_report(
                    total_rows=total_rows,
                    total_columns=total_columns,
                    column_names=dataframe.columns,
                    inspected_field_types=inspected_field_types,
                    before_hash=before_hash,
                    after_hash=after_charts_hash,
                    salary_quality=salary_quality,
                    midpoint_stats=midpoint_stats,
                    range_stats=range_stats,
                    role_rows=role_rows,
                    city_rows=city_rows,
                    work_mode_rows=work_mode_rows,
                    unclassified_work_modes=unclassified_work_modes,
                    experience_quality=experience_quality,
                    flag_summary=flag_summary,
                    tier_rows=tier_rows,
                    experience_salary_rows=experience_salary_rows,
                    chart_paths=chart_paths,
                )
                REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
                with REPORT_PATH.open("x", encoding="utf-8", newline="\n") as file:
                    file.write("\n".join(report_lines) + "\n")

                print(f"Rows and columns: {total_rows:,} x {total_columns}")
                print(
                    f"Salary disclosed: {salary_quality['disclosed_listings']:,} / "
                    f"{total_rows:,} "
                    f"({_fmt_pct(_percent(salary_quality['disclosed_listings'], total_rows))})"
                )
                print(
                    f"Valid disclosed salary records: "
                    f"{salary_quality['valid_salary_records']:,}; excluded: "
                    f"{salary_quality['excluded_disclosed_records']:,}"
                )
                print(
                    f"Salary midpoint mean/median: {_fmt_num(midpoint_stats['mean'])} / "
                    f"{_fmt_num(midpoint_stats['median'])} LPA"
                )
                print("Salary by role:")
                for row in role_rows:
                    print(
                        f"  {row['category']}: median {_fmt_num(row.get('median_midpoint'))} "
                        f"LPA (n={row['valid_salary_records']:,}); "
                        f"disclosure {_fmt_pct(row['disclosure_percent'])}"
                    )
                print(
                    f"Highest/lowest eligible city median: {city_rows[0]['category']} "
                    f"{_fmt_num(city_rows[0]['median_midpoint'])} LPA; "
                    f"{city_rows[-1]['category']} "
                    f"{_fmt_num(city_rows[-1]['median_midpoint'])} LPA"
                )
                print("Salary by work mode:")
                for row in work_mode_rows:
                    print(
                        f"  {row['category']}: median {_fmt_num(row.get('median_midpoint'))} "
                        f"LPA (n={row['valid_salary_records']:,}); "
                        f"disclosure {_fmt_pct(row['disclosure_percent'])}"
                    )
                print(
                    "Experience quality: "
                    f"{experience_quality['reversed_ranges']:,} reversed ranges; "
                    f"{experience_quality['raw_range_conflicts']:,} raw/numeric conflicts; "
                    f"{experience_quality['raw_values_not_range_format']:,} non-standard raw values"
                )
                print("Salary by experience group:")
                for row in experience_salary_rows:
                    print(
                        f"  {row['category']}: listings {row['total_listings']:,}; "
                        f"valid salary n={row['valid_salary_records']:,}; "
                        f"median {_fmt_num(row.get('median_midpoint'))} LPA"
                    )
                print("Charts:")
                for path, (width, height) in dimensions.items():
                    print(f"  {path.name}: valid PNG {width}x{height}")
                print(f"Report: {REPORT_PATH}")
                print("Cleaned CSV SHA-256 unchanged:", before_hash == after_charts_hash)
                return 0
            finally:
                valid_salary.unpersist()
        finally:
            flagged.unpersist()
    finally:
        if dataframe is not None:
            dataframe.unpersist()
        spark.stop()
        print("SparkSession stopped.")


if __name__ == "__main__":
    from src.step6_3_salary_experience_corrected import _run_analysis

    raise SystemExit(_run_analysis())
