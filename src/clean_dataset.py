from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.column import Column
from pyspark.sql.types import StringType

from src.load_dataset import load_dataset
from src.spark_session import create_spark_session


WORKSHEET_NAME = "indian_tech_jobs_2026"
CATEGORICAL_COLUMNS = (
    "company_name",
    "location",
    "scraped_city",
    "primary_city",
    "work_mode",
    "role_category",
    "skill_domain",
    "company_size_bucket",
)
NUMERIC_COLUMNS = (
    "company_rating",
    "experience_min_yrs",
    "experience_max_yrs",
    "salary_min_lpa",
    "salary_max_lpa",
    "salary_midpoint_lpa",
    "skills_count",
    "days_since_posted",
)


def _missing_counts(dataframe: DataFrame) -> dict[str, int]:
    row = dataframe.agg(
        *[
            F.sum(F.when(F.col(column).isNull(), 1).otherwise(0)).alias(column)
            for column in dataframe.columns
        ]
    ).first()
    return {column: int(row[column] or 0) for column in dataframe.columns}


def _duplicate_job_id_groups(dataframe: DataFrame) -> tuple[int, list[str]]:
    duplicates = (
        dataframe.groupBy("job_id")
        .count()
        .filter(F.col("count") > 1)
        .orderBy("job_id")
    )
    count = duplicates.count()
    examples = [
        f"job_id={row['job_id']!r} ({row['count']} records)"
        for row in duplicates.limit(10).collect()
    ]
    return count, examples


def _skill_count_expression() -> Column:
    skills = F.trim(F.col("skills_required"))
    normalized = F.regexp_replace(skills, r"\s*,\s*", ",")
    tokens = F.filter(
        F.split(normalized, ","),
        lambda token: F.length(F.trim(token)) > 0,
    )
    return (
        F.when(skills.isNull() | (skills == ""), F.lit(0))
        .when(F.lower(skills) == "not available", F.lit(0))
        .otherwise(F.size(tokens))
    )


def _clean_text(dataframe: DataFrame) -> tuple[DataFrame, dict[str, int]]:
    text_fields = set(CATEGORICAL_COLUMNS) | {"skills_required"}
    expressions = []
    change_expressions = []
    changed_fields = []

    for column in dataframe.columns:
        if (
            column not in text_fields
            or not isinstance(dataframe.schema[column].dataType, StringType)
        ):
            expressions.append(F.col(column))
            continue

        normalized = F.trim(
            F.regexp_replace(F.col(column), r"\s+", " ")
        )
        if column == "skills_required":
            normalized = F.regexp_replace(normalized, r"\s*,\s*", ", ")

        expressions.append(normalized.alias(column))
        changed_fields.append(column)
        change_expressions.append(
            F.sum(
                F.when(
                    F.col(column).isNotNull() & (F.col(column) != normalized),
                    1,
                ).otherwise(0)
            ).alias(column)
        )

    changes_row = dataframe.agg(*change_expressions).first()
    changes = {
        column: int(changes_row[column] or 0)
        for column in changed_fields
        if changes_row[column]
    }
    return dataframe.select(*expressions), changes


def _categorical_summary(dataframe: DataFrame) -> dict[str, dict[str, object]]:
    distinct_row = dataframe.agg(
        *[
            F.countDistinct(F.col(column)).alias(column)
            for column in CATEGORICAL_COLUMNS
        ]
    ).first()
    summary = {}
    for column in CATEGORICAL_COLUMNS:
        distinct_count = int(distinct_row[column] or 0)
        limit = 25 if distinct_count <= 25 else 10
        top_values = (
            dataframe.groupBy(column)
            .count()
            .orderBy(F.desc("count"), F.asc(column))
            .limit(limit)
            .collect()
        )
        summary[column] = {
            "distinct_count": distinct_count,
            "top_values": [(row[column], int(row["count"])) for row in top_values],
        }
    return summary


def _numeric_summary(dataframe: DataFrame) -> dict[str, object]:
    columns = {column: F.col(column) for column in NUMERIC_COLUMNS}
    checks = {
        "Company ratings outside 1-5": (columns["company_rating"] < 1)
        | (columns["company_rating"] > 5),
        "Negative experience values": (columns["experience_min_yrs"] < 0)
        | (columns["experience_max_yrs"] < 0),
        "Experience minimum greater than maximum": columns["experience_min_yrs"]
        > columns["experience_max_yrs"],
        "Negative salary values": (columns["salary_min_lpa"] < 0)
        | (columns["salary_max_lpa"] < 0)
        | (columns["salary_midpoint_lpa"] < 0),
        "Salary minimum greater than maximum": columns["salary_min_lpa"]
        > columns["salary_max_lpa"],
        "Salary midpoint outside stated range": (
            columns["salary_midpoint_lpa"] < columns["salary_min_lpa"]
        )
        | (columns["salary_midpoint_lpa"] > columns["salary_max_lpa"]),
        "Negative skills_count": columns["skills_count"] < 0,
        "Negative days_since_posted": columns["days_since_posted"] < 0,
    }

    raw_min_text = F.regexp_extract(
        F.col("experience_raw"),
        r"(?i)^(\d+)\s*[-–]\s*(\d+)\s+Yrs?$",
        1,
    )
    raw_max_text = F.regexp_extract(
        F.col("experience_raw"),
        r"(?i)^(\d+)\s*[-–]\s*(\d+)\s+Yrs?$",
        2,
    )
    raw_min = F.when(raw_min_text != "", raw_min_text.cast("int"))
    raw_max = F.when(raw_max_text != "", raw_max_text.cast("int"))
    checks["Experience range conflicts with experience_raw"] = (
        raw_min.isNotNull()
        & (
            (columns["experience_min_yrs"] != raw_min)
            | (columns["experience_max_yrs"] != raw_max)
        )
    )

    expressions = [
        expression
        for column, value in columns.items()
        for expression in (
            F.min(value).alias(f"{column}_min"),
            F.max(value).alias(f"{column}_max"),
        )
    ]
    expressions.extend(
        F.sum(F.when(condition, 1).otherwise(0)).alias(label)
        for label, condition in checks.items()
    )
    metrics = dataframe.agg(*expressions).first().asDict()

    reversed_experience = (
        dataframe.filter(checks["Experience minimum greater than maximum"])
        .select(
            "job_id",
            "experience_raw",
            "experience_min_yrs",
            "experience_max_yrs",
        )
        .orderBy("job_id")
        .limit(10)
        .collect()
    )
    raw_range_conflicts = (
        dataframe.filter(checks["Experience range conflicts with experience_raw"])
        .select(
            "job_id",
            "experience_raw",
            "experience_min_yrs",
            "experience_max_yrs",
        )
        .orderBy("job_id")
        .limit(10)
        .collect()
    )
    return {
        "metrics": metrics,
        "checks": {
            label: int(metrics[label] or 0)
            for label in checks
        },
        "reversed_experience_examples": [
            row.asDict() for row in reversed_experience
        ],
        "raw_range_conflict_examples": [
            row.asDict() for row in raw_range_conflicts
        ],
    }


def _date_summary(dataframe: DataFrame) -> dict[str, object]:
    parsed_posted_date = F.try_to_timestamp(F.col("posted_date_raw"))
    row = dataframe.agg(
        F.sum(F.when(parsed_posted_date.isNotNull(), 1).otherwise(0)).alias(
            "posted_dates_parseable"
        ),
        F.sum(F.when(F.col("posted_date_raw").isNull(), 1).otherwise(0)).alias(
            "posted_dates_null"
        ),
        F.sum(
            F.when(
                parsed_posted_date.isNotNull()
                & (parsed_posted_date > F.col("scraped_at")),
                1,
            ).otherwise(0)
        ).alias("posted_dates_after_scrape"),
        F.min(parsed_posted_date).alias("posted_date_min"),
        F.max(parsed_posted_date).alias("posted_date_max"),
        F.sum(F.when(F.col("scraped_at").isNull(), 1).otherwise(0)).alias(
            "scraped_at_null"
        ),
        F.min("scraped_at").alias("scraped_at_min"),
        F.max("scraped_at").alias("scraped_at_max"),
    ).first()
    return row.asDict()


def _markdown_cell(value: object) -> str:
    if value is None:
        return "(null)"
    return str(value).replace("|", r"\|").replace("\r", " ").replace("\n", " ")


def _write_report(
    report_path: Path,
    original_rows: int,
    original_columns: list[str],
    cleaned_rows: int,
    cleaned_columns: list[str],
    missing_before: dict[str, int],
    missing_after: dict[str, int],
    exact_duplicates_before: int,
    exact_duplicates_after: int,
    duplicate_job_ids_before: int,
    duplicate_job_ids_after: int,
    duplicate_job_id_examples: list[str],
    categorical_summary: dict[str, dict[str, object]],
    numeric_summary: dict[str, object],
    skills_mismatch_count: int,
    skills_mismatch_examples: list[dict[str, object]],
    date_summary: dict[str, object],
    text_changes: dict[str, int],
    final_dtypes: list[tuple[str, str]],
    final_validation: dict[str, bool],
    output_path: Path,
) -> None:
    numeric_metrics = numeric_summary["metrics"]
    numeric_checks = numeric_summary["checks"]
    lines = [
        "# Step 5 - Data Cleaning and Preprocessing Report",
        "",
        "## Dataset counts",
        "",
        f"- Source worksheet: `{WORKSHEET_NAME}`",
        f"- Original rows and columns: {original_rows:,} rows x {len(original_columns)} columns",
        f"- Cleaned rows and columns: {cleaned_rows:,} rows x {len(cleaned_columns)} columns",
        "- Rows removed: 0",
        f"- Output: `{output_path.as_posix()}` (CSV with header)",
        "- CSV was serialized locally with Pandas after PySpark cleaning because Spark's "
        "Windows writer requires an unavailable permission utility; CSV reload uses PySpark.",
        "",
        "## Missing values",
        "",
        "| Column | Before | After |",
        "|---|---:|---:|",
    ]
    lines.extend(
        f"| `{column}` | {missing_before[column]:,} | {missing_after[column]:,} |"
        for column in original_columns
    )

    lines.extend(
        [
            "",
            "## Duplicates",
            "",
            f"- Exact duplicate rows before cleaning: {exact_duplicates_before:,}",
            f"- Exact duplicate rows after cleaning: {exact_duplicates_after:,}",
            f"- Duplicate job_id groups before cleaning: {duplicate_job_ids_before:,}",
            f"- Duplicate job_id groups after cleaning: {duplicate_job_ids_after:,}",
            "- No rows were removed for duplicate values.",
        ]
    )
    if duplicate_job_id_examples:
        lines.extend(["- Duplicate job_id examples: " + "; ".join(duplicate_job_id_examples)])
    else:
        lines.append("- Duplicate job_id examples: none")

    lines.extend(
        [
            "",
            "## Text standardization",
            "",
            "- Trimmed leading/trailing whitespace and collapsed repeated whitespace in the designated categorical fields and `skills_required`.",
            "- Standardized whitespace around commas in `skills_required`; no skills were removed.",
            "- Preserved all other string fields without modification.",
            "- Preserved capitalization and did not merge company or location entities.",
            "- Numeric values, column names, and column meanings were not changed.",
            "- String values changed:",
        ]
    )
    if text_changes:
        lines.extend(
            f"  - `{column}`: {count:,} value(s)"
            for column, count in sorted(text_changes.items())
        )
    else:
        lines.append("  - No values changed.")

    lines.extend(
        [
            "",
            "## Categorical distinct values before cleaning",
            "",
            "| Column | Distinct values | Most frequent values (count) |",
            "|---|---:|---|",
        ]
    )
    for column, details in categorical_summary.items():
        values = ", ".join(
            f"{_markdown_cell(value)} ({count:,})"
            for value, count in details["top_values"]
        )
        lines.append(
            f"| `{column}` | {details['distinct_count']:,} | {values} |"
        )

    lines.extend(
        [
            "",
            "## Numeric validation",
            "",
            "| Column | Minimum | Maximum |",
            "|---|---:|---:|",
        ]
    )
    for column in NUMERIC_COLUMNS:
        minimum = numeric_metrics[f"{column}_min"]
        maximum = numeric_metrics[f"{column}_max"]
        lines.append(f"| `{column}` | {minimum} | {maximum} |")
    lines.extend(["", "| Check | Rows flagged |", "|---|---:|"])
    lines.extend(
        f"| {label} | {count:,} |" for label, count in numeric_checks.items()
    )
    lines.extend(
        [
            "",
            "- No numeric values were corrected or replaced; flagged values were preserved for review.",
            "- Manual review: experience ranges with minimum greater than maximum:",
        ]
    )
    if numeric_summary["reversed_experience_examples"]:
        lines.extend(
            "  - `"
            + ", ".join(
                f"{key}={_markdown_cell(value)}"
                for key, value in example.items()
            )
            + "`"
            for example in numeric_summary["reversed_experience_examples"]
        )
    else:
        lines.append("  - None")
    lines.append(
        "- Manual review: `experience_raw` ranges that conflict with numeric experience columns:"
    )
    if numeric_summary["raw_range_conflict_examples"]:
        lines.extend(
            "  - `"
            + ", ".join(
                f"{key}={_markdown_cell(value)}"
                for key, value in example.items()
            )
            + "`"
            for example in numeric_summary["raw_range_conflict_examples"]
        )
    else:
        lines.append("  - None")

    lines.extend(
        [
            "",
            "## Date validation",
            "",
            f"- `posted_date_raw`: {int(date_summary['posted_dates_parseable'] or 0):,} values parse as timestamps; "
            f"{original_rows - int(date_summary['posted_dates_parseable'] or 0) - int(date_summary['posted_dates_null'] or 0):,} "
            f"non-null values do not parse as timestamps; "
            f"{int(date_summary['posted_dates_null'] or 0):,} are null.",
            f"- Parseable posted dates later than `scraped_at`: "
            f"{int(date_summary['posted_dates_after_scrape'] or 0):,}.",
            f"- `scraped_at`: {int(date_summary['scraped_at_null'] or 0):,} nulls; "
            f"range {date_summary['scraped_at_min']} to {date_summary['scraped_at_max']}.",
            "- `posted_date_raw` also contains relative, date-range, and availability labels. "
            "No parsed column was added because most values do not represent a single exact date; "
            "the original column was preserved.",
            "",
            "## Skills validation",
            "",
            f"- `skills_count` differs from the number of comma-separated listed skills: "
            f"{skills_mismatch_count:,} row(s).",
            "- `Not Available` and null skill lists were counted as zero listed skills.",
            "- No skills were removed, added, or renamed.",
        ]
    )
    if skills_mismatch_examples:
        lines.append("- Mismatch examples:")
        lines.extend(
            "  - `"
            + ", ".join(
                f"{key}={_markdown_cell(value)}"
                for key, value in example.items()
            )
            + "`"
            for example in skills_mismatch_examples
        )
    else:
        lines.append("- Mismatch examples: none")

    lines.extend(
        [
            "",
            "## Final CSV validation",
            "",
            "| Validation | Result |",
            "|---|---|",
        ]
    )
    lines.extend(
        f"| {name} | {'PASS' if passed else 'FAIL'} |"
        for name, passed in final_validation.items()
    )
    lines.extend(
        [
            "",
            "### Reloaded Spark data types",
            "",
            "```text",
        ]
    )
    lines.extend(f"{column}: {data_type}" for column, data_type in final_dtypes)
    lines.extend(
        [
            "```",
            "",
            "## Issues for manual review",
            "",
        ]
    )
    issue_lines = []
    if numeric_checks["Experience minimum greater than maximum"]:
        issue_lines.append(
            f"- {numeric_checks['Experience minimum greater than maximum']:,} rows have "
            "experience_min_yrs greater than experience_max_yrs."
        )
    if numeric_checks["Experience range conflicts with experience_raw"]:
        issue_lines.append(
            f"- {numeric_checks['Experience range conflicts with experience_raw']:,} rows have "
            "numeric experience values that disagree with a range in experience_raw."
        )
    if int(date_summary["posted_dates_after_scrape"] or 0):
        issue_lines.append(
            f"- {int(date_summary['posted_dates_after_scrape']):,} parseable posted dates "
            "are later than scraped_at."
        )
    if skills_mismatch_count:
        issue_lines.append(
            f"- {skills_mismatch_count:,} rows have a skills_count/listed-skills mismatch."
        )
    if not issue_lines:
        issue_lines.append("- No numeric, date, or skills issues were flagged.")
    lines.extend(issue_lines)
    report_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def run_step5() -> int:
    project_root = Path(__file__).resolve().parents[1]
    dataset_path = project_root / "dataset" / "indian_tech_jobs_2026.xlsx"
    output_path = project_root / "output" / "cleaned_indian_tech_jobs"
    report_path = project_root / "reports" / "step5_data_cleaning_report.md"

    if output_path.exists() and (
        not output_path.is_dir() or any(output_path.iterdir())
    ):
        raise FileExistsError(
            f"Refusing to overwrite existing cleaned dataset: {output_path}"
        )

    spark: SparkSession = create_spark_session()
    original_dataframe = None
    cleaned_dataframe = None
    try:
        _, original_dataframe = load_dataset(spark, dataset_path)
        original_dataframe.cache()
        original_rows = original_dataframe.count()
        original_columns = original_dataframe.columns
        missing_before = _missing_counts(original_dataframe)
        exact_duplicates_before = (
            original_rows - original_dataframe.dropDuplicates().count()
        )
        duplicate_job_ids_before, duplicate_job_id_examples = (
            _duplicate_job_id_groups(original_dataframe)
        )
        categorical_summary = _categorical_summary(original_dataframe)
        numeric_summary = _numeric_summary(original_dataframe)
        date_summary = _date_summary(original_dataframe)

        skills_count_expression = _skill_count_expression()
        skill_mismatches = original_dataframe.filter(
            F.col("skills_count") != skills_count_expression
        )
        skills_mismatch_count = skill_mismatches.count()
        skills_mismatch_examples = [
            row.asDict()
            for row in skill_mismatches.select(
                "job_id",
                "skills_required",
                "skills_count",
                skills_count_expression.alias("counted_skills"),
            )
            .orderBy("job_id")
            .limit(10)
            .collect()
        ]

        cleaned_dataframe, text_changes = _clean_text(original_dataframe)
        cleaned_dataframe.cache()
        cleaned_rows = cleaned_dataframe.count()
        cleaned_columns = cleaned_dataframe.columns
        missing_after = _missing_counts(cleaned_dataframe)
        exact_duplicates_after = (
            cleaned_rows - cleaned_dataframe.dropDuplicates().count()
        )
        duplicate_job_ids_after, _ = _duplicate_job_id_groups(cleaned_dataframe)

        output_path.mkdir(parents=True, exist_ok=True)
        csv_path = output_path / "cleaned_indian_tech_jobs.csv"
        cleaned_dataframe.toPandas().to_csv(
            csv_path,
            index=False,
            na_rep="",
        )
        reloaded_dataframe = (
            spark.read.schema(cleaned_dataframe.schema)
            .option("header", True)
            .option("nullValue", "")
            .option("multiLine", True)
            .option("escape", '"')
            .csv(str(csv_path))
        )
        reloaded_rows = reloaded_dataframe.count()
        reloaded_columns = reloaded_dataframe.columns
        reloaded_missing = _missing_counts(reloaded_dataframe)
        reloaded_dtypes = reloaded_dataframe.dtypes
        reloaded_schema_matches = reloaded_dtypes == cleaned_dataframe.dtypes

        final_validation = {
            "CSV reload succeeded": True,
            "All original rows retained": (
                original_rows == cleaned_rows == reloaded_rows
            ),
            "All original columns and order retained": (
                original_columns == cleaned_columns == reloaded_columns
            ),
            "Column count retained": (
                len(original_columns) == len(cleaned_columns) == len(reloaded_columns)
            ),
            "Column names remain unique": (
                len(reloaded_columns) == len(set(reloaded_columns))
            ),
            "Spark data types retained after CSV reload": reloaded_schema_matches,
            "Missing values retained after cleaning and reload": (
                missing_before == missing_after == reloaded_missing
            ),
            "Missing job_url values retained as null": (
                missing_before.get("job_url", 0)
                == missing_after.get("job_url", 0)
                == reloaded_missing.get("job_url", 0)
            ),
        }

        _write_report(
            report_path=report_path,
            original_rows=original_rows,
            original_columns=original_columns,
            cleaned_rows=cleaned_rows,
            cleaned_columns=cleaned_columns,
            missing_before=missing_before,
            missing_after=reloaded_missing,
            exact_duplicates_before=exact_duplicates_before,
            exact_duplicates_after=exact_duplicates_after,
            duplicate_job_ids_before=duplicate_job_ids_before,
            duplicate_job_ids_after=duplicate_job_ids_after,
            duplicate_job_id_examples=duplicate_job_id_examples,
            categorical_summary=categorical_summary,
            numeric_summary=numeric_summary,
            skills_mismatch_count=skills_mismatch_count,
            skills_mismatch_examples=skills_mismatch_examples,
            date_summary=date_summary,
            text_changes=text_changes,
            final_dtypes=reloaded_dtypes,
            final_validation=final_validation,
            output_path=csv_path.relative_to(project_root),
        )

        print(f"Original dataset: {original_rows:,} rows x {len(original_columns)} columns")
        print(f"Cleaned dataset: {reloaded_rows:,} rows x {len(reloaded_columns)} columns")
        print(f"Exact duplicate rows: {exact_duplicates_before:,} before, {exact_duplicates_after:,} after")
        print(f"Duplicate job_id groups: {duplicate_job_ids_before:,} before, {duplicate_job_ids_after:,} after")
        print(f"Missing values after cleaning/reload: { {k: v for k, v in reloaded_missing.items() if v} }")
        print(f"CSV output: {csv_path}")
        print(f"Cleaning report: {report_path}")
        print("Reloaded schema:")
        reloaded_dataframe.printSchema()
        print("Final validation:")
        for name, passed in final_validation.items():
            print(f"{'PASS' if passed else 'FAIL'}: {name}")
        print(f"Numeric review flags: {numeric_summary['checks']}")
        print(f"Skills count mismatches: {skills_mismatch_count:,}")
        print("SparkSession stopped after the run.")
        return 0 if all(final_validation.values()) else 1
    finally:
        if cleaned_dataframe is not None:
            cleaned_dataframe.unpersist()
        if original_dataframe is not None:
            original_dataframe.unpersist()
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(run_step5())
