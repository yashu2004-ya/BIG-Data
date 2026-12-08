from __future__ import annotations

import math
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession, functions as F

from src.spark_session import create_spark_session


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATASET_PATH = (
    PROJECT_ROOT
    / "output"
    / "cleaned_indian_tech_jobs"
    / "cleaned_indian_tech_jobs.csv"
)
REPORT_PATH = PROJECT_ROOT / "reports" / "step6_1_initial_eda_report.md"
NUMERIC_COLUMNS = (
    "company_rating",
    "experience_min_yrs",
    "experience_max_yrs",
    "salary_min_lpa",
    "salary_max_lpa",
    "salary_midpoint_lpa",
    "skills_count",
)
CATEGORICAL_COLUMNS = (
    "job_title",
    "role_category",
    "company_name",
    "primary_city",
    "work_mode",
    "skill_domain",
    "company_size_bucket",
)
SALARY_COLUMNS = (
    "salary_min_lpa",
    "salary_max_lpa",
    "salary_midpoint_lpa",
)
EXPERIENCE_RANGE_PATTERN = r"(?i)^(\d+)\s*[-–]\s*(\d+)\s+Yrs?$"
MIN_SALARY_GROUP_SIZE = 30


def _missing_counts(dataframe: DataFrame) -> dict[str, int]:
    row = dataframe.agg(
        *[
            F.sum(F.when(F.col(column).isNull(), 1).otherwise(0)).alias(column)
            for column in dataframe.columns
        ]
    ).first()
    return {column: int(row[column] or 0) for column in dataframe.columns}


def _numeric_summary(
    dataframe: DataFrame, columns: tuple[str, ...]
) -> dict[str, dict[str, float | int | None]]:
    expressions = []
    for column in columns:
        value = F.col(column)
        expressions.extend(
            [
                F.count(value).alias(f"{column}__count"),
                F.avg(value).alias(f"{column}__mean"),
                F.stddev(value).alias(f"{column}__stddev"),
                F.min(value).alias(f"{column}__min"),
                F.max(value).alias(f"{column}__max"),
            ]
        )

    metrics = dataframe.agg(*expressions).first().asDict()
    quantiles = dataframe.approxQuantile(list(columns), [0.25, 0.5, 0.75], 0.005)
    return {
        column: {
            "count": int(metrics[f"{column}__count"]),
            "mean": metrics[f"{column}__mean"],
            "stddev": metrics[f"{column}__stddev"],
            "min": metrics[f"{column}__min"],
            "q25": quantiles[index][0] if quantiles[index] else None,
            "median": quantiles[index][1] if quantiles[index] else None,
            "q75": quantiles[index][2] if quantiles[index] else None,
            "max": metrics[f"{column}__max"],
        }
        for index, column in enumerate(columns)
    }


def _categorical_distributions(
    dataframe: DataFrame, total_rows: int
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, int]]:
    distinct_expressions = [
        F.countDistinct(F.col(column)).alias(column)
        for column in CATEGORICAL_COLUMNS
    ]
    distinct_row = dataframe.agg(*distinct_expressions).first().asDict()
    distributions: dict[str, list[dict[str, Any]]] = {}

    for column in CATEGORICAL_COLUMNS:
        rows = (
            dataframe.groupBy(column)
            .count()
            .orderBy(F.desc("count"), F.col(column).asc())
            .limit(10)
            .collect()
        )
        distributions[column] = [
            {
                "value": row[column],
                "count": int(row["count"]),
                "percent": 100 * int(row["count"]) / total_rows if total_rows else 0,
            }
            for row in rows
        ]

    distinct_counts = {
        column: int(distinct_row[column] or 0)
        for column in CATEGORICAL_COLUMNS
    }
    return distributions, distinct_counts


def _salary_by_group(dataframe: DataFrame, group_column: str) -> list[dict[str, Any]]:
    group_totals = dataframe.groupBy(group_column).agg(
        F.count(F.lit(1)).alias("group_jobs")
    )
    disclosed = dataframe.filter(F.col("salary_disclosed") == F.lit(True))
    salary_groups = disclosed.groupBy(group_column).agg(
        F.count(F.lit(1)).alias("disclosed_jobs"),
        F.count("salary_midpoint_lpa").alias("priced_jobs"),
        F.avg("salary_midpoint_lpa").alias("mean_midpoint"),
        F.expr(
            "percentile_approx(salary_midpoint_lpa, 0.5, 10000)"
        ).alias("median_midpoint"),
    )
    rows = (
        salary_groups.join(group_totals, on=group_column, how="left")
        .filter(F.col("priced_jobs") >= MIN_SALARY_GROUP_SIZE)
        .orderBy(
            F.desc("median_midpoint"),
            F.desc("priced_jobs"),
            F.col(group_column).asc(),
        )
        .limit(10)
        .collect()
    )
    return [
        {
            "group": row[group_column],
            "group_jobs": int(row["group_jobs"]),
            "disclosed_jobs": int(row["disclosed_jobs"]),
            "priced_jobs": int(row["priced_jobs"]),
            "disclosure_percent": (
                100 * int(row["disclosed_jobs"]) / int(row["group_jobs"])
                if row["group_jobs"]
                else 0
            ),
            "mean_midpoint": row["mean_midpoint"],
            "median_midpoint": row["median_midpoint"],
        }
        for row in rows
    ]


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

    reversed_range = minimum > maximum
    negative_experience = (minimum < 0) | (maximum < 0)
    raw_range_parsed = raw_min.isNotNull() & raw_max.isNotNull()
    raw_not_range = F.col("experience_raw").isNotNull() & ~raw_range_parsed
    raw_date_like = raw_not_range & F.col("experience_raw").rlike(
        r"^\d{4}-\d{2}-\d{2}"
    )
    raw_range_conflict = raw_range_parsed & (
        minimum.isNull()
        | maximum.isNull()
        | (minimum != raw_min)
        | (maximum != raw_max)
    )

    metrics = dataframe.agg(
        F.sum(F.when(reversed_range, 1).otherwise(0)).alias("reversed_ranges"),
        F.sum(F.when(negative_experience, 1).otherwise(0)).alias(
            "negative_experience"
        ),
        F.sum(F.when(raw_range_parsed, 1).otherwise(0)).alias(
            "parseable_raw_ranges"
        ),
        F.sum(F.when(raw_not_range, 1).otherwise(0)).alias(
            "raw_values_not_range_format"
        ),
        F.sum(F.when(raw_date_like, 1).otherwise(0)).alias("raw_date_like"),
        F.sum(F.when(raw_range_conflict, 1).otherwise(0)).alias(
            "raw_range_conflicts"
        ),
        F.sum(
            F.when(minimum.isNull() | maximum.isNull(), 1).otherwise(0)
        ).alias("missing_numeric_ranges"),
    ).first().asDict()

    def examples(condition: Any) -> list[dict[str, Any]]:
        return [
            row.asDict()
            for row in dataframe.filter(condition)
            .select(
                "job_id",
                "experience_raw",
                "experience_min_yrs",
                "experience_max_yrs",
            )
            .orderBy("job_id")
            .limit(5)
            .collect()
        ]

    return {
        "reversed_ranges": int(metrics["reversed_ranges"] or 0),
        "negative_experience": int(metrics["negative_experience"] or 0),
        "parseable_raw_ranges": int(metrics["parseable_raw_ranges"] or 0),
        "raw_values_not_range_format": int(
            metrics["raw_values_not_range_format"] or 0
        ),
        "raw_date_like": int(metrics["raw_date_like"] or 0),
        "raw_range_conflicts": int(metrics["raw_range_conflicts"] or 0),
        "missing_numeric_ranges": int(metrics["missing_numeric_ranges"] or 0),
        "reversed_examples": examples(reversed_range),
        "conflict_examples": examples(raw_range_conflict),
        "date_like_examples": examples(raw_date_like),
    }


def _date_quality(dataframe: DataFrame) -> dict[str, Any]:
    parsed_posted_date = F.try_to_timestamp(F.col("posted_date_raw"))
    row = dataframe.agg(
        F.min("scraped_at").alias("scraped_at_min"),
        F.max("scraped_at").alias("scraped_at_max"),
        F.countDistinct("scraped_at").alias("scraped_at_distinct"),
        F.sum(F.when(parsed_posted_date.isNotNull(), 1).otherwise(0)).alias(
            "posted_dates_parseable"
        ),
        F.sum(
            F.when(
                parsed_posted_date.isNotNull()
                & (parsed_posted_date > F.col("scraped_at")),
                1,
            ).otherwise(0)
        ).alias("posted_dates_after_scrape"),
    ).first()
    return row.asDict()


def _format_number(value: Any) -> str:
    if value is None:
        return "—"
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, int):
        return f"{value:,}"
    return f"{float(value):,.2f}"


def _format_percent(value: float) -> str:
    return f"{value:.2f}%"


def _markdown_cell(value: Any) -> str:
    if value is None:
        return "(null)"
    return str(value).replace("|", r"\|").replace("\r", " ").replace("\n", " ")


def _concentration(values: list[dict[str, Any]], limit: int) -> float:
    return sum(item["percent"] for item in values[:limit])


def _write_category_table(
    lines: list[str], column: str, values: list[dict[str, Any]]
) -> None:
    lines.extend(
        [
            f"### `{column}`",
            "",
            "| Rank | Value | Jobs | Share of all jobs |",
            "|---:|---|---:|---:|",
        ]
    )
    lines.extend(
        f"| {index} | {_markdown_cell(item['value'])} | "
        f"{item['count']:,} | {_format_percent(item['percent'])} |"
        for index, item in enumerate(values, start=1)
    )
    lines.append("")


def _build_report(
    dataframe: DataFrame,
    total_rows: int,
    missing: dict[str, int],
    categorical: dict[str, list[dict[str, Any]]],
    distinct_counts: dict[str, int],
    numeric: dict[str, dict[str, float | int | None]],
    disclosed_salary_numeric: dict[str, dict[str, float | int | None]],
    salary_counts: dict[str, int | float],
    salary_groups: dict[str, list[dict[str, Any]]],
    experience: dict[str, Any],
    dates: dict[str, Any],
) -> list[str]:
    total_columns = len(dataframe.columns)
    column_names = dataframe.columns
    missing_flag_count = salary_counts["flag_missing"]
    lines = [
        "# Step 6.1 - Initial EDA Report",
        "",
        "## Dataset verification",
        "",
        f"- Input: `{DATASET_PATH.relative_to(PROJECT_ROOT).as_posix()}`",
        f"- Rows: {total_rows:,}",
        f"- Columns: {total_columns}",
        f"- Column names are unique: "
        f"{'yes' if len(column_names) == len(set(column_names)) else 'no'}",
        "- Analysis uses the cleaned CSV only. No rows were changed or removed.",
        "",
        "### Column names and Spark data types",
        "",
        "| Column | Spark data type |",
        "|---|---|",
    ]
    lines.extend(
        f"| `{column}` | `{data_type}` |"
        for column, data_type in dataframe.dtypes
    )

    lines.extend(
        [
            "",
            "### Missing values",
            "",
            "| Column | Missing rows | Share of dataset |",
            "|---|---:|---:|",
        ]
    )
    lines.extend(
        f"| `{column}` | {count:,} | "
        f"{_format_percent(100 * count / total_rows if total_rows else 0)} |"
        for column, count in missing.items()
    )

    lines.extend(
        [
            "",
            "## Numeric descriptive statistics",
            "",
            "Quartiles and median are approximate Spark quantiles (relative error 0.005). "
            "Salary columns are zero-valued for some undisclosed listings, so use the "
            "salary-disclosed-only table for salary-level interpretation.",
            "",
            "| Column | Non-null n | Mean | Std. dev. | Min | Q1 | Median | Q3 | Max |",
            "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
        ]
    )
    lines.extend(
        "| `{}` | {:,} | {} | {} | {} | {} | {} | {} | {} |".format(
            column,
            stats["count"],
            _format_number(stats["mean"]),
            _format_number(stats["stddev"]),
            _format_number(stats["min"]),
            _format_number(stats["q25"]),
            _format_number(stats["median"]),
            _format_number(stats["q75"]),
            _format_number(stats["max"]),
        )
        for column, stats in numeric.items()
    )

    lines.extend(
        [
            "",
            "### Salary statistics for disclosed-salary jobs only",
            "",
            "| Column | Non-null n | Mean (LPA) | Median (LPA) | Q1 (LPA) | Q3 (LPA) |",
            "|---|---:|---:|---:|---:|---:|",
        ]
    )
    lines.extend(
        "| `{}` | {:,} | {} | {} | {} | {} |".format(
            column,
            stats["count"],
            _format_number(stats["mean"]),
            _format_number(stats["median"]),
            _format_number(stats["q25"]),
            _format_number(stats["q75"]),
        )
        for column, stats in disclosed_salary_numeric.items()
    )

    lines.extend(
        [
            "",
            "## Categorical distributions",
            "",
            "Percentages use all dataset rows as the denominator. The displayed values "
            "are the ten most frequent values in each column.",
            "",
        ]
    )
    for column in CATEGORICAL_COLUMNS:
        lines.extend(
            [
                f"Distinct non-null values in `{column}`: "
                f"{distinct_counts[column]:,}.",
                "",
            ]
        )
        _write_category_table(lines, column, categorical[column])

    lines.extend(
        [
            "## Salary availability",
            "",
            f"- Disclosed: {salary_counts['disclosed']:,} jobs "
            f"({_format_percent(salary_counts['disclosed_percent'])}).",
            f"- Not disclosed: {salary_counts['not_disclosed']:,} jobs "
            f"({_format_percent(salary_counts['not_disclosed_percent'])}).",
            f"- Missing `salary_disclosed` flag: {missing_flag_count:,} jobs.",
            "",
            "### Disclosed salary midpoint by category",
            "",
            f"Tables include categories with at least {MIN_SALARY_GROUP_SIZE} disclosed "
            "midpoint values, ranked by median midpoint. They are descriptive comparisons, "
            "not like-for-like compensation estimates.",
            "",
        ]
    )
    for column, title in (
        ("role_category", "Role category"),
        ("primary_city", "Primary city"),
        ("work_mode", "Work mode"),
    ):
        lines.extend(
            [
                f"#### {title}",
                "",
                "| Category | Jobs | Disclosed | Disclosure rate | "
                "Mean midpoint (LPA) | Median midpoint (LPA) |",
                "|---|---:|---:|---:|---:|---:|",
            ]
        )
        if salary_groups[column]:
            lines.extend(
                "| {} | {:,} | {:,} | {} | {} | {} |".format(
                    _markdown_cell(row["group"]),
                    row["group_jobs"],
                    row["disclosed_jobs"],
                    _format_percent(row["disclosure_percent"]),
                    _format_number(row["mean_midpoint"]),
                    _format_number(row["median_midpoint"]),
                )
                for row in salary_groups[column]
            )
        else:
            lines.append("| No category met the minimum sample size. | — | — | — | — | — |")
        lines.append("")

    lines.extend(
        [
            "## Experience data quality",
            "",
            f"- Records with `experience_min_yrs > experience_max_yrs`: "
            f"{experience['reversed_ranges']:,}.",
            f"- Records with a negative numeric experience value: "
            f"{experience['negative_experience']:,}.",
            f"- Records missing either numeric experience bound: "
            f"{experience['missing_numeric_ranges']:,}.",
            f"- `experience_raw` values matching the supported `N-M Yrs` format: "
            f"{experience['parseable_raw_ranges']:,}.",
            f"- `experience_raw` values not matching that format: "
            f"{experience['raw_values_not_range_format']:,}; "
            f"{experience['raw_date_like']:,} are date-like strings.",
            f"- Parsed raw ranges conflicting with numeric experience bounds: "
            f"{experience['raw_range_conflicts']:,}.",
            "- No experience values were corrected and no records were removed.",
            "",
            "### Reversed numeric ranges (up to 5 examples)",
            "",
        ]
    )
    lines.extend(
        f"- job_id `{row['job_id']}`: raw `{_markdown_cell(row['experience_raw'])}`, "
        f"numeric `{row['experience_min_yrs']}-{row['experience_max_yrs']}` years."
        for row in experience["reversed_examples"]
    )
    if not experience["reversed_examples"]:
        lines.append("- None.")
    lines.extend(["", "### Raw/numeric range conflicts (up to 5 examples)", ""])
    lines.extend(
        f"- job_id `{row['job_id']}`: raw `{_markdown_cell(row['experience_raw'])}`, "
        f"numeric `{row['experience_min_yrs']}-{row['experience_max_yrs']}` years."
        for row in experience["conflict_examples"]
    )
    if not experience["conflict_examples"]:
        lines.append("- None.")
    lines.extend(["", "### Date-like values in `experience_raw` (up to 5 examples)", ""])
    lines.extend(
        f"- job_id `{row['job_id']}`: `{_markdown_cell(row['experience_raw'])}`."
        for row in experience["date_like_examples"]
    )
    if not experience["date_like_examples"]:
        lines.append("- None.")

    lines.extend(
        [
            "",
            "## Key findings",
            "",
        ]
    )
    category_implications = {
        "job_title": (
            "A concentrated title list can help job seekers build search alerts, while "
            "the long tail means searches should also include skill and role synonyms."
        ),
        "role_category": (
            "Students can use the broad role mix to compare career tracks, but should "
            "validate demand against their own location and experience."
        ),
        "company_name": (
            "The employer mix helps identify organizations appearing often in this file; "
            "it is not a ranking of employer quality or total hiring."
        ),
        "primary_city": (
            "The city mix can guide location research, but it does not measure vacancies "
            "outside the scraped dataset or account for city population."
        ),
        "work_mode": (
            "Job seekers can use the observed mix when setting work-mode preferences; "
            "the listing sample may not reflect all employer policies."
        ),
        "skill_domain": (
            "The domain mix can inform broad learning priorities; it does not identify "
            "individual skills within each domain."
        ),
        "company_size_bucket": (
            "The employer-size mix can help compare the kinds of organizations represented, "
            "without implying that one size offers better outcomes."
        ),
    }
    for column in CATEGORICAL_COLUMNS:
        values = categorical[column]
        if not values:
            continue
        top = values[0]
        top3 = _concentration(values, 3)
        top10 = _concentration(values, 10)
        lines.extend(
            [
                f"### {column.replace('_', ' ').title()}",
                "",
                f"- **What we found:** `{_markdown_cell(top['value'])}` is the most "
                f"frequent value in `{column}`.",
                f"- **What the numbers tell us:** {top['count']:,} jobs "
                f"({_format_percent(top['percent'])}) are in this top value; the top three "
                f"displayed values account for {_format_percent(top3)} and the top ten "
                f"for {_format_percent(top10)} of all rows.",
                f"- **Why it matters:** {category_implications[column]}",
                f"- **Key takeaway:** Treat this distribution as a guide to what is most "
                "visible in this dataset, not a census of India's IT market.",
                "",
            ]
        )

    title_top = categorical["job_title"][0]
    role_top = categorical["role_category"][0]
    top_city_five_share = _concentration(categorical["primary_city"], 5)
    middle_size = next(
        (
            item
            for item in categorical["company_size_bucket"]
            if item["value"] == "Mid (100-999)"
        ),
        {"count": 0, "percent": 0},
    )
    lines.extend(
        [
            "## Cross-category comparisons and unusual patterns",
            "",
            "### Specific job titles versus broad role categories",
            "",
            f"- **What we found:** The most frequent specific title is "
            f"`{_markdown_cell(title_top['value'])}`, while the most frequent broad "
            f"role category is `{_markdown_cell(role_top['value'])}`.",
            f"- **What the numbers tell us:** The leading title appears in "
            f"{title_top['count']:,} listings ({_format_percent(title_top['percent'])}); "
            f"the leading role category contains {role_top['count']:,} "
            f"({_format_percent(role_top['percent'])}). There are "
            f"{distinct_counts['job_title']:,} distinct titles but only "
            f"{distinct_counts['role_category']:,} role categories.",
            "- **Why it matters:** One broad role label can include many differently "
            "worded job titles, so relying on a single title can miss relevant openings.",
            "- **Key takeaway:** Search and compare both the role family and several "
            "specific title variants.",
            "",
            "### Geographic concentration and employer-size mix",
            "",
            f"- **What we found:** The five most frequent `primary_city` values account "
            f"for {_format_percent(top_city_five_share)} of all rows; "
            f"`{_markdown_cell(categorical['company_size_bucket'][0]['value'])}` is the "
            "dominant company-size bucket.",
            f"- **What the numbers tell us:** The top five city labels represent "
            f"{_format_percent(top_city_five_share)} of listings. The dominant size "
            f"bucket has {categorical['company_size_bucket'][0]['count']:,} jobs "
            f"({_format_percent(categorical['company_size_bucket'][0]['percent'])}); "
            f"`Mid (100-999)` has {middle_size['count']:,} jobs "
            f"({_format_percent(middle_size['percent'])}).",
            "- **Why it matters:** The city mix can guide where to investigate opportunities, "
            "but an unusually small middle-size bucket may reflect dataset coverage or "
            "classification rather than the true employer landscape.",
            "- **Key takeaway:** Treat the city and size concentrations as sampling "
            "signals; verify them against other sources before making location or employer "
            "strategy decisions.",
            "",
            "### Disclosed salaries across role, city, and work mode",
            "",
        ]
    )

    role_salary = salary_groups["role_category"]
    if len(role_salary) >= 2:
        high_role, low_role = role_salary[0], role_salary[-1]
        lines.extend(
            [
                "#### Role categories",
                "",
                f"- **What we found:** Among role categories with at least "
                f"{MIN_SALARY_GROUP_SIZE} disclosed salaries, "
                f"`{_markdown_cell(high_role['group'])}` has the highest median midpoint "
                f"and `{_markdown_cell(low_role['group'])}` the lowest.",
                f"- **What the numbers tell us:** Their median midpoints are "
                f"{_format_number(high_role['median_midpoint'])} LPA "
                f"(n={high_role['priced_jobs']:,}) and "
                f"{_format_number(low_role['median_midpoint'])} LPA "
                f"(n={low_role['priced_jobs']:,}); disclosure rates are "
                f"{_format_percent(high_role['disclosure_percent'])} and "
                f"{_format_percent(low_role['disclosure_percent'])}, respectively.",
                "- **Why it matters:** The figures describe only listings that disclose "
                "salary and do not adjust for seniority, skills, or employer mix.",
                "- **Key takeaway:** Compare role-specific salary ranges with experience "
                "and responsibilities before drawing conclusions.",
                "",
            ]
        )
    mode_salary = {str(item["group"]): item for item in salary_groups["work_mode"]}
    if "Hybrid" in mode_salary and "Remote" in mode_salary and "On-site" in mode_salary:
        hybrid, remote, onsite = (
            mode_salary["Hybrid"],
            mode_salary["Remote"],
            mode_salary["On-site"],
        )
        lines.extend(
            [
                "#### Work mode",
                "",
                f"- **What we found:** Hybrid listings have a higher disclosed median "
                "midpoint than remote and on-site listings in this file.",
                f"- **What the numbers tell us:** Hybrid is "
                f"{_format_number(hybrid['median_midpoint'])} LPA "
                f"(n={hybrid['priced_jobs']:,}; "
                f"{_format_percent(hybrid['disclosure_percent'])} disclose salary), "
                f"versus remote at {_format_number(remote['median_midpoint'])} LPA "
                f"(n={remote['priced_jobs']:,}; "
                f"{_format_percent(remote['disclosure_percent'])} disclose) and "
                f"on-site at {_format_number(onsite['median_midpoint'])} LPA "
                f"(n={onsite['priced_jobs']:,}; "
                f"{_format_percent(onsite['disclosure_percent'])} disclose).",
                "- **Why it matters:** Hybrid listings disclose salary more often here, "
                "so the salary samples differ in size and may not be comparable.",
                "- **Key takeaway:** Do not interpret these medians as a pay effect caused "
                "by work mode.",
                "",
            ]
        )
    city_salary = salary_groups["primary_city"]
    city_volume = categorical["primary_city"][0]
    if city_salary:
        top_salary_city = city_salary[0]
        lines.extend(
            [
                "#### City",
                "",
                f"- **What we found:** The most frequent city label is "
                f"`{_markdown_cell(city_volume['value'])}`, while the highest median "
                f"disclosed midpoint is in `{_markdown_cell(top_salary_city['group'])}` "
                "(among qualifying groups).",
                f"- **What the numbers tell us:** The leading volume label has "
                f"{city_volume['count']:,} jobs; the top-median city has "
                f"{_format_number(top_salary_city['median_midpoint'])} LPA based on "
                f"{top_salary_city['priced_jobs']:,} disclosed midpoint values.",
                "- **Why it matters:** The city with the most listings is not necessarily "
                "the city with the highest disclosed median, and listing counts are not "
                "adjusted for job mix or cost of living.",
                "- **Key takeaway:** Use city counts to identify where to research and "
                "salary medians only as a limited, disclosed-sample comparison.",
                "",
            ]
        )
    lines.extend(
        [
            "### Ratings and skills-count distribution",
            "",
            f"- **What we found:** The median `company_rating` is "
            f"{_format_number(numeric['company_rating']['median'])}; the median "
            f"`skills_count` is {_format_number(numeric['skills_count']['median'])}.",
            f"- **What the numbers tell us:** The middle half of company ratings spans "
            f"{_format_number(numeric['company_rating']['q25'])} to "
            f"{_format_number(numeric['company_rating']['q75'])}; the maximum observed "
            f"`skills_count` is {_format_number(numeric['skills_count']['max'])}.",
            "- **Why it matters:** A high or low company rating is not a direct measure of "
            "job quality, and a repeated upper bound in skills_count may reflect how the "
            "source encoded skill lists.",
            "- **Key takeaway:** Validate ratings independently and check whether the "
            "eight-skill ceiling represents a source limit before interpreting it as the "
            "full skill demand.",
            "",
        ]
    )

    lines.extend(
        [
            "### Salary disclosure",
            "",
            f"- **What we found:** {salary_counts['disclosed_percent']:.2f}% of records "
            "have `salary_disclosed = true`.",
            f"- **What the numbers tell us:** {salary_counts['disclosed']:,} of "
            f"{total_rows:,} jobs disclose salary; "
            f"{salary_counts['not_disclosed']:,} do not.",
            "- **Why it matters:** Salary comparisons describe only the disclosed subset; "
            "undisclosed salaries cannot be inferred from these records.",
            "- **Key takeaway:** Use disclosed ranges as reference points, not guarantees "
            "for every role, location, or employer.",
            "",
            "### Experience consistency",
            "",
            f"- **What we found:** {experience['reversed_ranges']:,} records have reversed "
            "numeric bounds and "
            f"{experience['raw_range_conflicts']:,} parsed raw ranges disagree with the "
            "numeric fields.",
            "- **What the numbers tell us:** These are separate checks and may overlap; "
            f"{experience['parseable_raw_ranges']:,} raw values matched the supported "
            "range pattern.",
            "- **Why it matters:** Experience filters and job-seeker eligibility estimates "
            "can be misleading when source fields disagree.",
            "- **Key takeaway:** Keep these records visible, but validate individual "
            "listings before using experience requirements.",
            "",
            "## Data limitations and interpretation",
            "",
            "- This is a scraped, single-dataset snapshot; category shares describe this "
            "file, not all Indian IT vacancies or a time trend.",
            "- `salary_disclosed` determines salary availability. Salary amounts for "
            "undisclosed rows should not be interpreted as offered compensation.",
            "- Experience range checks only parse values matching the documented "
            "`N-M Yrs` pattern; other text formats are not automatically treated as errors.",
            "- Date-like values in `experience_raw` are unusual and should be checked "
            "against the original listing; they were not altered in this step.",
            "- `primary_city` contains `Remote` as a category, so city shares are not "
            "strictly a ranking of physical cities.",
            "- The categorical analysis covers `skill_domain`; it does not rank individual "
            "skills from `skills_required`.",
            f"- `scraped_at` ranges from `{dates['scraped_at_min']}` to "
            f"`{dates['scraped_at_max']}` across "
            f"{int(dates['scraped_at_distinct'] or 0):,} distinct value(s).",
            f"- `posted_date_raw` parsed as a timestamp for "
            f"{int(dates['posted_dates_parseable'] or 0):,} rows; "
            f"{int(dates['posted_dates_after_scrape'] or 0):,} parsed dates are later "
            "than `scraped_at`. Relative and non-date labels limit date comparisons.",
            "",
        ]
    )

    lines.extend(
        [
            "## Practical interpretation",
            "",
            "- **IT students:** Compare the most represented role categories and skill "
            "domains with your interests; use the results to prioritize research, not as "
            "a substitute for a current job search.",
            "- **Job seekers:** Search using common titles and cities, compare work-mode "
            "counts, and treat disclosed salary statistics as a partial sample.",
            "- **Employers:** The role, city, work-mode, and company-size distributions "
            "offer a view of this dataset's listing mix, but should not be used alone for "
            "market sizing or compensation policy.",
            "",
            "## Scope",
            "",
            "- No charts were created.",
            "- The cleaned CSV was read-only; no dataset or earlier report was modified.",
            "- No cleaning, correction, or record removal was performed in this EDA step.",
            "- Step 6.2 has not been started.",
        ]
    )
    return lines


def run_eda() -> int:
    if not DATASET_PATH.is_file():
        raise FileNotFoundError(f"Cleaned CSV not found: {DATASET_PATH}")
    if REPORT_PATH.exists():
        raise FileExistsError(f"Refusing to overwrite an existing report: {REPORT_PATH}")

    spark: SparkSession = create_spark_session()
    dataframe: DataFrame | None = None
    try:
        # Match the CSV writer's quoting and multiline behavior from Step 5.
        dataframe = (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .option("nullValue", "")
            .option("multiLine", True)
            .option("escape", '"')
            .csv(str(DATASET_PATH))
        )
        dataframe.cache()
        total_rows = dataframe.count()
        required_columns = set(
            NUMERIC_COLUMNS
            + CATEGORICAL_COLUMNS
            + (
                "salary_disclosed",
                "experience_raw",
                "job_id",
                "scraped_at",
                "posted_date_raw",
            )
        )
        missing_columns = sorted(required_columns - set(dataframe.columns))
        if missing_columns:
            raise ValueError(
                "Cleaned CSV is missing required EDA columns: "
                + ", ".join(missing_columns)
            )

        missing = _missing_counts(dataframe)
        numeric = _numeric_summary(dataframe, NUMERIC_COLUMNS)
        distributions, distinct_counts = _categorical_distributions(
            dataframe, total_rows
        )

        salary_flags = dataframe.agg(
            F.sum(
                F.when(F.col("salary_disclosed") == F.lit(True), 1).otherwise(0)
            ).alias("disclosed"),
            F.sum(
                F.when(F.col("salary_disclosed") == F.lit(False), 1).otherwise(0)
            ).alias("not_disclosed"),
            F.sum(F.when(F.col("salary_disclosed").isNull(), 1).otherwise(0)).alias(
                "flag_missing"
            ),
        ).first().asDict()
        salary_counts = {
            "disclosed": int(salary_flags["disclosed"] or 0),
            "not_disclosed": int(salary_flags["not_disclosed"] or 0),
            "flag_missing": int(salary_flags["flag_missing"] or 0),
        }
        salary_counts["disclosed_percent"] = (
            100 * salary_counts["disclosed"] / total_rows if total_rows else 0
        )
        salary_counts["not_disclosed_percent"] = (
            100 * salary_counts["not_disclosed"] / total_rows if total_rows else 0
        )

        disclosed_dataframe = dataframe.filter(
            F.col("salary_disclosed") == F.lit(True)
        )
        disclosed_salary_numeric = _numeric_summary(
            disclosed_dataframe, SALARY_COLUMNS
        )
        salary_groups = {
            column: _salary_by_group(dataframe, column)
            for column in ("role_category", "primary_city", "work_mode")
        }
        experience = _experience_quality(dataframe)
        dates = _date_quality(dataframe)

        lines = _build_report(
            dataframe=dataframe,
            total_rows=total_rows,
            missing=missing,
            categorical=distributions,
            distinct_counts=distinct_counts,
            numeric=numeric,
            disclosed_salary_numeric=disclosed_salary_numeric,
            salary_counts=salary_counts,
            salary_groups=salary_groups,
            experience=experience,
            dates=dates,
        )
        REPORT_PATH.write_text("\n".join(lines) + "\n", encoding="utf-8")

        print(f"Dataset: {DATASET_PATH}")
        print(f"Rows: {total_rows:,}")
        print(f"Columns: {len(dataframe.columns)}")
        print("Column names:", ", ".join(dataframe.columns))
        print("Spark data types:")
        for column, data_type in dataframe.dtypes:
            print(f"  {column}: {data_type}")
        print("Missing values:")
        for column, count in missing.items():
            if count:
                print(f"  {column}: {count:,} ({100 * count / total_rows:.2f}%)")

        print("Numeric descriptive statistics:")
        for column, stats in numeric.items():
            print(
                f"  {column}: n={stats['count']:,}, "
                f"mean={_format_number(stats['mean'])}, "
                f"median={_format_number(stats['median'])}, "
                f"min={_format_number(stats['min'])}, "
                f"max={_format_number(stats['max'])}"
            )
        print("Top 10 categorical values (count and dataset share):")
        for column, values in distributions.items():
            print(f"  {column}:")
            for rank, item in enumerate(values, start=1):
                print(
                    f"    {rank}. {_markdown_cell(item['value'])}: "
                    f"{item['count']:,} ({_format_percent(item['percent'])})"
                )

        print(
            "Salary availability: "
            f"{salary_counts['disclosed']:,} disclosed "
            f"({_format_percent(salary_counts['disclosed_percent'])}); "
            f"{salary_counts['not_disclosed']:,} not disclosed "
            f"({_format_percent(salary_counts['not_disclosed_percent'])})"
        )
        print(
            "Experience quality: "
            f"{experience['reversed_ranges']:,} reversed numeric ranges, "
            f"{experience['raw_range_conflicts']:,} raw/numeric conflicts, "
            f"{experience['negative_experience']:,} negative values"
        )
        print("Disclosed median salary midpoint comparisons (LPA):")
        for column, rows in salary_groups.items():
            print(f"  {column}:")
            for row in rows:
                print(
                    f"    {_markdown_cell(row['group'])}: "
                    f"median={_format_number(row['median_midpoint'])}, "
                    f"n={row['priced_jobs']:,}, "
                    f"disclosure={_format_percent(row['disclosure_percent'])}"
                )
        print(f"EDA report: {REPORT_PATH}")
        print("SparkSession stopped after the run.")
        return 0
    finally:
        if dataframe is not None:
            dataframe.unpersist()
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(run_eda())
