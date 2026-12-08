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
REPORT_PATH = PROJECT_ROOT / "reports" / "step6_5_company_analysis.md"
CHART_DIRECTORY = PROJECT_ROOT / "visualizations" / "step6_5"
EXPECTED_ROWS = 23_201
EXPECTED_COLUMNS = 32
COMPANY_SIZE_CATEGORIES = (
    "Small/Startup (<100)",
    "Mid (100-999)",
    "Large (1000+)",
)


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


def _fmt_rating(value: float | None) -> str:
    return "N/A" if value is None else f"{value:.2f}"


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


def _valid_rating() -> F.Column:
    rating = F.col("company_rating")
    return (
        rating.isNotNull()
        & ~F.isnan(rating)
        & rating.between(1.0, 5.0)
    )


def _top_company_rows(dataframe: DataFrame) -> list[dict[str, Any]]:
    named = dataframe.withColumn("_company", F.trim(F.col("company_name"))).filter(
        F.col("_company").isNotNull() & (F.col("_company") != "")
    )
    rows = (
        named.groupBy("_company")
        .agg(
            F.count(F.lit(1)).alias("listings"),
            F.avg(
                F.when(_valid_rating(), F.col("company_rating"))
            ).alias("average_rating"),
            F.sum(F.when(_valid_rating(), 1).otherwise(0)).alias(
                "rated_listings"
            ),
        )
        .orderBy(F.desc("listings"), F.asc("_company"))
        .limit(10)
        .collect()
    )
    return [
        {
            "company": str(row["_company"]),
            "listings": int(row["listings"]),
            "average_rating": (
                float(row["average_rating"])
                if row["average_rating"] is not None
                else None
            ),
            "rated_listings": int(row["rated_listings"]),
        }
        for row in rows
    ]


def _company_size_rows(dataframe: DataFrame) -> list[dict[str, Any]]:
    category = F.trim(F.col("company_size_bucket"))
    normalized = F.when(
        F.col("company_size_bucket").isNull() | (category == ""),
        "Unclassified",
    ).when(category.isin(*COMPANY_SIZE_CATEGORIES), category).otherwise(
        "Unclassified"
    )
    rows = (
        dataframe.withColumn("_size_category", normalized)
        .groupBy("_size_category")
        .count()
        .orderBy(F.desc("count"), F.asc("_size_category"))
        .collect()
    )
    return [
        {"category": str(row["_size_category"]), "listings": int(row["count"])}
        for row in rows
    ]


def _unclassified_size_values(dataframe: DataFrame) -> list[tuple[str, int]]:
    category = F.trim(F.col("company_size_bucket"))
    rows = (
        dataframe.filter(
            F.col("company_size_bucket").isNull()
            | (category == "")
            | ~category.isin(*COMPANY_SIZE_CATEGORIES)
        )
        .groupBy("company_size_bucket")
        .count()
        .orderBy(F.desc("count"), F.asc("company_size_bucket"))
        .limit(10)
        .collect()
    )
    return [
        (
            "Missing / blank"
            if row["company_size_bucket"] is None
            else str(row["company_size_bucket"]),
            int(row["count"]),
        )
        for row in rows
    ]


def _validate_png(path: Path) -> None:
    contents = path.read_bytes()
    if len(contents) < 24 or contents[:8] != b"\x89PNG\r\n\x1a\n":
        raise ValueError(f"Chart is not a valid PNG: {path}")
    width, height = struct.unpack(">II", contents[16:24])
    if width <= 0 or height <= 0:
        raise ValueError(f"Chart has invalid dimensions: {path}")


def _save_chart(path: Path) -> None:
    plt.savefig(path, dpi=160, bbox_inches="tight")
    plt.close()
    _validate_png(path)


def _create_charts(
    total_rows: int,
    company_rows: list[dict[str, Any]],
    size_rows: list[dict[str, Any]],
) -> list[Path]:
    CHART_DIRECTORY.mkdir(parents=True, exist_ok=True)
    chart_paths: list[Path] = []

    fig, axis = plt.subplots(figsize=(11, 6))
    labels = [row["company"] for row in company_rows][::-1]
    listings = [row["listings"] for row in company_rows][::-1]
    positions = list(range(len(labels)))
    axis.hlines(positions, 0, listings, color="#9bb7cb", linewidth=1.8)
    axis.scatter(listings, positions, color="#245c7a", s=42, zorder=2)
    axis.set_yticks(positions, labels)
    axis.set_title("Top 10 Companies by Job Listings")
    axis.set_xlabel("Job listings (count)")
    axis.set_ylabel("Company")
    axis.grid(axis="x", alpha=0.25)
    maximum_count = max(listings, default=0)
    axis.set_xlim(0, maximum_count * 1.18 if maximum_count else 1)
    for position, count in zip(positions, listings):
        axis.text(
            count + maximum_count * 0.015,
            position,
            f"{count:,}",
            va="center",
            fontsize=9,
        )
    fig.tight_layout()
    path = CHART_DIRECTORY / "top_10_companies_by_listings.png"
    _save_chart(path)
    chart_paths.append(path)

    fig, axis = plt.subplots(figsize=(10, 5))
    labels = [row["category"] for row in size_rows]
    counts = [row["listings"] for row in size_rows]
    wedges, _, _ = axis.pie(
        counts,
        labels=None,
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
            for label, count in zip(labels, counts)
        ],
        title="Company size category",
        loc="center left",
        bbox_to_anchor=(1, 0.5),
        frameon=False,
    )
    axis.set_title("Job Listings by Company Size Category")
    axis.axis("equal")
    fig.tight_layout()
    path = CHART_DIRECTORY / "job_listings_by_company_size.png"
    _save_chart(path)
    chart_paths.append(path)

    rated_rows = [
        row for row in company_rows if row["average_rating"] is not None
    ]
    if rated_rows:
        fig, axis = plt.subplots(figsize=(11, 6))
        ordered_rows = rated_rows[::-1]
        labels = [row["company"] for row in ordered_rows]
        ratings = [float(row["average_rating"]) for row in ordered_rows]
        positions = list(range(len(labels)))
        axis.hlines(positions, 0, ratings, color="#f0c58d", linewidth=1.8)
        axis.scatter(ratings, positions, color="#cf8120", s=42, zorder=2)
        axis.set_yticks(positions, labels)
        axis.set_xlim(0, 5)
        axis.set_title("Average Company Rating for the Top 10 Companies")
        axis.set_xlabel("Average rating (scale: 1 to 5)")
        axis.set_ylabel("Company")
        axis.grid(axis="x", alpha=0.25)
        for position, row, rating in zip(positions, ordered_rows, ratings):
            label_x = rating - 0.06 if rating >= 4.2 else rating + 0.06
            axis.text(
                label_x,
                position,
                f'{rating:.2f} (n={row["rated_listings"]:,})',
                ha="right" if rating >= 4.2 else "left",
                va="center",
                fontsize=8,
            )
        fig.tight_layout()
        path = CHART_DIRECTORY / "average_rating_top_10_companies.png"
        _save_chart(path)
        chart_paths.append(path)

    return chart_paths


def _build_report(
    total_rows: int,
    total_columns: int,
    source_hash_before: str,
    source_hash_after: str,
    unique_companies: int,
    missing_company_names: int,
    blank_company_names: int,
    missing_ratings: int,
    invalid_ratings: int,
    valid_ratings: int,
    company_rows: list[dict[str, Any]],
    size_rows: list[dict[str, Any]],
    unclassified_size_values: list[tuple[str, int]],
    chart_paths: list[Path],
) -> str:
    top10_listings = sum(row["listings"] for row in company_rows)
    company_total = company_rows[0]["listings"] if company_rows else 0
    top_rated_company = max(
        (row for row in company_rows if row["average_rating"] is not None),
        key=lambda row: row["average_rating"],
        default=None,
    )
    lowest_rated_company = min(
        (row for row in company_rows if row["average_rating"] is not None),
        key=lambda row: row["average_rating"],
        default=None,
    )
    largest_size_group = size_rows[0] if size_rows else None

    lines = [
        "# Step 6.5 – Company Analysis",
        "",
        "## Scope and methodology",
        "",
        "- Input: `output/cleaned_indian_tech_jobs/cleaned_indian_tech_jobs.csv` (read-only).",
        f"- Dataset size verified: {total_rows:,} job listings and {total_columns} columns.",
        "- PySpark was used to read the dataset and calculate company, size-category, and rating aggregates.",
        "- Company names are trimmed for grouping; null and blank names are excluded from the unique-company count and top-company ranking, but their listing counts are reported.",
        "- Listing percentages use all dataset records as the denominator.",
        "- A company rating is treated as available only when it is a non-null numeric value from 1 through 5. Missing and out-of-range values are excluded from averages and counted separately.",
        "- The three expected company-size buckets are counted as supplied; other, missing, or blank values are retained under `Unclassified` rather than interpreted as size categories.",
        "",
        "## Unique companies and top 10 by listings",
        "",
        f"Unique nonblank company names: **{unique_companies:,}**. Null company names: **{missing_company_names:,}**; blank company names: **{blank_company_names:,}**.",
        "",
    ]
    _table(
        lines,
        (
            "Rank",
            "Company",
            "Listings",
            "Share of all listings",
            "Valid rating records",
            "Average rating",
        ),
        [
            (
                rank,
                row["company"],
                f'{row["listings"]:,}',
                _fmt_percent(_percent(row["listings"], total_rows)),
                f'{row["rated_listings"]:,}',
                _fmt_rating(row["average_rating"]),
            )
            for rank, row in enumerate(company_rows, 1)
        ],
    )
    lines.extend(
        [
            f"The top 10 companies account for **{top10_listings:,} listings ({_fmt_percent(_percent(top10_listings, total_rows))} of the dataset)**. The most frequently listed company is **{company_rows[0]['company']}**, with {company_total:,} listings ({_fmt_percent(_percent(company_total, total_rows))}).",
            "",
            "### What this means",
            "",
            f"- **What we found:** {unique_companies:,} distinct nonblank company names appear in the dataset, and the top 10 contribute {_fmt_percent(_percent(top10_listings, total_rows))} of all listings.",
            f"- **What the numbers tell us:** The leading company, {company_rows[0]['company']}, accounts for {_fmt_percent(_percent(company_total, total_rows))}; the top 10 together account for {_fmt_percent(_percent(top10_listings, total_rows))}.",
            "- **Why it matters:** The company ranking helps identify employers that appear frequently in this dataset, while the large number of distinct names indicates listings are spread across many named organizations.",
            "- **Key takeaway:** Use the ranking to prioritize company research, not as a measure of each employer's total hiring or quality.",
            "",
            "## Listings by company size category",
            "",
        ]
    )
    _table(
        lines,
        ("Company size category", "Listings", "Share of all listings"),
        [
            (
                row["category"],
                f'{row["listings"]:,}',
                _fmt_percent(_percent(row["listings"], total_rows)),
            )
            for row in size_rows
        ],
    )
    unclassified_size_count = sum(
        row["listings"] for row in size_rows if row["category"] == "Unclassified"
    )
    if unclassified_size_count:
        examples = ", ".join(
            f"`{value}` ({count:,})"
            for value, count in unclassified_size_values[:5]
        )
        lines.extend(
            [
                f"**Data-quality note:** {unclassified_size_count:,} listings ({_fmt_percent(_percent(unclassified_size_count, total_rows))}) have missing, blank, or non-standard company-size values. Examples include {examples}. These records are retained as `Unclassified`, not assigned to a size bucket.",
                "",
            ]
        )
    if largest_size_group:
        lines.extend(
            [
                f"The largest category is **{largest_size_group['category']}**, with {largest_size_group['listings']:,} listings ({_fmt_percent(_percent(largest_size_group['listings'], total_rows))}).",
                "",
                "### What this means",
                "",
                f"- **What we found:** {largest_size_group['category']} is the most represented company-size category.",
                f"- **What the numbers tell us:** It accounts for {_fmt_percent(_percent(largest_size_group['listings'], total_rows))} of the listings, compared with the remaining categories shown above.",
                "- **Why it matters:** Company size can help job seekers compare the types of employers represented in this file, but the categories do not indicate workplace quality or job stability.",
                "- **Key takeaway:** Consider the company-size mix as context when exploring employers; do not assume one size category is better.",
                "",
            ]
        )

    lines.extend(
        [
            "## Ratings for the top 10 companies",
            "",
            f"Valid ratings: **{valid_ratings:,}** listings; missing ratings: **{missing_ratings:,}**; non-null invalid ratings outside the 1–5 range (including NaN): **{invalid_ratings:,}**. Rating coverage across the dataset is **{_fmt_percent(_percent(valid_ratings, total_rows))}**.",
            "",
            "Average ratings in the top-company table use only valid rating values for that company. The `Valid rating records` column gives the per-company denominator; companies with no valid ratings are shown as `N/A`, never as zero.",
            "",
        ]
    )
    if top_rated_company and lowest_rated_company:
        lines.extend(
            [
                f"Among the top 10, the highest average rating is **{top_rated_company['company']}** at {_fmt_rating(top_rated_company['average_rating'])} (n={top_rated_company['rated_listings']:,}); the lowest is **{lowest_rated_company['company']}** at {_fmt_rating(lowest_rated_company['average_rating'])} (n={lowest_rated_company['rated_listings']:,}). These are averages of listing-level ratings in this dataset.",
                "",
                "### What this means",
                "",
                f"- **What we found:** The average ratings among the top 10 range from {_fmt_rating(lowest_rated_company['average_rating'])} to {_fmt_rating(top_rated_company['average_rating'])}.",
                "- **What the numbers tell us:** Each average is based only on rows with an available valid rating; the sample count can differ by company.",
                "- **Why it matters:** Rating coverage and sample size affect how much context an average provides.",
                "- **Key takeaway:** Treat these as dataset-level rating summaries, not independently verified assessments or guarantees of employee experience.",
                "",
            ]
        )
    else:
        lines.extend(
            [
                "No valid ratings were available for the top 10 companies, so no rating comparison chart or ranking is provided.",
                "",
            ]
        )

    lines.extend(
        [
            "## Charts",
            "",
            "| File | Description |",
            "|---|---|",
            "| `top_10_companies_by_listings.png` | Listing counts for the ten most frequently listed companies. |",
            "| `job_listings_by_company_size.png` | Listing counts and dataset shares by size category. |",
        ]
    )
    if any(row["average_rating"] is not None for row in company_rows):
        lines.append(
            "| `average_rating_top_10_companies.png` | Average valid rating for each top company, with rating sample counts. |"
        )
    lines.extend(
        [
            "",
            "## Limitations and validation",
            "",
            "- Counts describe records in the provided cleaned dataset; they do not represent total hiring by each company or the entire Indian IT market.",
            "- Company names are grouped as written after trimming outer whitespace. Similar spellings or aliases are not merged.",
            "- The three expected company-size buckets are preserved as supplied. Missing, blank, or other values are counted as `Unclassified` and are not interpreted as size categories.",
            "- Ratings may reflect the dataset's source and collection process; no external rating validation was performed.",
            f"- Row/column validation: {'PASS' if total_rows == EXPECTED_ROWS and total_columns == EXPECTED_COLUMNS else 'FAIL'} ({total_rows:,} rows, {total_columns} columns).",
            f"- Source CSV SHA-256 before analysis: `{source_hash_before}`.",
            f"- Source CSV SHA-256 after analysis: `{source_hash_after}`.",
            f"- Source unchanged during analysis: {'PASS' if source_hash_before == source_hash_after else 'FAIL'}.",
            f"- Chart validation: PASS ({len(chart_paths)} PNG files checked for signature and dimensions).",
            "- SparkSession was stopped in the script's `finally` block.",
            "",
            "Step 6.6 has not been started.",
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
        required_columns = {
            "company_name",
            "company_rating",
            "company_size_bucket",
        }
        missing_columns = required_columns.difference(dataframe.columns)
        if missing_columns:
            raise ValueError(f"Required columns are missing: {sorted(missing_columns)}")

        missing_company_names = dataframe.filter(
            F.col("company_name").isNull()
        ).count()
        blank_company_names = dataframe.filter(
            F.col("company_name").isNotNull()
            & (F.trim(F.col("company_name")) == "")
        ).count()
        unique_companies = (
            dataframe.select(F.trim(F.col("company_name")).alias("_company"))
            .filter(F.col("_company").isNotNull() & (F.col("_company") != ""))
            .agg(F.countDistinct("_company").alias("unique_companies"))
            .first()["unique_companies"]
        )
        unique_companies = int(unique_companies or 0)

        valid_rating = _valid_rating()
        rating_metrics = dataframe.agg(
            F.sum(F.when(valid_rating, 1).otherwise(0)).alias("valid"),
            F.sum(F.when(F.col("company_rating").isNull(), 1).otherwise(0)).alias(
                "missing"
            ),
            F.sum(
                F.when(F.col("company_rating").isNotNull() & ~valid_rating, 1)
                .otherwise(0)
            ).alias("invalid"),
        ).first()
        valid_ratings = int(rating_metrics["valid"] or 0)
        missing_ratings = int(rating_metrics["missing"] or 0)
        invalid_ratings = int(rating_metrics["invalid"] or 0)

        company_rows = _top_company_rows(dataframe)
        size_rows = _company_size_rows(dataframe)
        unclassified_size_values = _unclassified_size_values(dataframe)
        if sum(row["listings"] for row in size_rows) != total_rows:
            raise ValueError("Company-size category counts do not sum to all rows.")
        if sum(row["listings"] for row in company_rows) > total_rows:
            raise ValueError("Top-company listing counts exceed the dataset size.")

        chart_paths = _create_charts(total_rows, company_rows, size_rows)
        source_hash_after = _sha256(DATASET_PATH)
        if source_hash_before != source_hash_after:
            raise RuntimeError("The source CSV hash changed during analysis.")

        report = _build_report(
            total_rows=total_rows,
            total_columns=total_columns,
            source_hash_before=source_hash_before,
            source_hash_after=source_hash_after,
            unique_companies=unique_companies,
            missing_company_names=missing_company_names,
            blank_company_names=blank_company_names,
            missing_ratings=missing_ratings,
            invalid_ratings=invalid_ratings,
            valid_ratings=valid_ratings,
            company_rows=company_rows,
            size_rows=size_rows,
            unclassified_size_values=unclassified_size_values,
            chart_paths=chart_paths,
        )
        REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
        REPORT_PATH.write_text(report, encoding="utf-8")

        print(f"Dataset: {DATASET_PATH}")
        print(f"Rows: {total_rows:,}; columns: {total_columns}")
        print(f"Unique nonblank companies: {unique_companies:,}")
        print("Top 10 companies by listing count:")
        for rank, row in enumerate(company_rows, 1):
            print(
                f"  {rank:>2}. {row['company']}: {row['listings']:,} "
                f"({_percent(row['listings'], total_rows):.2f}%); "
                f"average rating={_fmt_rating(row['average_rating'])} "
                f"(n={row['rated_listings']:,})"
            )
        print("Company size categories:")
        for row in size_rows:
            print(
                f"  {row['category']}: {row['listings']:,} "
                f"({_percent(row['listings'], total_rows):.2f}%)"
            )
        print(
            f"Ratings: {valid_ratings:,} valid, {missing_ratings:,} missing, "
            f"{invalid_ratings:,} invalid."
        )
        print(f"Report: {REPORT_PATH}")
        print(f"Charts: {CHART_DIRECTORY}")
        print("Source CSV SHA-256 unchanged.")
    finally:
        spark.stop()
        print("SparkSession stopped.")


if __name__ == "__main__":
    main()
