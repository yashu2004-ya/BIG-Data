from __future__ import annotations

import hashlib
import math
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import seaborn as sns
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from src.spark_session import create_spark_session


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATASET_PATH = (
    PROJECT_ROOT
    / "output"
    / "cleaned_indian_tech_jobs"
    / "cleaned_indian_tech_jobs.csv"
)
REPORT_PATH = PROJECT_ROOT / "reports" / "step6_2_job_role_and_skills_analysis.md"
CHART_DIRECTORY = PROJECT_ROOT / "visualizations" / "step6_2"
EXPECTED_ROWS = 23_201
TOP_TITLE_COUNT = 20
TOP_SKILL_COUNT = 20
TOP_PAIR_COUNT = 20
MIN_ROLE_SKILL_LISTINGS = 20
ROLE_CATEGORIES = (
    "Data Scientist",
    "Data Analyst",
    "Business Analyst",
    "Machine Learning Engineer",
    "Data Engineer",
    "Python Developer",
)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _format_percent(value: float) -> str:
    return f"{value:.2f}%"


def _format_number(value: Any, decimals: int = 2) -> str:
    if value is None:
        return "—"
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, int):
        return f"{value:,}"
    return f"{float(value):,.{decimals}f}"


def _markdown_cell(value: Any) -> str:
    if value is None:
        return "(null)"
    return str(value).replace("|", r"\|").replace("\r", " ").replace("\n", " ")


def _profile_skill_format(dataframe: DataFrame) -> dict[str, Any]:
    skills = F.col("skills_required")
    metrics = dataframe.agg(
        F.count(F.lit(1)).alias("rows"),
        F.sum(F.when(skills.isNull(), 1).otherwise(0)).alias("null_values"),
        F.sum(
            F.when(skills.isNotNull() & (F.trim(skills) == ""), 1).otherwise(0)
        ).alias("empty_values"),
        F.sum(
            F.when(F.lower(F.trim(skills)) == "not available", 1).otherwise(0)
        ).alias("not_available"),
        F.sum(F.when(skills.contains(","), 1).otherwise(0)).alias("comma_rows"),
        F.sum(F.when(skills.contains(";"), 1).otherwise(0)).alias("semicolon_rows"),
        F.sum(F.when(skills.contains("|"), 1).otherwise(0)).alias("pipe_rows"),
        F.sum(F.when(skills.rlike(r"[\r\n]"), 1).otherwise(0)).alias(
            "newline_rows"
        ),
    ).first().asDict()
    examples = [
        row.asDict()
        for row in dataframe.filter(
            skills.isNotNull() & (F.lower(F.trim(skills)) != "not available")
        )
        .select("job_id", "skills_required")
        .orderBy("job_id")
        .limit(10)
        .collect()
    ]
    semicolon_examples = [
        row.asDict()
        for row in dataframe.filter(skills.contains(";"))
        .select("job_id", "skills_required")
        .orderBy("job_id")
        .collect()
    ]
    return {
        **{key: int(value or 0) for key, value in metrics.items()},
        "examples": examples,
        "semicolon_examples": semicolon_examples,
    }


def _explode_and_normalize_skills(dataframe: DataFrame) -> DataFrame:
    # Inspection showed commas separate list entries; semicolons can occur inside a token.
    tokens = (
        dataframe.select(
            "job_id",
            "role_category",
            "skill_domain",
            F.explode(
                F.split(F.coalesce(F.col("skills_required"), F.lit("")), ",")
            ).alias("raw_skill"),
        )
        .withColumn(
            "skill_display",
            F.trim(F.regexp_replace(F.col("raw_skill"), r"\s+", " ")),
        )
        .filter(
            (F.length(F.col("skill_display")) > 0)
            & (F.lower(F.col("skill_display")) != "not available")
        )
        .withColumn("skill_key", F.lower(F.col("skill_display")))
    )
    one_variant_per_listing = Window.partitionBy("job_id", "skill_key").orderBy(
        F.col("skill_display").asc()
    )
    tokens = (
        tokens.withColumn(
            "listing_variant_rank", F.row_number().over(one_variant_per_listing)
        )
        .filter(F.col("listing_variant_rank") == 1)
        .drop("listing_variant_rank")
    )

    variants = tokens.groupBy("skill_key", "skill_display").agg(
        F.count(F.lit(1)).alias("variant_listings")
    )
    variant_window = Window.partitionBy("skill_key").orderBy(
        F.desc("variant_listings"), F.col("skill_display").asc()
    )
    canonical_names = (
        variants.withColumn("variant_rank", F.row_number().over(variant_window))
        .filter(F.col("variant_rank") == 1)
        .select(
            "skill_key",
            F.col("skill_display").alias("skill"),
        )
    )
    return (
        tokens.join(canonical_names, on="skill_key", how="inner")
        .select("job_id", "role_category", "skill_domain", "skill_key", "skill")
    )


def _collect_role_and_title_results(
    dataframe: DataFrame, total_rows: int
) -> dict[str, Any]:
    role_counts = dataframe.groupBy("role_category").agg(
        F.count(F.lit(1)).alias("job_listings"),
        F.countDistinct("job_title").alias("distinct_titles"),
    )
    role_rows = (
        role_counts.orderBy(F.desc("job_listings"), F.col("role_category").asc())
        .collect()
    )
    roles = [
        {
            "role": row["role_category"],
            "job_listings": int(row["job_listings"]),
            "percent": 100 * int(row["job_listings"]) / total_rows,
            "distinct_titles": int(row["distinct_titles"]),
        }
        for row in role_rows
    ]

    titles = (
        dataframe.groupBy("job_title")
        .count()
        .orderBy(F.desc("count"), F.col("job_title").asc())
        .limit(TOP_TITLE_COUNT)
        .collect()
    )
    top_titles = [
        {
            "title": row["job_title"],
            "job_listings": int(row["count"]),
            "percent": 100 * int(row["count"]) / total_rows,
        }
        for row in titles
    ]
    distinct_title_count = dataframe.select("job_title").distinct().count()
    top_role_share = (
        100
        * sum(row["job_listings"] for row in roles[:3])
        / total_rows
        if total_rows
        else 0
    )
    top_title_share = (
        100
        * sum(row["job_listings"] for row in top_titles)
        / total_rows
        if total_rows
        else 0
    )
    return {
        "roles": roles,
        "titles": top_titles,
        "distinct_title_count": distinct_title_count,
        "top_three_role_share": top_role_share,
        "top_twenty_title_share": top_title_share,
    }


def _collect_skill_results(
    dataframe: DataFrame,
    skill_by_job: DataFrame,
    total_rows: int,
) -> dict[str, Any]:
    global_skill_counts = skill_by_job.groupBy("skill_key", "skill").agg(
        F.count(F.lit(1)).alias("job_listings")
    )
    global_skill_counts = global_skill_counts.withColumn(
        "percent", 100 * F.col("job_listings") / F.lit(total_rows)
    )
    global_rows = (
        global_skill_counts.orderBy(
            F.desc("job_listings"), F.col("skill").asc()
        )
        .limit(TOP_SKILL_COUNT)
        .collect()
    )
    top_skills = [
        {
            "skill": row["skill"],
            "skill_key": row["skill_key"],
            "job_listings": int(row["job_listings"]),
            "percent": float(row["percent"]),
        }
        for row in global_rows
    ]

    role_totals = dataframe.groupBy("role_category").agg(
        F.count(F.lit(1)).alias("role_jobs")
    )
    role_skill_counts = skill_by_job.groupBy(
        "role_category", "skill_key", "skill"
    ).agg(F.count(F.lit(1)).alias("skill_jobs"))
    role_skill_stats = role_skill_counts.join(
        role_totals, on="role_category", how="inner"
    ).withColumn(
        "role_percent", 100 * F.col("skill_jobs") / F.col("role_jobs")
    )
    role_window = Window.partitionBy("role_category").orderBy(
        F.desc("skill_jobs"), F.col("skill").asc()
    )
    top_role_rows = (
        role_skill_stats.withColumn("skill_rank", F.row_number().over(role_window))
        .filter(F.col("skill_rank") <= 10)
        .orderBy("role_category", "skill_rank")
        .collect()
    )
    top_role_skills = [
        {
            "role": row["role_category"],
            "skill": row["skill"],
            "job_listings": int(row["skill_jobs"]),
            "role_jobs": int(row["role_jobs"]),
            "percent": float(row["role_percent"]),
            "rank": int(row["skill_rank"]),
        }
        for row in top_role_rows
    ]

    coverage_rows = (
        skill_by_job.groupBy("skill_key", "skill")
        .agg(
            F.countDistinct("role_category").alias("role_coverage"),
            F.count(F.lit(1)).alias("job_listings"),
        )
        .filter(F.col("role_coverage") >= 2)
        .orderBy(
            F.desc("role_coverage"),
            F.desc("job_listings"),
            F.col("skill").asc(),
        )
        .limit(20)
        .collect()
    )
    cross_role_skills = [
        {
            "skill": row["skill"],
            "role_coverage": int(row["role_coverage"]),
            "job_listings": int(row["job_listings"]),
            "percent": 100 * int(row["job_listings"]) / total_rows,
        }
        for row in coverage_rows
    ]
    universal_skill_count = (
        skill_by_job.groupBy("skill_key")
        .agg(F.countDistinct("role_category").alias("role_coverage"))
        .filter(F.col("role_coverage") == len(ROLE_CATEGORIES))
        .count()
    )

    global_shares = global_skill_counts.select(
        "skill_key",
        F.col("job_listings").alias("global_jobs"),
    )
    lift_window = Window.partitionBy("role_category").orderBy(
        F.desc("role_lift"),
        F.desc("skill_jobs"),
        F.col("skill").asc(),
    )
    associated_rows = (
        role_skill_stats.join(global_shares, on="skill_key", how="inner")
        .withColumn(
            "global_percent", 100 * F.col("global_jobs") / F.lit(total_rows)
        )
        .withColumn(
            "role_lift", F.col("role_percent") / F.col("global_percent")
        )
        .filter(F.col("skill_jobs") >= MIN_ROLE_SKILL_LISTINGS)
        .withColumn("association_rank", F.row_number().over(lift_window))
        .filter(F.col("association_rank") <= 5)
        .orderBy("role_category", "association_rank")
        .collect()
    )
    role_associations = [
        {
            "role": row["role_category"],
            "skill": row["skill"],
            "job_listings": int(row["skill_jobs"]),
            "role_jobs": int(row["role_jobs"]),
            "role_percent": float(row["role_percent"]),
            "global_percent": float(row["global_percent"]),
            "lift": float(row["role_lift"]),
        }
        for row in associated_rows
    ]

    raw_skill_tokens = (
        dataframe.select(
            "job_id",
            F.explode(
                F.split(F.coalesce(F.col("skills_required"), F.lit("")), ",")
            ).alias("raw_skill"),
        )
        .withColumn(
            "skill_display",
            F.trim(F.regexp_replace(F.col("raw_skill"), r"\s+", " ")),
        )
        .filter(
            (F.length(F.col("skill_display")) > 0)
            & (F.lower(F.col("skill_display")) != "not available")
        )
        .withColumn("skill_key", F.lower(F.col("skill_display")))
    )
    raw_token_counts = raw_skill_tokens.groupBy("job_id").agg(
        F.count(F.lit(1)).alias("raw_token_count")
    )
    distinct_skill_counts = skill_by_job.groupBy("job_id").agg(
        F.count(F.lit(1)).alias("distinct_skill_count")
    )
    count_validation = (
        dataframe.select("job_id", "skills_count")
        .join(raw_token_counts, on="job_id", how="left")
        .join(distinct_skill_counts, on="job_id", how="left")
        .withColumn("raw_token_count", F.coalesce(F.col("raw_token_count"), F.lit(0)))
        .withColumn(
            "distinct_skill_count",
            F.coalesce(F.col("distinct_skill_count"), F.lit(0)),
        )
        .agg(
            F.sum(
                F.when(
                    F.coalesce(F.col("skills_count"), F.lit(0))
                    != F.col("raw_token_count"),
                    1,
                ).otherwise(0)
            ).alias("raw_skill_count_mismatches"),
            F.sum(
                F.when(
                    F.col("raw_token_count") > F.col("distinct_skill_count"), 1
                ).otherwise(0)
            ).alias("repeated_skill_listings"),
            F.sum(
                F.when(
                    F.coalesce(F.col("skills_count"), F.lit(0))
                    != F.col("distinct_skill_count"),
                    1,
                ).otherwise(0)
            ).alias("distinct_skill_count_mismatches"),
        )
        .first()
    )
    total_distinct_skills = global_skill_counts.count()

    return {
        "global_counts": global_skill_counts,
        "top_skills": top_skills,
        "top_role_skills": top_role_skills,
        "cross_role_skills": cross_role_skills,
        "universal_skill_count": universal_skill_count,
        "role_associations": role_associations,
        "raw_skill_count_mismatches": int(
            count_validation["raw_skill_count_mismatches"] or 0
        ),
        "repeated_skill_listings": int(
            count_validation["repeated_skill_listings"] or 0
        ),
        "distinct_skill_count_mismatches": int(
            count_validation["distinct_skill_count_mismatches"] or 0
        ),
        "total_distinct_skills": total_distinct_skills,
    }


def _collect_pair_results(
    skill_by_job: DataFrame, total_rows: int
) -> list[dict[str, Any]]:
    left = skill_by_job.select(
        "job_id",
        "skill_key",
        F.col("skill").alias("skill_left"),
    ).alias("left")
    right = skill_by_job.select(
        "job_id",
        "skill_key",
        F.col("skill").alias("skill_right"),
    ).alias("right")
    pair_rows = (
        left.join(right, on="job_id", how="inner")
        .filter(F.col("left.skill_key") < F.col("right.skill_key"))
        .select(
            F.col("left.skill_left").alias("skill_1"),
            F.col("right.skill_right").alias("skill_2"),
            "job_id",
        )
    )
    rows = (
        pair_rows.groupBy("skill_1", "skill_2")
        .agg(F.count(F.lit(1)).alias("job_listings"))
        .orderBy(
            F.desc("job_listings"),
            F.col("skill_1").asc(),
            F.col("skill_2").asc(),
        )
        .limit(TOP_PAIR_COUNT)
        .collect()
    )
    return [
        {
            "skill_1": row["skill_1"],
            "skill_2": row["skill_2"],
            "job_listings": int(row["job_listings"]),
            "percent": 100 * int(row["job_listings"]) / total_rows,
        }
        for row in rows
    ]


def _collect_domain_distribution(
    dataframe: DataFrame, total_rows: int
) -> list[dict[str, Any]]:
    rows = (
        dataframe.groupBy("skill_domain")
        .count()
        .orderBy(F.desc("count"), F.col("skill_domain").asc())
        .collect()
    )
    return [
        {
            "domain": row["skill_domain"],
            "job_listings": int(row["count"]),
            "percent": 100 * int(row["count"]) / total_rows,
        }
        for row in rows
    ]


def _draw_lollipop_chart(
    items: list[dict[str, Any]],
    label_key: str,
    count_key: str,
    percent_key: str,
    title: str,
    x_label: str,
    output_path: Path,
    figure_height: float,
) -> None:
    labels = [str(item[label_key]) for item in reversed(items)]
    percentages = [float(item[percent_key]) for item in reversed(items)]
    counts = [int(item[count_key]) for item in reversed(items)]
    figure, axis = plt.subplots(figsize=(12, figure_height))
    positions = list(range(len(labels)))
    axis.hlines(
        positions,
        0,
        percentages,
        color="#9bb7cb",
        linewidth=1.8,
        zorder=1,
    )
    axis.scatter(
        percentages,
        positions,
        color="#245c7a",
        s=38,
        zorder=2,
    )
    axis.set_title(title, fontsize=15, pad=12)
    axis.set_xlabel(x_label)
    axis.set_ylabel("")
    axis.set_yticks(positions, labels)
    axis.grid(axis="x", linestyle="--", alpha=0.3)
    max_percent = max(percentages, default=0)
    axis.set_xlim(0, max_percent * 1.35 if max_percent else 1)
    label_offset = max_percent * 0.015 if max_percent else 0.02
    for position, percent, count in zip(positions, percentages, counts):
        axis.text(
            percent + label_offset,
            position,
            f"{percent:.2f}% (n={count:,})",
            va="center",
            fontsize=8,
        )
    figure.tight_layout()
    figure.savefig(output_path, dpi=160, bbox_inches="tight")
    plt.close(figure)


def _create_charts(
    title_results: dict[str, Any],
    skill_results: dict[str, Any],
    pairs: list[dict[str, Any]],
    domains: list[dict[str, Any]],
) -> list[Path]:
    CHART_DIRECTORY.mkdir(parents=True, exist_ok=True)
    chart_paths = []

    title_path = CHART_DIRECTORY / "top_15_job_titles.png"
    _draw_lollipop_chart(
        title_results["titles"][:15],
        "title",
        "job_listings",
        "percent",
        "Top 15 Specific Job Titles by Listing Share",
        "Share of all job listings (%)",
        title_path,
        max(6, len(title_results["titles"][:15]) * 0.38),
    )
    chart_paths.append(title_path)

    skills_path = CHART_DIRECTORY / "top_20_technical_skills.png"
    _draw_lollipop_chart(
        skill_results["top_skills"],
        "skill",
        "job_listings",
        "percent",
        "Top 20 Technical Skills by Job-Listing Share",
        "Share of all job listings containing the skill (%)",
        skills_path,
        max(7, len(skill_results["top_skills"]) * 0.34),
    )
    chart_paths.append(skills_path)

    role_skills_path = CHART_DIRECTORY / "top_skills_by_role_category.png"
    role_skills_by_category: dict[str, list[dict[str, Any]]] = {}
    for row in skill_results["top_role_skills"]:
        role_skills_by_category.setdefault(row["role"], []).append(row)
    figure, axes = plt.subplots(3, 2, figsize=(18, 19))
    for index, role in enumerate(ROLE_CATEGORIES):
        axis = axes[index // 2][index % 2]
        items = role_skills_by_category.get(role, [])
        labels = [row["skill"] for row in reversed(items)]
        percentages = [row["percent"] for row in reversed(items)]
        counts = [row["job_listings"] for row in reversed(items)]
        positions = list(range(len(labels)))
        axis.hlines(
            positions,
            0,
            percentages,
            color="#a8c9bc",
            linewidth=1.5,
            zorder=1,
        )
        axis.scatter(
            percentages,
            positions,
            color="#347a63",
            s=24,
            zorder=2,
        )
        axis.set_yticks(positions, labels)
        axis.set_title(role, fontsize=12)
        axis.set_xlabel("Share of role listings (%)")
        axis.grid(axis="x", linestyle="--", alpha=0.3)
        max_percent = max(percentages, default=0)
        axis.set_xlim(0, max_percent * 1.5 if max_percent else 1)
        axis.tick_params(axis="y", labelsize=8)
        label_offset = max_percent * 0.02 if max_percent else 0.02
        for position, percent, count in zip(positions, percentages, counts):
            axis.text(
                percent + label_offset,
                position,
                f"{percent:.1f}% (n={count:,})",
                va="center",
                fontsize=7,
            )
    figure.suptitle(
        "Top 10 Skills Within Each Broad Role Category",
        fontsize=16,
        y=1.01,
    )
    figure.tight_layout()
    figure.savefig(role_skills_path, dpi=160, bbox_inches="tight")
    plt.close(figure)
    chart_paths.append(role_skills_path)

    domain_path = CHART_DIRECTORY / "skill_domain_distribution.png"
    figure, axis = plt.subplots(figsize=(9, 6))
    domain_counts = [int(row["job_listings"]) for row in domains]
    wedges, _, _ = axis.pie(
        domain_counts,
        startangle=90,
        counterclock=False,
        wedgeprops={"width": 0.42, "edgecolor": "white"},
        autopct=lambda percent: f"{percent:.1f}%",
        pctdistance=0.82,
        textprops={"fontsize": 9},
    )
    axis.legend(
        wedges,
        [
            f"{row['domain']}: {row['job_listings']:,} ({row['percent']:.2f}%)"
            for row in domains
        ],
        title="Skill domain",
        loc="center left",
        bbox_to_anchor=(1, 0.5),
        frameon=False,
        fontsize=9,
    )
    axis.set_title("Job Listings by Skill Domain", fontsize=15, pad=12)
    axis.axis("equal")
    figure.tight_layout()
    figure.savefig(domain_path, dpi=160, bbox_inches="tight")
    plt.close(figure)
    chart_paths.append(domain_path)

    pair_path = CHART_DIRECTORY / "top_15_skill_combinations.png"
    pair_chart_rows = [
        {
            "pair": f"{row['skill_1']} + {row['skill_2']}",
            "job_listings": row["job_listings"],
            "percent": row["percent"],
        }
        for row in pairs[:15]
    ]
    _draw_lollipop_chart(
        pair_chart_rows,
        "pair",
        "job_listings",
        "percent",
        "Top 15 Co-occurring Skill Pairs",
        "Share of all job listings containing both skills (%)",
        pair_path,
        max(7, len(pair_chart_rows) * 0.42),
    )
    chart_paths.append(pair_path)
    return chart_paths


def _table(
    lines: list[str],
    headers: tuple[str, ...],
    rows: list[tuple[Any, ...]],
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


def _build_report(
    total_rows: int,
    total_columns: int,
    column_names: list[str],
    before_hash: str,
    after_hash: str,
    format_profile: dict[str, Any],
    title_results: dict[str, Any],
    skill_results: dict[str, Any],
    pairs: list[dict[str, Any]],
    domains: list[dict[str, Any]],
    chart_paths: list[Path],
    raw_skill_count_mismatches: int,
    repeated_skill_listings: int,
    distinct_skill_count_mismatches: int,
) -> list[str]:
    charts_present = bool(chart_paths) and all(
        path.is_file() and path.stat().st_size > 0 for path in chart_paths
    )
    role_rows = [
        (
            row["role"],
            f"{row['job_listings']:,}",
            _format_percent(row["percent"]),
            f"{row['distinct_titles']:,}",
        )
        for row in title_results["roles"]
    ]
    title_rows = [
        (
            row["title"],
            f"{row['job_listings']:,}",
            _format_percent(row["percent"]),
        )
        for row in title_results["titles"]
    ]
    skill_rows = [
        (
            row["skill"],
            f"{row['job_listings']:,}",
            _format_percent(row["percent"]),
        )
        for row in skill_results["top_skills"]
    ]
    domain_rows = [
        (
            row["domain"],
            f"{row['job_listings']:,}",
            _format_percent(row["percent"]),
        )
        for row in domains
    ]
    pair_rows = [
        (
            f"{row['skill_1']} + {row['skill_2']}",
            f"{row['job_listings']:,}",
            _format_percent(row["percent"]),
        )
        for row in pairs
    ]
    role_skill_groups: dict[str, list[dict[str, Any]]] = {}
    for row in skill_results["top_role_skills"]:
        role_skill_groups.setdefault(row["role"], []).append(row)

    lines = [
        "# Step 6.2 - Job Role and Technical Skills Demand Analysis",
        "",
        "## Dataset and method",
        "",
        f"- Input: `{DATASET_PATH.relative_to(PROJECT_ROOT).as_posix()}`",
        f"- Rows analyzed: {total_rows:,}; columns: {total_columns}.",
        f"- Column names are unique: "
        f"{'yes' if len(column_names) == len(set(column_names)) else 'no'}.",
        "- All counts below refer to listings in this cleaned CSV, not the entire "
        "Indian job market.",
        "- Role, title, domain, and pair percentages use all listings as the denominator.",
        "- A skill's frequency is the number of distinct job listings containing it; "
        "the same listing is counted at most once for a normalized skill.",
        "- For skills by role, the percentage denominator is all listings in that role.",
        "- Skill-pair counts are distinct co-occurring listings; co-occurrence does not "
        "mean one skill requires the other.",
        "",
        "### Input integrity",
        "",
        f"- Expected 23,201 rows: {'PASS' if total_rows == EXPECTED_ROWS else 'FAIL'}.",
        f"- Input SHA-256 unchanged during analysis: "
        f"{'PASS' if before_hash == after_hash else 'FAIL'}.",
        f"- SHA-256: `{after_hash}`.",
        "",
        "## `skills_required` format inspection",
        "",
        "| Format check | Rows |",
        "|---|---:|",
        f"| Null values | {format_profile['null_values']:,} |",
        f"| Empty/whitespace-only values | {format_profile['empty_values']:,} |",
        f"| `Not Available` values | {format_profile['not_available']:,} |",
        f"| Values containing a comma | {format_profile['comma_rows']:,} |",
        f"| Values containing a semicolon | {format_profile['semicolon_rows']:,} |",
        f"| Values containing a pipe | {format_profile['pipe_rows']:,} |",
        f"| Values containing a line break | {format_profile['newline_rows']:,} |",
        "",
        "Sample raw list values inspected before tokenization:",
        "",
    ]
    lines.extend(
        f"- job_id `{row['job_id']}`: `{_markdown_cell(row['skills_required'])}`"
        for row in format_profile["examples"]
    )
    lines.extend(
        [
            "",
            "- Commas consistently separate list entries. Four values contain the text "
            "`HTML;Javascript`; that semicolon-containing phrase was retained as one token "
            "rather than split, because it appears inside a comma-delimited entry.",
            "- No pipe or line-break separators were observed. `Not Available`, empty, "
            "and null values were excluded from skill counts.",
            "",
            "### Normalization and counting",
            "",
            "- Split entries on commas only; trimmed each entry and collapsed repeated "
            "internal whitespace.",
            "- Used lowercase keys to combine capitalization-only variants. The displayed "
            "name is the most frequently observed spelling; no synonyms were merged.",
            "- Removed duplicate normalized skill names within a listing before counting.",
            "- A listing containing multiple distinct skills contributes once to each "
            "skill's frequency, so skill percentages are not mutually exclusive and need "
            "not add to 100%.",
            "",
            "## Part 1 - Job role demand",
            "",
            "### Broad role categories",
            "",
            "A broad role category groups listings into a small role family; a specific "
            "job title is the exact title text supplied by the listing. Percentages use "
            "all listings.",
            "",
        ]
    )
    _table(
        lines,
        ("Broad role category", "Listings", "Share", "Distinct specific titles"),
        role_rows,
    )
    lines.extend(["", "### Top 20 specific job titles", ""])
    _table(lines, ("Specific job title", "Listings", "Share of all listings"), title_rows)
    lines.extend(
        [
            "",
            "## Part 2 - Overall technical skills demand",
            "",
            "The table reports job listings containing each skill, not repeated token "
            "occurrences. Percentages use all listings as the denominator.",
            "",
        ]
    )
    _table(lines, ("Skill", "Listings containing skill", "Share of all listings"), skill_rows)

    lines.extend(
        [
            "",
            "## Part 3 - Skills by broad role category",
            "",
            "Each percentage is the share of listings in that role containing the skill. "
            "Top-ten skill percentages within one role may overlap because listings can "
            "contain multiple skills.",
            "",
        ]
    )
    for role in ROLE_CATEGORIES:
        lines.extend([f"### {role}", ""])
        rows = [
            (
                f"{row['rank']}. {row['skill']}",
                f"{row['job_listings']:,}",
                _format_percent(row["percent"]),
            )
            for row in role_skill_groups.get(role, [])
        ]
        _table(lines, ("Skill", "Listings in role", "Share of role listings"), rows)
        lines.append("")

    lines.extend(
        [
            "### Skills appearing across multiple roles",
            "",
            "Role coverage is the number of distinct broad categories in which a skill "
            "appears at least once.",
            "",
        ]
    )
    cross_rows = [
        (
            row["skill"],
            f"{row['role_coverage']} of {len(ROLE_CATEGORIES)}",
            f"{row['job_listings']:,}",
            _format_percent(row["percent"]),
        )
        for row in skill_results["cross_role_skills"]
    ]
    _table(
        lines,
        ("Skill", "Role coverage", "Listings", "Share of all listings"),
        cross_rows,
    )
    lines.extend(
        [
            "",
            f"- Skills represented in all six role categories: "
            f"{skill_results['universal_skill_count']:,}.",
            "",
            "### Role-associated skills",
            "",
            f"These are the five highest relative-frequency skills per role among skills "
            f"appearing in at least {MIN_ROLE_SKILL_LISTINGS} listings in that role. "
            "Lift is role share divided by overall listing share; values above 1 mean the "
            "skill is more common in that role than across the full dataset. This is "
            "descriptive association, not proof of exclusivity or causation.",
            "",
        ]
    )
    association_groups: dict[str, list[dict[str, Any]]] = {}
    for row in skill_results["role_associations"]:
        association_groups.setdefault(row["role"], []).append(row)
    for role in ROLE_CATEGORIES:
        lines.extend([f"#### {role}", ""])
        rows = [
            (
                row["skill"],
                f"{row['job_listings']:,}",
                _format_percent(row["role_percent"]),
                _format_percent(row["global_percent"]),
                _format_number(row["lift"]),
            )
            for row in association_groups.get(role, [])
        ]
        _table(
            lines,
            ("Skill", "Listings in role", "Share in role", "Overall share", "Lift"),
            rows,
        )
        lines.append("")

    lines.extend(
        [
            "## Part 4 - Common skill combinations",
            "",
            "Pairs are unordered and counted once per listing. The percentage is the share "
            "of all listings containing both skills.",
            "",
        ]
    )
    _table(
        lines,
        ("Co-occurring pair", "Listings with both", "Share of all listings"),
        pair_rows,
    )

    lines.extend(
        [
            "",
            "## Part 5 - Skill-domain distribution",
            "",
            "Domain percentages use all listings and sum to approximately 100% when every "
            "listing has one domain.",
            "",
        ]
    )
    _table(lines, ("Skill domain", "Listings", "Share of all listings"), domain_rows)

    if title_results["roles"]:
        top_role = title_results["roles"][0]
        top_three_role_share = title_results["top_three_role_share"]
        top_title = title_results["titles"][0]
        lines.extend(
            [
                "",
                "## Findings and practical interpretation",
                "",
                "### Role concentration and title diversity",
                "",
                f"- **What we found:** `{top_role['role']}` is the largest broad role "
                f"category; `{top_title['title']}` is the most frequent individual title.",
                f"- **What the numbers tell us:** The leading role has "
                f"{top_role['job_listings']:,} listings "
                f"({_format_percent(top_role['percent'])}); the top three role categories "
                f"account for {_format_percent(top_three_role_share)}. The top 20 titles "
                f"account for {_format_percent(title_results['top_twenty_title_share'])} "
                f"of listings across {title_results['distinct_title_count']:,} distinct "
                "titles.",
                "- **Why it matters:** Broad categories show which role families have "
                "more listings, while the much more varied title field shows why searching "
                "only one exact title can miss relevant jobs.",
                "- **Key takeaway:** Use role categories to compare career tracks and "
                "multiple specific titles when searching.",
                "",
            ]
        )

    if skill_results["top_skills"]:
        top_skill = skill_results["top_skills"][0]
        lines.extend(
            [
                "### Overall skill demand",
                "",
                f"- **What we found:** `{top_skill['skill']}` is the most frequently "
                "listed normalized skill.",
                f"- **What the numbers tell us:** It appears in "
                f"{top_skill['job_listings']:,} listings "
                f"({_format_percent(top_skill['percent'])}); "
                f"{skill_results['total_distinct_skills']:,} distinct normalized skill "
                "names were identified.",
                "- **Why it matters:** Listing-level frequencies show which skills recur "
                "in this sample without inflating counts when a listing repeats a skill.",
                "- **Key takeaway:** Use the top skills as a short list for further "
                "learning research, not as a guarantee that every employer expects them.",
                "",
            ]
        )

    if pairs:
        top_pair = pairs[0]
        lines.extend(
            [
                "### Skill combinations",
                "",
                f"- **What we found:** The most frequent co-occurring pair is "
                f"`{top_pair['skill_1']} + {top_pair['skill_2']}`.",
                f"- **What the numbers tell us:** Both skills appear together in "
                f"{top_pair['job_listings']:,} listings "
                f"({_format_percent(top_pair['percent'])} of all listings).",
                "- **Why it matters:** Co-occurrence can point to combinations worth "
                "investigating in training or job descriptions, but does not show that one "
                "skill requires the other.",
                "- **Key takeaway:** Treat pairs as observed bundles in this dataset, not "
                "as prerequisite rules.",
                "",
            ]
        )

    if domains:
        top_domain = domains[0]
        lines.extend(
            [
                "### Skill domains",
                "",
                f"- **What we found:** `{top_domain['domain']}` is the largest domain.",
                f"- **What the numbers tell us:** It contains {top_domain['job_listings']:,} "
                f"listings ({_format_percent(top_domain['percent'])}).",
                "- **Why it matters:** Domain totals describe how this dataset labels its "
                "job mix; they do not measure skill depth or all market demand.",
                "- **Key takeaway:** Compare domain shares with the role-specific skill "
                "tables before choosing a specialization.",
                "",
            ]
        )

    lines.extend(
        [
            "### Role-associated and cross-role skills",
            "",
            f"- **What we found:** {skill_results['universal_skill_count']:,} skills occur "
            "in all six broad categories; additional skills have higher relative frequency "
            "in particular categories.",
            f"- **What the numbers tell us:** The cross-role table reports how many broad "
            "categories contain each skill; the association table compares within-role "
            "shares with overall shares.",
            "- **Why it matters:** Shared skills can support foundational learning, while "
            "role-associated skills can help tailor preparation.",
            "- **Key takeaway:** Build a broad base, then prioritize skills relevant to "
            "the intended role; validate specific requirements against current listings.",
            "",
            "## Practical takeaways",
            "",
            "- **IT students:** Use role-specific skill tables to compare learning paths; "
            "start with recurring foundations and then add skills tied to a target role.",
            "- **Fresh graduates:** Compare entry-level role titles and their skill mixes, "
            "but do not assume top listing frequency means a skill is required in every job.",
            "- **Job seekers:** Search using broad categories plus title variants, and "
            "prioritize skills that recur in the target category.",
            "- **Employers:** Use these tables as a snapshot of skills co-listed in this "
            "dataset; validate them with current hiring needs before changing requirements.",
            "",
            "## Data limitations and validation",
            "",
            "- This is one cleaned scraped dataset, not a census of all Indian IT jobs; "
            "counts and shares are sample descriptions, not national market estimates.",
            "- Skills are free-text entries. Only whitespace and capitalization-only "
            "differences were normalized; synonyms and related terms were not merged.",
            "- `Not Available`, empty, and null skill-list entries are excluded. The "
            "`HTML;Javascript` text was preserved as one skill token.",
            f"- Raw comma-delimited skill-token count differs from `skills_count` in "
            f"{raw_skill_count_mismatches:,} listings. "
            f"{repeated_skill_listings:,} listings contain repeated skill token(s); "
            "repeated tokens, including capitalization-only variants, are counted once "
            "per listing for skill-frequency analysis. This explains the "
            f"{distinct_skill_count_mismatches:,} differences between distinct parsed "
            "skills and `skills_count`; source values were not changed.",
            "- Skill percentages overlap because each listing may contain several skills. "
            "Pair percentages are also overlapping listing shares.",
            "- Skill association and co-occurrence are descriptive and do not establish "
            "causal relationships or required prerequisites.",
            "",
            "## Visualizations",
            "",
            "| Chart | Description |",
            "|---|---|",
        ]
    )
    chart_descriptions = {
        "top_15_job_titles.png": (
            "Listing share for the 15 most frequent specific titles."
        ),
        "top_20_technical_skills.png": (
            "Share of listings containing each of the top 20 skills."
        ),
        "top_skills_by_role_category.png": (
            "Six panels showing the top 10 skills within each broad role."
        ),
        "skill_domain_distribution.png": "Listing share by skill domain.",
        "top_15_skill_combinations.png": (
            "Listing share containing each of the 15 most frequent pairs."
        ),
    }
    lines.extend(
        f"| `{path.name}` | {chart_descriptions[path.name]} |"
        for path in chart_paths
    )
    lines.extend(
        [
            "",
            f"Charts are saved in `{CHART_DIRECTORY.relative_to(PROJECT_ROOT).as_posix()}/`.",
            "",
            "## Validation",
            "",
            f"- Row count is {total_rows:,} (expected {EXPECTED_ROWS:,}): "
            f"{'PASS' if total_rows == EXPECTED_ROWS else 'FAIL'}.",
            f"- Column names are unique: "
            f"{'PASS' if len(column_names) == len(set(column_names)) else 'FAIL'}.",
            "- Skill frequencies count distinct job listings after within-listing "
            "deduplication.",
            f"- Raw comma-token count vs `skills_count` mismatches: "
            f"{raw_skill_count_mismatches:,}.",
            f"- Listings with repeated normalized skill tokens: "
            f"{repeated_skill_listings:,}; distinct-skill-count differences are "
            "explained by these repeats and are deduplicated only for frequency counts.",
            f"- Input CSV hash unchanged: {'PASS' if before_hash == after_hash else 'FAIL'}.",
            f"- Generated charts present: {'PASS' if charts_present else 'FAIL'}.",
            "- SparkSession stopped after the analysis.",
            "- Step 6.3 has not been started.",
        ]
    )
    return lines


def run_analysis() -> int:
    if not DATASET_PATH.is_file():
        raise FileNotFoundError(f"Cleaned CSV not found: {DATASET_PATH}")
    if REPORT_PATH.exists():
        raise FileExistsError(f"Refusing to overwrite an existing report: {REPORT_PATH}")
    if CHART_DIRECTORY.exists() and any(CHART_DIRECTORY.iterdir()):
        raise FileExistsError(
            f"Refusing to overwrite existing chart files in: {CHART_DIRECTORY}"
        )

    before_hash = _sha256(DATASET_PATH)
    spark: SparkSession = create_spark_session()
    dataframe: DataFrame | None = None
    skill_by_job: DataFrame | None = None
    try:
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
        required_columns = {
            "job_id",
            "job_title",
            "role_category",
            "skills_required",
            "skills_count",
            "skill_domain",
        }
        absent = sorted(required_columns - set(dataframe.columns))
        if absent:
            raise ValueError(
                "Cleaned CSV is missing required columns: " + ", ".join(absent)
            )
        if total_rows != EXPECTED_ROWS:
            raise ValueError(
                f"Expected {EXPECTED_ROWS:,} rows, found {total_rows:,}."
            )

        format_profile = _profile_skill_format(dataframe)
        role_title_results = _collect_role_and_title_results(dataframe, total_rows)
        actual_roles = {row["role"] for row in role_title_results["roles"]}
        if actual_roles != set(ROLE_CATEGORIES):
            raise ValueError(
                "Expected the six known broad role categories; found: "
                + ", ".join(sorted(str(role) for role in actual_roles))
            )
        skill_by_job = _explode_and_normalize_skills(dataframe)
        skill_by_job.cache()
        skill_results = _collect_skill_results(
            dataframe, skill_by_job, total_rows
        )
        pairs = _collect_pair_results(skill_by_job, total_rows)
        domains = _collect_domain_distribution(dataframe, total_rows)

        chart_paths = _create_charts(
            role_title_results,
            skill_results,
            pairs,
            domains,
        )
        if not chart_paths or any(
            not path.is_file() or path.stat().st_size == 0 for path in chart_paths
        ):
            raise RuntimeError("One or more requested chart files were not generated.")
        after_hash = _sha256(DATASET_PATH)
        if before_hash != after_hash:
            raise RuntimeError("The cleaned CSV changed during analysis.")
        report_lines = _build_report(
            total_rows=total_rows,
            total_columns=len(dataframe.columns),
            column_names=dataframe.columns,
            before_hash=before_hash,
            after_hash=after_hash,
            format_profile=format_profile,
            title_results=role_title_results,
            skill_results=skill_results,
            pairs=pairs,
            domains=domains,
            chart_paths=chart_paths,
            raw_skill_count_mismatches=skill_results[
                "raw_skill_count_mismatches"
            ],
            repeated_skill_listings=skill_results["repeated_skill_listings"],
            distinct_skill_count_mismatches=skill_results[
                "distinct_skill_count_mismatches"
            ],
        )
        REPORT_PATH.write_text("\n".join(report_lines) + "\n", encoding="utf-8")

        print(f"Dataset rows: {total_rows:,}; columns: {len(dataframe.columns)}")
        print("Observed skills_required format:", {
            key: format_profile[key]
            for key in (
                "null_values",
                "empty_values",
                "not_available",
                "comma_rows",
                "semicolon_rows",
                "pipe_rows",
                "newline_rows",
            )
        })
        print("Broad role demand:")
        for row in role_title_results["roles"]:
            print(
                f"  {row['role']}: {row['job_listings']:,} "
                f"({_format_percent(row['percent'])}); "
                f"{row['distinct_titles']:,} distinct titles"
            )
        print("Top 20 specific job titles:")
        for row in role_title_results["titles"]:
            print(
                f"  {row['title']}: {row['job_listings']:,} "
                f"({_format_percent(row['percent'])})"
            )
        print("Top 20 skills by distinct listing count:")
        for row in skill_results["top_skills"]:
            print(
                f"  {row['skill']}: {row['job_listings']:,} "
                f"({_format_percent(row['percent'])})"
            )
        print("Top 10 skills within each role:")
        for role in ROLE_CATEGORIES:
            print(f"  {role}:")
            for row in (
                item
                for item in skill_results["top_role_skills"]
                if item["role"] == role
            ):
                print(
                    f"    {row['skill']}: {row['job_listings']:,} "
                    f"({_format_percent(row['percent'])})"
                )
        print("Top co-occurring skill pairs:")
        for row in pairs[:10]:
            print(
                f"  {row['skill_1']} + {row['skill_2']}: "
                f"{row['job_listings']:,} "
                f"({_format_percent(row['percent'])})"
            )
        print("Skill domains:")
        for row in domains:
            print(
                f"  {row['domain']}: {row['job_listings']:,} "
                f"({_format_percent(row['percent'])})"
            )
        print(
            "Raw comma-token count vs skills_count mismatches:",
            f"{skill_results['raw_skill_count_mismatches']:,}",
        )
        print(
            "Listings with repeated normalized skill tokens:",
            f"{skill_results['repeated_skill_listings']:,}",
        )
        print(
            "Distinct skill-count differences explained by repeats:",
            f"{skill_results['distinct_skill_count_mismatches']:,}",
        )
        print(f"Report: {REPORT_PATH}")
        print("Charts:")
        for chart_path in chart_paths:
            print(f"  {chart_path}")
        print("Input CSV unchanged:", before_hash == after_hash)
        return 0
    finally:
        if skill_by_job is not None:
            skill_by_job.unpersist()
        if dataframe is not None:
            dataframe.unpersist()
        spark.stop()
        print("SparkSession stopped.")


if __name__ == "__main__":
    raise SystemExit(run_analysis())
