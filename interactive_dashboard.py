from __future__ import annotations

import re
from collections import Counter
from pathlib import Path
from typing import Any

import altair as alt
import numpy as np
import pandas as pd
import streamlit as st


PROJECT_ROOT = Path(__file__).resolve().parent
CLEANED_DATA_PATH = (
    PROJECT_ROOT
    / "output"
    / "cleaned_indian_tech_jobs"
    / "cleaned_indian_tech_jobs.csv"
)
CORRECTED_SALARY_PATH = (
    PROJECT_ROOT
    / "output"
    / "step6_3_corrected"
    / "cleaned_indian_tech_jobs_salary_corrected.csv"
)

SALARY_COLUMNS = [
    "job_id",
    "salary_min_lpa_corrected",
    "salary_max_lpa_corrected",
    "salary_midpoint_lpa_corrected",
    "salary_data_status",
]
EXCLUDED_SALARY_STATUSES = {
    "undisclosed",
    "unpaid_excluded",
    "excluded_zero_amount",
}
ALL_COMPANIES = "All companies"
FILTER_KEYS = (
    "filter_role_category",
    "filter_city",
    "filter_work_mode",
    "filter_experience_tier",
    "filter_company_name",
    "filter_salary_disclosure",
)
GREEN = "#176B57"
GREEN_PALETTE = ["#176B57", "#2B8A72", "#5AAE91", "#91CDB3", "#C5E7D7"]

REQUIRED_COLUMNS = {
    "job_id",
    "job_title",
    "company_name",
    "role_category",
    "skills_required",
    "work_mode",
    "experience_tier",
    "salary_disclosed",
    "primary_city",
    "skill_domain",
    "company_size_bucket",
}


def _skill_tokens(value: Any) -> tuple[tuple[str, str], ...]:
    if pd.isna(value):
        return ()

    variants: dict[str, str] = {}
    for token in str(value).split(","):
        display = re.sub(r"\s+", " ", token).strip()
        key = display.lower()
        if display and key != "not available":
            variants[key] = min(display, variants.get(key, display))
    return tuple(sorted(variants.items()))


def _salary_disclosed_values(values: pd.Series) -> pd.Series:
    if pd.api.types.is_bool_dtype(values):
        return values.fillna(False)
    normalized = values.astype("string").str.strip().str.lower()
    return normalized.isin({"true", "1", "yes", "y"}).fillna(False)


def _valid_corrected_salary(data: pd.DataFrame) -> pd.Series:
    minimum = pd.to_numeric(data["salary_min_lpa_corrected"], errors="coerce")
    maximum = pd.to_numeric(data["salary_max_lpa_corrected"], errors="coerce")
    midpoint = pd.to_numeric(data["salary_midpoint_lpa_corrected"], errors="coerce")
    status = data["salary_data_status"].astype("string").str.strip().str.lower()

    finite = (
        np.isfinite(minimum)
        & np.isfinite(maximum)
        & np.isfinite(midpoint)
    )
    valid = (
        status.notna()
        & ~status.isin(EXCLUDED_SALARY_STATUSES)
        & finite
        & (minimum >= 0)
        & (maximum > 0)
        & (minimum <= maximum)
        & (midpoint >= minimum)
        & (midpoint <= maximum)
    )
    return valid.fillna(False)


def _add_derived_columns(data: pd.DataFrame) -> pd.DataFrame:
    data = data.copy()
    for column in (
        "salary_min_lpa_corrected",
        "salary_max_lpa_corrected",
        "salary_midpoint_lpa_corrected",
    ):
        data[column] = pd.to_numeric(data[column], errors="coerce")

    data["_salary_valid"] = _valid_corrected_salary(data)
    data["_salary_disclosure_status"] = np.where(
        _salary_disclosed_values(data["salary_disclosed"]),
        "Disclosed",
        "Undisclosed",
    )
    data["_skill_tokens"] = data["skills_required"].map(_skill_tokens)

    spelling_counts: dict[str, Counter[str]] = {}
    for tokens in data["_skill_tokens"]:
        for key, display in tokens:
            spelling_counts.setdefault(key, Counter())[display] += 1
    canonical = {
        key: min(variants, key=lambda display: (-variants[display], display))
        for key, variants in spelling_counts.items()
    }
    data["_canonical_skills"] = [
        tuple((key, canonical[key]) for key, _ in tokens)
        for tokens in data["_skill_tokens"]
    ]
    return data


@st.cache_data(show_spinner="Loading project datasets...")
def load_dashboard_data() -> pd.DataFrame:
    for path in (CLEANED_DATA_PATH, CORRECTED_SALARY_PATH):
        if not path.is_file():
            raise FileNotFoundError(f"Required project data file was not found: {path}")

    cleaned = pd.read_csv(
        CLEANED_DATA_PATH,
        dtype={"job_id": "string"},
        low_memory=False,
    )
    missing = sorted(REQUIRED_COLUMNS - set(cleaned.columns))
    if missing:
        raise ValueError(
            "The cleaned dataset is missing required columns: " + ", ".join(missing)
        )

    corrected = pd.read_csv(
        CORRECTED_SALARY_PATH,
        usecols=SALARY_COLUMNS,
        dtype={"job_id": "string"},
        low_memory=False,
    )
    if cleaned["job_id"].isna().any() or corrected["job_id"].isna().any():
        raise ValueError("Both datasets must contain a job_id for every record.")
    if cleaned["job_id"].duplicated().any() or corrected["job_id"].duplicated().any():
        raise ValueError("A one-to-one salary join is not possible with duplicate job_id values.")
    if len(cleaned) != len(corrected):
        raise ValueError(
            "The cleaned and corrected salary datasets have different row counts: "
            f"{len(cleaned):,} and {len(corrected):,}."
        )

    data = cleaned.merge(
        corrected,
        on="job_id",
        how="left",
        validate="one_to_one",
        indicator=True,
    )
    if not data["_merge"].eq("both").all():
        raise ValueError("Some cleaned listings have no matching corrected salary row.")
    data = data.drop(columns="_merge")
    return _add_derived_columns(data)


def filter_data(data: pd.DataFrame, filters: dict[str, Any]) -> pd.DataFrame:
    mask = pd.Series(True, index=data.index)
    for key, column in (
        ("role_category", "role_category"),
        ("city", "primary_city"),
        ("work_mode", "work_mode"),
        ("experience_tier", "experience_tier"),
        ("salary_disclosure", "_salary_disclosure_status"),
    ):
        selected = filters.get(key) or ()
        if selected:
            mask &= _clean_labels(data[column]).isin(selected).fillna(False)

    company = filters.get("company_name")
    if company and company != ALL_COMPANIES:
        mask &= _clean_labels(data["company_name"]).eq(company).fillna(False)
    return data.loc[mask].copy()


def calculate_kpis(data: pd.DataFrame) -> dict[str, Any]:
    total = len(data)
    company_names = data["company_name"].astype("string").str.strip()
    company_count = int(company_names[company_names.ne("") & company_names.notna()].nunique())

    valid_salary = data.loc[data["_salary_valid"], "salary_midpoint_lpa_corrected"]
    median_salary = float(valid_salary.median()) if not valid_salary.empty else None
    onsite_pct = (
        float(data["work_mode"].eq("On-site").sum() * 100 / total) if total else None
    )
    disclosure_pct = (
        float(_salary_disclosed_values(data["salary_disclosed"]).sum() * 100 / total)
        if total
        else None
    )
    role_counts = data["role_category"].dropna().astype(str).value_counts()
    top_role = (str(role_counts.index[0]), int(role_counts.iloc[0])) if not role_counts.empty else None

    return {
        "total_jobs": total,
        "total_companies": company_count,
        "median_salary": median_salary,
        "onsite_pct": onsite_pct,
        "salary_disclosure_pct": disclosure_pct,
        "top_role": top_role,
    }


def _clean_labels(values: pd.Series) -> pd.Series:
    labels = values.astype("string").str.strip()
    return labels.mask(labels.eq("") | labels.isna(), "Unknown")


def _count_frame(data: pd.DataFrame, column: str, label: str) -> pd.DataFrame:
    counts = _clean_labels(data[column]).value_counts()
    result = counts.rename_axis(label).reset_index(name="Listings")
    return result.sort_values(["Listings", label], ascending=[False, True])


def _median_frame(
    data: pd.DataFrame,
    group_column: str,
    label: str,
    limit: int | None = None,
) -> pd.DataFrame:
    valid = data.loc[data["_salary_valid"]].copy()
    if valid.empty:
        return pd.DataFrame(
            columns=[label, "Median LPA", "Listings", "Q1 LPA", "Q3 LPA"]
        )
    valid[label] = _clean_labels(valid[group_column])
    result = (
        valid.groupby(label, dropna=False)["salary_midpoint_lpa_corrected"]
        .agg(
            median="median",
            count="count",
            q1=lambda values: values.quantile(0.25),
            q3=lambda values: values.quantile(0.75),
        )
        .reset_index()
        .rename(
            columns={
                "median": "Median LPA",
                "count": "Listings",
                "q1": "Q1 LPA",
                "q3": "Q3 LPA",
            }
        )
        .sort_values(["Median LPA", label], ascending=[False, True])
    )
    return result.head(limit) if limit else result


def _show_chart(chart: alt.Chart, frame: pd.DataFrame, empty_message: str) -> bool:
    if frame.empty:
        st.info(empty_message)
        return False
    st.altair_chart(chart, width="stretch")
    return True


def _bar_chart(
    frame: pd.DataFrame,
    category: str,
    value: str = "Listings",
    value_title: str = "Job listings",
    height: int | None = None,
) -> alt.Chart:
    chart_height = height or max(240, min(520, 25 * len(frame)))
    return (
        alt.Chart(frame)
        .mark_bar(color=GREEN, cornerRadiusEnd=3)
        .encode(
            x=alt.X(
                f"{value}:Q",
                title=value_title,
                scale=alt.Scale(domainMin=0),
            ),
            y=alt.Y(f"{category}:N", title=None, sort="-x"),
            tooltip=[
                alt.Tooltip(f"{category}:N", title=category),
                alt.Tooltip(f"{value}:Q", title=value_title, format=",.2f"),
            ],
        )
        .properties(height=chart_height)
    )


def _donut_chart(frame: pd.DataFrame, category: str) -> alt.Chart:
    return (
        alt.Chart(frame)
        .mark_arc(innerRadius=58)
        .encode(
            theta=alt.Theta("Listings:Q"),
            color=alt.Color(
                f"{category}:N",
                title=category,
                scale=alt.Scale(range=GREEN_PALETTE),
            ),
            tooltip=[
                alt.Tooltip(f"{category}:N", title=category),
                alt.Tooltip("Listings:Q", title="Listings", format=","),
                alt.Tooltip("Share:Q", title="Share", format=".2%"),
            ],
        )
        .properties(height=340)
    )


def _with_share(frame: pd.DataFrame) -> pd.DataFrame:
    result = frame.copy()
    total = result["Listings"].sum()
    result["Share"] = result["Listings"] / total if total else 0
    return result


def _render_insights(points: list[str]) -> None:
    if len(points) != 3:
        raise ValueError("Each chart must have exactly three insight points.")
    st.markdown("**Insights**\n\n" + "\n".join(f"- {point}" for point in points))


def _count_insights(
    frame: pd.DataFrame,
    label: str,
    metric: str = "job listings",
    group_name: str = "groups",
) -> list[str]:
    ranked = frame.sort_values(["Listings", label], ascending=[False, True])
    top = ranked.iloc[0]
    top_count = int(top["Listings"])
    total = int(ranked["Listings"].sum())
    share = top_count / total if total else 0.0
    if len(ranked) > 1:
        second = ranked.iloc[1]
        comparison = (
            f"It exceeds {second[label]} by "
            f"{top_count - int(second['Listings']):,} {metric}."
        )
    else:
        comparison = f"Only one entry remains among the {group_name}."
    return [
        f"{top[label]} leads with {top_count:,} {metric}.",
        comparison,
        f"It accounts for {share:.1%} of the {total:,} {metric} shown.",
    ]


def _salary_group_insights(
    frame: pd.DataFrame,
    label: str,
    valid_record_count: int,
) -> list[str]:
    ranked = frame.sort_values(["Median LPA", label], ascending=[False, True])
    top = ranked.iloc[0]
    if len(ranked) > 1:
        lowest = ranked.sort_values(["Median LPA", label]).iloc[0]
        comparison = (
            f"The median spans {top['Median LPA'] - lowest['Median LPA']:.2f} LPA "
            f"from {lowest[label]} to {top[label]}."
        )
    else:
        comparison = f"Only {top[label]} has valid corrected midpoint records here."
    return [
        f"{top[label]} has the highest median: {top['Median LPA']:.2f} LPA; "
        f"{valid_record_count:,} valid records are used.",
        comparison,
        "These are corrected advertised range midpoints, not observed employee salaries.",
    ]


def _salary_distribution_insights(valid: pd.DataFrame) -> list[str]:
    midpoint = valid["salary_midpoint_lpa_corrected"]
    median = float(midpoint.median())
    q1 = float(midpoint.quantile(0.25))
    q3 = float(midpoint.quantile(0.75))
    return [
        f"The median corrected midpoint is {median:.2f} LPA "
        f"across {len(valid):,} valid records.",
        f"The middle half spans {q1:.2f}–{q3:.2f} LPA, a spread of {q3 - q1:.2f} LPA.",
        "These are corrected advertised range midpoints, not observed employee salaries.",
    ]


def _city_mode_insights(frame: pd.DataFrame) -> list[str]:
    ranked = frame.sort_values(
        ["Listings", "City", "Work mode"], ascending=[False, True, True]
    )
    top = ranked.iloc[0]
    if len(ranked) > 1:
        next_group = ranked.iloc[1]
        comparison = (
            f"It exceeds the next city/work-mode combination by "
            f"{int(top['Listings']) - int(next_group['Listings']):,} listings."
        )
    else:
        comparison = "Only one city/work-mode combination remains after filtering."
    return [
        f"{top['City']} has the most {str(top['Work mode']).lower()} listings "
        f"({int(top['Listings']):,}).",
        comparison,
        f"The chart shows {int(ranked['Listings'].sum()):,} remote/hybrid listings "
        f"across {ranked['City'].nunique():,} physical cities.",
    ]


def _salary_range_chart(frame: pd.DataFrame, label: str) -> alt.Chart:
    chart_data = frame.copy()
    chart_data["Median label"] = chart_data.apply(
        lambda row: f"{row['Median LPA']:.2f} (n={int(row['Listings']):,})",
        axis=1,
    )
    order = chart_data[label].tolist()
    tooltip = [
        alt.Tooltip(f"{label}:N", title=label),
        alt.Tooltip("Median LPA:Q", title="Median (LPA)", format=".2f"),
        alt.Tooltip("Q1 LPA:Q", title="Q1 (LPA)", format=".2f"),
        alt.Tooltip("Q3 LPA:Q", title="Q3 (LPA)", format=".2f"),
        alt.Tooltip("Listings:Q", title="Valid listings", format=","),
    ]
    interval = alt.Chart(chart_data).mark_rule(
        color="#8FC7B1",
        strokeWidth=7,
    ).encode(
        x=alt.X(
            "Q1 LPA:Q",
            title="Corrected salary midpoint (LPA)",
            scale=alt.Scale(domainMin=0),
        ),
        x2=alt.X2("Q3 LPA:Q"),
        y=alt.Y(f"{label}:N", title=None, sort=order),
        tooltip=tooltip,
    )
    median = alt.Chart(chart_data).mark_point(
        color=GREEN,
        filled=True,
        size=70,
    ).encode(
        x=alt.X("Median LPA:Q"),
        y=alt.Y(f"{label}:N", title=None, sort=order),
        tooltip=tooltip,
    )
    labels = alt.Chart(chart_data).mark_text(
        align="left",
        dx=8,
        color=GREEN,
        fontSize=11,
    ).encode(
        x=alt.X("Median LPA:Q"),
        y=alt.Y(f"{label}:N", title=None, sort=order),
        text=alt.Text("Median label:N"),
    )
    return alt.layer(interval, median, labels).properties(
        height=max(250, min(430, len(chart_data) * 48))
    )


def _render_kpis(data: pd.DataFrame) -> None:
    kpis = calculate_kpis(data)
    top_role = kpis["top_role"]
    cards = [
        ("Total Job Listings", f"{kpis['total_jobs']:,}"),
        ("Total Companies", f"{kpis['total_companies']:,}"),
        (
            "Median Disclosed Salary",
            f"{kpis['median_salary']:.2f} LPA" if kpis["median_salary"] is not None else "N/A",
        ),
        ("On-site Listings", f"{kpis['onsite_pct']:.2f}%" if kpis["onsite_pct"] is not None else "N/A"),
        (
            "Salary Disclosure",
            f"{kpis['salary_disclosure_pct']:.2f}%"
            if kpis["salary_disclosure_pct"] is not None
            else "N/A",
        ),
        (
            "Largest Broad Job Category",
            f"{top_role[0]} ({top_role[1]:,})" if top_role else "N/A",
        ),
    ]
    for row_start in (0, 3):
        columns = st.columns(3)
        for column, (label, value) in zip(columns, cards[row_start : row_start + 3]):
            with column:
                st.metric(label, value)
    st.caption(
        "Salary statistics use only records with valid corrected salary midpoint values. "
        "Unpaid, zero-amount, undisclosed, and otherwise invalid records are excluded."
    )


def _role_and_skill_counts(data: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    skill_counts: Counter[str] = Counter()
    skill_labels: dict[str, str] = {}
    for tokens in data["_canonical_skills"]:
        for key, display in tokens:
            skill_counts[key] += 1
            skill_labels[key] = display
    top_skills = sorted(
        skill_counts.items(),
        key=lambda item: (-item[1], skill_labels[item[0]].casefold()),
    )[:20]
    skills = pd.DataFrame(
        [{"Skill": skill_labels[key], "Listings": count} for key, count in top_skills],
        columns=["Skill", "Listings"],
    )
    return _count_frame(data, "role_category", "Role category"), skills


def _render_overview(data: pd.DataFrame) -> None:
    st.info(
        "Reconciliation note: the saved location report lists 18,669 On-site listings "
        "(80.47%), while the current source rows contain 18,701 of 23,201 (80.60%). "
        "Dashboard figures are recalculated from the current project data files; "
        "interactive results below follow those source rows."
    )
    st.subheader("Job market overview")
    left, right = st.columns(2)
    roles = _count_frame(data, "role_category", "Role category")
    with left:
        st.markdown("**Job listings by broad role category**")
        if _show_chart(
            _bar_chart(roles, "Role category"),
            roles,
            "No job-role data is available for the selected filters.",
        ):
            _render_insights(_count_insights(roles, "Role category"))
    with right:
        cities = data.loc[_clean_labels(data["primary_city"]).ne("Remote")]
        city_counts = _count_frame(cities, "primary_city", "City").head(10)
        st.markdown("**Top 10 physical cities**")
        if _show_chart(
            _bar_chart(city_counts, "City"),
            city_counts,
            "No physical-city data is available for the selected filters.",
        ):
            _render_insights(
                _count_insights(city_counts, "City", group_name="physical cities")
            )

    left, right = st.columns(2)
    modes = _with_share(_count_frame(data, "work_mode", "Work mode"))
    with left:
        st.markdown("**Work mode distribution**")
        if _show_chart(
            _donut_chart(modes, "Work mode"),
            modes,
            "No work-mode data is available for the selected filters.",
        ):
            _render_insights(
                _count_insights(modes, "Work mode", group_name="work modes")
            )
    with right:
        salary_rows = data.loc[data["_salary_valid"]]
        st.markdown("**Corrected salary midpoint distribution**")
        if salary_rows.empty:
            st.info("No valid corrected salary records match the selected filters.")
        else:
            histogram = (
                alt.Chart(salary_rows)
                .mark_bar(color=GREEN)
                .encode(
                    x=alt.X(
                        "salary_midpoint_lpa_corrected:Q",
                        bin=alt.Bin(maxbins=30),
                        title="Corrected salary midpoint (LPA)",
                    ),
                    y=alt.Y("count():Q", title="Job listings"),
                    tooltip=[
                        alt.Tooltip("count():Q", title="Listings", format=","),
                    ],
                )
                .properties(height=340)
            )
            st.altair_chart(histogram, width="stretch")
            _render_insights(_salary_distribution_insights(salary_rows))


def _render_roles_and_skills(data: pd.DataFrame) -> None:
    st.subheader("Job roles and technical skills")
    st.caption(
        "Skills are split on commas, whitespace-normalized, and deduplicated within each "
        "listing; capitalization variants are combined but synonyms are not merged."
    )
    roles, skills = _role_and_skill_counts(data)
    titles = _count_frame(data, "job_title", "Job title").head(15)
    domains = _with_share(_count_frame(data, "skill_domain", "Skill domain"))

    left, right = st.columns(2)
    with left:
        st.markdown("**Job listings by broad role category**")
        if _show_chart(
            _bar_chart(roles, "Role category"), roles, "No role data for these filters."
        ):
            _render_insights(_count_insights(roles, "Role category"))
    with right:
        st.markdown("**Top 15 specific job titles**")
        if _show_chart(
            _bar_chart(titles, "Job title"), titles, "No job-title data for these filters."
        ):
            _render_insights(
                _count_insights(titles, "Job title", group_name="job titles")
            )

    left, right = st.columns(2)
    with left:
        st.markdown("**Top 20 technical skills**")
        if _show_chart(
            _bar_chart(skills, "Skill"), skills, "No parsed skills for these filters."
        ):
            _render_insights(
                _count_insights(
                    skills,
                    "Skill",
                    metric="listing-skill mentions",
                    group_name="skills",
                )
            )
    with right:
        st.markdown("**Skill domain distribution**")
        if _show_chart(
            _donut_chart(domains, "Skill domain"),
            domains,
            "No skill-domain data for these filters.",
        ):
            _render_insights(
                _count_insights(domains, "Skill domain", group_name="skill domains")
            )


def _render_salary(data: pd.DataFrame) -> None:
    st.subheader("Corrected salary analysis")
    valid = data.loc[data["_salary_valid"]]
    if valid.empty:
        st.info("No valid corrected salary records match the selected filters.")
        return

    midpoint = "salary_midpoint_lpa_corrected"
    median_value = float(valid[midpoint].median())
    histogram = alt.Chart(valid).mark_bar(color=GREEN).encode(
        x=alt.X(
            f"{midpoint}:Q",
            bin=alt.Bin(maxbins=30),
            title="Corrected salary midpoint (LPA)",
        ),
        y=alt.Y("count():Q", title="Number of valid listings"),
        tooltip=[alt.Tooltip("count():Q", title="Valid listings", format=",")],
    )
    median_rule = (
        alt.Chart(pd.DataFrame({midpoint: [median_value]}))
        .mark_rule(color="#B35D3F", strokeDash=[6, 4], strokeWidth=2)
        .encode(
            x=alt.X(f"{midpoint}:Q"),
            tooltip=[
                alt.Tooltip(f"{midpoint}:Q", title="Median (LPA)", format=".2f")
            ],
        )
    )
    salary_distribution = alt.layer(histogram, median_rule).properties(height=340)

    by_role = _median_frame(valid, "role_category", "Role category")
    by_experience = _median_frame(valid, "experience_tier", "Experience tier")
    experience_order = {
        "Fresher": 0,
        "Junior (0-2 Yrs)": 1,
        "Mid (3-5 Yrs)": 2,
        "Senior (6-8 Yrs)": 3,
        "Lead/Architect (9+ Yrs)": 4,
    }
    by_experience["_tier_order"] = by_experience["Experience tier"].map(
        experience_order
    )
    by_experience = by_experience.sort_values("_tier_order").drop(
        columns="_tier_order"
    )
    by_mode = _median_frame(valid, "work_mode", "Work mode")

    st.markdown("**Valid corrected salary midpoint distribution**")
    st.altair_chart(salary_distribution, width="stretch")
    _render_insights(_salary_distribution_insights(valid))

    left, right = st.columns(2)
    with left:
        st.markdown("**Median corrected salary by job role (Q1–Q3 range)**")
        if _show_chart(
            _salary_range_chart(by_role, "Role category"),
            by_role,
            "No role-level salary data for these filters.",
        ):
            _render_insights(
                _salary_group_insights(by_role, "Role category", len(valid))
            )
    with right:
        st.markdown("**Median corrected salary by experience tier (Q1–Q3 range)**")
        if _show_chart(
            _salary_range_chart(by_experience, "Experience tier"),
            by_experience,
            "No experience-level salary data for these filters.",
        ):
            _render_insights(
                _salary_group_insights(by_experience, "Experience tier", len(valid))
            )

    st.markdown("**Median corrected salary by work mode (Q1–Q3 range)**")
    if _show_chart(
        _salary_range_chart(by_mode, "Work mode"),
        by_mode,
        "No work-mode salary data for these filters.",
    ):
        _render_insights(_salary_group_insights(by_mode, "Work mode", len(valid)))


def _render_location(data: pd.DataFrame) -> None:
    st.subheader("Location and work mode")
    st.caption(
        "“Remote” is excluded from physical-city rankings; remote/hybrid city comparisons "
        "use the remaining physical-city labels."
    )
    physical = data.loc[_clean_labels(data["primary_city"]).ne("Remote")].copy()
    cities = _count_frame(physical, "primary_city", "City").head(10)
    modes = _with_share(_count_frame(data, "work_mode", "Work mode"))

    left, right = st.columns(2)
    with left:
        st.markdown("**Top 10 physical cities**")
        if _show_chart(
            _bar_chart(cities, "City"),
            cities,
            "No physical-city data for these filters.",
        ):
            _render_insights(
                _count_insights(cities, "City", group_name="physical cities")
            )
    with right:
        st.markdown("**Work mode distribution**")
        if _show_chart(
            _donut_chart(modes, "Work mode"),
            modes,
            "No work-mode data for these filters.",
        ):
            _render_insights(
                _count_insights(modes, "Work mode", group_name="work modes")
            )

    major_cities = cities["City"].tolist()
    comparison = physical.loc[physical["primary_city"].isin(major_cities)]
    comparison = comparison.loc[
        comparison["work_mode"].astype("string").isin(["Remote", "Hybrid"])
    ]
    remote_hybrid = (
        comparison.groupby(["primary_city", "work_mode"], dropna=False)
        .size()
        .rename("Listings")
        .reset_index()
        .rename(columns={"primary_city": "City", "work_mode": "Work mode"})
    )
    st.markdown("**Remote and hybrid listings by major physical city**")
    if remote_hybrid.empty:
        st.info("No remote or hybrid listings in the selected major physical cities.")
    else:
        order = major_cities
        city_chart = (
            alt.Chart(remote_hybrid)
            .mark_bar()
            .encode(
                x=alt.X("City:N", sort=order, title=None, axis=alt.Axis(labelAngle=-35)),
                xOffset=alt.XOffset("Work mode:N"),
                y=alt.Y("Listings:Q", title="Job listings"),
                color=alt.Color(
                    "Work mode:N",
                    scale=alt.Scale(domain=["Remote", "Hybrid"], range=[GREEN, "#8FC7B1"]),
                ),
                tooltip=["City:N", "Work mode:N", "Listings:Q"],
            )
            .properties(height=360)
        )
        st.altair_chart(city_chart, width="stretch")
        _render_insights(_city_mode_insights(remote_hybrid))


def _render_companies(data: pd.DataFrame) -> None:
    st.subheader("Company analysis")
    st.caption(
        "Company-size groups use the supplied company_size_bucket field; they are not "
        "independently verified against employee headcounts."
    )
    company_names = data.copy()
    company_names["company_name"] = _clean_labels(company_names["company_name"])
    companies = _count_frame(company_names, "company_name", "Company").head(10)
    sizes = _with_share(_count_frame(data, "company_size_bucket", "Company size"))

    left, right = st.columns(2)
    with left:
        st.markdown("**Top 10 companies by listings**")
        if _show_chart(
            _bar_chart(companies, "Company"),
            companies,
            "No company data is available for the selected filters.",
        ):
            _render_insights(
                _count_insights(companies, "Company", group_name="companies")
            )
    with right:
        st.markdown("**Company size distribution**")
        if _show_chart(
            _donut_chart(sizes, "Company size"),
            sizes,
            "No company-size data is available for the selected filters.",
        ):
            _render_insights(
                _count_insights(sizes, "Company size", group_name="company-size groups")
            )


def _render_sidebar(data: pd.DataFrame) -> tuple[str, dict[str, Any]]:
    st.sidebar.header("Dashboard navigation")
    section = st.sidebar.radio(
        "Section",
        [
            "Overview",
            "Job Roles and Skills",
            "Salary Analysis",
            "Location and Work Mode",
            "Company Analysis",
        ],
        label_visibility="collapsed",
    )
    st.sidebar.divider()
    st.sidebar.subheader("Filters")
    if st.sidebar.button("Reset all filters", width="stretch"):
        for key in FILTER_KEYS:
            st.session_state.pop(key, None)
        st.rerun()

    roles = sorted(_clean_labels(data["role_category"]).unique().tolist())
    cities = sorted(_clean_labels(data["primary_city"]).unique().tolist())
    work_modes = sorted(_clean_labels(data["work_mode"]).unique().tolist())
    experience = sorted(_clean_labels(data["experience_tier"]).unique().tolist())
    companies = sorted(
        _clean_labels(data["company_name"]).unique().tolist(),
        key=str.casefold,
    )
    disclosure = ["Disclosed", "Undisclosed"]

    selected_roles = st.sidebar.multiselect(
        "Job role category", roles, key="filter_role_category", placeholder="All categories"
    )
    selected_cities = st.sidebar.multiselect(
        "City", cities, key="filter_city", placeholder="All cities"
    )
    selected_modes = st.sidebar.multiselect(
        "Work mode", work_modes, key="filter_work_mode", placeholder="All work modes"
    )
    selected_experience = st.sidebar.multiselect(
        "Experience tier",
        experience,
        key="filter_experience_tier",
        placeholder="All experience tiers",
    )
    selected_company = st.sidebar.selectbox(
        "Company name",
        [ALL_COMPANIES, *companies],
        key="filter_company_name",
    )
    selected_disclosure = st.sidebar.multiselect(
        "Salary disclosure status",
        disclosure,
        key="filter_salary_disclosure",
        placeholder="All disclosure statuses",
    )
    st.sidebar.caption("Leave a filter empty to include all values.")

    return section, {
        "role_category": selected_roles,
        "city": selected_cities,
        "work_mode": selected_modes,
        "experience_tier": selected_experience,
        "company_name": selected_company,
        "salary_disclosure": selected_disclosure,
    }


def main() -> None:
    st.set_page_config(
        page_title="Indian IT Job Market Analytics",
        layout="wide",
    )
    st.markdown(
        """
        <style>
        .stApp { background: #f3f6f4; color: #17231f; }
        [data-testid="stHeader"] { background: transparent; }
        [data-testid="stSidebar"] { background: #e8efeb; }
        [data-testid="stMetric"] {
            background: #ffffff;
            border: 1px solid #dce7e1;
            border-radius: 12px;
            padding: 14px 16px;
            box-shadow: 0 2px 8px rgba(20, 54, 43, 0.06);
        }
        .hero {
            background: #145746;
            color: white;
            padding: 24px 28px;
            border-radius: 14px;
            margin-bottom: 18px;
        }
        .hero h1 { color: white; margin: 0 0 5px 0; font-size: 30px; }
        .hero p { color: #d7eee5; margin: 0; font-size: 16px; }
        </style>
        """,
        unsafe_allow_html=True,
    )
    data = load_dashboard_data()
    section, filters = _render_sidebar(data)
    filtered = filter_data(data, filters)

    st.markdown(
        """
        <div class="hero">
          <h1>Indian IT Job Market Analysis and Skill Demand Insights Using PySpark</h1>
          <p>Interactive Big Data Analytics Dashboard</p>
        </div>
        """,
        unsafe_allow_html=True,
    )
    _render_kpis(filtered)
    st.divider()

    if section == "Overview":
        _render_overview(filtered)
    elif section == "Job Roles and Skills":
        _render_roles_and_skills(filtered)
    elif section == "Salary Analysis":
        _render_salary(filtered)
    elif section == "Location and Work Mode":
        _render_location(filtered)
    else:
        _render_companies(filtered)


if __name__ == "__main__":
    main()
