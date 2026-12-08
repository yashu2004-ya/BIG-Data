from pathlib import Path

import streamlit as st


PROJECT_ROOT = Path(__file__).resolve().parent
VISUALIZATIONS = PROJECT_ROOT / "visualizations"

SECTIONS = [
    {
        "title": "Job Roles",
        "introduction": (
            "Broad role categories summarize related job families, while specific "
            "titles retain the wording used in individual listings."
        ),
        "charts": [
            {
                "file": "step6_2/top_15_job_titles.png",
                "title": "Most frequent specific job titles",
                "explanation": (
                    "Ranks the 15 specific job titles with the most listings."
                ),
                "insight": (
                    "Data Engineer is the most frequent individual title "
                    "(847 listings; 3.65%). The three largest broad role categories "
                    "cover 67.62% of listings, but 13,128 distinct titles appear, "
                    "so searching title variants can help find relevant roles."
                ),
                "source": "reports/step6_2_job_role_and_skills_analysis.md",
            }
        ],
    },
    {
        "title": "Technical Skills",
        "introduction": (
            "Skill counts represent listings containing a normalized skill. "
            "Listings may contain multiple skills, so percentages overlap."
        ),
        "charts": [
            {
                "file": "step6_2/top_20_technical_skills.png",
                "title": "Top 20 technical skills",
                "explanation": (
                    "Shows how many listings contain each of the 20 most common "
                    "normalized skills."
                ),
                "insight": (
                    "Python leads with 4,264 listings (18.38%), followed by Data "
                    "analysis (16.28%), Machine learning (15.17%), and SQL (12.67%). "
                    "These are useful starting points, not universal job requirements."
                ),
                "source": "reports/step6_2_job_role_and_skills_analysis.md",
            },
            {
                "file": "step6_2/top_skills_by_role_category.png",
                "title": "Top skills within each broad role",
                "explanation": (
                    "Compares the ten most frequent skills separately across the six "
                    "broad role categories."
                ),
                "insight": (
                    "The role-specific panels show why skill preparation should be "
                    "tailored to a target role. The report found 518 skills appearing "
                    "across all six categories."
                ),
                "source": "reports/step6_2_job_role_and_skills_analysis.md",
            },
            {
                "file": "step6_2/skill_domain_distribution.png",
                "title": "Job listings by skill domain",
                "explanation": (
                    "Shows how listings are distributed across the five dataset "
                    "skill-domain labels."
                ),
                "insight": (
                    "Business Intelligence is the largest labeled domain "
                    "(11,124 listings; 47.95%), followed by AI/ML/DL "
                    "(6,591; 28.41%). This describes the dataset's labels, not "
                    "the depth of skills or the whole market."
                ),
                "source": "reports/step6_2_job_role_and_skills_analysis.md",
            },
            {
                "file": "step6_2/top_15_skill_combinations.png",
                "title": "Commonly co-occurring skill pairs",
                "explanation": (
                    "Ranks pairs of skills that occur together in the same listings."
                ),
                "insight": (
                    "Machine learning and Python are the most frequent pair, "
                    "appearing together in 1,192 listings (5.14%). Co-occurrence "
                    "does not mean one skill requires the other."
                ),
                "source": "reports/step6_2_job_role_and_skills_analysis.md",
            },
        ],
    },
    {
        "title": "Salary Analysis",
        "introduction": (
            "Salary visuals use the corrected Step 6.3 fields parsed from the raw "
            "salary text. Midpoints summarize advertised ranges; they are not "
            "observed or guaranteed salaries."
        ),
        "charts": [
            {
                "file": "step6_3/overall_salary_distribution.png",
                "title": "Corrected salary midpoint distribution",
                "explanation": (
                    "Shows valid, finite corrected salary midpoints in LPA."
                ),
                "insight": (
                    "There are 2,459 usable midpoints. The median is 14.00 LPA "
                    "and the mean is 15.57 LPA; the mean is more affected by "
                    "high values."
                ),
                "source": "reports/step6_3_salary_and_experience_analysis.md",
            },
            {
                "file": "step6_3/median_salary_by_role.png",
                "title": "Corrected median salary midpoint by role",
                "explanation": (
                    "Compares role medians in LPA using valid corrected salary "
                    "midpoints."
                ),
                "insight": (
                    "Data Scientist has the highest median (18.75 LPA; n=692), "
                    "while Data Analyst has the lowest (6.75 LPA; n=526). "
                    "Role, seniority, employer, and responsibilities are not "
                    "controlled."
                ),
                "source": "reports/step6_3_salary_and_experience_analysis.md",
            },
            {
                "file": "step6_3/salary_by_city.png",
                "title": "Corrected median salary midpoint by city",
                "explanation": (
                    "Compares eligible physical cities with at least 30 valid "
                    "corrected salary records."
                ),
                "insight": (
                    "Hyderabad and Pune have the highest reported median "
                    "(20.00 LPA); Ahmedabad has the lowest (7.25 LPA). "
                    "These descriptive differences do not isolate a location effect."
                ),
                "source": "reports/step6_3_salary_and_experience_analysis.md",
            },
            {
                "file": "step6_3/salary_by_work_mode.png",
                "title": "Corrected median salary midpoint by work mode",
                "explanation": (
                    "Compares corrected salary midpoints for On-site, Hybrid, "
                    "and Remote listings."
                ),
                "insight": (
                    "Hybrid has a median of 20.00 LPA (n=721), compared with "
                    "15.00 LPA for Remote (n=119) and 11.00 LPA for On-site "
                    "(n=1,619). These groups differ in disclosure and listing mix; "
                    "the chart does not show that work mode causes a salary difference."
                ),
                "source": "reports/step6_3_salary_and_experience_analysis.md",
            },
            {
                "file": "step6_3/experience_distribution.png",
                "title": "Experience requirement distribution",
                "explanation": (
                    "Shows the distribution across the existing experience tiers."
                ),
                "insight": (
                    "Mid (3-5 years) is the largest existing tier, with "
                    "10,112 listings (43.58%). The source experience fields "
                    "were not changed."
                ),
                "source": "reports/step6_3_salary_and_experience_analysis.md",
            },
            {
                "file": "step6_3/salary_by_experience.png",
                "title": "Corrected median salary midpoint by experience",
                "explanation": (
                    "Compares valid corrected salary midpoints across groups "
                    "formed from numeric minimum-experience values."
                ),
                "insight": (
                    "The median is 4.25 LPA for 0-1 years (n=381) and "
                    "31.25 LPA above 10 years (n=55). This is an association "
                    "in the listings, not proof that experience causes higher pay."
                ),
                "source": "reports/step6_3_salary_and_experience_analysis.md",
            },
        ],
    },
    {
        "title": "Location and Work Mode",
        "introduction": (
            "Physical-city comparisons exclude the `Remote` value in "
            "`primary_city`, which is a location label rather than a city."
        ),
        "charts": [
            {
                "file": "step6_4/top_10_physical_cities.png",
                "title": "Top 10 physical cities by listing volume",
                "explanation": (
                    "Ranks physical-city groups by the number of listings."
                ),
                "insight": (
                    "Mumbai leads with 3,271 listings (14.10% of all listings). "
                    "The top ten account for 97.55% of records with a physical-city "
                    "label in this dataset."
                ),
                "source": "reports/step6_4_location_and_work_mode_analysis.md",
            },
            {
                "file": "step6_4/overall_work_mode_distribution.png",
                "title": "Overall work-mode distribution",
                "explanation": (
                    "Shows listing counts and shares for On-site, Hybrid, Remote, "
                    "and unclassified values."
                ),
                "insight": (
                    "On-site represents 80.47% of listings; Hybrid is 10.12% and "
                    "Remote is 9.22%. Another 47 records (0.20%) have "
                    "non-standard work-mode values."
                ),
                "source": "reports/step6_4_location_and_work_mode_analysis.md",
            },
            {
                "file": "step6_4/work_mode_by_role_category.png",
                "title": "Work-mode mix within each role",
                "explanation": (
                    "Shows the percentage mix of work modes within each of the "
                    "six broad role categories."
                ),
                "insight": (
                    "Machine Learning Engineer has the highest Remote share "
                    "(15.38%); Python Developer has the highest Hybrid share "
                    "(14.56%). These are descriptive differences in this sample."
                ),
                "source": "reports/step6_4_location_and_work_mode_analysis.md",
            },
            {
                "file": "step6_4/remote_hybrid_by_major_city.png",
                "title": "Remote and Hybrid shares across major cities",
                "explanation": (
                    "Compares within-city Remote and Hybrid shares for the ten "
                    "largest physical-city groups."
                ),
                "insight": (
                    "Hyderabad has the highest Hybrid share (41.53%; 223 of "
                    "537 listings). Most Remote-mode records use `Remote` as "
                    "`primary_city`, so this city chart represents only the "
                    "physically labeled subset."
                ),
                "source": "reports/step6_4_location_and_work_mode_analysis.md",
            },
        ],
    },
    {
        "title": "Company Analysis",
        "introduction": (
            "Company counts and ratings describe listings in the cleaned dataset. "
            "Ratings are not independently verified measures of job quality."
        ),
        "charts": [
            {
                "file": "step6_5/top_10_companies_by_listings.png",
                "title": "Top 10 companies by listing count",
                "explanation": (
                    "Shows the ten company names associated with the most listings."
                ),
                "insight": (
                    "Tata Consultancy Services leads with 653 listings (2.81%). "
                    "The top ten together account for 11.76% of listings; this "
                    "is not a ranking of total company hiring."
                ),
                "source": "reports/step6_5_company_analysis.md",
            },
            {
                "file": "step6_5/job_listings_by_company_size.png",
                "title": "Listings by company-size category",
                "explanation": (
                    "Shows listing counts by the supplied size buckets and "
                    "unclassified values."
                ),
                "insight": (
                    "Small/Startup (<100) is the largest supplied category "
                    "(18,830 listings; 81.16%). Another 47 values (0.20%) "
                    "are non-standard and remain unclassified."
                ),
                "source": "reports/step6_5_company_analysis.md",
            },
            {
                "file": "step6_5/average_rating_top_10_companies.png",
                "title": "Average rating for the top 10 companies",
                "explanation": (
                    "Compares listing-level average ratings and shows the "
                    "number of rating records for each company."
                ),
                "insight": (
                    "Among these companies, ratings range from 2.80 for "
                    "Logic Planet (n=185) to 5.00 for Sparix Global (n=126). "
                    "Treat them as dataset summaries, not verified assessments."
                ),
                "source": "reports/step6_5_company_analysis.md",
            },
        ],
    },
]


def _show_chart(chart: dict[str, str]) -> None:
    image_path = VISUALIZATIONS / chart["file"]
    if not image_path.is_file():
        st.error(f"Required chart is missing: {image_path.relative_to(PROJECT_ROOT)}")
        return

    st.image(
        str(image_path),
        caption=chart["title"],
        width="stretch",
        alt=chart["title"],
    )
    st.markdown(f"**What it shows:** {chart['explanation']}")
    st.markdown(f"**Important insight:** {chart['insight']}")
    st.caption(f"Source: `{chart['source']}`")


def main() -> None:
    st.set_page_config(
        page_title="Indian IT Job Market Analysis",
        layout="wide",
    )

    st.title("Indian IT Job Market Analysis")
    st.caption("Skill Demand Insights Using PySpark")

    st.header("Project Introduction")
    st.markdown(
        "This presentation summarizes the completed analysis of a cleaned "
        "collection of Indian IT job listings. It brings together role, skill, "
        "corrected salary, experience, location, work-mode, and company findings. "
        "The figures and charts are reused from the project's validated reports; "
        "the app does not rerun analysis."
    )
    st.markdown(
        "**Dataset:** 23,201 listings, 32 columns. "
        "**Snapshot date:** 2025-06-10. "
        "Results describe this dataset, not the entire Indian IT job market."
    )

    for section in SECTIONS:
        st.divider()
        st.header(section["title"])
        st.write(section["introduction"])
        for chart in section["charts"]:
            _show_chart(chart)

    st.divider()
    st.header("Final Findings and Conclusion")
    st.markdown(
        """
1. **Roles:** The three largest broad role categories account for 67.62% of listings, while specific titles are diverse.
2. **Skills:** Python, data analysis, machine learning, and SQL recur most often in the skill text; they are not universal requirements.
3. **Salary:** Only 11.93% of listings disclose salary. Corrected midpoints are useful reference points for that subset, not guaranteed offers.
4. **Location and work mode:** On-site listings dominate, and the `Remote` city label must be distinguished from physical cities.
5. **Companies and experience:** The supplied Small/Startup size category is largest, and higher experience groups show higher salary medians in this sample; neither is a causal or quality measure.

**Conclusion:** Use the findings to guide role-specific learning and job searches, then verify requirements and salary details in individual postings. This is a single scraped snapshot with salary, experience, and categorical data limitations; it should not be used alone as a national market estimate.
"""
    )
    st.caption(
        "Summary source: reports/step6_6_final_analysis_and_conclusion.md"
    )


if __name__ == "__main__":
    main()
