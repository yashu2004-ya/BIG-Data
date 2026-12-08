# Step 6.6 – Final Analysis and Conclusion

## Dataset overview

This project examined the cleaned dataset at `output/cleaned_indian_tech_jobs/cleaned_indian_tech_jobs.csv`. It contains **23,201 job listings and 32 columns**. The reports describe this dataset only; they do not represent every IT vacancy in India.

The analysis covered broad roles and titles, free-text skills, corrected salary ranges, experience requirements, locations, work modes, companies, company-size categories, and company ratings. The dataset's `scraped_at` value is 2025-06-10, so this is a single snapshot rather than a time trend.

## Job role findings

The largest broad role family is **Data Scientist**, with **6,455 listings (27.82%)**. Data Analyst accounts for 4,729 (20.38%), and Business Analyst for 4,505 (19.42%). Together, these three categories represent **67.62%** of listings.

Broad categories group related work; specific job titles preserve the wording used in individual listings. The most frequent specific title is **Data Engineer** with **847 listings (3.65%)**, followed by Business Analyst with 829 (3.57%). The 13,128 distinct titles show why searching only one exact title can miss relevant openings.

## Technical skill findings

The most frequently listed normalized skills are:

- **Python:** 4,264 listings (18.38%)
- **Data analysis:** 3,776 (16.28%)
- **Machine learning:** 3,520 (15.17%)
- **SQL:** 2,940 (12.67%)
- **Analytical:** 2,427 (10.46%)

The most common observed pair is **Machine learning + Python**, appearing together in 1,192 listings (5.14%). This is co-occurrence, not evidence that one skill requires the other. The largest skill domain is Business Intelligence at **11,124 listings (47.95%)**, followed by AI/ML/DL at 6,591 (28.41%).

Skill mentions were counted per listing after trimming and case normalization. Percentages overlap because a listing can mention multiple skills. Synonyms and related terms were not merged, so these frequencies are a guide to this dataset rather than a definitive ranking of required skills.

## Corrected salary and experience findings

Salary was disclosed in **2,768 listings (11.93%)**. After checking `salary_raw` and correcting the separate analytical dataset, **2,459 listings** had usable finite salary midpoints. The corrected midpoint mean is **15.57 LPA** and the median is **14.00 LPA**. These midpoints summarize advertised ranges; they are not observed salaries or guaranteed offers.

The correction addressed 40 monthly salaries that needed annualization, 36 mixed rupee/lakh ranges, and two crore-denominated entries. It also excluded 306 `Unpaid` listings from cash-salary calculations. In total, 309 disclosed listings were excluded from midpoint comparisons because they were unpaid, zero-only, or open-ended without a midpoint. No supported disclosed salary formats remained unresolved.

The earlier numeric-only and corrected overall mean/median both round to 15.57/14.00 LPA, but the minimum midpoint changed from 0.05 to 0.50 LPA and several role, city, and work-mode medians changed. The unchanged headline averages therefore do not mean the conversion errors were harmless.

Among the role categories, Data Scientist had the highest corrected median midpoint (**18.75 LPA**, n=692) and Data Analyst the lowest (**6.75 LPA**, n=526). Across experience groups, the median midpoint was **4.25 LPA** for 0–1 years (n=381) and **31.25 LPA** above 10 years (n=55). These are descriptive comparisons; role, employer, responsibilities, and experience mix were not controlled.

The experience fields themselves were not changed. The reports identify **90 reversed numeric ranges**, **1,161 raw/numeric conflicts**, and **502 non-standard or unparseable raw experience values**. The largest existing experience tier is Mid (3–5 years), with 10,112 listings (43.58%).

## Location and work-mode findings

Among physical-city labels, Mumbai leads with **3,271 listings (14.10% of all listings)**. The five largest physical-city groups account for 65.73% of listings with a physical city; the top ten account for 97.55%.

Work modes are **On-site: 18,669 (80.47%)**, **Hybrid: 2,347 (10.12%)**, and **Remote: 2,138 (9.22%)**. Another 47 records (0.20%) contain non-standard work-mode values and were kept unclassified.

The location label needs careful interpretation: 2,009 of the 2,138 Remote-mode listings (93.97%) have `primary_city` set to `Remote`. Only 129 Remote-mode listings have a physical-city label, so the city-by-remote comparison covers only that subset. In the ten largest physical-city groups, Hyderabad has the highest hybrid share (41.53%; 223 of 537 listings); the count and city denominator should be considered alongside the percentage.

## Company findings

The dataset contains **6,993 distinct nonblank company names**. Tata Consultancy Services appears most often, with **653 listings (2.81%)**. The ten most frequent companies together account for 2,729 listings (11.76%), so most records are outside that top-ten group.

The supplied **Small/Startup (<100)** category accounts for **18,830 listings (81.16%)**; Large (1000+) accounts for 4,259 (18.36%), and Mid (100–999) for 65 (0.28%). Another 47 records (0.20%) have non-standard size values and were not forced into a size category.

All 23,201 company-rating values passed the report's numeric 1–5 validity check. Among the top ten companies, listing-level average ratings ranged from **2.80** (Logic Planet, n=185) to **5.00** (Sparix Global, n=126). Ratings were not independently verified and should not be read as a direct measure of job quality or employee experience.

## Five important overall insights

1. **Broad role demand is concentrated, but titles are diverse.** The top three role families account for 67.62% of listings, while 13,128 different titles appear. Search across role families and title variants rather than relying on one title.
2. **Several technical skills recur across listings.** Python, data analysis, machine learning, and SQL are prominent in the skill text. Use them as starting points for role-specific research, not as universal requirements.
3. **Salary visibility is limited, and raw salary text matters.** Only 11.93% of listings disclose salary. Correcting units and excluding unpaid or uninterpretable entries was necessary before comparing salary ranges.
4. **The dataset is concentrated in physical-city listings and on-site work.** The top ten physical-city groups cover 97.55% of physical-city records, and 80.47% of all records are on-site. The `Remote` city label is distinct from a physical city and affects interpretation of remote-work counts.
5. **Employer and experience patterns need context.** The Small/Startup size bucket dominates the supplied classification, while corrected median salary midpoint is higher in the above-10-years group than in the 0–1-year group. Neither pattern establishes employer quality or a causal salary effect.

## Conclusion

Within this cleaned dataset, Data Scientist is the largest broad role category, Python is the most frequently listed normalized skill, on-site listings dominate the work-mode mix, and most listed companies appear outside the ten most frequent names. Corrected salary figures provide useful reference points for the small disclosed subset, but the salary and experience data-quality limitations matter when comparing roles or seniority.

For students and job seekers, the practical use of these findings is to compare role-specific skills, search multiple title variants, and check each posting's salary, experience, location, and work arrangement. Employers can use the results as a description of this sample, not as a substitute for current market research.

## Limitations

- The data is one scraped snapshot, recorded as 2025-06-10, not a census or trend of all Indian IT vacancies.
- Salary is disclosed for only 2,768 listings; corrected midpoint comparisons use 2,459 valid records and do not represent guaranteed compensation.
- Experience values contain reversed ranges, raw/numeric conflicts, and non-standard formats; these were reported, not silently corrected.
- Skills are free text. Capitalization and whitespace were normalized, but synonyms were not merged; skill and skill-pair percentages overlap.
- Step 6.4 and Step 6.5 found 47 non-standard work-mode values and 47 non-standard company-size values, respectively. These were kept unclassified. City and category labels should be interpreted with this data-quality caveat.
- Company names were grouped after trimming surrounding whitespace; aliases were not merged. Ratings and company-size labels were not externally verified.
- Role, salary, location, work-mode, company, and experience comparisons are descriptive. They do not control for job level, employer mix, responsibilities, benefits, or cost of living and do not establish cause and effect.

## Source reports

- [Step 6.1 – Initial EDA](./step6_1_initial_eda_report.md)
- [Step 6.2 – Job role and skills analysis](./step6_2_job_role_and_skills_analysis.md)
- [Step 6.3 – Corrected salary and experience analysis](./step6_3_salary_and_experience_analysis.md)
- [Step 6.3 – Salary correction validation](./step6_3_salary_correction_validation.md)
- [Step 6.4 – Location and work-mode analysis](./step6_4_location_and_work_mode_analysis.md)
- [Step 6.5 – Company analysis](./step6_5_company_analysis.md)
