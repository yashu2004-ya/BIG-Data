# Step 6.3 - Corrected Salary and Experience Analysis

## Dataset and method

- Input: `output/cleaned_indian_tech_jobs/cleaned_indian_tech_jobs.csv` (read-only).
- Listings and original columns: 23,201 and 32.
- Salary-disclosed flag: 2,768 / 23,201 (11.93%).
- Salary fields in this report are parsed from the original `salary_raw`; the original salary columns and raw text remain unchanged.
- Corrected analytical CSV: `output/step6_3_corrected/cleaned_indian_tech_jobs_salary_corrected.csv` (original 32 columns plus four corrected fields).
- The original salary columns and raw text remain unchanged in the corrected analytical CSV.
- All salary statistics use PySpark aggregations and `percentile_approx` (accuracy 10,000).
- Fully specified ranges with a zero minimum are retained as zero-to-maximum ranges; their midpoint is the arithmetic range center and is not an observed offer.
- Open-ended ranges retain their known minimum and a null maximum/midpoint; they are excluded from midpoint statistics.

## Corrected salary data quality

| Corrected status | Listings | Share of disclosed listings |
|---|---|---|
| corrected_lakh_crore_range | 1 | 0.04% |
| corrected_mixed_rupee_lakh_range | 36 | 1.30% |
| corrected_monthly_annualized | 40 | 1.45% |
| excluded_zero_amount | 2 | 0.07% |
| unpaid_excluded | 306 | 11.05% |
| valid_annual_lakh_range | 2,301 | 83.13% |
| valid_annual_lakh_range_with_variable_note | 19 | 0.69% |
| valid_annual_rupee_amount | 18 | 0.65% |
| valid_annual_rupee_range | 9 | 0.33% |
| valid_open_ended_range | 1 | 0.04% |
| valid_single_lakh_amount | 10 | 0.36% |
| valid_zero_minimum_range | 25 | 0.90% |


Of 2,768 flagged-disclosed listings, 2,459 (88.84%) have a usable finite midpoint for comparisons; 309 (11.16%) are excluded from midpoint statistics or have only an open-ended lower bound. Raw unit/endpoint conversions were corrected for 78 listings; 92 additional midpoint values were recalculated from endpoints because the stored midpoint was rounded. 0 disclosed records remain unresolved.

The 306 `Unpaid` rows have null corrected salary values. The two raw `0 PA` records retain zero endpoints but are excluded as zero-cash amounts. Zero-minimum ranges with a positive upper endpoint are preserved and included with their range-center midpoint. The one `9.5 Cr and above PA` record has a 950 LPA minimum and unknown upper bound; it is not assigned a midpoint.

## Overall corrected salary analysis

| Measure | Valid n | Mean (LPA) | Median (LPA) | Minimum (LPA) | Q1 (LPA) | Q3 (LPA) | Maximum (LPA) |
|---|---|---|---|---|---|---|---|
| Corrected midpoint | 2,459 | 15.57 | 14.00 | 0.50 | 6.50 | 22.50 | 87.50 |

| Endpoint | Valid n | Mean (LPA) | Median (LPA) | Minimum (LPA) | Q1 (LPA) | Q3 (LPA) | Maximum (LPA) |
|---|---|---|---|---|---|---|---|
| Corrected minimum | 2,459 | 11.87 | 10.00 | 0.00 | 4.75 | 15.00 | 85.00 |
| Corrected maximum | 2,459 | 19.27 | 18.00 | 0.50 | 8.50 | 30.00 | 100.00 |


## Salary by role

Disclosure rate uses all listings in the role. Salary statistics use only records with an interpretable corrected midpoint.

| Role category | All listings | Disclosed | Disclosure rate | Valid salary n | Mean midpoint (LPA) | Median midpoint (LPA) | Min (LPA) | Q1 (LPA) | Q3 (LPA) | Max (LPA) |
|---|---|---|---|---|---|---|---|---|---|---|
| Data Scientist | 6,455 | 757 | 11.73% | 692 | 19.06 | 18.75 | 0.50 | 11.00 | 25.00 | 87.50 |
| Data Analyst | 4,729 | 640 | 13.53% | 526 | 9.95 | 6.75 | 0.50 | 3.88 | 14.00 | 75.00 |
| Business Analyst | 4,505 | 460 | 10.21% | 426 | 14.20 | 13.00 | 0.50 | 7.50 | 20.00 | 60.00 |
| Machine Learning Engineer | 4,004 | 473 | 11.81% | 407 | 16.87 | 14.50 | 0.50 | 5.50 | 22.50 | 87.50 |
| Data Engineer | 1,922 | 216 | 11.24% | 208 | 18.10 | 17.50 | 0.50 | 11.00 | 22.75 | 70.00 |
| Python Developer | 1,586 | 222 | 14.00% | 200 | 15.92 | 15.00 | 0.50 | 10.00 | 21.25 | 40.00 |


## Salary by city

Only physical city labels with at least 30 valid corrected midpoint records are included; Remote is not a physical city. Eligible cities: 10.

| City | All listings | Disclosed | Disclosure rate | Valid salary n | Mean midpoint (LPA) | Median midpoint (LPA) | Min (LPA) | Q1 (LPA) | Q3 (LPA) | Max (LPA) |
|---|---|---|---|---|---|---|---|---|---|---|
| Hyderabad | 538 | 145 | 26.95% | 144 | 19.91 | 20.00 | 1.75 | 13.50 | 25.50 | 52.50 |
| Pune | 2,606 | 322 | 12.36% | 296 | 19.52 | 20.00 | 0.50 | 12.50 | 25.50 | 52.50 |
| Bangalore | 2,830 | 261 | 9.22% | 239 | 16.03 | 16.00 | 0.50 | 9.00 | 21.75 | 42.50 |
| Chennai | 2,666 | 371 | 13.92% | 348 | 17.26 | 16.00 | 0.50 | 9.75 | 23.50 | 75.00 |
| Gurgaon | 2,210 | 217 | 9.82% | 202 | 15.04 | 14.00 | 0.50 | 5.25 | 22.50 | 65.00 |
| Mumbai | 3,276 | 353 | 10.78% | 298 | 16.49 | 14.00 | 0.70 | 8.50 | 22.50 | 87.50 |
| Delhi | 920 | 112 | 12.17% | 101 | 16.16 | 13.50 | 0.50 | 6.50 | 22.50 | 87.50 |
| Noida | 2,585 | 332 | 12.84% | 292 | 13.68 | 10.50 | 0.55 | 4.75 | 20.00 | 85.00 |
| Kolkata | 1,735 | 154 | 8.88% | 126 | 12.48 | 9.50 | 0.50 | 5.25 | 19.00 | 41.25 |
| Ahmedabad | 1,352 | 170 | 12.57% | 129 | 9.92 | 7.25 | 0.88 | 4.25 | 12.50 | 70.00 |


## Salary by work mode

Unclassified or missing work-mode rows excluded from these groups: 0.

| Work mode | All listings | Disclosed | Disclosure rate | Valid salary n | Mean midpoint (LPA) | Median midpoint (LPA) | Min (LPA) | Q1 (LPA) | Q3 (LPA) | Max (LPA) |
|---|---|---|---|---|---|---|---|---|---|---|
| On-site | 18,701 | 1,881 | 10.06% | 1,619 | 13.20 | 11.00 | 0.50 | 5.00 | 20.00 | 85.00 |
| Hybrid | 2,347 | 721 | 30.72% | 721 | 21.03 | 20.00 | 0.50 | 15.00 | 25.50 | 87.50 |
| Remote | 2,153 | 166 | 7.71% | 119 | 14.82 | 15.00 | 0.60 | 5.50 | 20.00 | 50.00 |


## Experience analysis (unchanged source fields)

Experience values and flags are not corrected. The full-column population keeps the numeric fields as supplied; ordered and strict subsets are shown separately.

| Population | Min-bound n | Mean min (years) | Median min (years) | Observed min | Observed max | Max-bound n | Mean max (years) | Median max (years) | Observed min | Observed max |
|---|---|---|---|---|---|---|---|---|---|---|
| All numeric values (not filtered) | 23,201 | 4.14 | 4.00 | 0.00 | 25.00 | 23,201 | 7.83 | 8.00 | 0.00 | 31.00 |
| Ordered non-negative numeric ranges | 23,111 | 4.10 | 4.00 | 0.00 | 25.00 | 23,111 | 7.83 | 8.00 | 0.00 | 31.00 |
| Ordered ranges matching parsed experience_raw | 21,538 | 4.33 | 4.00 | 0.00 | 25.00 | 21,538 | 8.24 | 8.00 | 2.00 | 30.00 |

| Experience quality check | Listings |
|---|---|
| Reversed numeric ranges | 90 |
| Negative numeric values | 0 |
| Missing numeric bounds | 0 |
| Non-standard/unparseable raw values | 502 |
| Parsed raw/numeric conflicts | 1,161 |
| Ordered non-negative numeric ranges | 23,111 |
| Ordered ranges matching parsed raw | 21,538 |

| Existing experience indicator | Listings | Share of all listings |
|---|---|---|
| Fresher-friendly | 4,182 | 18.03% |
| Senior | 6,857 | 29.55% |

| Experience tier | Listings | Share of all listings |
|---|---|---|
| Fresher | 2,219 | 9.56% |
| Junior (0-2 Yrs) | 4,915 | 21.18% |
| Mid (3-5 Yrs) | 10,112 | 43.58% |
| Senior (6-8 Yrs) | 4,810 | 20.73% |
| Lead/Architect (9+ Yrs) | 1,145 | 4.94% |


## Corrected salary by experience group

Groups are based on numeric `experience_min_yrs`; missing, negative, or reversed ranges are not assigned. Experience fields are unchanged.

| Experience group | Listings | Disclosed | Disclosure rate | Valid salary n | Mean midpoint (LPA) | Median midpoint (LPA) | Q1 (LPA) | Q3 (LPA) |
|---|---|---|---|---|---|---|---|---|
| 0-1 years | 4,182 | 384 | 9.18% | 381 | 7.94 | 4.25 | 2.88 | 7.00 |
| 2-3 years | 6,469 | 563 | 8.70% | 509 | 9.99 | 8.50 | 5.00 | 13.50 |
| 4-6 years | 8,545 | 1,288 | 15.07% | 1,037 | 16.70 | 16.00 | 11.00 | 22.50 |
| 7-10 years | 3,217 | 466 | 14.49% | 465 | 22.85 | 22.50 | 17.00 | 28.75 |
| Above 10 years | 698 | 55 | 7.88% | 55 | 37.79 | 31.25 | 24.00 | 52.50 |


## Findings and interpretation

- **Overall:** 2,459 of 23,201 listings have a valid corrected midpoint. The corrected midpoint median is 14.00 LPA and mean is 15.57 LPA. The mean is sensitive to high values; the median is a more robust center for this selected disclosed subset.
- **Role:** Data Scientist has the highest corrected role median at 18.75 LPA (n=692); Data Analyst has the lowest at 6.75 LPA (n=526). These descriptive differences are not adjusted for seniority, employer, location, or responsibilities.
- **City:** Hyderabad is highest at 20.00 LPA (n=144); Ahmedabad is lowest at 7.25 LPA (n=129). The comparison is not causal and excludes Remote.
- **Work mode:** Hybrid has the highest median (20.00 LPA, n=721); On-site has the lowest (11.00 LPA, n=1,619). Group mix and salary disclosure differ, so work mode is not a cause inferred here.
- **Experience:** Mid (3-5 Yrs) is the largest existing tier (10,112; 43.58%). The source has 90 reversed numeric ranges and 1,161 raw/numeric conflicts; these were not corrected.
- **Salary and experience:** the highest corrected median group is Above 10 years at 31.25 LPA (n=55); the lowest is 0-1 years at 4.25 LPA (n=381). This is an association in the listing sample, not evidence that experience causes higher pay.

### Practical takeaways

- **Students and fresh graduates:** Use the corrected range and role-specific medians as reference points, not guaranteed offers; verify the original posting, especially for open-ended or zero-minimum ranges.
- **Job seekers:** Compare role, experience, employer, and full salary range. A midpoint is a summary of a listed range, not an observed salary.
- **Employers:** The large unpaid and salary-undisclosed groups limit market comparisons; provide explicit units and endpoints to improve transparency.

## Limitations

- This is one cleaned scraped dataset, not a census of India's IT vacancies. Only explicit, parseable raw salary formats are analyzed.
- The 306 `Unpaid` listings are excluded from cash-salary statistics. The 2 zero-only records are not positive cash salaries. One open-ended crore record has no known maximum or midpoint.
- Zero-minimum positive ranges are preserved; their midpoint is the arithmetic center of the stated range and should not be treated as an actual offer.
- City, role, work-mode, and experience comparisons are descriptive and not controlled for job level, company mix, benefits, or cost of living.
- The dataset's experience issues remain unchanged and may affect group composition.

## Corrected charts

| Chart | Description |
|---|---|
| `overall_salary_distribution.png` | Corrected disclosed salary midpoint distribution (LPA). |
| `median_salary_by_role.png` | Corrected median salary midpoint by role, with Q1-Q3 and sample sizes. |
| `salary_by_city.png` | Corrected median salary midpoint by eligible physical city. |
| `salary_by_work_mode.png` | Corrected median salary midpoint by work mode. |
| `experience_distribution.png` | Existing experience-tier distribution; experience fields unchanged. |
| `salary_by_experience.png` | Corrected median midpoint by numeric experience group. |

All 6 charts are saved in `visualizations/step6_3/` and were validated as PNG files.

The detailed before/after conversion checks and source-integrity results are in `reports/step6_3_salary_correction_validation.md`.
