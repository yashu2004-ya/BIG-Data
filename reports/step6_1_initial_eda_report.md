# Step 6.1 - Initial EDA Report

## Dataset verification

- Input: `output/cleaned_indian_tech_jobs/cleaned_indian_tech_jobs.csv`
- Rows: 23,201
- Columns: 32
- Column names are unique: yes
- Analysis uses the cleaned CSV only. No rows were changed or removed.

### Column names and Spark data types

| Column | Spark data type |
|---|---|
| `job_id` | `int` |
| `job_title` | `string` |
| `company_name` | `string` |
| `company_rating` | `double` |
| `location` | `string` |
| `scraped_city` | `string` |
| `role_category` | `string` |
| `experience_raw` | `string` |
| `experience_min_yrs` | `int` |
| `experience_max_yrs` | `int` |
| `salary_raw` | `string` |
| `salary_min_lpa` | `double` |
| `salary_max_lpa` | `double` |
| `salary_disclosed` | `boolean` |
| `skills_required` | `string` |
| `skills_count` | `int` |
| `job_description` | `string` |
| `posted_date_raw` | `string` |
| `work_mode` | `string` |
| `company_size_bucket` | `string` |
| `job_url` | `string` |
| `data_source` | `string` |
| `scraped_at` | `date` |
| `salary_tier` | `string` |
| `experience_tier` | `string` |
| `is_senior` | `boolean` |
| `primary_city` | `string` |
| `skill_domain` | `string` |
| `salary_midpoint_lpa` | `double` |
| `days_since_posted` | `int` |
| `is_fresher_friendly` | `boolean` |
| `salary_negotiable` | `boolean` |

### Missing values

| Column | Missing rows | Share of dataset |
|---|---:|---:|
| `job_id` | 0 | 0.00% |
| `job_title` | 0 | 0.00% |
| `company_name` | 0 | 0.00% |
| `company_rating` | 0 | 0.00% |
| `location` | 0 | 0.00% |
| `scraped_city` | 0 | 0.00% |
| `role_category` | 0 | 0.00% |
| `experience_raw` | 0 | 0.00% |
| `experience_min_yrs` | 0 | 0.00% |
| `experience_max_yrs` | 0 | 0.00% |
| `salary_raw` | 0 | 0.00% |
| `salary_min_lpa` | 0 | 0.00% |
| `salary_max_lpa` | 0 | 0.00% |
| `salary_disclosed` | 0 | 0.00% |
| `skills_required` | 0 | 0.00% |
| `skills_count` | 0 | 0.00% |
| `job_description` | 0 | 0.00% |
| `posted_date_raw` | 0 | 0.00% |
| `work_mode` | 0 | 0.00% |
| `company_size_bucket` | 0 | 0.00% |
| `job_url` | 53 | 0.23% |
| `data_source` | 0 | 0.00% |
| `scraped_at` | 0 | 0.00% |
| `salary_tier` | 0 | 0.00% |
| `experience_tier` | 0 | 0.00% |
| `is_senior` | 0 | 0.00% |
| `primary_city` | 0 | 0.00% |
| `skill_domain` | 0 | 0.00% |
| `salary_midpoint_lpa` | 0 | 0.00% |
| `days_since_posted` | 0 | 0.00% |
| `is_fresher_friendly` | 0 | 0.00% |
| `salary_negotiable` | 0 | 0.00% |

## Numeric descriptive statistics

Quartiles and median are approximate Spark quantiles (relative error 0.005). Salary columns are zero-valued for some undisclosed listings, so use the salary-disclosed-only table for salary-level interpretation.

| Column | Non-null n | Mean | Std. dev. | Min | Q1 | Median | Q3 | Max |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `company_rating` | 23,201 | 3.59 | 0.51 | 1.00 | 3.40 | 3.60 | 3.80 | 5.00 |
| `experience_min_yrs` | 23,201 | 4.14 | 2.93 | 0 | 2.00 | 4.00 | 6.00 | 25 |
| `experience_max_yrs` | 23,201 | 7.83 | 3.95 | 0 | 5.00 | 8.00 | 10.00 | 31 |
| `salary_min_lpa` | 23,201 | 1.38 | 4.84 | 0.00 | 0.00 | 0.00 | 0.00 | 85.00 |
| `salary_max_lpa` | 23,201 | 2.27 | 7.47 | 0.00 | 0.00 | 0.00 | 0.00 | 90.00 |
| `salary_midpoint_lpa` | 23,201 | 1.83 | 6.11 | 0.00 | 0.00 | 0.00 | 0.00 | 87.50 |
| `skills_count` | 23,201 | 7.60 | 1.46 | 0 | 8.00 | 8.00 | 8.00 | 8 |

### Salary statistics for disclosed-salary jobs only

| Column | Non-null n | Mean (LPA) | Median (LPA) | Q1 (LPA) | Q3 (LPA) |
|---|---:|---:|---:|---:|---:|
| `salary_min_lpa` | 2,768 | 11.60 | 10.00 | 5.00 | 15.00 |
| `salary_max_lpa` | 2,768 | 19.04 | 18.00 | 10.00 | 25.00 |
| `salary_midpoint_lpa` | 2,768 | 15.32 | 14.00 | 7.50 | 21.25 |

## Categorical distributions

Percentages use all dataset rows as the denominator. The displayed values are the ten most frequent values in each column.

Distinct non-null values in `job_title`: 13,128.

### `job_title`

| Rank | Value | Jobs | Share of all jobs |
|---:|---|---:|---:|
| 1 | Data Engineer | 847 | 3.65% |
| 2 | Business Analyst | 829 | 3.57% |
| 3 | Data Scientist | 516 | 2.22% |
| 4 | Data Analyst | 404 | 1.74% |
| 5 | Senior Data Engineer | 245 | 1.06% |
| 6 | Python Developer | 218 | 0.94% |
| 7 | Senior Data Scientist | 175 | 0.75% |
| 8 | Machine Learning Engineer | 162 | 0.70% |
| 9 | Azure Data Engineer | 159 | 0.69% |
| 10 | Senior Business Analyst | 131 | 0.56% |

Distinct non-null values in `role_category`: 6.

### `role_category`

| Rank | Value | Jobs | Share of all jobs |
|---:|---|---:|---:|
| 1 | Data Scientist | 6,455 | 27.82% |
| 2 | Data Analyst | 4,729 | 20.38% |
| 3 | Business Analyst | 4,505 | 19.42% |
| 4 | Machine Learning Engineer | 4,004 | 17.26% |
| 5 | Data Engineer | 1,922 | 8.28% |
| 6 | Python Developer | 1,586 | 6.84% |

Distinct non-null values in `company_name`: 6,993.

### `company_name`

| Rank | Value | Jobs | Share of all jobs |
|---:|---|---:|---:|
| 1 | Tata Consultancy Services | 653 | 2.81% |
| 2 | Accenture | 438 | 1.89% |
| 3 | EY | 340 | 1.47% |
| 4 | Leading Client | 243 | 1.05% |
| 5 | Infosys | 209 | 0.90% |
| 6 | Capgemini | 195 | 0.84% |
| 7 | Photon | 193 | 0.83% |
| 8 | Logic Planet | 185 | 0.80% |
| 9 | Hexaware Technologies | 147 | 0.63% |
| 10 | Sparix Global | 126 | 0.54% |

Distinct non-null values in `primary_city`: 198.

### `primary_city`

| Rank | Value | Jobs | Share of all jobs |
|---:|---|---:|---:|
| 1 | Mumbai | 3,276 | 14.12% |
| 2 | Bangalore | 2,830 | 12.20% |
| 3 | Chennai | 2,666 | 11.49% |
| 4 | Pune | 2,606 | 11.23% |
| 5 | Noida | 2,585 | 11.14% |
| 6 | Gurgaon | 2,210 | 9.53% |
| 7 | Remote | 2,010 | 8.66% |
| 8 | Kolkata | 1,735 | 7.48% |
| 9 | Ahmedabad | 1,352 | 5.83% |
| 10 | Delhi | 920 | 3.97% |

Distinct non-null values in `work_mode`: 3.

### `work_mode`

| Rank | Value | Jobs | Share of all jobs |
|---:|---|---:|---:|
| 1 | On-site | 18,701 | 80.60% |
| 2 | Hybrid | 2,347 | 10.12% |
| 3 | Remote | 2,153 | 9.28% |

Distinct non-null values in `skill_domain`: 5.

### `skill_domain`

| Rank | Value | Jobs | Share of all jobs |
|---:|---|---:|---:|
| 1 | Business Intelligence | 11,124 | 47.95% |
| 2 | AI/ML/DL | 6,591 | 28.41% |
| 3 | Cloud & DevOps | 2,344 | 10.10% |
| 4 | Data Engineering | 1,595 | 6.87% |
| 5 | Data Science | 1,547 | 6.67% |

Distinct non-null values in `company_size_bucket`: 3.

### `company_size_bucket`

| Rank | Value | Jobs | Share of all jobs |
|---:|---|---:|---:|
| 1 | Small/Startup (<100) | 18,868 | 81.32% |
| 2 | Large (1000+) | 4,268 | 18.40% |
| 3 | Mid (100-999) | 65 | 0.28% |

## Salary availability

- Disclosed: 2,768 jobs (11.93%).
- Not disclosed: 20,433 jobs (88.07%).
- Missing `salary_disclosed` flag: 0 jobs.

### Disclosed salary midpoint by category

Tables include categories with at least 30 disclosed midpoint values, ranked by median midpoint. They are descriptive comparisons, not like-for-like compensation estimates.

#### Role category

| Category | Jobs | Disclosed | Disclosure rate | Mean midpoint (LPA) | Median midpoint (LPA) |
|---|---:|---:|---:|---:|---:|
| Data Scientist | 6,455 | 757 | 11.73% | 18.59 | 17.50 |
| Data Engineer | 1,922 | 216 | 11.24% | 17.77 | 17.00 |
| Python Developer | 1,586 | 222 | 14.00% | 15.72 | 15.00 |
| Machine Learning Engineer | 4,004 | 473 | 11.81% | 16.29 | 14.00 |
| Business Analyst | 4,505 | 460 | 10.21% | 14.14 | 13.50 |
| Data Analyst | 4,729 | 640 | 13.53% | 10.62 | 9.50 |

#### Primary city

| Category | Jobs | Disclosed | Disclosure rate | Mean midpoint (LPA) | Median midpoint (LPA) |
|---|---:|---:|---:|---:|---:|
| Hyderabad | 538 | 145 | 26.95% | 19.86 | 20.00 |
| Pune | 2,606 | 322 | 12.36% | 19.04 | 18.00 |
| Chennai | 2,666 | 371 | 13.92% | 17.02 | 15.00 |
| Bangalore | 2,830 | 261 | 9.22% | 15.75 | 15.00 |
| Mumbai | 3,276 | 353 | 10.78% | 16.07 | 14.00 |
| Gurgaon | 2,210 | 217 | 9.82% | 14.85 | 14.00 |
| Kolkata | 1,735 | 154 | 8.88% | 12.73 | 14.00 |
| Remote | 2,010 | 153 | 7.61% | 14.56 | 14.00 |
| Delhi | 920 | 112 | 12.17% | 15.90 | 14.00 |
| Noida | 2,585 | 332 | 12.84% | 13.55 | 12.50 |

#### Work mode

| Category | Jobs | Disclosed | Disclosure rate | Mean midpoint (LPA) | Median midpoint (LPA) |
|---|---:|---:|---:|---:|---:|
| Hybrid | 2,347 | 721 | 30.72% | 21.01 | 20.00 |
| Remote | 2,153 | 166 | 7.71% | 14.49 | 14.00 |
| On-site | 18,701 | 1,881 | 10.06% | 13.21 | 13.00 |

## Experience data quality

- Records with `experience_min_yrs > experience_max_yrs`: 90.
- Records with a negative numeric experience value: 0.
- Records missing either numeric experience bound: 0.
- `experience_raw` values matching the supported `N-M Yrs` format: 22,699.
- `experience_raw` values not matching that format: 502; 82 are date-like strings.
- Parsed raw ranges conflicting with numeric experience bounds: 1,161.
- No experience values were corrected and no records were removed.

### Reversed numeric ranges (up to 5 examples)

- job_id `42`: raw `2026-06-13 00:00:00`, numeric `13-8` years.
- job_id `46`: raw `2026-06-13 00:00:00`, numeric `13-8` years.
- job_id `49`: raw `2026-06-13 00:00:00`, numeric `13-8` years.
- job_id `259`: raw `2026-06-13 00:00:00`, numeric `13-8` years.
- job_id `691`: raw `2026-06-13 00:00:00`, numeric `13-8` years.

### Raw/numeric range conflicts (up to 5 examples)

- job_id `4`: raw `10-14 Yrs`, numeric `0-0` years.
- job_id `12`: raw `10-15 Yrs`, numeric `0-0` years.
- job_id `45`: raw `10-15 Yrs`, numeric `0-0` years.
- job_id `95`: raw `10-15 Yrs`, numeric `0-0` years.
- job_id `124`: raw `10-15 Yrs`, numeric `0-0` years.

### Date-like values in `experience_raw` (up to 5 examples)

- job_id `42`: `2026-06-13 00:00:00`.
- job_id `46`: `2026-06-13 00:00:00`.
- job_id `49`: `2026-06-13 00:00:00`.
- job_id `259`: `2026-06-13 00:00:00`.
- job_id `691`: `2026-06-13 00:00:00`.

## Key findings

### Job Title

- **What we found:** `Data Engineer` is the most frequent value in `job_title`.
- **What the numbers tell us:** 847 jobs (3.65%) are in this top value; the top three displayed values account for 9.45% and the top ten for 15.89% of all rows.
- **Why it matters:** A concentrated title list can help job seekers build search alerts, while the long tail means searches should also include skill and role synonyms.
- **Key takeaway:** Treat this distribution as a guide to what is most visible in this dataset, not a census of India's IT market.

### Role Category

- **What we found:** `Data Scientist` is the most frequent value in `role_category`.
- **What the numbers tell us:** 6,455 jobs (27.82%) are in this top value; the top three displayed values account for 67.62% and the top ten for 100.00% of all rows.
- **Why it matters:** Students can use the broad role mix to compare career tracks, but should validate demand against their own location and experience.
- **Key takeaway:** Treat this distribution as a guide to what is most visible in this dataset, not a census of India's IT market.

### Company Name

- **What we found:** `Tata Consultancy Services` is the most frequent value in `company_name`.
- **What the numbers tell us:** 653 jobs (2.81%) are in this top value; the top three displayed values account for 6.17% and the top ten for 11.76% of all rows.
- **Why it matters:** The employer mix helps identify organizations appearing often in this file; it is not a ranking of employer quality or total hiring.
- **Key takeaway:** Treat this distribution as a guide to what is most visible in this dataset, not a census of India's IT market.

### Primary City

- **What we found:** `Mumbai` is the most frequent value in `primary_city`.
- **What the numbers tell us:** 3,276 jobs (14.12%) are in this top value; the top three displayed values account for 37.81% and the top ten for 95.64% of all rows.
- **Why it matters:** The city mix can guide location research, but it does not measure vacancies outside the scraped dataset or account for city population.
- **Key takeaway:** Treat this distribution as a guide to what is most visible in this dataset, not a census of India's IT market.

### Work Mode

- **What we found:** `On-site` is the most frequent value in `work_mode`.
- **What the numbers tell us:** 18,701 jobs (80.60%) are in this top value; the top three displayed values account for 100.00% and the top ten for 100.00% of all rows.
- **Why it matters:** Job seekers can use the observed mix when setting work-mode preferences; the listing sample may not reflect all employer policies.
- **Key takeaway:** Treat this distribution as a guide to what is most visible in this dataset, not a census of India's IT market.

### Skill Domain

- **What we found:** `Business Intelligence` is the most frequent value in `skill_domain`.
- **What the numbers tell us:** 11,124 jobs (47.95%) are in this top value; the top three displayed values account for 86.46% and the top ten for 100.00% of all rows.
- **Why it matters:** The domain mix can inform broad learning priorities; it does not identify individual skills within each domain.
- **Key takeaway:** Treat this distribution as a guide to what is most visible in this dataset, not a census of India's IT market.

### Company Size Bucket

- **What we found:** `Small/Startup (<100)` is the most frequent value in `company_size_bucket`.
- **What the numbers tell us:** 18,868 jobs (81.32%) are in this top value; the top three displayed values account for 100.00% and the top ten for 100.00% of all rows.
- **Why it matters:** The employer-size mix can help compare the kinds of organizations represented, without implying that one size offers better outcomes.
- **Key takeaway:** Treat this distribution as a guide to what is most visible in this dataset, not a census of India's IT market.

## Cross-category comparisons and unusual patterns

### Specific job titles versus broad role categories

- **What we found:** The most frequent specific title is `Data Engineer`, while the most frequent broad role category is `Data Scientist`.
- **What the numbers tell us:** The leading title appears in 847 listings (3.65%); the leading role category contains 6,455 (27.82%). There are 13,128 distinct titles but only 6 role categories.
- **Why it matters:** One broad role label can include many differently worded job titles, so relying on a single title can miss relevant openings.
- **Key takeaway:** Search and compare both the role family and several specific title variants.

### Geographic concentration and employer-size mix

- **What we found:** The five most frequent `primary_city` values account for 60.18% of all rows; `Small/Startup (<100)` is the dominant company-size bucket.
- **What the numbers tell us:** The top five city labels represent 60.18% of listings. The dominant size bucket has 18,868 jobs (81.32%); `Mid (100-999)` has 65 jobs (0.28%).
- **Why it matters:** The city mix can guide where to investigate opportunities, but an unusually small middle-size bucket may reflect dataset coverage or classification rather than the true employer landscape.
- **Key takeaway:** Treat the city and size concentrations as sampling signals; verify them against other sources before making location or employer strategy decisions.

### Disclosed salaries across role, city, and work mode

#### Role categories

- **What we found:** Among role categories with at least 30 disclosed salaries, `Data Scientist` has the highest median midpoint and `Data Analyst` the lowest.
- **What the numbers tell us:** Their median midpoints are 17.50 LPA (n=757) and 9.50 LPA (n=640); disclosure rates are 11.73% and 13.53%, respectively.
- **Why it matters:** The figures describe only listings that disclose salary and do not adjust for seniority, skills, or employer mix.
- **Key takeaway:** Compare role-specific salary ranges with experience and responsibilities before drawing conclusions.

#### Work mode

- **What we found:** Hybrid listings have a higher disclosed median midpoint than remote and on-site listings in this file.
- **What the numbers tell us:** Hybrid is 20.00 LPA (n=721; 30.72% disclose salary), versus remote at 14.00 LPA (n=166; 7.71% disclose) and on-site at 13.00 LPA (n=1,881; 10.06% disclose).
- **Why it matters:** Hybrid listings disclose salary more often here, so the salary samples differ in size and may not be comparable.
- **Key takeaway:** Do not interpret these medians as a pay effect caused by work mode.

#### City

- **What we found:** The most frequent city label is `Mumbai`, while the highest median disclosed midpoint is in `Hyderabad` (among qualifying groups).
- **What the numbers tell us:** The leading volume label has 3,276 jobs; the top-median city has 20.00 LPA based on 145 disclosed midpoint values.
- **Why it matters:** The city with the most listings is not necessarily the city with the highest disclosed median, and listing counts are not adjusted for job mix or cost of living.
- **Key takeaway:** Use city counts to identify where to research and salary medians only as a limited, disclosed-sample comparison.

### Ratings and skills-count distribution

- **What we found:** The median `company_rating` is 3.60; the median `skills_count` is 8.00.
- **What the numbers tell us:** The middle half of company ratings spans 3.40 to 3.80; the maximum observed `skills_count` is 8.
- **Why it matters:** A high or low company rating is not a direct measure of job quality, and a repeated upper bound in skills_count may reflect how the source encoded skill lists.
- **Key takeaway:** Validate ratings independently and check whether the eight-skill ceiling represents a source limit before interpreting it as the full skill demand.

### Salary disclosure

- **What we found:** 11.93% of records have `salary_disclosed = true`.
- **What the numbers tell us:** 2,768 of 23,201 jobs disclose salary; 20,433 do not.
- **Why it matters:** Salary comparisons describe only the disclosed subset; undisclosed salaries cannot be inferred from these records.
- **Key takeaway:** Use disclosed ranges as reference points, not guarantees for every role, location, or employer.

### Experience consistency

- **What we found:** 90 records have reversed numeric bounds and 1,161 parsed raw ranges disagree with the numeric fields.
- **What the numbers tell us:** These are separate checks and may overlap; 22,699 raw values matched the supported range pattern.
- **Why it matters:** Experience filters and job-seeker eligibility estimates can be misleading when source fields disagree.
- **Key takeaway:** Keep these records visible, but validate individual listings before using experience requirements.

## Data limitations and interpretation

- This is a scraped, single-dataset snapshot; category shares describe this file, not all Indian IT vacancies or a time trend.
- `salary_disclosed` determines salary availability. Salary amounts for undisclosed rows should not be interpreted as offered compensation.
- Experience range checks only parse values matching the documented `N-M Yrs` pattern; other text formats are not automatically treated as errors.
- Date-like values in `experience_raw` are unusual and should be checked against the original listing; they were not altered in this step.
- `primary_city` contains `Remote` as a category, so city shares are not strictly a ranking of physical cities.
- The categorical analysis covers `skill_domain`; it does not rank individual skills from `skills_required`.
- `scraped_at` ranges from `2025-06-10` to `2025-06-10` across 1 distinct value(s).
- `posted_date_raw` parsed as a timestamp for 82 rows; 82 parsed dates are later than `scraped_at`. Relative and non-date labels limit date comparisons.

## Practical interpretation

- **IT students:** Compare the most represented role categories and skill domains with your interests; use the results to prioritize research, not as a substitute for a current job search.
- **Job seekers:** Search using common titles and cities, compare work-mode counts, and treat disclosed salary statistics as a partial sample.
- **Employers:** The role, city, work-mode, and company-size distributions offer a view of this dataset's listing mix, but should not be used alone for market sizing or compensation policy.

## Scope

- No charts were created.
- The cleaned CSV was read-only; no dataset or earlier report was modified.
- No cleaning, correction, or record removal was performed in this EDA step.
- Step 6.2 has not been started.
