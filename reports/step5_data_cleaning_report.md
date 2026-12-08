# Step 5 - Data Cleaning and Preprocessing Report

## Dataset counts

- Source worksheet: `indian_tech_jobs_2026`
- Original rows and columns: 23,201 rows x 32 columns
- Cleaned rows and columns: 23,201 rows x 32 columns
- Rows removed: 0
- Output: `output/cleaned_indian_tech_jobs/cleaned_indian_tech_jobs.csv` (CSV with header)
- CSV was serialized locally with Pandas after PySpark cleaning because Spark's Windows writer requires an unavailable permission utility; CSV reload uses PySpark.

## Missing values

| Column | Before | After |
|---|---:|---:|
| `job_id` | 0 | 0 |
| `job_title` | 0 | 0 |
| `company_name` | 0 | 0 |
| `company_rating` | 0 | 0 |
| `location` | 0 | 0 |
| `scraped_city` | 0 | 0 |
| `role_category` | 0 | 0 |
| `experience_raw` | 0 | 0 |
| `experience_min_yrs` | 0 | 0 |
| `experience_max_yrs` | 0 | 0 |
| `salary_raw` | 0 | 0 |
| `salary_min_lpa` | 0 | 0 |
| `salary_max_lpa` | 0 | 0 |
| `salary_disclosed` | 0 | 0 |
| `skills_required` | 0 | 0 |
| `skills_count` | 0 | 0 |
| `job_description` | 0 | 0 |
| `posted_date_raw` | 0 | 0 |
| `work_mode` | 0 | 0 |
| `company_size_bucket` | 0 | 0 |
| `job_url` | 53 | 53 |
| `data_source` | 0 | 0 |
| `scraped_at` | 0 | 0 |
| `salary_tier` | 0 | 0 |
| `experience_tier` | 0 | 0 |
| `is_senior` | 0 | 0 |
| `primary_city` | 0 | 0 |
| `skill_domain` | 0 | 0 |
| `salary_midpoint_lpa` | 0 | 0 |
| `days_since_posted` | 0 | 0 |
| `is_fresher_friendly` | 0 | 0 |
| `salary_negotiable` | 0 | 0 |

## Duplicates

- Exact duplicate rows before cleaning: 0
- Exact duplicate rows after cleaning: 0
- Duplicate job_id groups before cleaning: 0
- Duplicate job_id groups after cleaning: 0
- No rows were removed for duplicate values.
- Duplicate job_id examples: none

## Text standardization

- Trimmed leading/trailing whitespace and collapsed repeated whitespace in the designated categorical fields and `skills_required`.
- Standardized whitespace around commas in `skills_required`; no skills were removed.
- Preserved all other string fields without modification.
- Preserved capitalization and did not merge company or location entities.
- Numeric values, column names, and column meanings were not changed.
- String values changed:
  - No values changed.

## Categorical distinct values before cleaning

| Column | Distinct values | Most frequent values (count) |
|---|---:|---|
| `company_name` | 6,993 | Tata Consultancy Services (653), Accenture (438), EY (340), Leading Client (243), Infosys (209), Capgemini (195), Photon (193), Logic Planet (185), Hexaware Technologies (147), Sparix Global (126) |
| `location` | 1,565 | Bengaluru (2,503), Remote (2,003), Gurugram (1,886), Noida (1,822), Mumbai (1,748), Pune (1,440), Chennai (1,363), Ahmedabad (1,098), Kolkata (765), Kolkata, Mumbai, New Delhi, Hyderabad, Pune, Chennai, Bengaluru (647) |
| `scraped_city` | 11 | Bangalore (3,685), Mumbai (3,368), Chennai (2,693), Pune (2,557), Delhi (2,176), Noida (2,147), Remote (1,753), Kolkata (1,701), Gurgaon (1,636), Ahmedabad (1,405), Hyderabad (80) |
| `primary_city` | 198 | Mumbai (3,276), Bangalore (2,830), Chennai (2,666), Pune (2,606), Noida (2,585), Gurgaon (2,210), Remote (2,010), Kolkata (1,735), Ahmedabad (1,352), Delhi (920) |
| `work_mode` | 3 | On-site (18,701), Hybrid (2,347), Remote (2,153) |
| `role_category` | 6 | Data Scientist (6,455), Data Analyst (4,729), Business Analyst (4,505), Machine Learning Engineer (4,004), Data Engineer (1,922), Python Developer (1,586) |
| `skill_domain` | 5 | Business Intelligence (11,124), AI/ML/DL (6,591), Cloud & DevOps (2,344), Data Engineering (1,595), Data Science (1,547) |
| `company_size_bucket` | 3 | Small/Startup (<100) (18,868), Large (1000+) (4,268), Mid (100-999) (65) |

## Numeric validation

| Column | Minimum | Maximum |
|---|---:|---:|
| `company_rating` | 1.0 | 5.0 |
| `experience_min_yrs` | 0 | 25 |
| `experience_max_yrs` | 0 | 31 |
| `salary_min_lpa` | 0.0 | 85.0 |
| `salary_max_lpa` | 0.0 | 90.0 |
| `salary_midpoint_lpa` | 0.0 | 87.5 |
| `skills_count` | 0 | 8 |
| `days_since_posted` | 0 | 90 |

| Check | Rows flagged |
|---|---:|
| Company ratings outside 1-5 | 0 |
| Negative experience values | 0 |
| Experience minimum greater than maximum | 90 |
| Negative salary values | 0 |
| Salary minimum greater than maximum | 0 |
| Salary midpoint outside stated range | 0 |
| Negative skills_count | 0 |
| Negative days_since_posted | 0 |
| Experience range conflicts with experience_raw | 1,161 |

- No numeric values were corrected or replaced; flagged values were preserved for review.
- Manual review: experience ranges with minimum greater than maximum:
  - `job_id=42, experience_raw=2026-06-13 00:00:00, experience_min_yrs=13, experience_max_yrs=8`
  - `job_id=46, experience_raw=2026-06-13 00:00:00, experience_min_yrs=13, experience_max_yrs=8`
  - `job_id=49, experience_raw=2026-06-13 00:00:00, experience_min_yrs=13, experience_max_yrs=8`
  - `job_id=259, experience_raw=2026-06-13 00:00:00, experience_min_yrs=13, experience_max_yrs=8`
  - `job_id=691, experience_raw=2026-06-13 00:00:00, experience_min_yrs=13, experience_max_yrs=8`
  - `job_id=765, experience_raw=2026-06-13 00:00:00, experience_min_yrs=13, experience_max_yrs=8`
  - `job_id=1110, experience_raw=2026-06-11 00:00:00, experience_min_yrs=11, experience_max_yrs=8`
  - `job_id=1673, experience_raw=2026-06-13 00:00:00, experience_min_yrs=13, experience_max_yrs=8`
  - `job_id=1702, experience_raw=2026-06-13 00:00:00, experience_min_yrs=13, experience_max_yrs=8`
  - `job_id=2001, experience_raw=2026-06-13 00:00:00, experience_min_yrs=13, experience_max_yrs=8`
- Manual review: `experience_raw` ranges that conflict with numeric experience columns:
  - `job_id=4, experience_raw=10-14 Yrs, experience_min_yrs=0, experience_max_yrs=0`
  - `job_id=12, experience_raw=10-15 Yrs, experience_min_yrs=0, experience_max_yrs=0`
  - `job_id=45, experience_raw=10-15 Yrs, experience_min_yrs=0, experience_max_yrs=0`
  - `job_id=95, experience_raw=10-15 Yrs, experience_min_yrs=0, experience_max_yrs=0`
  - `job_id=124, experience_raw=10-15 Yrs, experience_min_yrs=0, experience_max_yrs=0`
  - `job_id=147, experience_raw=10-14 Yrs, experience_min_yrs=0, experience_max_yrs=0`
  - `job_id=248, experience_raw=10-15 Yrs, experience_min_yrs=0, experience_max_yrs=0`
  - `job_id=273, experience_raw=10-15 Yrs, experience_min_yrs=0, experience_max_yrs=0`
  - `job_id=296, experience_raw=10-15 Yrs, experience_min_yrs=0, experience_max_yrs=0`
  - `job_id=364, experience_raw=10-15 Yrs, experience_min_yrs=0, experience_max_yrs=0`

## Date validation

- `posted_date_raw`: 82 values parse as timestamps; 23,119 non-null values do not parse as timestamps; 0 are null.
- Parseable posted dates later than `scraped_at`: 82.
- `scraped_at`: 0 nulls; range 2025-06-10 00:00:00 to 2025-06-10 00:00:00.
- `posted_date_raw` also contains relative, date-range, and availability labels. No parsed column was added because most values do not represent a single exact date; the original column was preserved.

## Skills validation

- `skills_count` differs from the number of comma-separated listed skills: 0 row(s).
- `Not Available` and null skill lists were counted as zero listed skills.
- No skills were removed, added, or renamed.
- Mismatch examples: none

## Final CSV validation

| Validation | Result |
|---|---|
| CSV reload succeeded | PASS |
| All original rows retained | PASS |
| All original columns and order retained | PASS |
| Column count retained | PASS |
| Column names remain unique | PASS |
| Spark data types retained after CSV reload | PASS |
| Missing values retained after cleaning and reload | PASS |
| Missing job_url values retained as null | PASS |

### Reloaded Spark data types

```text
job_id: bigint
job_title: string
company_name: string
company_rating: double
location: string
scraped_city: string
role_category: string
experience_raw: string
experience_min_yrs: bigint
experience_max_yrs: bigint
salary_raw: string
salary_min_lpa: double
salary_max_lpa: double
salary_disclosed: boolean
skills_required: string
skills_count: bigint
job_description: string
posted_date_raw: string
work_mode: string
company_size_bucket: string
job_url: string
data_source: string
scraped_at: timestamp
salary_tier: string
experience_tier: string
is_senior: boolean
primary_city: string
skill_domain: string
salary_midpoint_lpa: double
days_since_posted: bigint
is_fresher_friendly: boolean
salary_negotiable: boolean
```

## Issues for manual review

- 90 rows have experience_min_yrs greater than experience_max_yrs.
- 1,161 rows have numeric experience values that disagree with a range in experience_raw.
- 82 parseable posted dates are later than scraped_at.
