# Step 6.5 – Company Analysis

## Scope and methodology

- Input: `output/cleaned_indian_tech_jobs/cleaned_indian_tech_jobs.csv` (read-only).
- Dataset size verified: 23,201 job listings and 32 columns.
- PySpark was used to read the dataset and calculate company, size-category, and rating aggregates.
- Company names are trimmed for grouping; null and blank names are excluded from the unique-company count and top-company ranking, but their listing counts are reported.
- Listing percentages use all dataset records as the denominator.
- A company rating is treated as available only when it is a non-null numeric value from 1 through 5. Missing and out-of-range values are excluded from averages and counted separately.
- The three expected company-size buckets are counted as supplied; other, missing, or blank values are retained under `Unclassified` rather than interpreted as size categories.

## Unique companies and top 10 by listings

Unique nonblank company names: **6,993**. Null company names: **0**; blank company names: **0**.

| Rank | Company | Listings | Share of all listings | Valid rating records | Average rating |
|---|---|---|---|---|---|
| 1 | Tata Consultancy Services | 653 | 2.81% | 653 | 3.30 |
| 2 | Accenture | 438 | 1.89% | 438 | 3.70 |
| 3 | EY | 340 | 1.47% | 340 | 3.40 |
| 4 | Leading Client | 243 | 1.05% | 243 | 3.60 |
| 5 | Infosys | 209 | 0.90% | 209 | 3.51 |
| 6 | Capgemini | 195 | 0.84% | 195 | 3.61 |
| 7 | Photon | 193 | 0.83% | 193 | 4.10 |
| 8 | Logic Planet | 185 | 0.80% | 185 | 2.80 |
| 9 | Hexaware Technologies | 147 | 0.63% | 147 | 3.40 |
| 10 | Sparix Global | 126 | 0.54% | 126 | 5.00 |

The top 10 companies account for **2,729 listings (11.76% of the dataset)**. The most frequently listed company is **Tata Consultancy Services**, with 653 listings (2.81%).

### What this means

- **What we found:** 6,993 distinct nonblank company names appear in the dataset, and the top 10 contribute 11.76% of all listings.
- **What the numbers tell us:** The leading company, Tata Consultancy Services, accounts for 2.81%; the top 10 together account for 11.76%.
- **Why it matters:** The company ranking helps identify employers that appear frequently in this dataset, while the large number of distinct names indicates listings are spread across many named organizations.
- **Key takeaway:** Use the ranking to prioritize company research, not as a measure of each employer's total hiring or quality.

## Listings by company size category

| Company size category | Listings | Share of all listings |
|---|---|---|
| Small/Startup (<100) | 18,830 | 81.16% |
| Large (1000+) | 4,259 | 18.36% |
| Mid (100-999) | 65 | 0.28% |
| Unclassified | 47 | 0.20% |

**Data-quality note:** 47 listings (0.20%) have missing, blank, or non-standard company-size values. Examples include `On-site` (20), ` ""Is_Loc..."` (6), ` ""Is_Locked"":fal..."` (6), `3+ weeks ago` (4), ` Jaipur Data Engineer ..."` (3). These records are retained as `Unclassified`, not assigned to a size bucket.

The largest category is **Small/Startup (<100)**, with 18,830 listings (81.16%).

### What this means

- **What we found:** Small/Startup (<100) is the most represented company-size category.
- **What the numbers tell us:** It accounts for 81.16% of the listings, compared with the remaining categories shown above.
- **Why it matters:** Company size can help job seekers compare the types of employers represented in this file, but the categories do not indicate workplace quality or job stability.
- **Key takeaway:** Consider the company-size mix as context when exploring employers; do not assume one size category is better.

## Ratings for the top 10 companies

Valid ratings: **23,201** listings; missing ratings: **0**; non-null invalid ratings outside the 1–5 range (including NaN): **0**. Rating coverage across the dataset is **100.00%**.

Average ratings in the top-company table use only valid rating values for that company. The `Valid rating records` column gives the per-company denominator; companies with no valid ratings are shown as `N/A`, never as zero.

Among the top 10, the highest average rating is **Sparix Global** at 5.00 (n=126); the lowest is **Logic Planet** at 2.80 (n=185). These are averages of listing-level ratings in this dataset.

### What this means

- **What we found:** The average ratings among the top 10 range from 2.80 to 5.00.
- **What the numbers tell us:** Each average is based only on rows with an available valid rating; the sample count can differ by company.
- **Why it matters:** Rating coverage and sample size affect how much context an average provides.
- **Key takeaway:** Treat these as dataset-level rating summaries, not independently verified assessments or guarantees of employee experience.

## Charts

| File | Description |
|---|---|
| `top_10_companies_by_listings.png` | Listing counts for the ten most frequently listed companies. |
| `job_listings_by_company_size.png` | Listing counts and dataset shares by size category. |
| `average_rating_top_10_companies.png` | Average valid rating for each top company, with rating sample counts. |

## Limitations and validation

- Counts describe records in the provided cleaned dataset; they do not represent total hiring by each company or the entire Indian IT market.
- Company names are grouped as written after trimming outer whitespace. Similar spellings or aliases are not merged.
- The three expected company-size buckets are preserved as supplied. Missing, blank, or other values are counted as `Unclassified` and are not interpreted as size categories.
- Ratings may reflect the dataset's source and collection process; no external rating validation was performed.
- Row/column validation: PASS (23,201 rows, 32 columns).
- Source CSV SHA-256 before analysis: `ed32566a0bf7c3797e47f14cb87d5ac1e23c59b3a2475cf36c6a960e68cfb874`.
- Source CSV SHA-256 after analysis: `ed32566a0bf7c3797e47f14cb87d5ac1e23c59b3a2475cf36c6a960e68cfb874`.
- Source unchanged during analysis: PASS.
- Chart validation: PASS (3 PNG files checked for signature and dimensions).
- SparkSession was stopped in the script's `finally` block.

Step 6.6 has not been started.
