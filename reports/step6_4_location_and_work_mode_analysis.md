# Step 6.4 – Location and Work Mode Analysis

## Scope and methodology

- Project: Indian IT Job Market Analysis and Skill Demand Insights Using PySpark.
- Input: `output/cleaned_indian_tech_jobs/cleaned_indian_tech_jobs.csv` (read-only).
- Dataset size verified: 23,201 listings and 32 columns.
- PySpark was used to read, group, count, filter and compare the listing records.
- Percentages in the overall city and work-mode tables use all dataset listings as the denominator.
- City rankings exclude the `Remote` value in `primary_city`, which is a location/work-arrangement label, not a physical city. City shares in the top-city table use all listings; top-five/top-ten concentration uses only listings with a physical city.
- Major cities for the remote/hybrid comparison are defined as the 10 physical-city groups with the most listings. Within-city percentages use each city's listing count.
- Work-mode labels are normalized for case and surrounding whitespace. Unrecognized or missing work modes are counted as `Unclassified` rather than silently discarded.

## Location distribution

Physical-city listings: **21,192 (91.34% of all listings)**. Listings labeled `Remote` in `primary_city`: **2,009 (8.66%)**.

### Top 10 physical cities

| Rank | Physical city | Listings | Share of all listings |
|---|---|---|---|
| 1 | Mumbai | 3,271 | 14.10% |
| 2 | Bangalore | 2,825 | 12.18% |
| 3 | Chennai | 2,661 | 11.47% |
| 4 | Pune | 2,597 | 11.19% |
| 5 | Noida | 2,576 | 11.10% |
| 6 | Gurgaon | 2,206 | 9.51% |
| 7 | Kolkata | 1,730 | 7.46% |
| 8 | Ahmedabad | 1,351 | 5.82% |
| 9 | Delhi | 918 | 3.96% |
| 10 | Hyderabad | 537 | 2.31% |

The five largest physical-city groups account for **13,930 listings (65.73% of physical-city listings)**; the top ten account for **20,672 (97.55%)**. Mumbai is the largest physical-city group with 3,271 listings.

### What this means

- **What we found:** Mumbai has the largest listing count among physical cities in this dataset.
- **What the numbers tell us:** The top five physical-city groups represent 65.73% of listings with a physical city; the other physical cities collectively represent the remaining 34.27%.
- **Why it matters:** Location filters can strongly affect the opportunities visible to a job seeker, while remote-labeled rows should not be mistaken for another city.
- **Key takeaway:** Use this dataset's city counts to guide further location-specific searching, not as a measure of all hiring in India.

## Work-mode distribution

| Work mode | Listings | Share of all listings |
|---|---|---|
| On-site | 18,669 | 80.47% |
| Hybrid | 2,347 | 10.12% |
| Remote | 2,138 | 9.22% |
| Unclassified | 47 | 0.20% |

On-site listings make up **80.47%** of the dataset. Hybrid and remote listings together account for **4,485 (19.33%)**.

**Data-quality note:** 47 records (0.20%) contain non-standard `work_mode` values. Examples include `3+ weeks ago` (18), ` ""Posting_Title"":""Data Analyst"" ` (6), ` ""Posting_Title"":""Lead Data Scientist"" ` (5), ` Pune` (3), ` ""Posting_Title"":""Brand Strategy Lead"" ` (1). They are kept as `Unclassified`; they are not assigned to On-site, Hybrid, or Remote.

### What this means

- **What we found:** On-site is the largest work-mode group; hybrid and remote together account for 19.33% of all listings.
- **What the numbers tell us:** There are 18,669 on-site listings compared with 4,485 hybrid or remote listings combined.
- **Why it matters:** Work-mode preferences can materially narrow the set of listings a candidate considers.
- **Key takeaway:** Candidates who require remote or hybrid work should search those modes explicitly; this sample contains fewer such listings than on-site ones.

## Work mode by broad job role

Each percentage is within that role category; the row total is the denominator. Non-standard work-mode values, if any, are shown separately as `Unclassified`.

| Role category | All listings | On-site listings (role share) | Hybrid listings (role share) | Remote listings (role share) | Unclassified listings (role share) |
|---|---|---|---|---|---|
| Data Scientist | 6,455 | 4,932 (76.41%) | 835 (12.94%) | 667 (10.33%) | 21 (0.33%) |
| Data Analyst | 4,729 | 4,060 (85.85%) | 283 (5.98%) | 379 (8.01%) | 7 (0.15%) |
| Business Analyst | 4,505 | 3,915 (86.90%) | 325 (7.21%) | 251 (5.57%) | 14 (0.31%) |
| Machine Learning Engineer | 4,004 | 2,986 (74.58%) | 400 (9.99%) | 616 (15.38%) | 2 (0.05%) |
| Data Engineer | 1,922 | 1,451 (75.49%) | 273 (14.20%) | 196 (10.20%) | 2 (0.10%) |
| Python Developer | 1,586 | 1,325 (83.54%) | 231 (14.56%) | 29 (1.83%) | 1 (0.06%) |

Among the six roles, **Machine Learning Engineer** has the highest remote share (15.38%; 616 of 4,004), while **Python Developer** has the highest hybrid share (14.56%; 231 of 1,586). These are descriptive differences in this dataset, not evidence that a role determines work arrangement.

## Remote and hybrid listings across major cities

Major cities are the top 10 physical-city groups by total listing count. Percentages use all listings in the given city, not just remote and hybrid listings.

| Physical city | All listings | Remote listings | Remote share | Hybrid listings | Hybrid share |
|---|---|---|---|---|---|
| Mumbai | 3,271 | 21 | 0.64% | 235 | 7.18% |
| Bangalore | 2,825 | 18 | 0.64% | 262 | 9.27% |
| Chennai | 2,661 | 13 | 0.49% | 392 | 14.73% |
| Pune | 2,597 | 14 | 0.54% | 481 | 18.52% |
| Noida | 2,576 | 12 | 0.47% | 257 | 9.98% |
| Gurgaon | 2,206 | 15 | 0.68% | 163 | 7.39% |
| Kolkata | 1,730 | 12 | 0.69% | 112 | 6.47% |
| Ahmedabad | 1,351 | 5 | 0.37% | 59 | 4.37% |
| Delhi | 918 | 13 | 1.42% | 96 | 10.46% |
| Hyderabad | 537 | 0 | 0.00% | 223 | 41.53% |

Within these ten cities, **Delhi** has the highest remote share (1.42%; 13 listings), and **Hyderabad** has the highest hybrid share (41.53%; 223 listings).

These comparisons show how the work-mode mix varies among high-volume cities in this file. City-level differences may reflect the roles and employers represented; the analysis does not isolate a location effect.

Of 2,138 listings marked Remote in `work_mode`, 2,009 (93.97%) also have `primary_city` set to `Remote`; the remaining 129 (6.03%) use a physical-city value. The ten largest physical-city groups contain 123 of those 129 physically located Remote-mode listings.

This distinction matters: `primary_city = Remote` is not a physical city. The city-level remote percentages above describe only records whose `primary_city` contains a physical city, not the full Remote-mode total.

## Practical interpretation

- **Students and fresh graduates:** Compare role-specific and city-specific mode mixes before setting a location or work-mode preference; counts here describe this dataset, not the full set of available openings.
- **Job seekers:** Search remote and hybrid listings separately and consider the within-city shares alongside raw counts. A larger city may have more such listings simply because it has more listings overall.
- **Employers:** The role-by-mode table can be used as a descriptive benchmark for the roles represented in this dataset, not as a target or causal estimate.

## Charts

| File | Description |
|---|---|
| `top_10_physical_cities.png` | Listing counts in the ten largest physical-city groups. |
| `overall_work_mode_distribution.png` | Overall work-mode counts, with percentages of all listings. |
| `work_mode_by_role_category.png` | 100% stacked work-mode shares within each broad role. |
| `remote_hybrid_by_major_city.png` | Remote and hybrid shares within each of the ten largest physical-city groups. |

## Limitations and validation

- These are counts of records in the provided cleaned dataset; they do not establish total demand across the Indian IT job market.
- The `Remote` value in `primary_city` is a dataset location label and was excluded from physical-city rankings.
- Work-mode and city comparisons are descriptive. This analysis does not control for role, company, experience, or other listing characteristics.
- Null or blank `primary_city` values: 0; null or blank `work_mode` values: 0; null or blank `role_category` values: 0.
- Unclassified work-mode records: 47.
- Source CSV SHA-256 before analysis: `ed32566a0bf7c3797e47f14cb87d5ac1e23c59b3a2475cf36c6a960e68cfb874`.
- Source CSV SHA-256 after analysis: `ed32566a0bf7c3797e47f14cb87d5ac1e23c59b3a2475cf36c6a960e68cfb874`.
- Row/column validation: PASS (23,201 rows, 32 columns).
- Source unchanged during analysis: PASS.
- Chart validation: PASS (4 PNG files checked for signature and dimensions).
- SparkSession was stopped in the script's `finally` block.

No salary analysis is repeated in this report. Step 6.5 has not been started.
