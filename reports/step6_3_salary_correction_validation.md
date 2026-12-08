# Step 6.3 Salary Conversion Correction and Validation

## Scope and input integrity

- Corrected dataset was derived from the Step 5 cleaned CSV using PySpark; source dataset and workbook remained read-only.
- Input records: 23,201; salary-disclosed flag: 2,768.
- Step 5 CSV SHA-256 before/after: `ed32566a0bf7c3797e47f14cb87d5ac1e23c59b3a2475cf36c6a960e68cfb874` / `ed32566a0bf7c3797e47f14cb87d5ac1e23c59b3a2475cf36c6a960e68cfb874`.
- Original Excel SHA-256 before/after: `300cc88abddc4f0426c70e7414598ad6f31293e3eecb045d83a26592c8ad2962` / `300cc88abddc4f0426c70e7414598ad6f31293e3eecb045d83a26592c8ad2962`.
- Corrected CSV row count / column count: 23,201 / 36.
- The original 32 columns were retained as source strings in the corrected CSV; the four corrected fields were appended.
- Corrected field types after Spark reload: `salary_min_lpa_corrected` = `double`, `salary_max_lpa_corrected` = `double`, `salary_midpoint_lpa_corrected` = `double`, `salary_data_status` = `string`.

## Raw format parsing

| Parsed raw format | Disclosed listings |
|---|---|
| crore_open_ended_annual | 1 |
| lakh_crore_annual | 1 |
| lakh_range_annual | 2,345 |
| mixed_rupee_lakh_annual | 36 |
| monthly | 40 |
| rupee_range_annual | 9 |
| single_lakh_annual | 10 |
| single_rupee_annual | 20 |
| unpaid | 306 |


Monthly INR was annualized as monthly amount x 12 / 100,000. Annual rupee amounts/ranges were divided by 100,000; lakh endpoints remain in LPA; mixed rupee/lakh endpoints were converted independently; crore endpoints were multiplied by 100 LPA per crore. A stated variable-pay percentage was treated as an annotation to the listed total range and did not change its endpoints.

The `9.5 Cr and above PA` maximum is unknown, so only the 950 LPA minimum is retained. The `70 Lacs-1 Cr PA` range becomes 70-100 LPA.

Examples: `5,000/month` becomes 0.60 LPA; `4,993/month` becomes 0.59916 LPA; `50,000-15 Lacs PA` becomes 0.50-15 LPA; `60,000-1 Lacs PA` becomes 0.60-1 LPA. All 40 monthly and 36 mixed rupee/lakh listings were parsed from their raw text.

## Corrected statuses

| Status | Listings | Share of salary-disclosed listings |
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


Raw unit/endpoint conversions were corrected for 78 listings. 92 additional listings had midpoint-only recalculations; 92 of those old values match rounding the exact range center to two decimal places. In total, one or more numeric salary fields changed on 170 listings. The parser resolved all supported disclosed formats; unresolved disclosed records: 0.
Records excluded from midpoint summaries: 309 of 2,768 flagged-disclosed listings. This includes the 306 `Unpaid` rows, two `0 PA` records, and one open-ended range with no midpoint; unresolved records, if any, are also excluded.

The 306 `Unpaid` records are excluded separately from numeric corrections. A corrected open-ended record can retain a valid minimum while being excluded from midpoint comparisons because its upper endpoint is unknown.

## Old versus corrected headline results

| Measure | Previous numeric-only analysis | Raw-parsed corrected analysis |
|---|---|---|
| Records used for midpoint statistics | 2,705 | 2,459 |
| Mean midpoint (LPA) | 15.57 | 15.57 |
| Median midpoint (LPA) | 14.00 | 14.00 |
| Minimum midpoint (LPA) | 0.05 | 0.50 |
| Maximum midpoint (LPA) | 87.50 | 87.50 |


The previous numeric-only rule counted `Unpaid` rows with misleading 10-18 LPA values and accepted monthly amounts as if their monthly rupee value were annual LPA. Parsing the raw unit removes those errors. Corrected mixed-unit endpoints and crore values also change salary medians/ranges. Correctly converted annual rupee amounts such as `50,000 PA` remain 0.50 LPA.

### Category medians before and after correction

Group membership can change because previously invalid raw ranges are now interpretable, while unpaid and open-ended entries no longer contribute a midpoint. City eligibility uses the same minimum sample threshold of 30 valid salary records for each version.

#### Role

| Role | Old n | Old median (LPA) | Corrected n | Corrected median (LPA) |
|---|---|---|---|---|
| Business Analyst | 449 | 14.00 | 426 | 13.00 |
| Data Analyst | 633 | 9.50 | 526 | 6.75 |
| Data Engineer | 209 | 17.50 | 208 | 17.50 |
| Data Scientist | 741 | 17.50 | 692 | 18.75 |
| Machine Learning Engineer | 458 | 14.00 | 407 | 14.50 |
| Python Developer | 215 | 15.00 | 200 | 15.00 |


#### City

| City | Old n | Old median (LPA) | Corrected n | Corrected median (LPA) |
|---|---|---|---|---|
| Ahmedabad | 163 | 10.00 | 129 | 7.25 |
| Bangalore | 256 | 15.00 | 239 | 16.00 |
| Chennai | 358 | 15.00 | 348 | 16.00 |
| Delhi | 111 | 14.00 | 101 | 13.50 |
| Gurgaon | 214 | 14.00 | 202 | 14.00 |
| Hyderabad | 142 | 20.00 | 144 | 20.00 |
| Kolkata | 150 | 14.00 | 126 | 9.50 |
| Mumbai | 348 | 14.00 | 298 | 14.00 |
| Noida | 329 | 12.50 | 292 | 10.50 |
| Pune | 313 | 19.00 | 296 | 20.00 |


#### Work mode

| Work mode | Old n | Old median (LPA) | Corrected n | Corrected median (LPA) |
|---|---|---|---|---|
| Hybrid | 714 | 20.00 | 721 | 20.00 |
| On-site | 1,827 | 13.50 | 1,619 | 11.00 |
| Remote | 164 | 14.00 | 119 | 15.00 |


#### Experience group

| Experience group | Old n | Old median (LPA) | Corrected n | Corrected median (LPA) |
|---|---|---|---|---|
| 0-1 years | 370 | 4.50 | 381 | 4.25 |
| 2-3 years | 559 | 9.25 | 509 | 8.50 |
| 4-6 years | 1,256 | 14.00 | 1,037 | 16.00 |
| 7-10 years | 454 | 22.50 | 465 | 22.50 |
| Above 10 years | 54 | 31.25 | 55 | 31.25 |


## Exact validation results

| Validation | Result |
|---|---|
| Raw-parsed min/max order violations | 0 |
| Midpoint not equal to arithmetic range center | 0 |
| Negative corrected salary endpoints | 0 |
| Unpaid rows with non-null corrected salary fields | 0 |
| Undisclosed rows with non-null corrected salary fields | 0 |
| Open-ended rows with invented upper/midpoint values | 0 |
| Midpoint-only recalculations matching two-decimal rounding | 92 / 92 |
| Original 32-column values differing after CSV reload | 0 |
| Missing source/output job IDs | 0 |
| Duplicate job-ID groups in corrected data | 0 |
| Raw/numeric salary mismatches remaining for supported records | 0 |


### Updated charts

| Chart | Dimensions | Validation |
|---|---|---|
| overall_salary_distribution.png | 1742 x 943 | Valid PNG; regenerated from corrected fields |
| median_salary_by_role.png | 1734 x 1103 | Valid PNG; regenerated from corrected fields |
| salary_by_city.png | 1899 x 943 | Valid PNG; regenerated from corrected fields |
| salary_by_work_mode.png | 1422 x 783 | Valid PNG; regenerated from corrected fields |
| experience_distribution.png | 1736 x 943 | Valid PNG; regenerated from corrected fields |
| salary_by_experience.png | 1582 x 943 | Valid PNG; regenerated from corrected fields |


## Final validation

- Expected input count 23,201: PASS.
- Expected source column count 32: PASS (corrected output has original 32 plus four added fields).
- Excel and Step 5 CSV hashes unchanged: PASS.
- Corrected dataset has expected rows and no duplicate/missing IDs: PASS.
- All salary validation error counts are zero: PASS.
- No disclosed salary strings remain unresolved: PASS.
- No package, utility, global environment setting, or Hadoop configuration was installed or changed.
- SparkSession was stopped by the script's `finally` block.
- Step 6.4 was not started.

## Conclusion

STEP 6.3 CORRECTION: PASSED
