# Step 6.3 - Salary Conversion Verification (Audit Only)

## Scope and source integrity

- Audited only `output/cleaned_indian_tech_jobs/cleaned_indian_tech_jobs.csv` with the existing `.venv` and PySpark session factory.
- Rows / columns: 23,201 / 32.
- No dataset values, scripts, original workbook, or prior reports were changed.
- CSV SHA-256 before and after audit: `ed32566a0bf7c3797e47f14cb87d5ac1e23c59b3a2475cf36c6a960e68cfb874` / `ed32566a0bf7c3797e47f14cb87d5ac1e23c59b3a2475cf36c6a960e68cfb874` (unchanged).
- The project loader reads the worksheet into Pandas/Spark, while the Step 5 code cleans text and validates salary fields; no `salary_raw` conversion/parser was found in those project scripts. This audit therefore checks consistency of stored values against the raw unit text, but cannot attribute the upstream conversion defect to a specific parser.

## Listings with `salary_min_lpa` below 1 LPA

- All rows with `salary_min_lpa < 1`: 20,563.
- Salary-disclosed rows in that set: 130.
- Undisclosed rows in that set: 20,433; these are zero-coded/non-salary placeholders and are not treated as actual pay or repeated in the detail table.
- Of the 130 disclosed rows, 67 pass the earlier numeric-only validity rule and 63 fail it.

The table below contains every disclosed listing with a minimum below 1 LPA, including records that fail salary validity checks.

| job_id | salary_raw | salary_min_lpa | salary_max_lpa | salary_midpoint_lpa | Audit finding |
|---|---|---|---|---|---|
| 791 | 50,000-80,000 PA | 0.50 | 0.80 | 0.65 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 1057 | 0-22 Lacs PA | 0.00 | 22.00 | 11.00 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 1317 | 20,000/month | 0.20 | 0.20 | 0.20 | INCORRECT: monthly value should annualize to 2.4 LPA; stored value passes prior numeric check. |
| 1347 | 50,000-15 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-15 LPA; stored endpoints do not match and minimum is zero. |
| 1418 | 50,000-90,000 PA | 0.50 | 0.90 | 0.70 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 1930 | 50,000-2.5 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-2.5 LPA; stored endpoints do not match and minimum is zero. |
| 2062 | 50,000 PA | 0.50 | 0.50 | 0.50 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 2249 | 0-12 Lacs PA | 0.00 | 12.00 | 6.00 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 2339 | 0-22 Lacs PA | 0.00 | 22.00 | 11.00 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 2671 | 50,000 PA | 0.50 | 0.50 | 0.50 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 2886 | 50,000 PA | 0.50 | 0.50 | 0.50 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 3008 | 0-24 Lacs PA | 0.00 | 24.00 | 12.00 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 3179 | 50,000-3 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-3 LPA; stored endpoints do not match and minimum is zero. |
| 3499 | 50,000 PA | 0.50 | 0.50 | 0.50 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 3650 | 50,000-2.5 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-2.5 LPA; stored endpoints do not match and minimum is zero. |
| 3795 | 60,000-1 Lacs PA | 0.00 | 0.60 | 0.30 | INCORRECT: implied range 0.6-1 LPA; stored endpoints do not match and minimum is zero. |
| 3995 | 60,000-1 Lacs PA | 0.00 | 0.60 | 0.30 | INCORRECT: implied range 0.6-1 LPA; stored endpoints do not match and minimum is zero. |
| 4003 | 50,000-80,000 PA | 0.50 | 0.80 | 0.65 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 4011 | 0-29 Lacs PA | 0.00 | 29.00 | 14.50 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 4747 | 50,000 PA | 0.50 | 0.50 | 0.50 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 5027 | 0 PA | 0.00 | 0.00 | 0.00 | Raw zero amount; numeric zero matches the raw value but is not a positive salary. |
| 5153 | 50,000 PA | 0.50 | 0.50 | 0.50 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 5331 | 50,000-1.25 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-1.25 LPA; stored endpoints do not match and minimum is zero. |
| 5360 | 50,000 PA | 0.50 | 0.50 | 0.50 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 5528 | 50,000-1 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-1 LPA; stored endpoints do not match and minimum is zero. |
| 5771 | 50,000-1.25 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-1.25 LPA; stored endpoints do not match and minimum is zero. |
| 5851 | 50,000-3 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-3 LPA; stored endpoints do not match and minimum is zero. |
| 6595 | 15,000/month | 0.15 | 0.15 | 0.15 | INCORRECT: monthly value should annualize to 1.8 LPA; stored value passes prior numeric check. |
| 6631 | 0-20 Lacs PA | 0.00 | 20.00 | 10.00 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 7725 | 0-13 Lacs PA | 0.00 | 13.00 | 6.50 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 8076 | 50,000-1.75 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-1.75 LPA; stored endpoints do not match and minimum is zero. |
| 8273 | 40,000/month | 0.40 | 0.40 | 0.40 | INCORRECT: monthly value should annualize to 4.8 LPA; stored value passes prior numeric check. |
| 8274 | 20,000/month | 0.20 | 0.20 | 0.20 | INCORRECT: monthly value should annualize to 2.4 LPA; stored value passes prior numeric check. |
| 8532 | 12,000/month | 0.12 | 0.12 | 0.12 | INCORRECT: monthly value should annualize to 1.44 LPA; stored value passes prior numeric check. |
| 8590 | 50,000-70,000 PA | 0.50 | 0.70 | 0.60 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 8801 | 0-5 Lacs PA | 0.00 | 5.00 | 2.50 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 8838 | 50,000 PA | 0.50 | 0.50 | 0.50 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 8961 | 5,000/month | 0.05 | 0.05 | 0.05 | INCORRECT: monthly value should annualize to 0.6 LPA; stored value passes prior numeric check. |
| 8964 | 25,000/month | 0.25 | 0.25 | 0.25 | INCORRECT: monthly value should annualize to 3 LPA; stored value passes prior numeric check. |
| 9030 | 8,000/month | 0.08 | 0.08 | 0.08 | INCORRECT: monthly value should annualize to 0.96 LPA; stored value passes prior numeric check. |
| 9365 | 50,000-60,000 PA | 0.50 | 0.60 | 0.55 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 9671 | 12,000/month | 0.12 | 0.12 | 0.12 | INCORRECT: monthly value should annualize to 1.44 LPA; stored value passes prior numeric check. |
| 9674 | 0-3.25 Lacs PA | 0.00 | 3.25 | 1.62 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 9728 | 8,000/month | 0.08 | 0.08 | 0.08 | INCORRECT: monthly value should annualize to 0.96 LPA; stored value passes prior numeric check. |
| 9788 | 50,000-1.5 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-1.5 LPA; stored endpoints do not match and minimum is zero. |
| 9913 | 5,000/month | 0.05 | 0.05 | 0.05 | INCORRECT: monthly value should annualize to 0.6 LPA; stored value passes prior numeric check. |
| 10398 | 90,000-2 Lacs PA | 0.00 | 0.90 | 0.45 | INCORRECT: implied range 0.9-2 LPA; stored endpoints do not match and minimum is zero. |
| 10890 | 4,993/month | 0.05 | 0.05 | 0.05 | INCORRECT: monthly value should annualize to 0.59916 LPA; stored value passes prior numeric check. |
| 10896 | 4,993/month | 0.05 | 0.05 | 0.05 | INCORRECT: monthly value should annualize to 0.59916 LPA; stored value passes prior numeric check. |
| 10953 | 5,000/month | 0.05 | 0.05 | 0.05 | INCORRECT: monthly value should annualize to 0.6 LPA; stored value passes prior numeric check. |
| 10968 | 20,000/month | 0.20 | 0.20 | 0.20 | INCORRECT: monthly value should annualize to 2.4 LPA; stored value passes prior numeric check. |
| 11121 | 10,000/month | 0.10 | 0.10 | 0.10 | INCORRECT: monthly value should annualize to 1.2 LPA; stored value passes prior numeric check. |
| 11214 | 25,000/month | 0.25 | 0.25 | 0.25 | INCORRECT: monthly value should annualize to 3 LPA; stored value passes prior numeric check. |
| 11502 | 50,000-3 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-3 LPA; stored endpoints do not match and minimum is zero. |
| 11683 | 50,000-2.5 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-2.5 LPA; stored endpoints do not match and minimum is zero. |
| 11715 | 0-12 Lacs PA | 0.00 | 12.00 | 6.00 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 11812 | 20,000/month | 0.20 | 0.20 | 0.20 | INCORRECT: monthly value should annualize to 2.4 LPA; stored value passes prior numeric check. |
| 12144 | 13,000/month | 0.13 | 0.13 | 0.13 | INCORRECT: monthly value should annualize to 1.56 LPA; stored value passes prior numeric check. |
| 12188 | 8,000/month | 0.08 | 0.08 | 0.08 | INCORRECT: monthly value should annualize to 0.96 LPA; stored value passes prior numeric check. |
| 12396 | 12,000/month | 0.12 | 0.12 | 0.12 | INCORRECT: monthly value should annualize to 1.44 LPA; stored value passes prior numeric check. |
| 12413 | 50,000-2.5 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-2.5 LPA; stored endpoints do not match and minimum is zero. |
| 12618 | 50,000-90,000 PA | 0.50 | 0.90 | 0.70 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 12678 | 50,000 PA | 0.50 | 0.50 | 0.50 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 12719 | 50,000-3 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-3 LPA; stored endpoints do not match and minimum is zero. |
| 12810 | 50,000-3 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-3 LPA; stored endpoints do not match and minimum is zero. |
| 12837 | 50,000 PA | 0.50 | 0.50 | 0.50 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 12898 | 0-10 Lacs PA | 0.00 | 10.00 | 5.00 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 13163 | 50,000-3 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-3 LPA; stored endpoints do not match and minimum is zero. |
| 13215 | 50,000-90,000 PA | 0.50 | 0.90 | 0.70 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 13612 | 15,000/month | 0.15 | 0.15 | 0.15 | INCORRECT: monthly value should annualize to 1.8 LPA; stored value passes prior numeric check. |
| 13673 | 50,000-60,000 PA | 0.50 | 0.60 | 0.55 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 13797 | 50,000 PA | 0.50 | 0.50 | 0.50 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 13825 | 15,000/month | 0.15 | 0.15 | 0.15 | INCORRECT: monthly value should annualize to 1.8 LPA; stored value passes prior numeric check. |
| 13887 | 0-35 Lacs PA | 0.00 | 35.00 | 17.50 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 14168 | 90,000-1.25 Lacs PA | 0.00 | 0.90 | 0.45 | INCORRECT: implied range 0.9-1.25 LPA; stored endpoints do not match and minimum is zero. |
| 14262 | 90,000-2.25 Lacs PA | 0.00 | 0.90 | 0.45 | INCORRECT: implied range 0.9-2.25 LPA; stored endpoints do not match and minimum is zero. |
| 14409 | 12,000/month | 0.12 | 0.12 | 0.12 | INCORRECT: monthly value should annualize to 1.44 LPA; stored value passes prior numeric check. |
| 14450 | 15,000/month | 0.15 | 0.15 | 0.15 | INCORRECT: monthly value should annualize to 1.8 LPA; stored value passes prior numeric check. |
| 14504 | 0-15 Lacs PA | 0.00 | 15.00 | 7.50 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 14531 | 0-15 Lacs PA | 0.00 | 15.00 | 7.50 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 14532 | 0-10 Lacs PA | 0.00 | 10.00 | 5.00 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 14775 | 0-40 Lacs PA | 0.00 | 40.00 | 20.00 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 14883 | 15,000/month | 0.15 | 0.15 | 0.15 | INCORRECT: monthly value should annualize to 1.8 LPA; stored value passes prior numeric check. |
| 14884 | 15,000/month | 0.15 | 0.15 | 0.15 | INCORRECT: monthly value should annualize to 1.8 LPA; stored value passes prior numeric check. |
| 14894 | 10,000/month | 0.10 | 0.10 | 0.10 | INCORRECT: monthly value should annualize to 1.2 LPA; stored value passes prior numeric check. |
| 14898 | 20,000/month | 0.20 | 0.20 | 0.20 | INCORRECT: monthly value should annualize to 2.4 LPA; stored value passes prior numeric check. |
| 15148 | 10,000/month | 0.10 | 0.10 | 0.10 | INCORRECT: monthly value should annualize to 1.2 LPA; stored value passes prior numeric check. |
| 15261 | 50,000 PA | 0.50 | 0.50 | 0.50 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 15284 | 0-25 Lacs PA | 0.00 | 25.00 | 12.50 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 15287 | 60,000-1 Lacs PA | 0.00 | 0.60 | 0.30 | INCORRECT: implied range 0.6-1 LPA; stored endpoints do not match and minimum is zero. |
| 15348 | 0-22 Lacs PA | 0.00 | 22.00 | 11.00 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 15581 | 50,000-30 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-30 LPA; stored endpoints do not match and minimum is zero. |
| 15851 | 50,000-15 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-15 LPA; stored endpoints do not match and minimum is zero. |
| 16178 | 0-25 Lacs PA | 0.00 | 25.00 | 12.50 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 16276 | 50,000 PA | 0.50 | 0.50 | 0.50 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 16326 | 50,000 PA | 0.50 | 0.50 | 0.50 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 16360 | 50,000 PA | 0.50 | 0.50 | 0.50 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 16918 | 0 PA | 0.00 | 0.00 | 0.00 | Raw zero amount; numeric zero matches the raw value but is not a positive salary. |
| 17053 | 5,000/month | 0.05 | 0.05 | 0.05 | INCORRECT: monthly value should annualize to 0.6 LPA; stored value passes prior numeric check. |
| 17054 | 15,000/month | 0.15 | 0.15 | 0.15 | INCORRECT: monthly value should annualize to 1.8 LPA; stored value passes prior numeric check. |
| 17117 | 50,000-3 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-3 LPA; stored endpoints do not match and minimum is zero. |
| 17627 | 20,000/month | 0.20 | 0.20 | 0.20 | INCORRECT: monthly value should annualize to 2.4 LPA; stored value passes prior numeric check. |
| 17753 | 60,000-2 Lacs PA | 0.00 | 0.60 | 0.30 | INCORRECT: implied range 0.6-2 LPA; stored endpoints do not match and minimum is zero. |
| 17893 | 5,000/month | 0.05 | 0.05 | 0.05 | INCORRECT: monthly value should annualize to 0.6 LPA; stored value passes prior numeric check. |
| 18385 | 50,000 PA | 0.50 | 0.50 | 0.50 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 18456 | 10,000/month | 0.10 | 0.10 | 0.10 | INCORRECT: monthly value should annualize to 1.2 LPA; stored value passes prior numeric check. |
| 18465 | 50,000-1.25 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-1.25 LPA; stored endpoints do not match and minimum is zero. |
| 18626 | 50,000 PA | 0.50 | 0.50 | 0.50 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 18820 | 0-20 Lacs PA | 0.00 | 20.00 | 10.00 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 18901 | 15,000/month | 0.15 | 0.15 | 0.15 | INCORRECT: monthly value should annualize to 1.8 LPA; stored value passes prior numeric check. |
| 18991 | 0-35 Lacs PA | 0.00 | 35.00 | 17.50 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 19173 | 17,500/month | 0.17 | 0.17 | 0.17 | INCORRECT: monthly value should annualize to 2.1 LPA; stored value passes prior numeric check. |
| 19929 | 50,000-3 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-3 LPA; stored endpoints do not match and minimum is zero. |
| 19997 | 60,000-70,000 PA | 0.60 | 0.70 | 0.65 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 20027 | 50,000-1.5 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-1.5 LPA; stored endpoints do not match and minimum is zero. |
| 20064 | 50,000-1.5 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-1.5 LPA; stored endpoints do not match and minimum is zero. |
| 20065 | 50,000-3 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-3 LPA; stored endpoints do not match and minimum is zero. |
| 20320 | 50,000-1.25 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-1.25 LPA; stored endpoints do not match and minimum is zero. |
| 20575 | 20,000/month | 0.20 | 0.20 | 0.20 | INCORRECT: monthly value should annualize to 2.4 LPA; stored value passes prior numeric check. |
| 20628 | 10,000/month | 0.10 | 0.10 | 0.10 | INCORRECT: monthly value should annualize to 1.2 LPA; stored value passes prior numeric check. |
| 20997 | 50,000-2 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-2 LPA; stored endpoints do not match and minimum is zero. |
| 21663 | 0-30 Lacs PA | 0.00 | 30.00 | 15.00 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 21884 | 70,000-1 Lacs PA | 0.00 | 0.70 | 0.35 | INCORRECT: implied range 0.7-1 LPA; stored endpoints do not match and minimum is zero. |
| 21958 | 0-42 Lacs PA | 0.00 | 42.00 | 21.00 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 21964 | 0-36 Lacs PA | 0.00 | 36.00 | 18.00 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 21966 | 50,000 PA | 0.50 | 0.50 | 0.50 | Consistent: annual rupee amount divided by 100,000 to obtain LPA. |
| 22085 | 0-35 Lacs PA | 0.00 | 35.00 | 17.50 | Raw value has a zero lower amount; excluded by positive-salary validation. |
| 22513 | 50,000-3 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-3 LPA; stored endpoints do not match and minimum is zero. |
| 22883 | 10,000/month | 0.10 | 0.10 | 0.10 | INCORRECT: monthly value should annualize to 1.2 LPA; stored value passes prior numeric check. |
| 23097 | 50,000-1 Lacs PA | 0.00 | 0.50 | 0.25 | INCORRECT: implied range 0.5-1 LPA; stored endpoints do not match and minimum is zero. |

## Unit-conversion checks

For LPA, INR 100,000 per year equals 1 LPA. A monthly salary must be annualized (monthly rupees x 12 / 100,000) before reporting it in LPA.

### Monthly raw values

- Found 40 disclosed rows whose `salary_raw` is an explicit monthly amount. 40 pass the earlier numeric-only validity rule.
- The stored values equal approximately the monthly rupee amount divided by 100,000, without multiplying by 12. This is not an annual LPA conversion.

| salary_raw | Rows | Stored LPA | Expected annual LPA | Previously marked valid |
|---|---|---|---|---|
| 10,000/month | 6 | 0.10 | 1.2 | Yes |
| 12,000/month | 4 | 0.12 | 1.44 | Yes |
| 13,000/month | 1 | 0.13 | 1.56 | Yes |
| 15,000/month | 8 | 0.15 | 1.8 | Yes |
| 17,500/month | 1 | 0.17 | 2.1 | Yes |
| 20,000/month | 7 | 0.20 | 2.4 | Yes |
| 25,000/month | 2 | 0.25 | 3 | Yes |
| 4,993/month | 2 | 0.05 | 0.59916 | Yes |
| 40,000/month | 1 | 0.40 | 4.8 | Yes |
| 5,000/month | 5 | 0.05 | 0.6 | Yes |
| 8,000/month | 3 | 0.08 | 0.96 | Yes |

The 0.05 LPA values are not annual salaries of INR 5,000 per year: the raw values are `5,000/month` (5 rows) and `4,993/month` (2 rows). Annualized, these are 0.60 and 0.59916 LPA respectively. All seven passed the prior positivity/range check despite the unit error.

### INR 50,000 per annum

- `18` disclosed rows have raw text `50,000 PA`; each is stored as 0.50 LPA. This conversion is correct: INR 50,000/year divided by INR 100,000 per LPA = 0.50 LPA.
- Annual rupee ranges such as `50,000-80,000 PA` are also stored as 0.50-0.80 LPA in the inspected records.

### Mixed rupee/lakh annual ranges

- Found 36 disclosed rows with a comma-grouped rupee lower endpoint and a Lacs PA upper endpoint. 0 pass the earlier numeric-only rule.
- These are misparsed: for example, `50,000-15 Lacs PA` implies 0.50-15.00 LPA, but the CSV stores 0.00-0.50 LPA. These rows fail the prior positive-minimum rule, so they were excluded from Step 6.3 salary summaries.

| salary_raw | Rows | Stored min-max (LPA) | Implied min-max (LPA) | Previously marked valid |
|---|---|---|---|---|
| 50,000-1 Lacs PA | 2 | 0.00-0.50 | 0.5-1 | No |
| 50,000-1.25 Lacs PA | 4 | 0.00-0.50 | 0.5-1.25 | No |
| 50,000-1.5 Lacs PA | 3 | 0.00-0.50 | 0.5-1.5 | No |
| 50,000-1.75 Lacs PA | 1 | 0.00-0.50 | 0.5-1.75 | No |
| 50,000-15 Lacs PA | 2 | 0.00-0.50 | 0.5-15 | No |
| 50,000-2 Lacs PA | 1 | 0.00-0.50 | 0.5-2 | No |
| 50,000-2.5 Lacs PA | 4 | 0.00-0.50 | 0.5-2.5 | No |
| 50,000-3 Lacs PA | 10 | 0.00-0.50 | 0.5-3 | No |
| 50,000-30 Lacs PA | 1 | 0.00-0.50 | 0.5-30 | No |
| 60,000-1 Lacs PA | 3 | 0.00-0.60 | 0.6-1 | No |
| 60,000-2 Lacs PA | 1 | 0.00-0.60 | 0.6-2 | No |
| 70,000-1 Lacs PA | 1 | 0.00-0.70 | 0.7-1 | No |
| 90,000-1.25 Lacs PA | 1 | 0.00-0.90 | 0.9-1.25 | No |
| 90,000-2 Lacs PA | 1 | 0.00-0.90 | 0.9-2 | No |
| 90,000-2.25 Lacs PA | 1 | 0.00-0.90 | 0.9-2.25 | No |

## Other raw/numeric contradictions

- `Unpaid`: 306 disclosed rows have raw text `Unpaid` but numeric salary range 10.00-18.00 LPA (midpoint 14.00). All 306 pass the earlier numeric-only rule. These must not be interpreted as disclosed cash salary without checking the source records.
- Crore-denominated raw values: 2 rows. Both pass the numeric-only rule, but the conversion is inconsistent:
  - job_id `6874`: `9.5 Cr and above PA` -> stored 9.50-9.50 LPA; raw-unit interpretation: At least 950 LPA, with no stated upper bound.
  - job_id `13441`: `70 Lacs-1 Cr PA` -> stored 1.00-70.00 LPA; raw-unit interpretation: 70-100 LPA.

- Unique disclosed listings flagged across explicit monthly values, mixed rupee/lakh ranges, `Unpaid`, or crore notation: 384. Of these, 348 pass the earlier numeric-only salary validity rule. Categories are counted by unique `job_id`.

## Conclusion

**NEEDS CORRECTION.** The current numeric validity checks do not detect raw-unit/parser contradictions. Forty monthly salaries are underannualized and pass the previous check; 306 `Unpaid` rows and two crore-denominated entries also pass despite conflicting raw text. Thirty-six mixed rupee/lakh ranges are misparsed and excluded because their stored minimum is zero. The `50,000 PA` to 0.50 LPA conversion is correct. No values were corrected in this audit.

No cleaning, re-parsing, salary edits, package installations, or Step 6.4 work was performed.
