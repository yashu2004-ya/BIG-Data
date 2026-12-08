# Dataset Verification Report

- **Workbook:** `indian_tech_jobs_2026.xlsx`
- **File size:** 9,284,234 bytes (8.85 MiB)
- **Worksheets (8):** 'indian_tech_jobs_2026', 'Dashboard', 'pivot1', 'pivot2', 'Pivot3', 'pivot4', 'Pivot5', 'pivot6'
- **Method:** Workbook read with Python and pandas; source workbook was not modified.

## Worksheet: indian_tech_jobs_2026

- **Rows:** 23,201
- **Columns:** 32
- **Duplicate records (entire row):** 0

### Column names

1. `job_id`
2. `job_title`
3. `company_name`
4. `company_rating`
5. `location`
6. `scraped_city`
7. `role_category`
8. `experience_raw`
9. `experience_min_yrs`
10. `experience_max_yrs`
11. `salary_raw`
12. `salary_min_lpa`
13. `salary_max_lpa`
14. `salary_disclosed`
15. `skills_required`
16. `skills_count`
17. `job_description`
18. `posted_date_raw`
19. `work_mode`
20. `company_size_bucket`
21. `job_url`
22. `data_source`
23. `scraped_at`
24. `salary_tier`
25. `experience_tier`
26. `is_senior`
27. `primary_city`
28. `skill_domain`
29. `salary_midpoint_lpa`
30. `days_since_posted`
31. `is_fresher_friendly`
32. `salary_negotiable`

### Data types

```text
'job_id': int64
'job_title': str
'company_name': str
'company_rating': float64
'location': str
'scraped_city': str
'role_category': str
'experience_raw': object
'experience_min_yrs': int64
'experience_max_yrs': int64
'salary_raw': str
'salary_min_lpa': float64
'salary_max_lpa': float64
'salary_disclosed': bool
'skills_required': str
'skills_count': int64
'job_description': str
'posted_date_raw': object
'work_mode': str
'company_size_bucket': str
'job_url': str
'data_source': str
'scraped_at': datetime64[us]
'salary_tier': str
'experience_tier': str
'is_senior': bool
'primary_city': str
'skill_domain': str
'salary_midpoint_lpa': float64
'days_since_posted': int64
'is_fresher_friendly': bool
'salary_negotiable': bool
```

### Missing values by column

```text
'job_id': 0
'job_title': 0
'company_name': 0
'company_rating': 0
'location': 0
'scraped_city': 0
'role_category': 0
'experience_raw': 0
'experience_min_yrs': 0
'experience_max_yrs': 0
'salary_raw': 0
'salary_min_lpa': 0
'salary_max_lpa': 0
'salary_disclosed': 0
'skills_required': 0
'skills_count': 0
'job_description': 0
'posted_date_raw': 0
'work_mode': 0
'company_size_bucket': 0
'job_url': 53
'data_source': 0
'scraped_at': 0
'salary_tier': 0
'experience_tier': 0
'is_senior': 0
'primary_city': 0
'skill_domain': 0
'salary_midpoint_lpa': 0
'days_since_posted': 0
'is_fresher_friendly': 0
'salary_negotiable': 0
```

### First 10 records

```text
 job_id                            job_title                    company_name  company_rating                      location scraped_city  role_category experience_raw  experience_min_yrs  experience_max_yrs    salary_raw  salary_min_lpa  salary_max_lpa  salary_disclosed                                                                                                                   skills_required  skills_count                                                                            job_description posted_date_raw work_mode  company_size_bucket                                                                                                                                               job_url data_source scraped_at salary_tier  experience_tier  is_senior primary_city          skill_domain  salary_midpoint_lpa  days_since_posted  is_fresher_friendly  salary_negotiable
      1                       Data Scientist                           Cisco             4.1                     Bengaluru    Bangalore Data Scientist       7-10 Yrs                   7                  10 Not Disclosed             0.0             0.0             False Computer science, Data analysis, data science, Supply chain operations, data visualization, Customer engagement, cisco, Analytics             8 Bachelor s degree in Statistics, Mathematics, Computer Science, Data Science, or a rela...    3+ weeks ago   On-site        Large (1000+)                                                         https://www.naukri.com/job-listings-data-scientist-cisco-bengaluru-7-to-10-years-270326504991  naukri.com 2025-06-10 Undisclosed Senior (6-8 Yrs)      False    Bangalore Business Intelligence                  0.0                 21                False              False
      2                       Data Scientist                 Caterpillar Inc             4.1                     Bengaluru    Bangalore Data Scientist        4-8 Yrs                   4                   8 Not Disclosed             0.0             0.0             False        Basic, Data management, Business analytics, Analytical, Machine learning, Programming, Data processing, data visualization             8 Requirements Analysis: Knowledge of tools, methods, and techniques of requirement analy...    3+ weeks ago   On-site Small/Startup (<100)                                             https://www.naukri.com/job-listings-data-scientist-caterpillar-brazil-bengaluru-4-to-8-years-010526502121  naukri.com 2025-06-10 Undisclosed    Mid (3-5 Yrs)      False    Bangalore              AI/ML/DL                  0.0                 21                False              False
      3             Analytics Data Scientist       Foreign IT Consulting MNC             3.6 Hyderabad, Chennai, Bengaluru    Bangalore Data Scientist        4-9 Yrs                   4                   9 Not Disclosed             0.0             0.0             False                                                                                                                     Not Available             0                                                                              Not Available   Not Available   On-site        Large (1000+)                                                                                                                                                   NaN  naukri.com 2025-06-10 Undisclosed    Mid (3-5 Yrs)      False    Hyderabad Business Intelligence                  0.0                 21                False              False
      4                       Data Scientist Fortune 500 IT Services Company             3.6             Mumbai, Bengaluru    Bangalore Data Scientist      10-14 Yrs                   0                   0 Not Disclosed             0.0             0.0             False                                                                                                                     Not Available             0                                                                              Not Available   Not Available   On-site Small/Startup (<100)                                                                                                                                                   NaN  naukri.com 2025-06-10 Undisclosed          Fresher      False       Mumbai          Data Science                  0.0                 21                 True              False
      5 Sr. Artificial Intelligence Engineer   Fortune 500 Product-based MNC             3.6               Pune, Bengaluru    Bangalore Data Scientist       5-10 Yrs                   5                  10 Not Disclosed             0.0             0.0             False                                                                                                                     Not Available             0                                                                              Not Available   Not Available   On-site Small/Startup (<100)                                                                                                                                                   NaN  naukri.com 2025-06-10 Undisclosed    Mid (3-5 Yrs)       True         Pune          Data Science                  0.0                 21                False              False
      6                       Data Scientist         Top Rated IT Enterprise             3.6            Chennai, Bengaluru    Bangalore Data Scientist        3-8 Yrs                   3                   8 Not Disclosed             0.0             0.0             False                                                                                                                     Not Available             0                                                                              Not Available   Not Available   On-site Small/Startup (<100)                                                                                                                                                   NaN  naukri.com 2025-06-10 Undisclosed    Mid (3-5 Yrs)      False      Chennai          Data Science                  0.0                 21                False              False
      7                       Data Scientist                 Leading IT Firm             3.6            Chennai, Bengaluru    Bangalore Data Scientist       5-10 Yrs                   5                  10 Not Disclosed             0.0             0.0             False                                                                                                                     Not Available             0                                                                              Not Available   Not Available   On-site Small/Startup (<100)                                                                                                                                                   NaN  naukri.com 2025-06-10 Undisclosed    Mid (3-5 Yrs)      False      Chennai          Data Science                  0.0                 21                False              False
      8              Advanced Data Scientist         Exxon Mobil Corporation             3.7                     Bengaluru    Bangalore Data Scientist       5-10 Yrs                   5                  10 Not Disclosed             0.0             0.0             False                                     Supply chain, data science, Aerospace, Machine learning, Agile, Monitoring, Analytics, Python             8 Experience with software engineering practices, agile methodologies and version control...    3+ weeks ago   On-site Small/Startup (<100)                              https://www.naukri.com/job-listings-advanced-data-scientist-exxon-mobil-corporation-bengaluru-5-to-10-years-090426502372  naukri.com 2025-06-10 Undisclosed    Mid (3-5 Yrs)      False    Bangalore              AI/ML/DL                  0.0                 21                False              False
      9 Data Scientist, Google Play, Product                          Google             4.4                     Bengaluru    Bangalore Data Scientist       5-10 Yrs                   5                  10 Not Disclosed             0.0             0.0             False                         Product management, Prototype, data science, Coding, Machine learning, Mathematics, Statistics, Analytics             8   Minimum qualifications: Bachelor's degree in Statistics, Mathematics, Data Science, E...    3+ weeks ago   On-site        Large (1000+)              https://www.naukri.com/job-listings-data-scientist-google-play-product-google-india-private-limited-bengaluru-5-to-10-years-090725503329  naukri.com 2025-06-10 Undisclosed    Mid (3-5 Yrs)      False    Bangalore              AI/ML/DL                  0.0                 21                False              False
     10      Machine Learning Data Scientist                            Hsbc             3.8                     Bengaluru    Bangalore Data Scientist        3-7 Yrs                   3                   7 Not Disclosed             0.0             0.0             False                          python, data analysis, data domain, vertex, data processing, google, anomaly detection, machine learning             8 Strong communication and collaboration skills, with the ability to work effectively in ...    3+ weeks ago   On-site        Large (1000+) https://www.naukri.com/job-listings-machine-learning-data-scientist-hsbc-electronic-data-processing-india-pvt-ltd-bengaluru-3-to-7-years-191225503735  naukri.com 2025-06-10 Undisclosed    Mid (3-5 Yrs)      False    Bangalore              AI/ML/DL                  0.0                 21                False              False
```

## Worksheet: Dashboard

- **Rows:** 7
- **Columns:** 14
- **Duplicate records (entire row):** 3

### Column names

1. `Unnamed: 0`
2. `Unnamed: 1`
3. `Unnamed: 2`
4. `Unnamed: 3`
5. `Unnamed: 4`
6. `Unnamed: 5`
7. `Unnamed: 6`
8. `Unnamed: 7`
9. `Unnamed: 8`
10. `Unnamed: 9`
11. `Unnamed: 10`
12. `Unnamed: 11`
13. `Unnamed: 12`
14. `Unnamed: 13`

### Data types

```text
'Unnamed: 0': float64
'Unnamed: 1': str
'Unnamed: 2': float64
'Unnamed: 3': float64
'Unnamed: 4': float64
'Unnamed: 5': str
'Unnamed: 6': float64
'Unnamed: 7': float64
'Unnamed: 8': float64
'Unnamed: 9': str
'Unnamed: 10': float64
'Unnamed: 11': float64
'Unnamed: 12': float64
'Unnamed: 13': str
```

### Missing values by column

```text
'Unnamed: 0': 7
'Unnamed: 1': 4
'Unnamed: 2': 7
'Unnamed: 3': 7
'Unnamed: 4': 7
'Unnamed: 5': 5
'Unnamed: 6': 7
'Unnamed: 7': 7
'Unnamed: 8': 7
'Unnamed: 9': 5
'Unnamed: 10': 7
'Unnamed: 11': 7
'Unnamed: 12': 7
'Unnamed: 13': 5
```

### First 10 records

```text
 Unnamed: 0                                        Unnamed: 1  Unnamed: 2  Unnamed: 3  Unnamed: 4             Unnamed: 5  Unnamed: 6  Unnamed: 7  Unnamed: 8     Unnamed: 9  Unnamed: 10  Unnamed: 11  Unnamed: 12   Unnamed: 13
        NaN Indian Tech Job Market — 2026 Analytics Dashboard         NaN         NaN         NaN                    NaN         NaN         NaN         NaN            NaN          NaN          NaN          NaN           NaN
        NaN                                               NaN         NaN         NaN         NaN                    NaN         NaN         NaN         NaN            NaN          NaN          NaN          NaN           NaN
        NaN                                               NaN         NaN         NaN         NaN                    NaN         NaN         NaN         NaN            NaN          NaN          NaN          NaN           NaN
        NaN                                            23,201         NaN         NaN         NaN                      6         NaN         NaN         NaN            198          NaN          NaN          NaN           81%
        NaN                                               NaN         NaN         NaN         NaN                    NaN         NaN         NaN         NaN            NaN          NaN          NaN          NaN           NaN
        NaN                                               NaN         NaN         NaN         NaN                    NaN         NaN         NaN         NaN            NaN          NaN          NaN          NaN           NaN
        NaN                                TOTAL JOB POSTINGS         NaN         NaN         NaN UNIQUE ROLE CATEGORIES         NaN         NaN         NaN CITIES COVERED          NaN          NaN          NaN ON-SITE ROLES
```

## Worksheet: pivot1

- **Rows:** 15
- **Columns:** 2
- **Duplicate records (entire row):** 1

### Column names

1. `Jobs by City`
2. `Unnamed: 1`

### Data types

```text
'Jobs by City': str
'Unnamed: 1': object
```

### Missing values by column

```text
'Jobs by City': 1
'Unnamed: 1': 1
```

### First 10 records

```text
Jobs by City            Unnamed: 1
         NaN                   NaN
primary_city Count of company_name
   Ahmedabad                  1352
   Bangalore                  2830
     Chennai                  2666
       Delhi                   920
     Gurgaon                  2210
     Kolkata                  1735
      Mumbai                  3276
       Noida                  2585
```

## Worksheet: pivot2

- **Rows:** 15
- **Columns:** 2
- **Duplicate records (entire row):** 1

### Column names

1. `Jobs by Top Companies`
2. `Unnamed: 1`

### Data types

```text
'Jobs by Top Companies': str
'Unnamed: 1': object
```

### Missing values by column

```text
'Jobs by Top Companies': 1
'Unnamed: 1': 1
```

### First 10 records

```text
Jobs by Top Companies            Unnamed: 1
                  NaN                   NaN
         company_name Count of company_name
            Accenture                   438
            Capgemini                   195
                   EY                   340
Hexaware Technologies                   147
              Infosys                   209
       Leading Client                   244
         Logic Planet                   185
               Photon                   193
```

## Worksheet: Pivot3

- **Rows:** 8
- **Columns:** 2
- **Duplicate records (entire row):** 1

### Column names

1. `Jobs by Work Mode`
2. `Unnamed: 1`

### Data types

```text
'Jobs by Work Mode': str
'Unnamed: 1': object
```

### Missing values by column

```text
'Jobs by Work Mode': 1
'Unnamed: 1': 1
```

### First 10 records

```text
Jobs by Work Mode            Unnamed: 1
              NaN                   NaN
        work_mode Count of company_name
           Hybrid                  2347
          On-site                 18701
           Remote                  2153
     Total Result                 23201
           Remote                  2153
      Grand Total                 23201
```

## Worksheet: pivot4

- **Rows:** 10
- **Columns:** 2
- **Duplicate records (entire row):** 1

### Column names

1. `Jobs by Experience Level`
2. `Unnamed: 1`

### Data types

```text
'Jobs by Experience Level': str
'Unnamed: 1': object
```

### Missing values by column

```text
'Jobs by Experience Level': 1
'Unnamed: 1': 1
```

### First 10 records

```text
Jobs by Experience Level            Unnamed: 1
                     NaN                   NaN
         experience_tier Count of company_name
                 Fresher                  2219
        Junior (0-2 Yrs)                  4915
 Lead/Architect (9+ Yrs)                  1145
           Mid (3-5 Yrs)                 10112
        Senior (6-8 Yrs)                  4810
            Total Result                 23201
        Senior (6-8 Yrs)                  4810
             Grand Total                 23201
```

## Worksheet: Pivot5

- **Rows:** 11
- **Columns:** 2
- **Duplicate records (entire row):** 1

### Column names

1. `Jobs by Role Category`
2. `Unnamed: 1`

### Data types

```text
'Jobs by Role Category': str
'Unnamed: 1': object
```

### Missing values by column

```text
'Jobs by Role Category': 1
'Unnamed: 1': 1
```

### First 10 records

```text
    Jobs by Role Category            Unnamed: 1
                      NaN                   NaN
            role_category Count of company_name
           Data Scientist                  6455
             Data Analyst                  4729
         Business Analyst                  4505
Machine Learning Engineer                  4004
            Data Engineer                  1922
         Python Developer                  1586
             Total Result                 23201
         Python Developer                  1586
```

## Worksheet: pivot6

- **Rows:** 11
- **Columns:** 2
- **Duplicate records (entire row):** 1

### Column names

1. `Jobs by Salary Tier`
2. `Unnamed: 1`

### Data types

```text
'Jobs by Salary Tier': str
'Unnamed: 1': object
```

### Missing values by column

```text
'Jobs by Salary Tier': 1
'Unnamed: 1': 1
```

### First 10 records

```text
 Jobs by Salary Tier            Unnamed: 1
                 NaN                   NaN
         salary_tier Count of company_name
      Entry (<3 LPA)                   249
    Junior (3-6 LPA)                   463
Leadership (20+ LPA)                   463
      Mid (6-10 LPA)                   329
  Senior (10-20 LPA)                  1201
         Undisclosed                 20496
        Total Result                 23201
         Undisclosed                 20496
```
