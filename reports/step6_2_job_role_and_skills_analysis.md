# Step 6.2 - Job Role and Technical Skills Demand Analysis

## Dataset and method

- Input: `output/cleaned_indian_tech_jobs/cleaned_indian_tech_jobs.csv`
- Rows analyzed: 23,201; columns: 32.
- Column names are unique: yes.
- All counts below refer to listings in this cleaned CSV, not the entire Indian job market.
- Role, title, domain, and pair percentages use all listings as the denominator.
- A skill's frequency is the number of distinct job listings containing it; the same listing is counted at most once for a normalized skill.
- For skills by role, the percentage denominator is all listings in that role.
- Skill-pair counts are distinct co-occurring listings; co-occurrence does not mean one skill requires the other.

### Input integrity

- Expected 23,201 rows: PASS.
- Input SHA-256 unchanged during analysis: PASS.
- SHA-256: `ed32566a0bf7c3797e47f14cb87d5ac1e23c59b3a2475cf36c6a960e68cfb874`.

## `skills_required` format inspection

| Format check | Rows |
|---|---:|
| Null values | 0 |
| Empty/whitespace-only values | 0 |
| `Not Available` values | 547 |
| Values containing a comma | 22,599 |
| Values containing a semicolon | 4 |
| Values containing a pipe | 0 |
| Values containing a line break | 0 |

Sample raw list values inspected before tokenization:

- job_id `1`: `Computer science, Data analysis, data science, Supply chain operations, data visualization, Customer engagement, cisco, Analytics`
- job_id `2`: `Basic, Data management, Business analytics, Analytical, Machine learning, Programming, Data processing, data visualization`
- job_id `8`: `Supply chain, data science, Aerospace, Machine learning, Agile, Monitoring, Analytics, Python`
- job_id `9`: `Product management, Prototype, data science, Coding, Machine learning, Mathematics, Statistics, Analytics`
- job_id `10`: `python, data analysis, data domain, vertex, data processing, google, anomaly detection, machine learning`
- job_id `11`: `Supply chain, Computer science, Business process, Data analysis, Machine learning, Network security, Data structures, Troubleshooting`
- job_id `12`: `Supply chain, Supply chain management, ERP, Performance management, Project management, Process improvement, Business analytics, Healthcare`
- job_id `13`: `Automation, Relationship building, Data quality, Continuous improvement, Security operations, Forecasting, Operations, Auditing`
- job_id `14`: `Generative Ai, Artificial Intelligence, Python, SQL, Data Science, Data, Intelligence, Science`
- job_id `15`: `Cloud computing, Data analysis, Machine learning, Data processing, Telematics, Engineering Design, data visualization, Automotive`

- Commas consistently separate list entries. Four values contain the text `HTML;Javascript`; that semicolon-containing phrase was retained as one token rather than split, because it appears inside a comma-delimited entry.
- No pipe or line-break separators were observed. `Not Available`, empty, and null values were excluded from skill counts.

### Normalization and counting

- Split entries on commas only; trimmed each entry and collapsed repeated internal whitespace.
- Used lowercase keys to combine capitalization-only variants. The displayed name is the most frequently observed spelling; no synonyms were merged.
- Removed duplicate normalized skill names within a listing before counting.
- A listing containing multiple distinct skills contributes once to each skill's frequency, so skill percentages are not mutually exclusive and need not add to 100%.

## Part 1 - Job role demand

### Broad role categories

A broad role category groups listings into a small role family; a specific job title is the exact title text supplied by the listing. Percentages use all listings.

| Broad role category | Listings | Share | Distinct specific titles |
|---|---|---|---|
| Data Scientist | 6,455 | 27.82% | 2,982 |
| Data Analyst | 4,729 | 20.38% | 3,334 |
| Business Analyst | 4,505 | 19.42% | 2,987 |
| Machine Learning Engineer | 4,004 | 17.26% | 2,707 |
| Data Engineer | 1,922 | 8.28% | 1,249 |
| Python Developer | 1,586 | 6.84% | 924 |

### Top 20 specific job titles

| Specific job title | Listings | Share of all listings |
|---|---|---|
| Data Engineer | 847 | 3.65% |
| Business Analyst | 829 | 3.57% |
| Data Scientist | 516 | 2.22% |
| Data Analyst | 404 | 1.74% |
| Senior Data Engineer | 245 | 1.06% |
| Python Developer | 218 | 0.94% |
| Senior Data Scientist | 175 | 0.75% |
| Machine Learning Engineer | 162 | 0.70% |
| Azure Data Engineer | 159 | 0.69% |
| Senior Business Analyst | 131 | 0.56% |
| Senior Data Analyst | 80 | 0.34% |
| Artificial Intelligence Engineer | 78 | 0.34% |
| AI Engineer | 77 | 0.33% |
| Python Software Developer | 72 | 0.31% |
| Gcp Data Engineer | 65 | 0.28% |
| Analyst | 63 | 0.27% |
| Lead Data Scientist | 60 | 0.26% |
| Lead Data Engineer | 56 | 0.24% |
| AI/ML Engineer | 50 | 0.22% |
| Big Data Engineer | 50 | 0.22% |

## Part 2 - Overall technical skills demand

The table reports job listings containing each skill, not repeated token occurrences. Percentages use all listings as the denominator.

| Skill | Listings containing skill | Share of all listings |
|---|---|---|
| Python | 4,264 | 18.38% |
| Data analysis | 3,776 | 16.28% |
| Machine learning | 3,520 | 15.17% |
| SQL | 2,940 | 12.67% |
| Analytical | 2,427 | 10.46% |
| Business analysis | 2,396 | 10.33% |
| Artificial Intelligence | 2,137 | 9.21% |
| Automation | 1,995 | 8.60% |
| Computer science | 1,699 | 7.32% |
| Data | 1,654 | 7.13% |
| Analytics | 1,636 | 7.05% |
| Project management | 1,573 | 6.78% |
| Agile | 1,401 | 6.04% |
| Business Analyst | 1,251 | 5.39% |
| Data Engineering | 1,118 | 4.82% |
| power bi | 1,094 | 4.72% |
| GCP | 1,061 | 4.57% |
| Data modeling | 1,057 | 4.56% |
| Data quality | 1,041 | 4.49% |
| Coding | 999 | 4.31% |

## Part 3 - Skills by broad role category

Each percentage is the share of listings in that role containing the skill. Top-ten skill percentages within one role may overlap because listings can contain multiple skills.

### Data Scientist

| Skill | Listings in role | Share of role listings |
|---|---|---|
| 1. Python | 1,806 | 27.98% |
| 2. Machine learning | 1,528 | 23.67% |
| 3. SQL | 1,312 | 20.33% |
| 4. Data | 959 | 14.86% |
| 5. Data analysis | 932 | 14.44% |
| 6. Data Engineering | 773 | 11.98% |
| 7. Analytical | 765 | 11.85% |
| 8. Analytics | 720 | 11.15% |
| 9. data science | 638 | 9.88% |
| 10. Computer science | 633 | 9.81% |

### Data Analyst

| Skill | Listings in role | Share of role listings |
|---|---|---|
| 1. Data analysis | 2,546 | 53.84% |
| 2. Analytical | 675 | 14.27% |
| 3. power bi | 474 | 10.02% |
| 4. SQL | 473 | 10.00% |
| 5. Business analysis | 471 | 9.96% |
| 6. Project management | 431 | 9.11% |
| 7. Python | 429 | 9.07% |
| 8. Data management | 366 | 7.74% |
| 9. data analytics | 342 | 7.23% |
| 10. Analytics | 340 | 7.19% |

### Business Analyst

| Skill | Listings in role | Share of role listings |
|---|---|---|
| 1. Business analysis | 1,681 | 37.31% |
| 2. Business Analyst | 925 | 20.53% |
| 3. Project management | 720 | 15.98% |
| 4. Analytical | 555 | 12.32% |
| 5. Agile | 468 | 10.39% |
| 6. Automation | 381 | 8.46% |
| 7. SQL | 263 | 5.84% |
| 8. Consulting | 246 | 5.46% |
| 9. Management | 225 | 4.99% |
| 10. Analytics | 223 | 4.95% |

### Machine Learning Engineer

| Skill | Listings in role | Share of role listings |
|---|---|---|
| 1. Machine learning | 1,602 | 40.01% |
| 2. Artificial Intelligence | 1,357 | 33.89% |
| 3. Python | 956 | 23.88% |
| 4. Computer science | 428 | 10.69% |
| 5. Automation | 427 | 10.66% |
| 6. Natural Language Processing | 355 | 8.87% |
| 7. SQL | 290 | 7.24% |
| 8. Coding | 262 | 6.54% |
| 9. Generative Ai | 245 | 6.12% |
| 10. deep learning | 242 | 6.04% |

### Data Engineer

| Skill | Listings in role | Share of role listings |
|---|---|---|
| 1. SQL | 398 | 20.71% |
| 2. Python | 334 | 17.38% |
| 3. Data | 305 | 15.87% |
| 4. Data Engineering | 249 | 12.96% |
| 5. Automation | 198 | 10.30% |
| 6. Data modeling | 198 | 10.30% |
| 7. Pyspark | 195 | 10.15% |
| 8. Data quality | 167 | 8.69% |
| 9. Analytics | 154 | 8.01% |
| 10. Analytical | 152 | 7.91% |

### Python Developer

| Skill | Listings in role | Share of role listings |
|---|---|---|
| 1. Python | 623 | 39.28% |
| 2. Development | 395 | 24.91% |
| 3. Javascript | 300 | 18.92% |
| 4. Django | 250 | 15.76% |
| 5. SQL | 204 | 12.86% |
| 6. Backend | 200 | 12.61% |
| 7. Python Development | 179 | 11.29% |
| 8. css | 160 | 10.09% |
| 9. Coding | 154 | 9.71% |
| 10. Front end | 150 | 9.46% |

### Skills appearing across multiple roles

Role coverage is the number of distinct broad categories in which a skill appears at least once.

| Skill | Role coverage | Listings | Share of all listings |
|---|---|---|---|
| Python | 6 of 6 | 4,264 | 18.38% |
| Data analysis | 6 of 6 | 3,776 | 16.28% |
| Machine learning | 6 of 6 | 3,520 | 15.17% |
| SQL | 6 of 6 | 2,940 | 12.67% |
| Analytical | 6 of 6 | 2,427 | 10.46% |
| Business analysis | 6 of 6 | 2,396 | 10.33% |
| Artificial Intelligence | 6 of 6 | 2,137 | 9.21% |
| Automation | 6 of 6 | 1,995 | 8.60% |
| Computer science | 6 of 6 | 1,699 | 7.32% |
| Data | 6 of 6 | 1,654 | 7.13% |
| Analytics | 6 of 6 | 1,636 | 7.05% |
| Project management | 6 of 6 | 1,573 | 6.78% |
| Agile | 6 of 6 | 1,401 | 6.04% |
| Business Analyst | 6 of 6 | 1,251 | 5.39% |
| Data Engineering | 6 of 6 | 1,118 | 4.82% |
| power bi | 6 of 6 | 1,094 | 4.72% |
| GCP | 6 of 6 | 1,061 | 4.57% |
| Data modeling | 6 of 6 | 1,057 | 4.56% |
| Data quality | 6 of 6 | 1,041 | 4.49% |
| Coding | 6 of 6 | 999 | 4.31% |

- Skills represented in all six role categories: 518.

### Role-associated skills

These are the five highest relative-frequency skills per role among skills appearing in at least 20 listings in that role. Lift is role share divided by overall listing share; values above 1 mean the skill is more common in that role than across the full dataset. This is descriptive association, not proof of exclusivity or causation.

#### Data Scientist

| Skill | Listings in role | Share in role | Overall share | Lift |
|---|---|---|---|---|
| Data Scientist | 154 | 2.39% | 0.69% | 3.44 |
| predictive | 60 | 0.93% | 0.29% | 3.17 |
| Azure Data Warehouse | 21 | 0.33% | 0.11% | 2.90 |
| Factory | 58 | 0.90% | 0.31% | 2.86 |
| cloudera | 47 | 0.73% | 0.26% | 2.77 |

#### Data Analyst

| Skill | Listings in role | Share in role | Overall share | Lift |
|---|---|---|---|---|
| MIS Operations | 42 | 0.89% | 0.18% | 4.91 |
| MIS Executive | 20 | 0.42% | 0.09% | 4.91 |
| sumif | 24 | 0.51% | 0.11% | 4.71 |
| conditional formatting | 36 | 0.76% | 0.17% | 4.53 |
| pivot table | 82 | 1.73% | 0.41% | 4.23 |

#### Business Analyst

| Skill | Listings in role | Share in role | Overall share | Lift |
|---|---|---|---|---|
| Lending | 23 | 0.51% | 0.12% | 4.39 |
| risk consulting | 28 | 0.62% | 0.14% | 4.37 |
| Apex | 29 | 0.64% | 0.15% | 4.27 |
| Business Consulting | 67 | 1.49% | 0.35% | 4.26 |
| Senior Business Analyst | 73 | 1.62% | 0.38% | 4.22 |

#### Machine Learning Engineer

| Skill | Listings in role | Share in role | Overall share | Lift |
|---|---|---|---|---|
| Azure Networking | 20 | 0.50% | 0.09% | 5.79 |
| EDC | 35 | 0.87% | 0.16% | 5.34 |
| Transcription | 41 | 1.02% | 0.22% | 4.75 |
| Shaping | 54 | 1.35% | 0.30% | 4.53 |
| Azure Ai | 21 | 0.52% | 0.12% | 4.35 |

#### Data Engineer

| Skill | Listings in role | Share in role | Overall share | Lift |
|---|---|---|---|---|
| Data Integration | 33 | 1.72% | 0.23% | 7.38 |
| Glue | 30 | 1.56% | 0.40% | 3.89 |
| Informatica | 70 | 3.64% | 1.02% | 3.58 |
| Big Data | 118 | 6.14% | 1.78% | 3.46 |
| data architecture | 31 | 1.61% | 0.48% | 3.37 |

#### Python Developer

| Skill | Listings in role | Share in role | Overall share | Lift |
|---|---|---|---|---|
| Flask | 70 | 4.41% | 0.37% | 12.05 |
| python developer | 43 | 2.71% | 0.23% | 11.65 |
| Python Development | 179 | 11.29% | 0.97% | 11.64 |
| Stack | 53 | 3.34% | 0.30% | 11.08 |
| Django | 250 | 15.76% | 1.45% | 10.85 |

## Part 4 - Common skill combinations

Pairs are unordered and counted once per listing. The percentage is the share of all listings containing both skills.

| Co-occurring pair | Listings with both | Share of all listings |
|---|---|---|
| Machine learning + Python | 1,192 | 5.14% |
| Python + SQL | 1,140 | 4.91% |
| Artificial Intelligence + Machine learning | 965 | 4.16% |
| Analytical + Data analysis | 778 | 3.35% |
| Artificial Intelligence + Python | 732 | 3.16% |
| Machine learning + Natural Language Processing | 635 | 2.74% |
| Business analysis + Project management | 619 | 2.67% |
| Data + Python | 609 | 2.62% |
| data science + Machine learning | 601 | 2.59% |
| Computer science + Machine learning | 584 | 2.52% |
| Data analysis + Python | 556 | 2.40% |
| Data Engineering + Python | 541 | 2.33% |
| Natural Language Processing + Python | 524 | 2.26% |
| Pyspark + Python | 505 | 2.18% |
| Data + SQL | 487 | 2.10% |
| Data analysis + Machine learning | 483 | 2.08% |
| Business analysis + Data analysis | 462 | 1.99% |
| AWS + Python | 458 | 1.97% |
| Data analysis + Project management | 447 | 1.93% |
| Business analysis + Business Analyst | 436 | 1.88% |

## Part 5 - Skill-domain distribution

Domain percentages use all listings and sum to approximately 100% when every listing has one domain.

| Skill domain | Listings | Share of all listings |
|---|---|---|
| Business Intelligence | 11,124 | 47.95% |
| AI/ML/DL | 6,591 | 28.41% |
| Cloud & DevOps | 2,344 | 10.10% |
| Data Engineering | 1,595 | 6.87% |
| Data Science | 1,547 | 6.67% |

## Findings and practical interpretation

### Role concentration and title diversity

- **What we found:** `Data Scientist` is the largest broad role category; `Data Engineer` is the most frequent individual title.
- **What the numbers tell us:** The leading role has 6,455 listings (27.82%); the top three role categories account for 67.62%. The top 20 titles account for 18.69% of listings across 13,128 distinct titles.
- **Why it matters:** Broad categories show which role families have more listings, while the much more varied title field shows why searching only one exact title can miss relevant jobs.
- **Key takeaway:** Use role categories to compare career tracks and multiple specific titles when searching.

### Overall skill demand

- **What we found:** `Python` is the most frequently listed normalized skill.
- **What the numbers tell us:** It appears in 4,264 listings (18.38%); 10,633 distinct normalized skill names were identified.
- **Why it matters:** Listing-level frequencies show which skills recur in this sample without inflating counts when a listing repeats a skill.
- **Key takeaway:** Use the top skills as a short list for further learning research, not as a guarantee that every employer expects them.

### Skill combinations

- **What we found:** The most frequent co-occurring pair is `Machine learning + Python`.
- **What the numbers tell us:** Both skills appear together in 1,192 listings (5.14% of all listings).
- **Why it matters:** Co-occurrence can point to combinations worth investigating in training or job descriptions, but does not show that one skill requires the other.
- **Key takeaway:** Treat pairs as observed bundles in this dataset, not as prerequisite rules.

### Skill domains

- **What we found:** `Business Intelligence` is the largest domain.
- **What the numbers tell us:** It contains 11,124 listings (47.95%).
- **Why it matters:** Domain totals describe how this dataset labels its job mix; they do not measure skill depth or all market demand.
- **Key takeaway:** Compare domain shares with the role-specific skill tables before choosing a specialization.

### Role-associated and cross-role skills

- **What we found:** 518 skills occur in all six broad categories; additional skills have higher relative frequency in particular categories.
- **What the numbers tell us:** The cross-role table reports how many broad categories contain each skill; the association table compares within-role shares with overall shares.
- **Why it matters:** Shared skills can support foundational learning, while role-associated skills can help tailor preparation.
- **Key takeaway:** Build a broad base, then prioritize skills relevant to the intended role; validate specific requirements against current listings.

## Practical takeaways

- **IT students:** Use role-specific skill tables to compare learning paths; start with recurring foundations and then add skills tied to a target role.
- **Fresh graduates:** Compare entry-level role titles and their skill mixes, but do not assume top listing frequency means a skill is required in every job.
- **Job seekers:** Search using broad categories plus title variants, and prioritize skills that recur in the target category.
- **Employers:** Use these tables as a snapshot of skills co-listed in this dataset; validate them with current hiring needs before changing requirements.

## Data limitations and validation

- This is one cleaned scraped dataset, not a census of all Indian IT jobs; counts and shares are sample descriptions, not national market estimates.
- Skills are free-text entries. Only whitespace and capitalization-only differences were normalized; synonyms and related terms were not merged.
- `Not Available`, empty, and null skill-list entries are excluded. The `HTML;Javascript` text was preserved as one skill token.
- Raw comma-delimited skill-token count differs from `skills_count` in 0 listings. 31 listings contain repeated skill token(s); repeated tokens, including capitalization-only variants, are counted once per listing for skill-frequency analysis. This explains the 31 differences between distinct parsed skills and `skills_count`; source values were not changed.
- Skill percentages overlap because each listing may contain several skills. Pair percentages are also overlapping listing shares.
- Skill association and co-occurrence are descriptive and do not establish causal relationships or required prerequisites.

## Visualizations

| Chart | Description |
|---|---|
| `top_15_job_titles.png` | Listing share for the 15 most frequent specific titles. |
| `top_20_technical_skills.png` | Share of listings containing each of the top 20 skills. |
| `top_skills_by_role_category.png` | Six panels showing the top 10 skills within each broad role. |
| `skill_domain_distribution.png` | Listing share by skill domain. |
| `top_15_skill_combinations.png` | Listing share containing each of the 15 most frequent pairs. |

Charts are saved in `visualizations/step6_2/`.

## Validation

- Row count is 23,201 (expected 23,201): PASS.
- Column names are unique: PASS.
- Skill frequencies count distinct job listings after within-listing deduplication.
- Raw comma-token count vs `skills_count` mismatches: 0.
- Listings with repeated normalized skill tokens: 31; distinct-skill-count differences are explained by these repeats and are deduplicated only for frequency counts.
- Input CSV hash unchanged: PASS.
- Generated charts present: PASS.
- SparkSession stopped after the analysis.
- Step 6.3 has not been started.
