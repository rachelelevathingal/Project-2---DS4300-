
# Step 5: Data Integration (Gold Layer)

## Overview

The Gold layer integrates the cleaned Silver datasets
into curated Iceberg tables that support the project's
two business questions.

Apache Spark and PySpark were used to perform joins,
filtering, aggregations, and analytical calculations.

## Business Questions

1. Which countries should NGOs and impact investors
   prioritize for education investment based on
   educational needs, government spending, and economic
   resources?

2. Which countries offer promising opportunities for
   international business expansion based on economic
   growth, improving human development, and workforce
   characteristics?

## Join Keys

| Dataset | Original Join Key |
|---|---|
| WDI | country_code |
| HDI | iso3 |
| REST Countries | alpha_3 |

The datasets were integrated using normalized
three-letter country codes.

Education indicator records were additionally joined
using the observation year.

## Join Types

### Inner Join

Inner joins were used to retain records with matching
country codes across WDI, HDI, and REST Countries.

This ensured that the curated datasets contained
information from all three sources.

### Left Join

A left join was used to add language information to the
economic growth table without removing countries that
lacked language records.

Language values were aggregated before joining to avoid
creating multiple records for the same country.

### Left Anti Join

Left anti joins were used to identify country codes
that were excluded from the three-way match.

## Country Code Match Analysis

| Dataset | Unique Codes | Matched | Unmatched |
|---|---:|---:|---:|
| WDI | 265 | 195 | 70 |
| HDI | 206 | 195 | 11 |
| REST Countries | 250 | 195 | 55 |

A total of 195 distinct country codes matched across
all three datasets.

These counts represent distinct country identifiers
rather than individual indicator observations.

## Unmatched Country Codes

Likely reasons for unmatched records include:

- WDI contains regional and economic aggregates.
- HDI contains regional and development aggregates.
- REST Countries includes territories with limited
  economic and development indicator coverage.
- Country identifiers are inconsistent across some
  sources.

For example, Kosovo is represented using XKX in WDI,
while an unmatched UNK code appears in REST Countries.
No additional country-code mapping was introduced.

## Gold Table 1: Education Investment

Table: glue.gold.education_investment

### Purpose

Identify countries with substantial educational needs
and compare their available economic resources and
estimated government education spending.

### Selected Indicators

WDI:

- GDP per capita.
- Government expenditure on education as a percentage
  of GDP.

HDI:

- Mean years of schooling.
- Expected years of schooling.

REST Countries:

- Country name.
- Region and subregion.
- Population.
- Landlocked status.

### Analysis Period

2018–2022.

This period was selected because government education
expenditure coverage declines considerably after 2022.

### Derived Metrics

Education Index:

education_index = ((mean_years_schooling / 15)
                 + (expected_years_schooling / 18)) / 2

Education Shortfall:

education_shortfall = 1 - education_index

Estimated Education Spending per Capita:

education_spending_per_capita_est =
GDP per capita * education_expenditure_pct / 100

The education index is calculated from schooling
indicators. Educational shortfall measures the gap
relative to the selected schooling benchmarks.

Estimated spending per capita represents an approximate
annual expenditure per person, rather than directly
observed individual education spending.

### Record Counts

| Metric | Count |
|---|---:|
| Records before filtering | 952 |
| Records removed due to missing values | 165 |
| Final records | 787 |
| Unique countries | 173 |

Granularity: One row per country per year.

Logical primary key: country_code, year.

## Gold Table 2: Economic Growth

Table: glue.gold.economic_growth

### Purpose

Identify countries with strong economic growth and
improving human development for further business
expansion analysis.

### Selected Indicators

WDI:

- Annual GDP growth.
- Foreign direct investment as a percentage of GDP.
- Labor force participation.

HDI:

- Human Development Index.
- Life expectancy.

REST Countries:

- Country name.
- Region and subregion.
- Population.
- Languages.
- Landlocked status.

### Analysis Period

- Annual economic indicators: 2015–2024.
- HDI and life expectancy changes: 2014–2024.

Countries were required to have ten years of GDP growth
observations and valid HDI endpoint values.

### Derived Metrics

Average Annual GDP Growth:

avg_gdp_growth = arithmetic mean of annual GDP growth
rates from 2015 through 2024.

HDI Change:

hdi_change = hdi_2024 - hdi_2014

Life Expectancy Change:

life_expectancy_change = le_2024 - le_2014

HDI Improved:

hdi_improved = hdi_change > 0

### Record Counts

| Metric | Count |
|---|---:|
| Countries before filtering | 192 |
| Countries removed | 6 |
| Final countries | 186 |
| Countries with improved HDI | 178 |
| Countries without improved HDI | 8 |

Granularity: One row per country per analysis period.

Logical primary key: country_code, start_year, end_year.

## Integration Scripts

- integration/join_analysis.py
- integration/education_investment.py
- integration/economic_growth.py
- integration/run_integration.py

## Running the Integration Pipeline

After the Silver tables have been created, run:

```bash
docker exec spark-iceberg spark-submit --driver-memory 2g /home/iceberg/integration/run_integration.py
```

The integration script runs the join analysis and creates
both Gold Iceberg tables.

Rerun testing confirmed that the record counts remained
consistent.

## Gold Table Validation

| Check | Education Investment | Economic Growth |
|---|---:|---:|
| Total records | 787 | 186 |
| Unique keys | 787 | 186 |
| Duplicate keys | 0 | 0 |
| Null keys | 0 | 0 |
| Status | PASSED | PASSED |

Validation script:

```bash
docker exec spark-iceberg spark-submit --driver-memory 2g /home/iceberg/validation/validate_gold.py
```

Both Gold tables passed the implemented key integrity
checks.

## Limitations

- Missing indicators reduce country coverage.
- Exact country-code matching excludes some records.
- GDP growth uses arithmetic averages rather than
  compounded growth.
- FDI and labor participation averages use available
  observations.
- Population and language information represent source
  snapshots rather than historical annual observations.
- The education analysis identifies investment needs
  rather than causal returns on investment.
- HDI and life expectancy are indirect workforce
  indicators.

## Conclusion

Two curated Iceberg tables were successfully created
and registered in the Gold namespace. Both tables
passed validation and support subsequent Athena queries.
