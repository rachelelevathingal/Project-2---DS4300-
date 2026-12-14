
# Step 5: Data Integration (Gold Layer)

## Join Logic

The three datasets were integrated using normalized country codes:

- WDI: country_code
- HDI: iso3
- REST Countries: alpha_3

Inner joins retain matching records across all three datasets. Education records are additionally joined by year.

A left join adds language information, and left anti joins identify unmatched country codes.

## Match Analysis

| Dataset | Unique Codes | Matched | Unmatched |
|---|---:|---:|---:|
| WDI | 265 | 195 | 70 |
| HDI | 206 | 195 | 11 |
| REST Countries | 250 | 195 | 55 |

195 distinct country codes matched across all three datasets.

Unmatched codes primarily result from regional aggregates, economic groups, territories, coverage gaps, and inconsistent country identifiers.

## Curated Gold Tables

### gold.education_investment

- 787 records across 173 countries.
- Analysis period: 2018–2022.
- Granularity: One row per country per year.
- Supports education investment analysis.
- 165 country-year records removed due to missing indicators.

Derived metrics:

- Education index = (mean years of schooling / 15 + expected years of schooling / 18) / 2
- Education shortfall = 1 - education index
- Estimated education spending per capita = GDP per capita * education expenditure percentage / 100

### gold.economic_growth

- 186 countries.
- GDP growth period: 2015–2024.
- HDI comparison: 2014–2024.
- Granularity: One row per country per analysis period.
- Supports business expansion analysis.
- 178 countries experienced HDI improvement.

Derived metrics include average annual GDP growth, HDI change, and life expectancy change.

## Validation

| Check | Education | Economic Growth |
|---|---:|---:|
| Total Records | 787 | 186 |
| Unique Keys | 787 | 186 |
| Duplicate Keys | 0 | 0 |
| Null Keys | 0 | 0 |

Both tables passed validation.

## Run Commands

    docker exec spark-iceberg spark-submit --driver-memory 2g /home/iceberg/integration/run_integration.py

    docker exec spark-iceberg spark-submit --driver-memory 2g /home/iceberg/validation/validate_gold.py

## Limitations

Missing data and unmatched country codes reduce coverage. GDP growth uses arithmetic averages rather than compounded growth. Population and language information represent source snapshots.
