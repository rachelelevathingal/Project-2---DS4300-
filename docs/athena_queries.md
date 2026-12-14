
# Step 7: Serving with Athena

## Overview

Amazon Athena was used to execute analytical SQL queries
against the curated Gold Iceberg tables.

AWS services were emulated locally using Floci.

## Glue Data Catalog

Database: gold

Registered tables:

| Table | Record Count |
|---|---:|
| gold.education_investment | 787 |
| gold.economic_growth | 186 |

The tables were registered through the Spark Gold
integration pipeline.

The Glue Data Catalog provides table metadata, allowing
Athena to locate and query the Iceberg datasets.

## Athena Configuration

Query results are stored in:

s3://athena-results/

An initial test query was executed:

```sql
SELECT COUNT(*)
FROM gold.education_investment
```

The query returned 787 records, matching the Gold
validation count.

## Saved Queries

Three named queries were created and successfully
executed in Athena.

### Query 1: Education Investment Priorities

File: queries/education_investment_priorities.sql

Purpose:

Identify countries with the greatest educational
shortfalls and compare their available financial
resources and education spending.

Countries must have at least three years of observations.

SQL excerpt:

```sql
HAVING COUNT(*) >= 3
ORDER BY avg_education_shortfall DESC,
         avg_spending_per_capita ASC
LIMIT 20
```

Results:

| Country | Education Shortfall | Estimated Spending per Capita |
|---|---:|---:|
| Mali | 0.750 | $33.57 |
| Niger | 0.707 | $21.42 |
| Chad | 0.706 | $22.12 |
| Burkina Faso | 0.683 | $43.64 |
| Central African Republic | 0.652 | $8.82 |

Seventeen of the top twenty countries are located
in Africa.

Mali, Niger, and Chad have the highest educational
shortfalls. The Central African Republic has the
lowest estimated education spending per capita among
the top twenty countries.

Recommendation:

NGOs and impact investors should consider further
investigation of countries in Africa, particularly
Western Africa, due to substantial educational needs
and limited financial resources.

### Query 2: Regional Growth Leaders

File: queries/regional_growth_leaders.sql

Purpose:

Identify countries in the top quartile of average
annual GDP growth within their geographic subregion
that also experienced HDI improvement.

SQL excerpt:

```sql
ROW_NUMBER() OVER (
    PARTITION BY subregion
    ORDER BY avg_gdp_growth DESC, country_code
)
```

The query ranks countries within each subregion before
filtering for HDI improvement.

The top quartile is calculated as 25 percent of the
eligible countries, rounded up to a whole country.

Selected results:

| Country | GDP Growth | HDI Improvement |
|---|---:|---:|
| Guyana | 22.25% | 0.104 |
| Ireland | 7.96% | 0.032 |
| Ethiopia | 7.58% | 0.086 |
| Bangladesh | 6.29% | 0.083 |
| Vietnam | 6.14% | 0.059 |

These countries are selected examples of regional
growth leaders rather than a complete ranking.

### Query 3: Workforce and Market Comparison

File: queries/workforce_and_market_comparison.sql

Purpose:

Compare regional growth leaders using additional
workforce, demographic, and economic indicators.

The query includes GDP growth, labor force participation,
life expectancy, HDI, foreign direct investment,
population, languages, and landlocked status.

SQL excerpt:

```sql
AND avg_labor_participation IS NOT NULL
AND le_2024 IS NOT NULL
ORDER BY hdi_2024 DESC, avg_gdp_growth DESC
```

Selected results:

| Country | GDP Growth | Labor Participation | Life Expectancy | HDI |
|---|---:|---:|---:|---:|
| Vietnam | 6.14% | 75.50% | 74.74 | 0.765 |
| China | 5.79% | 67.11% | 78.02 | 0.809 |
| Georgia | 5.62% | 64.14% | 74.66 | 0.850 |

Recommendation:

Vietnam, China, and Georgia are promising candidates
for further business expansion analysis.

Vietnam demonstrates strong growth and high labor force
participation. China combines a large population with
relatively strong development indicators. Georgia
demonstrates a balance of economic growth, human
development, and foreign investment.

These are selected screening candidates rather than
the results of a formal combined scoring system.

## Automated Query Registration

Script: queries/register_queries.sh

Run the following command after the Docker containers
are running and the Gold tables have been created:

```bash
bash queries/register_queries.sh
```

The script:

1. Checks whether the Athena results bucket exists.
2. Creates the bucket if required.
3. Checks for existing named queries.
4. Registers missing named queries.
5. Skips already registered queries to prevent duplicates.

The registration script was successfully tested.

A second execution confirmed that all three existing
queries were detected and skipped.

## Query Execution Process

Athena queries were executed using the AWS CLI:

- start-query-execution: Submit SQL for execution.
- get-query-execution: Check execution status.
- get-query-results: Retrieve query results.

## Implementation Challenge

Initial education query executions failed because the
Floci query engine could not parse a trailing semicolon
when wrapping the SQL internally.

Removing the trailing semicolon resolved the issue.

All three analytical SQL queries subsequently executed
successfully.

## Limitations

- Missing indicators and unmatched country codes reduce
  dataset coverage.
- Education investment needs do not directly measure
  returns on investment.
- HDI and life expectancy are indirect indicators of
  workforce education and health.
- Countries are not formally classified as emerging
  markets.
- Infrastructure, labor costs, and political risks are
  not considered.

## Conclusion

All three named Athena queries were successfully
registered and executed. The query registration script
also passed rerun testing.

The results support preliminary education investment
and international business expansion recommendations.
