
# Step 7: Serving with Athena

## Glue Data Catalog

The Gold Iceberg tables are registered through the Spark integration pipeline.

Database: gold

| Table | Records |
|---|---:|
| education_investment | 787 |
| economic_growth | 186 |

Athena accesses the tables through Floci and the Glue Data Catalog.

Query results are stored in `s3://athena-results/`.

## Saved Queries

| Query | Purpose |
|---|---|
| education_investment_priorities | Identify countries with the greatest educational shortfalls. |
| regional_growth_leaders | Identify top-quartile GDP growth countries with improving HDI. |
| workforce_and_market_comparison | Compare potential markets using workforce and development indicators. |

All three SQL files are located in the `queries/` directory.

## Key Findings

### Education Investment

- 17 of the top 20 countries are located in Africa.
- Mali, Niger, and Chad have the greatest educational shortfalls.
- Central African Republic has estimated education spending of $8.82 per capita.

### Business Expansion

- Vietnam: 6.14% GDP growth and 75.50% labor participation.
- China: 5.79% GDP growth and 0.809 HDI.
- Georgia: 5.62% GDP growth and 0.850 HDI.

These countries are selected candidates for further investigation rather than a definitive ranking.

## Query Registration

Run the following after creating the Gold tables:

    bash queries/register_queries.sh

The script registers missing queries and skips existing ones to prevent duplicates.

All three queries executed successfully, and registration rerun testing passed.

## Implementation Notes

Trailing SQL semicolons were removed to resolve a Floci query parsing error.

## Limitations

The analysis does not directly measure investment returns or workforce educational attainment. Countries are not formally classified as emerging markets.
