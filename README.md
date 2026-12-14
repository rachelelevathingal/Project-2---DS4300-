# DS4300 Project 2: Developmental Economics

## Project Overview

This project implements an ELT data pipeline using
World Development Indicators (WDI), Human Development
Index (HDI), and REST Countries data.

The pipeline extracts, cleans, integrates, and analyzes
international development data to support education
investment and international business expansion decisions.

## Business Questions

1. Which countries should NGOs and impact investors
   prioritize for education investment based on
   educational needs, government spending, and
   economic resources?

2. Which countries offer promising international
   business expansion opportunities based on economic
   growth, human development, and workforce
   characteristics?

## Technologies Used

- Python
- PostgreSQL
- MongoDB
- Apache Spark and PySpark
- Apache Iceberg
- Amazon S3
- AWS Glue Data Catalog
- Amazon Athena
- Docker and Docker Compose
- Floci

## Datasets

| Dataset | Source | Baseline Records |
|---|---|---:|
| World Development Indicators | World Bank | 398,468 |
| Human Development Index | UNDP | 206 |
| REST Countries | REST Countries API | 254 |

### Dataset Access

- WDI: https://databank.worldbank.org/source/world-development-indicators
- HDI: https://hdr.undp.org/data-center
- REST Countries: [Website](https://restcountries.com/) and [API Documentation](https://restcountries.com/docs/countries)

Shared data folder: [GOOGLE DRIVE](https://drive.google.com/drive/folders/1mlsyCVddXFuqvsOaAN6g1rrFV84TwbE0?usp=drive_link)

### Data Files

No API key is needed to run the pipeline.

| File | Size | How to get it | Path |
|---|---|---|---|
| HDR26 composite indices CSV | ~2 MB | Committed to the repository | data/hdi/HDR26_Composite_indices_complete_time_series.csv |
| REST Countries pages 1–3 | ~2 MB | Committed to the repository (API snapshot; re-downloading requires an API key) | data/countries/countries_page1.json, countries_page2.json, countries_page3.json |
| WDICSV.csv | ~250 MB | Downloaded automatically on the first run (too large for GitHub) | data/wdi/WDI_CSV/WDICSV.csv |

If the automatic WDI download fails, download `WDICSV.csv` from the shared data folder
and place it at `data/wdi/WDI_CSV/WDICSV.csv`.

The World Bank updates WDI periodically, so WDI counts may differ slightly from those reported here.

## Pipeline Architecture

Source Systems (PostgreSQL and MongoDB)
    -> Bronze (S3 raw data)
    -> Silver (Spark cleaning and Iceberg tables)
    -> Gold (Integrated Iceberg tables)
    -> Glue Data Catalog and Athena

## Running the Project

### Prerequisites

- Docker Desktop with at least 6–8 GB of memory (Settings → Resources)

No API keys, environment variables, or local Python packages are required.

### Run the Pipeline

From the project directory, run:

    docker compose up -d --build

`docker compose up` runs the entire pipeline (Steps 2–6) automatically:
it loads PostgreSQL and MongoDB, extracts to S3, builds the Silver and Gold
Iceberg tables, and validates them.

Watch progress:

    docker compose logs -f pipeline

The first build takes about 5 minutes and the pipeline about 20 minutes.
The run ends with `===== PIPELINE COMPLETE =====`.

Verify the containers:

    docker compose ps -a

The `ds4300-pipeline` container should show `Exited (0)`.

### Trace Records (Step 6)

After the pipeline finishes, trace three records from the source systems to the Gold tables:

    docker compose run --rm pipeline spark-submit /home/iceberg/project/validation/trace_records.py

### Register Athena Queries

After the Gold tables have been created, run:

    bash queries/register_queries.sh

This registers all three saved Athena queries and
prevents duplicate registrations when rerun.

## Gold Tables

| Table | Records | Purpose |
|---|---:|---|
| gold.education_investment | 787 | Education investment priorities |
| gold.economic_growth | 186 | Business expansion opportunities |


## Athena Saved Queries

1. education_investment_priorities
2. regional_growth_leaders
3. workforce_and_market_comparison

All three analytical SQL queries were successfully
executed in Athena.

## Key Findings

### Education Investment

Seventeen of the twenty countries with the greatest
educational shortfalls are located in Africa.

Mali, Niger, and Chad have the highest educational
shortfalls among the eligible countries.

### Business Expansion

Vietnam, China, and Georgia are selected candidates
for further business expansion analysis based on
economic growth, human development, and workforce
indicators.

## Project Documentation

| Step | Documentation |
|---|---|
| Step 2 | [Source Systems](docs/source_systems.md) |
| Step 3 | [Bronze Layer](docs/bronze_layer.md) |
| Step 4 | [Data Cleaning](docs/step4_cleaning.md) |
| Step 5 | [Gold Layer](docs/gold_layer.md) |
| Step 6 | [Validation](docs/step6_validation.md) |
| Step 7 | [Athena Queries](docs/athena_queries.md) |

Supporting evidence: [pipeline run log](docs/pipeline_run_log.txt),
[record trace output](docs/trace_output.txt), [Athena results](docs/athena_results.txt).

## Limitations

- Missing data and inconsistent country codes reduce
  dataset coverage.
- Education investment priorities do not directly
  measure returns on investment.
- HDI and life expectancy are indirect workforce
  indicators.
- Countries are not formally classified as emerging
  markets.
- Population information represents a source snapshot.
- Site-selection costs and infrastructure are not
  considered.