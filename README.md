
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
- REST Countries: REST Countries API

Shared data folder: [GOOGLE DRIVE](https://drive.google.com/drive/folders/1mlsyCVddXFuqvsOaAN6g1rrFV84TwbE0?usp=drive_link)

### REST Countries API 
- [REST Countries Website] (https://restcountries.com/)
- [API Documentation] (https://restcountries.com/docs/countries)

An API key is required to retrieve the country data. Users must obtain their own API key and configure it locally. 
API credentials are not included in the repository. 


### Data File Locations


- data/wdi/WDI_CSV/WDICSV.csv
- data/hdi/HDR26_Composite_indices_complete_time_series.csv
- data/countries/


## Pipeline Architecture

Source Systems (PostgreSQL and MongoDB)
    -> Bronze (S3 raw data)
    -> Silver (Spark cleaning and Iceberg tables)
    -> Gold (Integrated Iceberg tables)
    -> Glue Data Catalog and Athena

## Running the Project

### Prerequisites

- Docker Desktop
- Docker Compose
- Python
- Required source datasets
- Required API credentials and environment variables

### Start the Docker Environment

From the project directory, run:

    docker compose up -d

Verify the containers:

    docker compose ps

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
| Step 4 | [Cleaning Layer](docs/step4_cleaning.md) |
| Step 5 | [Gold Layer](docs/gold_layer.md) |
| Step 6 | [Validation] (docs/step6_validation.md) |
| Step 7 | [Athena Queries](docs/athena_queries.md) |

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
