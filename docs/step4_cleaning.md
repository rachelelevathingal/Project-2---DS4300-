# Step 4: Data Cleaning (Silver Layer)

## Reading Raw Files

Spark reads the newest Bronze folder for each dataset from S3 through Floci.

- raw/wdi/<date>/wdi.csv
- raw/hdi/<date>/hdi.csv
- raw/countries/<date>/countries.jsonl

Manifest files are skipped.

## Data Types

CSV files are read with every column as a string, then cast explicitly. No schema inference is used.

| Attribute | Type |
|---|---|
| Country codes, names, regions, indicator codes | string |
| year | int |
| Indicator values | double |
| population | bigint |
| area, coordinates, Gini | double |
| landlocked, sovereign, UN member, membership flags | boolean |

Empty strings are converted to null.

## Restructuring

- WDI: 66 year columns (1960–2025) reshaped from wide to long, one row per country, indicator, and year.
- HDI: 1,180 metric-year columns (for example `hdi_2024`) reshaped to one row per country, metric, and year.
- REST Countries: nested objects flattened into columns (for example `area.kilometers` → `area_km2`, `memberships.eu` → `member_eu`).
- REST Countries arrays exploded into 7 child tables keyed by `alpha_3`: borders, languages, currencies, capitals, continents, timezones, and Gini.

## Join Key Normalization

| Key | Dataset | Fixes |
|---|---|---|
| country_code | WDI | Trimmed, inner spaces removed, upper-cased |
| iso3 | HDI | Trimmed, inner spaces removed, upper-cased |
| alpha_3 | REST Countries | Trimmed, inner spaces removed, upper-cased |
| ccn3 | REST Countries | Leading zeros restored to 3 digits (4 → 004) |
| Country names | All | Accent-free, lower-case `name_normalized` column (Côte d'Ivoire → cote d'ivoire) |

Joins use country codes, not names.

## Duplicates

Each table is checked for exact duplicate rows and for repeated keys.

| Check | Action | Count |
|---|---|---:|
| Exact duplicate rows | Removed | 0 |
| Repeated keys | Removed | 0 |
| REST records without an alpha-3 code | Removed | 4 |
| Empty WDI cells | Removed | 17,245,824 |
| Empty HDI cells | Removed | 28,638 |
| HDI regional aggregates | Flagged (`is_aggregate`) | 11 |
| Non-sovereign territories | Flagged (`is_sovereign`) | 53 |

Aggregates and territories were flagged rather than removed so Step 5 could report why they fail to join. All counts are saved in the `silver.cleaning_log` table.

## Clean Iceberg Tables

Database: silver

| Table | Records |
|---|---:|
| wdi_indicators | 9,053,064 |
| hdi_indicators | 214,442 |
| hdi_country | 206 |
| countries | 250 |
| country_gini | 735 |
| country_borders | 648 |
| country_languages | 417 |
| country_timezones | 340 |
| country_currencies | 271 |
| country_continents | 253 |
| country_capitals | 250 |
| cleaning_log | 63 per run |

## Run Commands

    docker exec spark-iceberg spark-submit --driver-memory 4g /home/iceberg/transform/run_transform.py

Step 4 also runs automatically as part of `docker compose up`.

## Implementation Notes

- Tables are created on the first run and overwritten on later runs, so reruns do not duplicate data.
- Spark shuffle settings were adjusted after a crash while deduplicating WDI (`spark.sql.adaptive.fetchShuffleBlocksInBatch = false`).
- WDI country and series metadata tables were not built because only the main indicator file is extracted in Step 3.

## Limitations

The HDI name for Côte d'Ivoire is stored as `Cï¿½te d'Ivoire` from the source table onward, and the encoding check did not catch it. Results are unaffected because joins use `iso3` and Gold tables use REST Countries names.