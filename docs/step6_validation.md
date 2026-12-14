# Step 6: Validation

## Row Counts: Source to Clean

| Dataset | Source | Bronze | Silver | Difference |
|---|---:|---:|---:|---|
| WDI | 398,468 | 398,468 | 9,053,064 | Reshaped wide to long; 17,245,824 empty cells removed |
| HDI | 206 | 206 | 206 countries / 214,442 values | Reshaped wide to long; 28,638 empty cells removed |
| REST Countries | 254 | 254 | 250 | 4 records without an alpha-3 code removed |

Bronze counts matched the source system for all three datasets.

## Row Counts: Clean to Curated

| Table | Built From | Joined | Records | Difference |
|---|---|---:|---:|---|
| education_investment | WDI + HDI + countries | 952 | 787 | 165 country-years removed for missing education indicators |
| economic_growth | WDI + HDI + countries + languages | 192 | 186 | 6 countries removed for incomplete GDP growth or HDI data |

The maximum possible is 975 country-years (195 matched countries × 5 years) for `education_investment` and 195 countries for `economic_growth`.

## Join Key Checks

| Check | Education | Economic Growth |
|---|---:|---:|
| Key | country_code, year | country_code |
| Total Records | 787 | 186 |
| Unique Keys | 787 | 186 |
| Duplicate Keys | 0 | 0 |
| Null Keys | 0 | 0 |

Both tables passed validation.

## Record Traces

| Layer | CIV (Côte d'Ivoire) | ETH (Ethiopia) | TWN (Taiwan) |
|---|---|---|---|
| Source | GDP per capita 2022 = 2333.37; HDI 0.506 → 0.587 | GDP growth 2018 = 6.82%; HDI 0.443 → 0.529; landlocked | MongoDB only; no WDI or HDI rows |
| Bronze | Same values in wdi.csv, hdi.csv, countries.jsonl | Same values | countries.jsonl only |
| Silver | wdi_indicators: CIV, 2022, 2333.37 | hdi_indicators: 0.443 (2014), 0.529 (2024) | countries only |
| Gold | education_investment 2022 shortfall 0.559; economic_growth growth 6.01%, HDI +0.081 | economic_growth HDI +0.086; 5 education_investment rows | Excluded by inner join |

Values are unchanged from source to Gold. Only the shape changes. Côte d'Ivoire joins even though its names differ across sources, because joins use country codes. Taiwan is one of the 55 unmatched REST Countries codes.

Full output is in `docs/trace_output.txt`.

## Full Pipeline Run

`docker compose up -d --build` starts PostgreSQL, MongoDB, Floci, and Spark. The `pipeline` service then runs `run_pipeline.sh`:

| Step | Scripts |
|---|---|
| 2 | download_data.py, load_hdi.py, load_wdi.py, load_countries.py |
| 3 | run_extraction.py, validate_bronze.py, check_duplicates.py |
| 4 | run_transform.py |
| 5 | run_integration.py |
| 6 | validate_gold.py |

The pipeline exited with code 0. Two complete runs produced identical counts at every layer. The full log is in `docs/pipeline_run_log.txt`.

## Run Commands

    docker compose up -d --build
    docker compose logs -f pipeline

    docker compose run --rm pipeline spark-submit /home/iceberg/project/validation/trace_records.py

## Implementation Notes

- Health checks make the pipeline wait for PostgreSQL, MongoDB, and Floci.
- Database and S3 hosts are read from environment variables so scripts run inside Docker.
- HDI and REST Countries files are committed to the repository; WDI is downloaded automatically because it is too large for GitHub.
- The record trace and Athena query registration are run by hand after the pipeline.

## Limitations

The first build takes about 5 minutes and the pipeline about 20 minutes. WDI is downloaded at run time, so its counts may change if the World Bank updates the file.