
# Step 2: Source Systems

## Source Systems and Baseline Counts

| Dataset | Source System | Record Count |
|---|---|---:|
| WDI | PostgreSQL | 398,468 |
| HDI | PostgreSQL | 206 |
| REST Countries | MongoDB | 254 |
| Total | | 398,928 |

## Database Selection

- PostgreSQL was used for WDI and HDI because both datasets originated as structured CSV files.
- JSONB was used to preserve the original fields.
- MongoDB was selected for REST Countries because the API provides nested JSON documents.

## Implementation Notes

- Python scripts in `source_setup/` load the datasets.
- Latin-1 encoding was used for HDI to resolve decoding errors.
- Baseline counts were recorded for Bronze layer validation.
