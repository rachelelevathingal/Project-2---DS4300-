
# Step 2: Source Systems

## Overview

The project integrates three international development datasets:
World Development Indicators (WDI), REST Countries API, and
Human Development Index (HDI).

The datasets were loaded into PostgreSQL and MongoDB before
being extracted into the Bronze layer.

## Source Systems and Baseline Counts

| Dataset | Source System | Baseline Count |
|---|---|---:|
| World Development Indicators | PostgreSQL | 398,468 |
| Human Development Index | PostgreSQL | 206 |
| REST Countries API | MongoDB | 254 |
| Total | | 398,928 |

## Database Selection

### PostgreSQL

WDI and HDI originated as structured CSV files. PostgreSQL
was selected to store these records.

The JSONB data type was used to preserve the original
fields without requiring a separate database column
for every indicator or year.

### MongoDB

REST Countries was stored in MongoDB because the API
provides nested JSON documents containing information
such as languages, currencies, borders, and geographic
characteristics.

MongoDB supports these nested structures without requiring
the documents to be flattened during initial loading.

## Loading Process

Python scripts were used to load the datasets:

- source_setup/load_wdi.py
- source_setup/load_hdi.py
- source_setup/load_countries.py

PostgreSQL and MongoDB operate locally inside Docker
containers.

## Loading Challenges

- The HDI dataset required Latin-1 encoding to resolve
  character decoding errors.
- Wide datasets required flexible storage through JSONB.
- Nested country documents were preserved in MongoDB.

## Validation

After each dataset was finsihed loading, we recorded its record count. The number acts as a checkpoint and once the Bronze extraction is done, we confirmed that record count stayed the same.  
