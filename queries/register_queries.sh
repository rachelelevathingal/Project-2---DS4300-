
#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/.."

# Create the Athena results bucket if needed
if ! docker exec spark-iceberg aws s3api head-bucket \
    --bucket athena-results >/dev/null 2>&1
then
    docker exec spark-iceberg aws s3 mb s3://athena-results
fi
docker exec spark-iceberg aws s3 mb s3://named-queries 2>/dev/null || true

# Register all three saved queries
for name in \
    education_investment_priorities \
    regional_growth_leaders \
    workforce_and_market_comparison
do
    existing_ids=$(docker exec spark-iceberg aws athena \
        list-named-queries \
        --query 'NamedQueryIds[]' --output text)

    found=false

    for id in $existing_ids; do
        [ "$id" = "None" ] && continue
        saved_name=$(docker exec spark-iceberg aws athena \
            get-named-query --named-query-id "$id" \
            --query 'NamedQuery.Name' --output text)

        if [ "$saved_name" = "$name" ]; then
            found=true
            break
        fi
    done

    if [ "$found" = true ]; then
        echo "Already registered: $name"
    else
        docker exec spark-iceberg aws athena \
            create-named-query \
            --name "$name" \
            --database gold \
            --query-string "$(cat "queries/$name.sql")"

        echo "Registered: $name"
    fi
done

echo "Athena query registration complete."
