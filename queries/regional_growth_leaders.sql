
WITH ranked_countries AS (
    SELECT
        country_code,
        country_name,
        region,
        subregion,
        avg_gdp_growth,
        hdi_2014,
        hdi_2024,
        hdi_change,
        hdi_improved,
        population,
        languages,
        ROW_NUMBER() OVER (
            PARTITION BY subregion
            ORDER BY avg_gdp_growth DESC, country_code
        ) AS regional_rank,
        COUNT(*) OVER (
            PARTITION BY subregion
        ) AS regional_country_count
    FROM gold.economic_growth
)

SELECT
    country_code,
    country_name,
    region,
    subregion,
    regional_rank,
    regional_country_count,
    ROUND(avg_gdp_growth, 2) AS avg_gdp_growth,
    hdi_2014,
    hdi_2024,
    ROUND(hdi_change, 3) AS hdi_change,
    population,
    languages
FROM ranked_countries
WHERE regional_rank <= CEIL(regional_country_count * 0.25)
    AND hdi_improved = TRUE
ORDER BY region, subregion, regional_rank
