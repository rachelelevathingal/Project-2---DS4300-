
WITH ranked_countries AS (
    SELECT
        *,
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
    ROUND(avg_gdp_growth, 2) AS gdp_growth,
    ROUND(avg_labor_participation, 2) AS labor_participation,
    ROUND(le_2024, 2) AS life_expectancy,
    hdi_2024,
    ROUND(hdi_change, 3) AS hdi_improvement,
    ROUND(avg_fdi, 2) AS avg_fdi,
    population,
    languages,
    landlocked
FROM ranked_countries
WHERE regional_rank <= CEIL(regional_country_count * 0.25)
    AND hdi_improved = TRUE
    AND avg_labor_participation IS NOT NULL
    AND le_2024 IS NOT NULL
ORDER BY hdi_2024 DESC, avg_gdp_growth DESC
