
SELECT
    country_code,
    country_name,
    region,
    subregion,
    COUNT(*) AS years_available,
    ROUND(AVG(education_index), 3) AS avg_education_index,
    ROUND(AVG(education_shortfall), 3) AS avg_education_shortfall,
    ROUND(AVG(gdp_per_capita), 2) AS avg_gdp_per_capita,
    ROUND(AVG(education_expenditure_pct), 2) AS avg_education_spending_pct,
    ROUND(AVG(education_spending_per_capita_est), 2) AS avg_spending_per_capita,
    MAX(population) AS population
FROM gold.education_investment
GROUP BY
    country_code,
    country_name,
    region,
    subregion
HAVING COUNT(*) >= 3
ORDER BY
    avg_education_shortfall DESC,
    avg_spending_per_capita ASC
LIMIT 20
