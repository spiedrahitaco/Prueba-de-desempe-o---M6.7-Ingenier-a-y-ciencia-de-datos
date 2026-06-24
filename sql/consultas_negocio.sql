-- ============================================================
-- Business Validation Queries — DataMart S.A.S. ETL Pipeline
-- Run these against the Data Warehouse after the pipeline completes
-- ============================================================


-- Q1: Monthly net revenue evolution (sales minus returns)
-- Answers: ¿Cuál fue la evolución mensual de las ventas netas?
SELECT
    DATE_TRUNC('month', sale_date)::DATE   AS month,
    SUM(gross_revenue)                      AS gross_revenue,
    SUM(return_amount)                      AS total_returns,
    SUM(net_revenue)                        AS net_revenue
FROM fact_daily_product_revenue
GROUP BY 1
ORDER BY 1;


-- Q2: Categories by gross revenue and return proportion
-- Answers: ¿Qué categorías generaron más revenue bruto y mayor proporción de devoluciones?
WITH revenue_by_category AS (
    SELECT
        dp.category,
        SUM(f.gross_revenue)   AS total_gross,
        SUM(f.return_amount)   AS total_returns
    FROM fact_daily_product_revenue f
    JOIN dim_products dp ON f.product_code = dp.product_code
    GROUP BY dp.category
)
SELECT
    category,
    ROUND(total_gross,   2)                                              AS gross_revenue,
    ROUND(total_returns, 2)                                              AS total_returns,
    ROUND((total_returns / NULLIF(total_gross, 0)) * 100, 2)            AS return_rate_pct
FROM revenue_by_category
ORDER BY total_gross DESC;


-- Q3a: Top 10 products by net revenue
-- Answers: ¿Cuáles son los 10 productos con mayor revenue neto?
SELECT
    dp.product_code,
    dp.description,
    dp.category,
    ROUND(SUM(f.gross_revenue), 2)   AS gross_revenue,
    ROUND(SUM(f.return_amount), 2)   AS total_returns,
    ROUND(SUM(f.net_revenue),   2)   AS net_revenue
FROM fact_daily_product_revenue f
JOIN dim_products dp ON f.product_code = dp.product_code
GROUP BY dp.product_code, dp.description, dp.category
ORDER BY net_revenue DESC
LIMIT 10;


-- Q3b: Top 10 products by return rate (minimum revenue threshold for statistical significance)
-- Answers: ¿Cuáles son los 10 productos con mayor tasa de devolución?
WITH product_stats AS (
    SELECT
        dp.product_code,
        dp.description,
        SUM(f.gross_revenue)   AS total_gross,
        SUM(f.return_amount)   AS total_returns
    FROM fact_daily_product_revenue f
    JOIN dim_products dp ON f.product_code = dp.product_code
    GROUP BY dp.product_code, dp.description
)
SELECT
    product_code,
    description,
    ROUND(total_gross,   2)                                              AS gross_revenue,
    ROUND(total_returns, 2)                                             AS total_returns,
    ROUND((total_returns / NULLIF(total_gross, 0)) * 100, 2)           AS return_rate_pct
FROM product_stats
WHERE total_gross > 1000   -- Minimum threshold to exclude negligible volume
ORDER BY return_rate_pct DESC
LIMIT 10;


-- Q4: Countries by transaction volume and average ticket
-- Answers: ¿Qué países concentran más transacciones y cómo varía el ticket promedio?
SELECT
    country,
    COUNT(DISTINCT invoice_no)                                              AS total_transactions,
    ROUND(SUM(gross_revenue), 2)                                            AS total_gross_revenue,
    ROUND(SUM(gross_revenue) / NULLIF(COUNT(DISTINCT invoice_no), 0), 2)   AS avg_ticket
FROM fact_sales
GROUP BY country
ORDER BY total_transactions DESC;


-- Q5: Identified vs. anonymous customer behavior
-- Answers: ¿Existe diferencia de comportamiento entre clientes identificados y sin customer ID?
SELECT
    CASE WHEN customer_id = 'UNKNOWN' THEN 'Anonymous' ELSE 'Identified' END AS customer_type,
    COUNT(DISTINCT invoice_no)                                                AS total_transactions,
    COUNT(DISTINCT customer_id)                                               AS unique_customers,
    ROUND(SUM(gross_revenue), 2)                                              AS gross_revenue,
    ROUND(SUM(gross_revenue) / NULLIF(COUNT(DISTINCT invoice_no), 0), 2)     AS avg_ticket
FROM fact_sales
GROUP BY 1
ORDER BY gross_revenue DESC;


-- Q6a: Products without a consistent description (appear with multiple descriptions)
-- Answers: ¿Qué productos no tienen descripción consistente?
SELECT
    product_code,
    COUNT(DISTINCT description)   AS description_variants,
    MAX(description)              AS canonical_description_in_dim
FROM (
    -- Re-check against all raw occurrences in fact_sales joined with dim
    SELECT fs.product_code, dp.description
    FROM fact_sales fs
    JOIN dim_products dp ON fs.product_code = dp.product_code
    UNION ALL
    SELECT fr.product_code, dp.description
    FROM fact_returns fr
    JOIN dim_products dp ON fr.product_code = dp.product_code
) AS all_txn
GROUP BY product_code
HAVING COUNT(DISTINCT description) > 1
ORDER BY description_variants DESC;

-- Q6b: Total unique product codes
-- Answers: ¿Cuántos códigos únicos de producto existen en total?
SELECT
    COUNT(DISTINCT product_code)   AS total_unique_product_codes,
    COUNT(CASE WHEN category = 'General' THEN 1 END)  AS uncategorized_products,
    COUNT(CASE WHEN category != 'General' THEN 1 END) AS categorized_products
FROM dim_products;


-- Q7: Data-backed recommendation to the DataMart product team
-- Answers: ¿Qué recomendación concreta y específica le harías al equipo de producto?
--
-- RECOMMENDATION: Focus retention efforts on high-return-rate products.
-- The query below identifies the products where return losses exceed 20% of gross revenue
-- AND whose absolute return volume is significant (>1000 GBP in returns).
-- These are candidates for quality review, better packaging, or listing update.
WITH product_analysis AS (
    SELECT
        dp.product_code,
        dp.description,
        dp.category,
        SUM(f.gross_revenue)    AS gross_revenue,
        SUM(f.return_amount)    AS total_returns,
        SUM(f.net_revenue)      AS net_revenue,
        ROUND((SUM(f.return_amount) / NULLIF(SUM(f.gross_revenue), 0)) * 100, 2) AS return_rate_pct
    FROM fact_daily_product_revenue f
    JOIN dim_products dp ON f.product_code = dp.product_code
    GROUP BY dp.product_code, dp.description, dp.category
)
SELECT
    product_code,
    description,
    category,
    ROUND(gross_revenue, 2)    AS gross_revenue_gbp,
    ROUND(total_returns, 2)    AS returns_gbp,
    ROUND(net_revenue, 2)      AS net_revenue_gbp,
    return_rate_pct
FROM product_analysis
WHERE return_rate_pct > 20
  AND total_returns > 1000
ORDER BY total_returns DESC
LIMIT 15;

-- SUPPORTING STATS for the recommendation:
-- What % of total revenue is lost to returns?
SELECT
    ROUND(SUM(gross_revenue), 2)                                            AS total_gross_revenue,
    ROUND(SUM(return_amount), 2)                                            AS total_returns,
    ROUND(SUM(net_revenue), 2)                                              AS total_net_revenue,
    ROUND((SUM(return_amount) / NULLIF(SUM(gross_revenue), 0)) * 100, 2)   AS overall_return_rate_pct
FROM fact_daily_product_revenue;


-- Q8: Rejection audit — how many records were rejected and why?
SELECT
    source_file,
    rejection_reason,
    COUNT(*)   AS rejected_count
FROM rejected_records
GROUP BY source_file, rejection_reason
ORDER BY rejected_count DESC;


-- VALIDATION: Verify net_revenue integrity (net = gross - returns everywhere)
-- Should return 0 rows if pipeline is correct
SELECT COUNT(*) AS integrity_violations
FROM fact_daily_product_revenue
WHERE ABS(net_revenue - (gross_revenue - return_amount)) > 0.01;
