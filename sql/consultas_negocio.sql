-- Consultas de Negocio para DataMart S.A.S.

-- 1. Evolución mensual de las ventas netas
SELECT 
    DATE_TRUNC('month', sale_date) AS mes,
    SUM(net_revenue) AS total_ventas_netas
FROM fact_daily_product_revenue
GROUP BY DATE_TRUNC('month', sale_date)
ORDER BY mes;


-- 2. Categorías con más revenue bruto y proporción de devoluciones
-- (Nota: Categoría es 'General' por defecto a menos que se alimente de la API)
WITH revenue_por_categoria AS (
    SELECT 
        dp.category,
        SUM(f.gross_revenue) AS total_gross_revenue,
        SUM(f.return_amount) AS total_return_amount
    FROM fact_daily_product_revenue f
    JOIN dim_products dp ON f.product_code = dp.product_code
    GROUP BY dp.category
)
SELECT 
    category,
    total_gross_revenue,
    total_return_amount,
    CASE WHEN total_gross_revenue > 0 THEN (total_return_amount / total_gross_revenue) * 100 ELSE 0 END AS porcentaje_devolucion
FROM revenue_por_categoria
ORDER BY total_gross_revenue DESC;


-- 3. Top 10 productos con mayor revenue neto y Top 10 con mayor tasa de devolución
-- A. Top 10 productos con mayor revenue neto
SELECT 
    dp.product_code,
    dp.description,
    SUM(f.net_revenue) AS total_net_revenue
FROM fact_daily_product_revenue f
JOIN dim_products dp ON f.product_code = dp.product_code
GROUP BY dp.product_code, dp.description
ORDER BY total_net_revenue DESC
LIMIT 10;

-- B. Top 10 productos con mayor tasa de devolución (filtrando aquellos con un volumen mínimo para que sea representativo)
WITH devoluciones_prod AS (
    SELECT 
        dp.product_code,
        dp.description,
        SUM(f.gross_revenue) AS total_gross_revenue,
        SUM(f.return_amount) AS total_return_amount
    FROM fact_daily_product_revenue f
    JOIN dim_products dp ON f.product_code = dp.product_code
    GROUP BY dp.product_code, dp.description
)
SELECT 
    product_code,
    description,
    total_gross_revenue,
    total_return_amount,
    (total_return_amount / total_gross_revenue) * 100 AS tasa_devolucion
FROM devoluciones_prod
WHERE total_gross_revenue > 1000 -- Umbral mínimo
ORDER BY tasa_devolucion DESC
LIMIT 10;


-- 4. Países con mayor parte de transacciones y ticket promedio
SELECT 
    country,
    COUNT(DISTINCT invoice_no) AS total_transacciones,
    SUM(gross_revenue) / COUNT(DISTINCT invoice_no) AS ticket_promedio
FROM fact_sales
GROUP BY country
ORDER BY total_transacciones DESC;


-- 5. Diferencia en comportamiento entre clientes identificados y no identificados
SELECT 
    CASE WHEN customer_id = 'UNKNOWN' THEN 'No Identificado' ELSE 'Identificado' END AS tipo_cliente,
    COUNT(DISTINCT invoice_no) AS total_transacciones,
    SUM(gross_revenue) AS revenue_bruto,
    SUM(gross_revenue) / COUNT(DISTINCT invoice_no) AS ticket_promedio
FROM fact_sales
GROUP BY CASE WHEN customer_id = 'UNKNOWN' THEN 'No Identificado' ELSE 'Identificado' END;


-- 6. ¿Cuántos códigos únicos de producto existen en total?
SELECT COUNT(DISTINCT product_code) AS total_codigos_unicos
FROM dim_products;
