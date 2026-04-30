-- transform/models/fct_products.sql
{{ config(
    materialized='table',
    format='PARQUET'
) }}

WITH staging AS (
    SELECT * FROM {{ ref('stg_products') }}
)
SELECT 
    category,
    COUNT(product_id) AS total_products,
    ROUND(AVG(price), 2) AS avg_price,
    ROUND(AVG(rating), 2) AS avg_rating,
    SUM(stock_quantity) AS total_stock
FROM staging
GROUP BY category