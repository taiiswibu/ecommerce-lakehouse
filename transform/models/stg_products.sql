WITH raw_data AS (
    -- Dùng hàm của DuckDB để đọc trực tiếp file parquet thô từ MinIO
    SELECT * FROM read_parquet('s3://raw-data/products/*.parquet')
)
SELECT 
    CAST(id AS INTEGER) AS product_id,
    title AS product_name,
    category,
    CAST(price AS DOUBLE) AS price,
    CAST(rating AS DOUBLE) AS rating,
    CAST(stock AS INTEGER) AS stock_quantity
FROM raw_data
WHERE id IS NOT NULL