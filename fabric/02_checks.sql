-- Row counts and the orphan-key check (KPI: 0 orphan foreign keys).
SELECT 'fact_order_items' AS table_name, COUNT(*) AS row_count FROM dbo.fact_order_items
UNION ALL SELECT 'dim_date', COUNT(*) FROM dbo.dim_date
UNION ALL SELECT 'dim_time', COUNT(*) FROM dbo.dim_time
UNION ALL SELECT 'dim_product', COUNT(*) FROM dbo.dim_product
UNION ALL SELECT 'dim_device', COUNT(*) FROM dbo.dim_device
UNION ALL SELECT 'dim_traffic', COUNT(*) FROM dbo.dim_traffic
UNION ALL SELECT 'website_sessions', COUNT(*) FROM dbo.website_sessions
UNION ALL SELECT 'orders', COUNT(*) FROM dbo.orders;

SELECT
    SUM(CASE WHEN d.date_key    IS NULL THEN 1 ELSE 0 END) AS orphan_date,
    SUM(CASE WHEN t.time_key    IS NULL THEN 1 ELSE 0 END) AS orphan_time,
    SUM(CASE WHEN p.product_key IS NULL THEN 1 ELSE 0 END) AS orphan_product,
    SUM(CASE WHEN v.device_key  IS NULL THEN 1 ELSE 0 END) AS orphan_device,
    SUM(CASE WHEN r.traffic_key IS NULL THEN 1 ELSE 0 END) AS orphan_traffic,
    ROUND(SUM(f.net_revenue_usd), 2)                       AS net_revenue_usd
FROM dbo.fact_order_items f
LEFT JOIN dbo.dim_date    d ON f.order_date_key = d.date_key
LEFT JOIN dbo.dim_time    t ON f.order_time_key = t.time_key
LEFT JOIN dbo.dim_product p ON f.product_key    = p.product_key
LEFT JOIN dbo.dim_device  v ON f.device_key     = v.device_key
LEFT JOIN dbo.dim_traffic r ON f.traffic_key    = r.traffic_key;
