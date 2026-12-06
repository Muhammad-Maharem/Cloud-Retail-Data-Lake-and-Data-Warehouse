-- The four business questions as views, so Power BI or anyone with SQL can reuse them.
-- In the Fabric SQL editor run each CREATE VIEW on its own (the editor does not split on GO).
-- nb_04_warehouse_load runs them one per cell.

-- Q1, Q2, Q4: sessions, orders, conversion rate, revenue per order and per session, by quarter
CREATE OR ALTER VIEW dbo.vw_quarterly_trend AS
SELECT
    CONCAT(YEAR(s.created_at), '-Q', DATEPART(QUARTER, s.created_at))            AS year_quarter,
    COUNT(*)                                                                      AS sessions,
    COUNT(o.order_id)                                                             AS orders,
    CAST(100.0 * COUNT(o.order_id) / COUNT(*) AS DECIMAL(5, 2))                   AS conversion_pct,
    CAST(SUM(o.price_usd) / NULLIF(COUNT(o.order_id), 0) AS DECIMAL(10, 2))       AS revenue_per_order,
    CAST(SUM(o.price_usd) / COUNT(*) AS DECIMAL(10, 2))                           AS revenue_per_session,
    CAST(SUM(o.price_usd) AS DECIMAL(12, 2))                                      AS revenue_usd
FROM dbo.website_sessions s
LEFT JOIN dbo.orders o ON o.website_session_id = s.website_session_id
GROUP BY CONCAT(YEAR(s.created_at), '-Q', DATEPART(QUARTER, s.created_at));
GO

-- Q3: channel performance (same channel rule as the silver layer)
CREATE OR ALTER VIEW dbo.vw_channel_performance AS
WITH c AS (
    SELECT s.website_session_id,
           CASE WHEN s.utm_source IS NULL AND s.http_referer IS NULL THEN 'Direct'
                WHEN s.utm_source IS NULL THEN 'Organic Search'
                WHEN s.utm_source = 'socialbook' THEN 'Paid Social'
                ELSE 'Paid Search' END AS channel_group
    FROM dbo.website_sessions s
)
SELECT c.channel_group,
       COUNT(*)                                                     AS sessions,
       COUNT(o.order_id)                                            AS orders,
       CAST(100.0 * COUNT(o.order_id) / COUNT(*) AS DECIMAL(5, 2))  AS conversion_pct,
       CAST(SUM(o.price_usd) AS DECIMAL(12, 2))                     AS revenue_usd,
       CAST(SUM(o.price_usd) / COUNT(*) AS DECIMAL(10, 2))          AS revenue_per_session
FROM c
LEFT JOIN dbo.orders o ON o.website_session_id = c.website_session_id
GROUP BY c.channel_group;
GO

-- Q3 detail: campaign performance
CREATE OR ALTER VIEW dbo.vw_campaign_performance AS
SELECT COALESCE(s.utm_source, '(none)')   AS utm_source,
       COALESCE(s.utm_campaign, '(none)') AS utm_campaign,
       COUNT(*)                                                     AS sessions,
       COUNT(o.order_id)                                            AS orders,
       CAST(100.0 * COUNT(o.order_id) / COUNT(*) AS DECIMAL(5, 2))  AS conversion_pct,
       CAST(SUM(o.price_usd) AS DECIMAL(12, 2))                     AS revenue_usd
FROM dbo.website_sessions s
LEFT JOIN dbo.orders o ON o.website_session_id = s.website_session_id
GROUP BY COALESCE(s.utm_source, '(none)'), COALESCE(s.utm_campaign, '(none)');
GO

-- Sales by product and month, from the star schema (FR-13)
CREATE OR ALTER VIEW dbo.vw_sales_by_product_month AS
SELECT p.product_name,
       d.year_month,
       COUNT(DISTINCT f.order_id)                       AS orders,
       CAST(SUM(f.price_usd) AS DECIMAL(12, 2))         AS gross_revenue_usd,
       CAST(SUM(f.net_revenue_usd) AS DECIMAL(12, 2))   AS net_revenue_usd,
       CAST(SUM(f.gross_margin_usd) AS DECIMAL(12, 2))  AS gross_margin_usd
FROM dbo.fact_order_items f
JOIN dbo.dim_product p ON f.product_key = p.product_key
JOIN dbo.dim_date d    ON f.order_date_key = d.date_key
GROUP BY p.product_name, d.year_month;
GO
