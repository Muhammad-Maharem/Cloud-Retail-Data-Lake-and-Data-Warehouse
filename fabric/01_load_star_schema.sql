-- Fabric Warehouse wh_toystore: load the star schema from the lh_raw gold layer.
-- Cross-database CTAS: the lakehouse tables are read through their SQL analytics endpoint.
-- Re-runnable: each table is dropped and rebuilt.

DROP TABLE IF EXISTS dbo.dim_date;
DROP TABLE IF EXISTS dbo.dim_time;
DROP TABLE IF EXISTS dbo.dim_product;
DROP TABLE IF EXISTS dbo.dim_device;
DROP TABLE IF EXISTS dbo.dim_traffic;
DROP TABLE IF EXISTS dbo.fact_order_items;
DROP TABLE IF EXISTS dbo.website_sessions;
DROP TABLE IF EXISTS dbo.orders;

CREATE TABLE dbo.dim_date         AS SELECT * FROM lh_raw.dbo.gold_dim_date;
CREATE TABLE dbo.dim_time         AS SELECT * FROM lh_raw.dbo.gold_dim_time;
CREATE TABLE dbo.dim_product      AS SELECT * FROM lh_raw.dbo.gold_dim_product;
CREATE TABLE dbo.dim_device       AS SELECT * FROM lh_raw.dbo.gold_dim_device;
CREATE TABLE dbo.dim_traffic      AS SELECT * FROM lh_raw.dbo.gold_dim_traffic;
CREATE TABLE dbo.fact_order_items AS SELECT * FROM lh_raw.dbo.gold_fact_order_items;

-- session-level tables: the conversion questions need every session, not only the ones that ordered
CREATE TABLE dbo.website_sessions AS SELECT * FROM lh_raw.dbo.raw_website_sessions;
CREATE TABLE dbo.orders           AS SELECT * FROM lh_raw.dbo.raw_orders;
