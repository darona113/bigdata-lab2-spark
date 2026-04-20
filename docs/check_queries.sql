-- PostgreSQL
SELECT COUNT(*) AS raw_rows FROM mock_data;
SELECT COUNT(*) AS fact_rows FROM fact_sales;
SELECT COUNT(*) AS customers FROM dim_customer;
SELECT COUNT(*) AS products FROM dim_product;
SELECT COUNT(*) AS stores FROM dim_store;
SELECT COUNT(*) AS suppliers FROM dim_supplier;
SELECT COUNT(*) AS dates FROM dim_date;

-- ClickHouse
SELECT count(*) FROM reports.product_sales_report;
SELECT count(*) FROM reports.customer_sales_report;
SELECT count(*) FROM reports.time_sales_report;
SELECT count(*) FROM reports.store_sales_report;
SELECT count(*) FROM reports.supplier_sales_report;
SELECT count(*) FROM reports.product_quality_report;
