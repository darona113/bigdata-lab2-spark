CREATE DATABASE IF NOT EXISTS reports;

CREATE TABLE IF NOT EXISTS reports.product_sales_report (
    product_id UInt64,
    product_name String,
    product_category String,
    total_revenue Float64,
    total_units_sold UInt64,
    sales_count UInt64,
    avg_rating Float64,
    total_reviews UInt64,
    product_rank UInt64
) ENGINE = MergeTree ORDER BY (product_rank, product_id);

CREATE TABLE IF NOT EXISTS reports.customer_sales_report (
    customer_id UInt64,
    customer_full_name String,
    customer_country String,
    total_spent Float64,
    avg_check Float64,
    order_count UInt64,
    customer_rank UInt64,
    customers_in_country UInt64
) ENGINE = MergeTree ORDER BY (customer_rank, customer_id);

CREATE TABLE IF NOT EXISTS reports.time_sales_report (
    year UInt32,
    month UInt32,
    month_start Date,
    total_revenue Float64,
    total_orders UInt64,
    avg_order_size Float64,
    prev_month_revenue Float64,
    revenue_change_pct Float64
) ENGINE = MergeTree ORDER BY (year, month);

CREATE TABLE IF NOT EXISTS reports.store_sales_report (
    store_id UInt64,
    store_name String,
    store_city String,
    store_country String,
    total_revenue Float64,
    avg_check Float64,
    order_count UInt64,
    store_rank UInt64
) ENGINE = MergeTree ORDER BY (store_rank, store_id);

CREATE TABLE IF NOT EXISTS reports.supplier_sales_report (
    supplier_id UInt64,
    supplier_name String,
    supplier_country String,
    total_revenue Float64,
    avg_product_price Float64,
    sales_count UInt64,
    supplier_rank UInt64
) ENGINE = MergeTree ORDER BY (supplier_rank, supplier_id);

CREATE TABLE IF NOT EXISTS reports.product_quality_report (
    product_id UInt64,
    product_name String,
    avg_rating Float64,
    total_reviews UInt64,
    total_units_sold UInt64,
    rating_sales_corr Float64,
    quality_segment String
) ENGINE = MergeTree ORDER BY product_id;
