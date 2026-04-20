from pyspark.sql import functions as F
from pyspark.sql.window import Window
from cassandra.cluster import Cluster
from common import get_spark, postgres_jdbc_url, postgres_props
import os


def read_table(spark, table):
    props = postgres_props()
    return (spark.read.format('jdbc')
            .option('url', postgres_jdbc_url())
            .option('dbtable', table)
            .option('user', props['user'])
            .option('password', props['password'])
            .option('driver', props['driver'])
            .load())


def prepare_cassandra():
    host = os.getenv('CASSANDRA_HOST', 'cassandra')
    port = int(os.getenv('CASSANDRA_PORT', '9042'))
    keyspace = os.getenv('CASSANDRA_KEYSPACE', 'reports')
    cluster = Cluster([host], port=port)
    session = cluster.connect()
    session.execute(f"CREATE KEYSPACE IF NOT EXISTS {keyspace} WITH replication = {{'class':'SimpleStrategy','replication_factor':1}}")
    session.set_keyspace(keyspace)

    ddl = [
        "DROP TABLE IF EXISTS product_sales_report",
        "DROP TABLE IF EXISTS customer_sales_report",
        "DROP TABLE IF EXISTS time_sales_report",
        "DROP TABLE IF EXISTS store_sales_report",
        "DROP TABLE IF EXISTS supplier_sales_report",
        "DROP TABLE IF EXISTS product_quality_report",
        "CREATE TABLE product_sales_report (product_rank int, product_id int, product_name text, product_category text, total_revenue double, total_units_sold int, sales_count int, avg_rating double, total_reviews int, PRIMARY KEY (product_rank, product_id))",
        "CREATE TABLE customer_sales_report (customer_rank int, customer_id int, customer_full_name text, customer_country text, total_spent double, avg_check double, order_count int, customers_in_country int, PRIMARY KEY (customer_rank, customer_id))",
        "CREATE TABLE time_sales_report (year int, month int, month_start date, total_revenue double, total_orders int, avg_order_size double, prev_month_revenue double, revenue_change_pct double, PRIMARY KEY ((year), month))",
        "CREATE TABLE store_sales_report (store_rank int, store_id int, store_name text, store_city text, store_country text, total_revenue double, avg_check double, order_count int, PRIMARY KEY (store_rank, store_id))",
        "CREATE TABLE supplier_sales_report (supplier_rank int, supplier_id int, supplier_name text, supplier_country text, total_revenue double, avg_product_price double, sales_count int, PRIMARY KEY (supplier_rank, supplier_id))",
        "CREATE TABLE product_quality_report (product_id int PRIMARY KEY, product_name text, avg_rating double, total_reviews int, total_units_sold int, rating_sales_corr double, quality_segment text)"
    ]
    for q in ddl:
        session.execute(q)
    session.shutdown()
    cluster.shutdown()


def main():
    prepare_cassandra()
    spark = get_spark('build_reports_cassandra')
    keyspace = os.getenv('CASSANDRA_KEYSPACE', 'reports')

    fact = read_table(spark, 'fact_sales')
    product = read_table(spark, 'dim_product')
    customer = read_table(spark, 'dim_customer')
    date_dim = read_table(spark, 'dim_date')
    store = read_table(spark, 'dim_store')
    supplier = read_table(spark, 'dim_supplier')

    sales = fact.join(product, 'product_key').join(customer, 'customer_key').join(date_dim, 'date_key') \
                .join(store, 'store_key').join(supplier, 'supplier_key')

    w_prod = Window.orderBy(F.desc('total_units_sold'), F.desc('total_revenue'))
    product_report = sales.groupBy('product_id', 'product_name', 'product_category').agg(
        F.round(F.sum('sale_total_price'), 2).alias('total_revenue'),
        F.sum('sale_quantity').cast('int').alias('total_units_sold'),
        F.count('*').cast('int').alias('sales_count'),
        F.round(F.avg('product_rating'), 2).alias('avg_rating'),
        F.max('product_reviews').cast('int').alias('total_reviews')
    ).withColumn('product_rank', F.row_number().over(w_prod).cast('int'))

    country_counts = customer.groupBy('customer_country').agg(F.countDistinct('customer_id').cast('int').alias('customers_in_country'))
    w_customer = Window.orderBy(F.desc('total_spent'))
    customer_report = sales.groupBy('customer_id', 'customer_first_name', 'customer_last_name', 'customer_country').agg(
        F.round(F.sum('sale_total_price'), 2).alias('total_spent'),
        F.round(F.avg('sale_total_price'), 2).alias('avg_check'),
        F.count('*').cast('int').alias('order_count')
    ).join(country_counts, 'customer_country', 'left') \
     .withColumn('customer_rank', F.row_number().over(w_customer).cast('int')) \
     .withColumn('customer_full_name', F.concat_ws(' ', 'customer_first_name', 'customer_last_name')) \
     .select(F.col('customer_rank'), F.col('customer_id').cast('int'), 'customer_full_name', 'customer_country', 'total_spent', 'avg_check', 'order_count', 'customers_in_country')

    time_report = sales.groupBy('year', 'month').agg(
        F.min('full_date').alias('month_start'),
        F.round(F.sum('sale_total_price'), 2).alias('total_revenue'),
        F.count('*').cast('int').alias('total_orders'),
        F.round(F.avg('sale_total_price'), 2).alias('avg_order_size')
    )
    w_time = Window.orderBy('year', 'month')
    time_report = time_report.withColumn('prev_month_revenue', F.lag('total_revenue').over(w_time)) \
        .withColumn('revenue_change_pct',
            F.when(F.col('prev_month_revenue').isNull() | (F.col('prev_month_revenue') == 0), None)
             .otherwise(F.round(((F.col('total_revenue') - F.col('prev_month_revenue')) / F.col('prev_month_revenue')) * 100, 2))) \
        .select(F.col('year').cast('int'), F.col('month').cast('int'), 'month_start', 'total_revenue', 'total_orders', 'avg_order_size', 'prev_month_revenue', 'revenue_change_pct')

    w_store = Window.orderBy(F.desc('total_revenue'))
    store_report = sales.groupBy('store_key', 'store_name', 'store_city', 'store_country').agg(
        F.round(F.sum('sale_total_price'), 2).alias('total_revenue'),
        F.round(F.avg('sale_total_price'), 2).alias('avg_check'),
        F.count('*').cast('int').alias('order_count')
    ).withColumnRenamed('store_key', 'store_id') \
     .withColumn('store_rank', F.row_number().over(w_store).cast('int')) \
     .select('store_rank', F.col('store_id').cast('int'), 'store_name', 'store_city', 'store_country', 'total_revenue', 'avg_check', 'order_count')

    w_supplier = Window.orderBy(F.desc('total_revenue'))
    supplier_report = sales.groupBy('supplier_key', 'supplier_name', 'supplier_country').agg(
        F.round(F.sum('sale_total_price'), 2).alias('total_revenue'),
        F.round(F.avg('product_price'), 2).alias('avg_product_price'),
        F.count('*').cast('int').alias('sales_count')
    ).withColumnRenamed('supplier_key', 'supplier_id') \
     .withColumn('supplier_rank', F.row_number().over(w_supplier).cast('int')) \
     .select('supplier_rank', F.col('supplier_id').cast('int'), 'supplier_name', 'supplier_country', 'total_revenue', 'avg_product_price', 'sales_count')

    corr_value = sales.select(F.corr('product_rating', 'sale_quantity').alias('corr')).collect()[0]['corr']
    product_quality_report = sales.groupBy('product_id', 'product_name').agg(
        F.round(F.avg('product_rating'), 2).alias('avg_rating'),
        F.max('product_reviews').cast('int').alias('total_reviews'),
        F.sum('sale_quantity').cast('int').alias('total_units_sold')
    ).withColumn('rating_sales_corr', F.lit(float(corr_value) if corr_value is not None else 0.0)) \
     .withColumn('quality_segment',
        F.when(F.col('avg_rating') >= 4.0, F.lit('high'))
         .when(F.col('avg_rating') >= 3.0, F.lit('medium'))
         .otherwise(F.lit('low'))) \
     .select(F.col('product_id').cast('int'), 'product_name', 'avg_rating', 'total_reviews', 'total_units_sold', 'rating_sales_corr', 'quality_segment')

    for table_name, df in {
        'product_sales_report': product_report,
        'customer_sales_report': customer_report,
        'time_sales_report': time_report,
        'store_sales_report': store_report,
        'supplier_sales_report': supplier_report,
        'product_quality_report': product_quality_report,
    }.items():
        (df.write
         .format('org.apache.spark.sql.cassandra')
         .mode('append')
         .options(table=table_name, keyspace=keyspace)
         .save())
        print(f'Inserted {df.count()} rows into Cassandra {keyspace}.{table_name}')

    spark.stop()


if __name__ == '__main__':
    main()
