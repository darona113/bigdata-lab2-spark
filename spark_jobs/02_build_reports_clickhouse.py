import os
import clickhouse_connect
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from common import get_spark, postgres_jdbc_url, postgres_props


def read_table(spark, table):
    props = postgres_props()
    return (spark.read.format('jdbc')
            .option('url', postgres_jdbc_url())
            .option('dbtable', table)
            .option('user', props['user'])
            .option('password', props['password'])
            .option('driver', props['driver'])
            .load())


def truncate_clickhouse_table(client, table_name: str):
    client.command(f'TRUNCATE TABLE reports.{table_name}')


def insert_df(client, table_name: str, df):
    pdf = df.toPandas()
    pdf = pdf.where(pdf.notnull(), None)
    truncate_clickhouse_table(client, table_name)
    client.insert_df(table_name, pdf, database=os.getenv('CLICKHOUSE_DB', 'reports'))
    print(f'Inserted {len(pdf)} rows into ClickHouse reports.{table_name}')


def main():
    spark = get_spark('build_reports_clickhouse')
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
        F.sum('sale_quantity').cast('long').alias('total_units_sold'),
        F.count('*').cast('long').alias('sales_count'),
        F.round(F.avg('product_rating'), 2).alias('avg_rating'),
        F.max('product_reviews').cast('long').alias('total_reviews')
    ).withColumn('product_rank', F.row_number().over(w_prod).cast('long'))

    country_counts = customer.groupBy('customer_country').agg(F.countDistinct('customer_id').cast('long').alias('customers_in_country'))
    w_customer = Window.orderBy(F.desc('total_spent'))
    customer_report = sales.groupBy('customer_id', 'customer_first_name', 'customer_last_name', 'customer_country').agg(
        F.round(F.sum('sale_total_price'), 2).alias('total_spent'),
        F.round(F.avg('sale_total_price'), 2).alias('avg_check'),
        F.count('*').cast('long').alias('order_count')
    ).join(country_counts, 'customer_country', 'left') \
     .withColumn('customer_rank', F.row_number().over(w_customer).cast('long')) \
     .withColumn('customer_full_name', F.concat_ws(' ', 'customer_first_name', 'customer_last_name')) \
     .select('customer_id', 'customer_full_name', 'customer_country', 'total_spent', 'avg_check', 'order_count', 'customer_rank', 'customers_in_country')

    time_report = sales.groupBy('year', 'month').agg(
        F.min('full_date').alias('month_start'),
        F.round(F.sum('sale_total_price'), 2).alias('total_revenue'),
        F.count('*').cast('long').alias('total_orders'),
        F.round(F.avg('sale_total_price'), 2).alias('avg_order_size')
    )
    w_time = Window.orderBy('year', 'month')
    time_report = time_report.withColumn('prev_month_revenue', F.lag('total_revenue').over(w_time)) \
        .withColumn('revenue_change_pct',
            F.when(F.col('prev_month_revenue').isNull() | (F.col('prev_month_revenue') == 0), None)
             .otherwise(F.round(((F.col('total_revenue') - F.col('prev_month_revenue')) / F.col('prev_month_revenue')) * 100, 2)))

    w_store = Window.orderBy(F.desc('total_revenue'))
    store_report = sales.groupBy('store_key', 'store_name', 'store_city', 'store_country').agg(
        F.round(F.sum('sale_total_price'), 2).alias('total_revenue'),
        F.round(F.avg('sale_total_price'), 2).alias('avg_check'),
        F.count('*').cast('long').alias('order_count')
    ).withColumnRenamed('store_key', 'store_id') \
     .withColumn('store_rank', F.row_number().over(w_store).cast('long'))

    w_supplier = Window.orderBy(F.desc('total_revenue'))
    supplier_report = sales.groupBy('supplier_key', 'supplier_name', 'supplier_country').agg(
        F.round(F.sum('sale_total_price'), 2).alias('total_revenue'),
        F.round(F.avg('product_price'), 2).alias('avg_product_price'),
        F.count('*').cast('long').alias('sales_count')
    ).withColumnRenamed('supplier_key', 'supplier_id') \
     .withColumn('supplier_rank', F.row_number().over(w_supplier).cast('long'))

    corr_value = sales.select(F.corr('product_rating', 'sale_quantity').alias('corr')).collect()[0]['corr']
    product_quality_report = sales.groupBy('product_id', 'product_name').agg(
        F.round(F.avg('product_rating'), 2).alias('avg_rating'),
        F.max('product_reviews').cast('long').alias('total_reviews'),
        F.sum('sale_quantity').cast('long').alias('total_units_sold')
    ).withColumn('rating_sales_corr', F.lit(float(corr_value) if corr_value is not None else 0.0)) \
     .withColumn('quality_segment',
        F.when(F.col('avg_rating') >= 4.0, F.lit('high'))
         .when(F.col('avg_rating') >= 3.0, F.lit('medium'))
         .otherwise(F.lit('low')))

    client = clickhouse_connect.get_client(
        host=os.getenv('CLICKHOUSE_HOST', 'clickhouse'),
        port=int(os.getenv('CLICKHOUSE_PORT', '8123')),
        username=os.getenv('CLICKHOUSE_USER', 'etl'),
        password=os.getenv('CLICKHOUSE_PASSWORD', 'etlpass'),
        database=os.getenv('CLICKHOUSE_DB', 'reports')
    )

    insert_df(client, 'product_sales_report', product_report.orderBy('product_rank'))
    insert_df(client, 'customer_sales_report', customer_report.orderBy('customer_rank'))
    insert_df(client, 'time_sales_report', time_report.orderBy('year', 'month'))
    insert_df(client, 'store_sales_report', store_report.orderBy('store_rank'))
    insert_df(client, 'supplier_sales_report', supplier_report.orderBy('supplier_rank'))
    insert_df(client, 'product_quality_report', product_quality_report.orderBy('product_id'))

    spark.stop()


if __name__ == '__main__':
    main()
