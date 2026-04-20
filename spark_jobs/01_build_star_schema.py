from typing import List
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from common import get_spark, postgres_jdbc_url, postgres_props


def add_surrogate_key(df, key_col: str, order_cols: List[str]):
    w = Window.orderBy(*[F.col(c) for c in order_cols])
    return df.withColumn(key_col, F.row_number().over(w))


def main():
    spark = get_spark('build_star_schema')
    jdbc_url = postgres_jdbc_url()
    props = postgres_props()

    raw = (
        spark.read.format('jdbc')
        .option('url', jdbc_url)
        .option('dbtable', 'mock_data')
        .option('user', props['user'])
        .option('password', props['password'])
        .option('driver', props['driver'])
        .load()
        .withColumn('sale_date_parsed', F.to_date('sale_date', 'M/d/yyyy'))
        .withColumn('product_release_date_parsed', F.to_date('product_release_date', 'M/d/yyyy'))
        .withColumn('product_expiry_date_parsed', F.to_date('product_expiry_date', 'M/d/yyyy'))
    )

    dim_customer = raw.select(
        'sale_customer_id', 'customer_first_name', 'customer_last_name', 'customer_age',
        'customer_email', 'customer_country', 'customer_postal_code', 'customer_pet_type',
        'customer_pet_name', 'customer_pet_breed'
    ).dropDuplicates(['sale_customer_id'])
    dim_customer = add_surrogate_key(dim_customer, 'customer_key', ['sale_customer_id']).select(
        'customer_key',
        F.col('sale_customer_id').alias('customer_id'),
        'customer_first_name', 'customer_last_name', 'customer_age', 'customer_email',
        'customer_country', 'customer_postal_code', 'customer_pet_type', 'customer_pet_name', 'customer_pet_breed'
    )

    dim_seller = raw.select(
        'sale_seller_id', 'seller_first_name', 'seller_last_name', 'seller_email', 'seller_country', 'seller_postal_code'
    ).dropDuplicates(['sale_seller_id'])
    dim_seller = add_surrogate_key(dim_seller, 'seller_key', ['sale_seller_id']).select(
        'seller_key',
        F.col('sale_seller_id').alias('seller_id'),
        'seller_first_name', 'seller_last_name', 'seller_email', 'seller_country', 'seller_postal_code'
    )

    dim_product = raw.select(
        'sale_product_id', 'product_name', 'product_category', 'product_price', 'product_quantity', 'pet_category',
        'product_weight', 'product_color', 'product_size', 'product_brand', 'product_material', 'product_description',
        'product_rating', 'product_reviews', 'product_release_date_parsed', 'product_expiry_date_parsed'
    ).dropDuplicates(['sale_product_id'])
    dim_product = add_surrogate_key(dim_product, 'product_key', ['sale_product_id']).select(
        'product_key',
        F.col('sale_product_id').alias('product_id'),
        'product_name', 'product_category', 'product_price', 'product_quantity', 'pet_category',
        'product_weight', 'product_color', 'product_size', 'product_brand', 'product_material', 'product_description',
        'product_rating', 'product_reviews',
        F.col('product_release_date_parsed').alias('product_release_date'),
        F.col('product_expiry_date_parsed').alias('product_expiry_date')
    )

    dim_store = raw.select(
        'store_name', 'store_location', 'store_city', 'store_state', 'store_country', 'store_phone', 'store_email'
    ).dropDuplicates()
    dim_store = add_surrogate_key(dim_store, 'store_key', ['store_name', 'store_location', 'store_city', 'store_country', 'store_email']).select(
        'store_key', 'store_name', 'store_location', 'store_city', 'store_state', 'store_country', 'store_phone', 'store_email'
    )

    dim_supplier = raw.select(
        'supplier_name', 'supplier_contact', 'supplier_email', 'supplier_phone', 'supplier_address', 'supplier_city', 'supplier_country'
    ).dropDuplicates()
    dim_supplier = add_surrogate_key(dim_supplier, 'supplier_key', ['supplier_name', 'supplier_email', 'supplier_phone']).select(
        'supplier_key', 'supplier_name', 'supplier_contact', 'supplier_email', 'supplier_phone', 'supplier_address', 'supplier_city', 'supplier_country'
    )

    dim_date = raw.select(F.col('sale_date_parsed').alias('full_date')).where(F.col('sale_date_parsed').isNotNull()).dropDuplicates()
    dim_date = dim_date.withColumn('date_key', F.date_format('full_date', 'yyyyMMdd').cast('int')) \
        .withColumn('day', F.dayofmonth('full_date')) \
        .withColumn('month', F.month('full_date')) \
        .withColumn('year', F.year('full_date')) \
        .withColumn('quarter', F.quarter('full_date'))

    fact_sales = raw.alias('r') \
        .join(dim_customer.alias('c'), F.col('r.sale_customer_id') == F.col('c.customer_id'), 'left') \
        .join(dim_seller.alias('s'), F.col('r.sale_seller_id') == F.col('s.seller_id'), 'left') \
        .join(dim_product.alias('p'), F.col('r.sale_product_id') == F.col('p.product_id'), 'left') \
        .join(dim_store.alias('st'),
              (F.coalesce(F.col('r.store_name'), F.lit('')) == F.coalesce(F.col('st.store_name'), F.lit(''))) &
              (F.coalesce(F.col('r.store_location'), F.lit('')) == F.coalesce(F.col('st.store_location'), F.lit(''))) &
              (F.coalesce(F.col('r.store_city'), F.lit('')) == F.coalesce(F.col('st.store_city'), F.lit(''))) &
              (F.coalesce(F.col('r.store_country'), F.lit('')) == F.coalesce(F.col('st.store_country'), F.lit(''))) &
              (F.coalesce(F.col('r.store_email'), F.lit('')) == F.coalesce(F.col('st.store_email'), F.lit(''))), 'left') \
        .join(dim_supplier.alias('sp'),
              (F.coalesce(F.col('r.supplier_name'), F.lit('')) == F.coalesce(F.col('sp.supplier_name'), F.lit(''))) &
              (F.coalesce(F.col('r.supplier_email'), F.lit('')) == F.coalesce(F.col('sp.supplier_email'), F.lit(''))) &
              (F.coalesce(F.col('r.supplier_phone'), F.lit('')) == F.coalesce(F.col('sp.supplier_phone'), F.lit(''))), 'left') \
        .join(dim_date.alias('d'), F.col('r.sale_date_parsed') == F.col('d.full_date'), 'left') \
        .select(
            F.col('r.id').alias('sale_id'),
            'c.customer_key', 's.seller_key', 'p.product_key', 'st.store_key', 'sp.supplier_key', 'd.date_key',
            F.col('r.sale_quantity').cast('int').alias('sale_quantity'),
            F.col('r.sale_total_price').cast('double').alias('sale_total_price')
        )

    tables = {
        'dim_customer': dim_customer,
        'dim_seller': dim_seller,
        'dim_product': dim_product,
        'dim_store': dim_store,
        'dim_supplier': dim_supplier,
        'dim_date': dim_date,
        'fact_sales': fact_sales,
    }

    for name, df in tables.items():
        (df.write.format('jdbc')
         .option('url', jdbc_url)
         .option('dbtable', name)
         .option('user', props['user'])
         .option('password', props['password'])
         .option('driver', props['driver'])
         .mode('overwrite')
         .save())
        print(f'Loaded {name}: {df.count()} rows')

    spark.stop()


if __name__ == '__main__':
    main()
