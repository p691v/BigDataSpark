from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    concat_ws,
    date_format,
    dayofmonth,
    expr,
    lit,
    md5,
    month,
    quarter,
    regexp_replace,
    to_date,
    trim,
    when,
    year,
)

from common import read_postgres_table, write_postgres_table


def clean_text(column_name):
    return trim(col(column_name).cast("string"))


def key_for(*column_names):
    normalized = [
        when(clean_text(name).isNull() | (clean_text(name) == ""), lit("__null__"))
        .otherwise(clean_text(name))
        for name in column_names
    ]
    return md5(concat_ws("||", *normalized))


def main():
    spark = (
        SparkSession.builder.appName("lab2-postgres-star-schema")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    raw = read_postgres_table(spark, "mock_data")

    sales = raw.withColumn("sale_dt", to_date(regexp_replace(col("sale_date"), "/", "-"), "M-d-yyyy"))
    sales = (
        sales.withColumn("customer_key", key_for("customer_email", "customer_first_name", "customer_last_name"))
        .withColumn("seller_key", key_for("seller_email", "seller_first_name", "seller_last_name"))
        .withColumn(
            "product_key",
            key_for("product_name", "product_brand", "product_category", "product_color", "product_size"),
        )
        .withColumn("store_key", key_for("store_name", "store_email", "store_phone", "store_city", "store_country"))
        .withColumn("supplier_key", key_for("supplier_name", "supplier_email", "supplier_phone"))
        .withColumn("date_key", expr("CAST(date_format(sale_dt, 'yyyyMMdd') AS INT)"))
    )

    dim_customers = sales.select(
        "customer_key",
        clean_text("customer_first_name").alias("first_name"),
        clean_text("customer_last_name").alias("last_name"),
        col("customer_age").cast("int").alias("age"),
        clean_text("customer_email").alias("email"),
        clean_text("customer_country").alias("country"),
        clean_text("customer_postal_code").alias("postal_code"),
        clean_text("customer_pet_type").alias("pet_type"),
        clean_text("customer_pet_name").alias("pet_name"),
        clean_text("customer_pet_breed").alias("pet_breed"),
    ).dropDuplicates(["customer_key"])

    dim_sellers = sales.select(
        "seller_key",
        clean_text("seller_first_name").alias("first_name"),
        clean_text("seller_last_name").alias("last_name"),
        clean_text("seller_email").alias("email"),
        clean_text("seller_country").alias("country"),
        clean_text("seller_postal_code").alias("postal_code"),
    ).dropDuplicates(["seller_key"])

    dim_products = sales.select(
        "product_key",
        clean_text("product_name").alias("product_name"),
        clean_text("product_category").alias("category"),
        col("product_price").cast("double").alias("price"),
        col("product_quantity").cast("int").alias("stock_quantity"),
        clean_text("pet_category").alias("pet_category"),
        col("product_weight").cast("double").alias("weight"),
        clean_text("product_color").alias("color"),
        clean_text("product_size").alias("size"),
        clean_text("product_brand").alias("brand"),
        clean_text("product_material").alias("material"),
        clean_text("product_description").alias("description"),
        col("product_rating").cast("double").alias("rating"),
        col("product_reviews").cast("int").alias("reviews"),
        to_date(regexp_replace(col("product_release_date"), "/", "-"), "M-d-yyyy").alias("release_date"),
        to_date(regexp_replace(col("product_expiry_date"), "/", "-"), "M-d-yyyy").alias("expiry_date"),
    ).dropDuplicates(["product_key"])

    dim_stores = sales.select(
        "store_key",
        clean_text("store_name").alias("store_name"),
        clean_text("store_location").alias("location"),
        clean_text("store_city").alias("city"),
        clean_text("store_state").alias("state"),
        clean_text("store_country").alias("country"),
        clean_text("store_phone").alias("phone"),
        clean_text("store_email").alias("email"),
    ).dropDuplicates(["store_key"])

    dim_suppliers = sales.select(
        "supplier_key",
        clean_text("supplier_name").alias("supplier_name"),
        clean_text("supplier_contact").alias("contact"),
        clean_text("supplier_email").alias("email"),
        clean_text("supplier_phone").alias("phone"),
        clean_text("supplier_address").alias("address"),
        clean_text("supplier_city").alias("city"),
        clean_text("supplier_country").alias("country"),
    ).dropDuplicates(["supplier_key"])

    dim_dates = sales.where(col("sale_dt").isNotNull()).select(
        "date_key",
        col("sale_dt").alias("date"),
        year("sale_dt").alias("year"),
        quarter("sale_dt").alias("quarter"),
        month("sale_dt").alias("month"),
        date_format("sale_dt", "MMMM").alias("month_name"),
        dayofmonth("sale_dt").alias("day"),
    ).dropDuplicates(["date_key"])

    fact_sales = sales.select(
        col("raw_id").cast("long").alias("sale_id"),
        "customer_key",
        "seller_key",
        "product_key",
        "store_key",
        "supplier_key",
        "date_key",
        col("sale_quantity").cast("int").alias("quantity"),
        col("sale_total_price").cast("double").alias("total_price"),
        col("product_price").cast("double").alias("unit_price"),
    )

    tables = {
        "dim_customers": dim_customers,
        "dim_sellers": dim_sellers,
        "dim_products": dim_products,
        "dim_stores": dim_stores,
        "dim_suppliers": dim_suppliers,
        "dim_dates": dim_dates,
        "fact_sales": fact_sales,
    }

    for table_name, df in tables.items():
        write_postgres_table(df, table_name)
        print(f"Wrote {table_name}: {df.count()} rows")

    spark.stop()


if __name__ == "__main__":
    main()
