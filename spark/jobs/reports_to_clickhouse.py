from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, corr, count, lit, max as max_, round, row_number, sum as sum_
from pyspark.sql.window import Window

from common import read_postgres_table, write_clickhouse_table


def main():
    spark = (
        SparkSession.builder.appName("lab2-clickhouse-reports")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    fact = read_postgres_table(spark, "fact_sales")
    products = read_postgres_table(spark, "dim_products").withColumnRenamed("category", "product_category")
    customers = (
        read_postgres_table(spark, "dim_customers")
        .withColumnRenamed("first_name", "customer_first_name")
        .withColumnRenamed("last_name", "customer_last_name")
        .withColumnRenamed("email", "customer_email")
        .withColumnRenamed("country", "customer_country")
    )
    dates = read_postgres_table(spark, "dim_dates")
    stores = (
        read_postgres_table(spark, "dim_stores")
        .withColumnRenamed("city", "store_city")
        .withColumnRenamed("country", "store_country")
    )
    suppliers = (
        read_postgres_table(spark, "dim_suppliers")
        .withColumnRenamed("country", "supplier_country")
    )

    sales = (
        fact.join(products, "product_key", "left")
        .join(customers, "customer_key", "left")
        .join(dates, "date_key", "left")
        .join(stores, "store_key", "left")
        .join(suppliers, "supplier_key", "left")
    )

    product_totals = sales.groupBy("product_key", "product_name", "product_category").agg(
        sum_("quantity").alias("units_sold"),
        round(sum_("total_price"), 2).alias("revenue"),
        round(avg("rating"), 2).alias("avg_rating"),
        max_("reviews").alias("reviews"),
    )
    top_products = product_totals.withColumn(
        "rank_in_section", row_number().over(Window.orderBy(col("units_sold").desc(), col("revenue").desc()))
    ).where(col("rank_in_section") <= 10)
    category_revenue = sales.groupBy("product_category").agg(
        round(sum_("total_price"), 2).alias("revenue"),
        sum_("quantity").alias("units_sold"),
    )
    product_quality = product_totals.select(
        "product_key", "product_name", "product_category", "units_sold", "revenue", "avg_rating", "reviews"
    )
    report_products = (
        top_products.select(
            lit("top_10_products").alias("section"),
            col("rank_in_section"),
            "product_key",
            "product_name",
            "product_category",
            "units_sold",
            "revenue",
            "avg_rating",
            "reviews",
        )
        .unionByName(
            category_revenue.select(
                lit("category_revenue").alias("section"),
                lit(None).cast("int").alias("rank_in_section"),
                lit(None).cast("string").alias("product_key"),
                lit(None).cast("string").alias("product_name"),
                col("product_category"),
                "units_sold",
                "revenue",
                lit(None).cast("double").alias("avg_rating"),
                lit(None).cast("long").alias("reviews"),
            )
        )
        .unionByName(
            product_quality.select(
                lit("product_rating_reviews").alias("section"),
                lit(None).cast("int").alias("rank_in_section"),
                "product_key",
                "product_name",
                "product_category",
                "units_sold",
                "revenue",
                "avg_rating",
                "reviews",
            )
        )
    )
    write_clickhouse_table(report_products, "report_sales_by_products")

    customer_totals = sales.groupBy(
        "customer_key", "customer_first_name", "customer_last_name", "customer_email", "customer_country"
    ).agg(
        count("sale_id").alias("orders"),
        sum_("quantity").alias("units_bought"),
        round(sum_("total_price"), 2).alias("total_spent"),
        round(avg("total_price"), 2).alias("avg_check"),
    )
    top_customers = customer_totals.withColumn(
        "rank_in_section", row_number().over(Window.orderBy(col("total_spent").desc()))
    ).where(col("rank_in_section") <= 10)
    country_distribution = customers.groupBy("customer_country").agg(
        count("customer_key").alias("customers_count")
    )
    report_customers = top_customers.select(
        lit("top_10_customers").alias("section"),
        "rank_in_section",
        "customer_key",
        "customer_first_name",
        "customer_last_name",
        "customer_email",
        "customer_country",
        "orders",
        "units_bought",
        "total_spent",
        "avg_check",
        lit(None).cast("long").alias("customers_count"),
    ).unionByName(
        country_distribution.select(
            lit("customers_by_country").alias("section"),
            lit(None).cast("int").alias("rank_in_section"),
            lit(None).cast("string").alias("customer_key"),
            lit(None).cast("string").alias("customer_first_name"),
            lit(None).cast("string").alias("customer_last_name"),
            lit(None).cast("string").alias("customer_email"),
            "customer_country",
            lit(None).cast("long").alias("orders"),
            lit(None).cast("long").alias("units_bought"),
            lit(None).cast("double").alias("total_spent"),
            lit(None).cast("double").alias("avg_check"),
            "customers_count",
        )
    )
    write_clickhouse_table(report_customers, "report_sales_by_customers")

    report_time = sales.groupBy("year", "month").agg(
        count("sale_id").alias("orders"),
        sum_("quantity").alias("units_sold"),
        round(sum_("total_price"), 2).alias("revenue"),
        round(avg("total_price"), 2).alias("avg_order_value"),
    )
    write_clickhouse_table(report_time, "report_sales_by_time")

    store_totals = sales.groupBy("store_key", "store_name", "store_city", "store_country").agg(
        count("sale_id").alias("orders"),
        sum_("quantity").alias("units_sold"),
        round(sum_("total_price"), 2).alias("revenue"),
        round(avg("total_price"), 2).alias("avg_check"),
    )
    top_stores = store_totals.withColumn(
        "rank_in_section", row_number().over(Window.orderBy(col("revenue").desc()))
    ).where(col("rank_in_section") <= 5)
    store_geo = sales.groupBy("store_city", "store_country").agg(
        count("sale_id").alias("orders"),
        round(sum_("total_price"), 2).alias("revenue"),
    )
    report_stores = top_stores.select(
        lit("top_5_stores").alias("section"),
        "rank_in_section",
        "store_key",
        "store_name",
        "store_city",
        "store_country",
        "orders",
        "units_sold",
        "revenue",
        "avg_check",
    ).unionByName(
        store_geo.select(
            lit("sales_by_store_geo").alias("section"),
            lit(None).cast("int").alias("rank_in_section"),
            lit(None).cast("string").alias("store_key"),
            lit(None).cast("string").alias("store_name"),
            "store_city",
            "store_country",
            "orders",
            lit(None).cast("long").alias("units_sold"),
            "revenue",
            lit(None).cast("double").alias("avg_check"),
        )
    )
    write_clickhouse_table(report_stores, "report_sales_by_stores")

    report_suppliers = sales.groupBy(
        "supplier_key", "supplier_name", "supplier_country"
    ).agg(
        count("sale_id").alias("orders"),
        sum_("quantity").alias("units_sold"),
        round(sum_("total_price"), 2).alias("revenue"),
        round(avg("unit_price"), 2).alias("avg_product_price"),
    )
    report_suppliers = report_suppliers.withColumn(
        "rank_by_revenue", row_number().over(Window.orderBy(col("revenue").desc()))
    )
    write_clickhouse_table(report_suppliers, "report_sales_by_suppliers")

    rating_sales_corr = product_totals.select(corr("avg_rating", "units_sold").alias("rating_sales_correlation"))
    best_worst = product_totals.withColumn(
        "quality_rank", row_number().over(Window.orderBy(col("avg_rating").desc(), col("reviews").desc()))
    ).where(col("quality_rank") <= 10)
    worst = product_totals.withColumn(
        "quality_rank", row_number().over(Window.orderBy(col("avg_rating").asc(), col("reviews").desc()))
    ).where(col("quality_rank") <= 10)
    most_reviewed = product_totals.withColumn(
        "quality_rank", row_number().over(Window.orderBy(col("reviews").desc()))
    ).where(col("quality_rank") <= 10)
    corr_value = rating_sales_corr.collect()[0]["rating_sales_correlation"]
    report_quality = (
        best_worst.select(
            lit("highest_rated_products").alias("section"),
            "quality_rank",
            "product_key",
            "product_name",
            "product_category",
            "units_sold",
            "revenue",
            "avg_rating",
            "reviews",
            lit(corr_value).cast("double").alias("rating_sales_correlation"),
        )
        .unionByName(
            worst.select(
                lit("lowest_rated_products").alias("section"),
                "quality_rank",
                "product_key",
                "product_name",
                "product_category",
                "units_sold",
                "revenue",
                "avg_rating",
                "reviews",
                lit(corr_value).cast("double").alias("rating_sales_correlation"),
            )
        )
        .unionByName(
            most_reviewed.select(
                lit("most_reviewed_products").alias("section"),
                "quality_rank",
                "product_key",
                "product_name",
                "product_category",
                "units_sold",
                "revenue",
                "avg_rating",
                "reviews",
                lit(corr_value).cast("double").alias("rating_sales_correlation"),
            )
        )
    )
    write_clickhouse_table(report_quality, "report_product_quality")

    for table_name in [
        "report_sales_by_products",
        "report_sales_by_customers",
        "report_sales_by_time",
        "report_sales_by_stores",
        "report_sales_by_suppliers",
        "report_product_quality",
    ]:
        print(f"Wrote ClickHouse table {table_name}")

    spark.stop()


if __name__ == "__main__":
    main()
