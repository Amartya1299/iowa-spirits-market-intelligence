"""Aggregate transactions into retailer behavioral features."""

from __future__ import annotations

from pyspark.sql import functions as F

from src.common import PipelineConfig, get_spark, write_csv


def run(config: PipelineConfig | None = None) -> None:
    config = config or PipelineConfig.from_environment()
    spark = get_spark("IowaRetailer-Features")
    sales = spark.read.parquet(config.path("silver/sales"))
    analysis_date = sales.agg(F.max("order_date")).first()[0]

    features = (
        sales.groupBy("store_no")
        .agg(
            F.max_by("store_name", "order_date").alias("store_name"),
            F.max_by("city", "order_date").alias("city"),
            F.max_by("county", "order_date").alias("county"),
            F.datediff(F.lit(analysis_date), F.max("order_date")).alias("recency_days"),
            F.count("*").alias("transaction_count"),
            F.countDistinct(F.date_trunc("month", "order_date")).alias("active_months"),
            F.round(F.sum("sales_amount"), 2).alias("total_revenue"),
            F.round(F.avg("sales_amount"), 2).alias("avg_order_value"),
            F.round(F.sum("bottles_sold"), 0).alias("total_bottles"),
            F.round(F.sum("liters_sold"), 2).alias("total_liters"),
            F.countDistinct("category_name").alias("category_count"),
            F.countDistinct("vendor_name").alias("vendor_count"),
            F.min("order_date").alias("first_purchase_date"),
            F.max("order_date").alias("last_purchase_date"),
        )
        .filter(F.col("transaction_count") >= config.minimum_transactions)
        .withColumn(
            "transactions_per_active_month",
            F.col("transaction_count") / F.col("active_months"),
        )
    )

    features.write.mode("overwrite").parquet(config.path("gold/store_features"))
    write_csv(features, config.path("powerbi/store_features"))
    print(f"Store features complete: {features.count():,} eligible retailers")


if __name__ == "__main__":
    run()
