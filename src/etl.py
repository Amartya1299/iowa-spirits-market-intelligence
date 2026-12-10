"""Ingest, validate, and clean Iowa Class E retailer transactions."""

from __future__ import annotations

import re

from pyspark.sql import functions as F

from src.common import PipelineConfig, get_spark, write_csv


RAW_COLUMNS = [
    "invoice_id", "ordered_on", "store_no", "store_name", "store_address",
    "store_city", "store_zip_code", "county_fips_code", "county_name",
    "category_code", "category_name", "vendor_number", "vendor_name",
    "item_no", "im_desc", "pack", "bottle_volume_ml", "sales_bottles",
    "sales_dollars", "sales_liters", "sales_gallons",
]

# Canonical field -> accepted normalized headers.  This covers both the
# project extracts and the original Iowa Data Hub/Socrata CSV labels.
HEADER_ALIASES = {
    "invoice_id": ("invoice_id", "invoice_item_number", "invoice_number"),
    "ordered_on": ("ordered_on", "date", "order_date"),
    "store_no": ("store_no", "store_number"),
    "store_name": ("store_name",),
    "store_address": ("store_address", "address"),
    "store_city": ("store_city", "city"),
    "store_zip_code": ("store_zip_code", "zip_code", "zip"),
    "county_fips_code": ("county_fips_code", "county_number"),
    "county_name": ("county_name", "county"),
    "category_code": ("category_code", "category"),
    "category_name": ("category_name",),
    "vendor_number": ("vendor_number", "vendor_no"),
    "vendor_name": ("vendor_name",),
    "item_no": ("item_no", "item_number"),
    "im_desc": ("im_desc", "item_description"),
    "pack": ("pack",),
    "bottle_volume_ml": ("bottle_volume_ml",),
    "sales_bottles": ("sales_bottles", "bottles_sold"),
    "sales_dollars": ("sales_dollars", "sale_dollars"),
    "sales_liters": ("sales_liters", "volume_sold_liters"),
    "sales_gallons": ("sales_gallons", "volume_sold_gallons"),
}


def normalize_header(value: str) -> str:
    """Convert display labels such as 'Sale (Dollars)' to safe identifiers."""
    return re.sub(r"_+", "_", re.sub(r"[^a-z0-9]+", "_", value.lower())).strip("_")


def select_canonical_columns(raw):
    """Resolve source columns by header name rather than physical position."""
    source_by_normalized_name = {
        normalize_header(column): column for column in raw.columns
    }
    resolved = {}
    for canonical_name in RAW_COLUMNS:
        source_name = next(
            (
                source_by_normalized_name[alias]
                for alias in HEADER_ALIASES[canonical_name]
                if alias in source_by_normalized_name
            ),
            None,
        )
        if source_name is not None:
            resolved[canonical_name] = source_name

    missing_columns = sorted(set(RAW_COLUMNS) - set(resolved))
    if missing_columns:
        raise ValueError(
            "The input CSV files are missing required fields: "
            + ", ".join(missing_columns)
            + ". Detected headers: "
            + ", ".join(raw.columns)
        )
    return raw.select(
        *[F.col(resolved[name]).alias(name) for name in RAW_COLUMNS]
    )


def run(config: PipelineConfig | None = None) -> None:
    config = config or PipelineConfig.from_environment()
    spark = get_spark("IowaRetailer-ETL")

    raw = (
        spark.read.option("header", "true")
        .option("inferSchema", "false")
        .option("mode", "PERMISSIVE")
        .csv(config.input_path)
    )

    # A supplied StructType is applied positionally by Spark's CSV reader.
    # Resolve headers instead, preventing a city such as ANKENY from being
    # assigned to the date field when an export changes its column order.
    raw = select_canonical_columns(raw)

    parsed = (
        raw.withColumn(
            "order_date",
            F.coalesce(
                F.expr("try_to_date(trim(ordered_on), 'yyyy-MM-dd')"),
                F.expr("try_to_date(trim(ordered_on), 'MM/dd/yyyy')"),
            ),
        )
        .withColumn(
            "bottles_sold",
            F.expr("try_cast(trim(sales_bottles) AS DOUBLE)"),
        )
        .withColumn(
            "sales_amount",
            F.expr(
                "try_cast(regexp_replace(trim(sales_dollars), '[$,]', '') AS DOUBLE)"
            ),
        )
        .withColumn(
            "liters_sold",
            F.expr("try_cast(trim(sales_liters) AS DOUBLE)"),
        )
    )

    quality = parsed.agg(
        F.count("*").alias("raw_rows"),
        F.sum(F.when(F.col("order_date").isNull(), 1).otherwise(0)).alias("invalid_dates"),
        F.sum(
            F.when(F.col("store_no").isNull() | (F.trim("store_no") == ""), 1).otherwise(0)
        ).alias("missing_store_numbers"),
        F.sum(F.when(F.coalesce("sales_amount", F.lit(0.0)) <= 0, 1).otherwise(0)).alias("nonpositive_sales"),
        F.sum(F.when(F.coalesce("bottles_sold", F.lit(0.0)) <= 0, 1).otherwise(0)).alias("nonpositive_bottle_counts"),
        F.min("order_date").alias("earliest_date"),
        F.max("order_date").alias("latest_date"),
    )
    write_csv(quality, config.path("audit/data_quality"))

    cleaned = (
        parsed.filter(
            F.col("order_date").isNotNull()
            & F.col("store_no").isNotNull()
            & (F.trim("store_no") != "")
            & (F.col("sales_amount") > 0)
            & (F.col("bottles_sold") > 0)
        )
        .select(
            "invoice_id",
            "order_date",
            F.trim("store_no").alias("store_no"),
            F.trim("store_name").alias("store_name"),
            F.upper(F.trim("store_city")).alias("city"),
            F.trim("store_zip_code").alias("zip_code"),
            F.upper(F.trim("county_name")).alias("county"),
            F.trim("category_code").alias("category_code"),
            F.trim("category_name").alias("category_name"),
            F.trim("vendor_number").alias("vendor_number"),
            F.trim("vendor_name").alias("vendor_name"),
            F.trim("item_no").alias("item_no"),
            F.trim("im_desc").alias("item_description"),
            F.expr("try_cast(trim(bottle_volume_ml) AS DOUBLE)").alias("bottle_volume_ml"),
            "bottles_sold",
            "sales_amount",
            "liters_sold",
            F.year("order_date").alias("order_year"),
        )
    )

    (
        cleaned.repartition("order_year")
        .write.mode("overwrite")
        .partitionBy("order_year")
        .parquet(config.path("silver/sales"))
    )
    print(f"ETL complete: {cleaned.count():,} valid transactions")


if __name__ == "__main__":
    run()
