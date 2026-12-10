"""Create Power BI-ready market tables using Spark SQL."""

from __future__ import annotations

from src.common import PipelineConfig, get_spark, write_csv


QUERIES = {
    "market_summary": """
        SELECT count(*) AS transactions,
               round(sum(sales_amount), 2) AS revenue,
               round(sum(bottles_sold), 0) AS bottles,
               round(sum(liters_sold), 2) AS liters,
               count(DISTINCT store_no) AS stores,
               count(DISTINCT vendor_name) AS vendors,
               count(DISTINCT category_name) AS categories,
               count(DISTINCT county) AS counties
        FROM sales
    """,
    "monthly_sales": """
        SELECT CAST(date_trunc('month', order_date) AS DATE) AS month,
               round(sum(sales_amount), 2) AS revenue,
               round(sum(bottles_sold), 0) AS bottles,
               count(*) AS transactions
        FROM sales GROUP BY date_trunc('month', order_date) ORDER BY month
    """,
    "top_counties": """
        SELECT county, round(sum(sales_amount), 2) AS revenue,
               round(sum(bottles_sold), 0) AS bottles,
               count(DISTINCT store_no) AS stores
        FROM sales WHERE county IS NOT NULL AND county != ''
        GROUP BY county ORDER BY revenue DESC LIMIT 25
    """,
    "top_categories": """
        SELECT category_name, round(sum(sales_amount), 2) AS revenue,
               round(sum(bottles_sold), 0) AS bottles,
               count(DISTINCT store_no) AS stores
        FROM sales WHERE category_name IS NOT NULL AND category_name != ''
        GROUP BY category_name ORDER BY revenue DESC LIMIT 25
    """,
    "top_vendors": """
        SELECT vendor_name, round(sum(sales_amount), 2) AS revenue,
               round(sum(bottles_sold), 0) AS bottles,
               count(DISTINCT store_no) AS stores
        FROM sales WHERE vendor_name IS NOT NULL AND vendor_name != ''
        GROUP BY vendor_name ORDER BY revenue DESC LIMIT 25
    """,
    "top_stores": """
        SELECT store_no, max_by(store_name, order_date) AS store_name,
               max_by(city, order_date) AS city,
               max_by(county, order_date) AS county,
               round(sum(sales_amount), 2) AS revenue,
               round(sum(bottles_sold), 0) AS bottles,
               count(*) AS transactions
        FROM sales GROUP BY store_no ORDER BY revenue DESC LIMIT 25
    """,
}


def run(config: PipelineConfig | None = None) -> None:
    config = config or PipelineConfig.from_environment()
    spark = get_spark("IowaRetailer-SparkSQL")
    sales = spark.read.parquet(config.path("silver/sales"))
    sales.createOrReplaceTempView("sales")

    for name, query in QUERIES.items():
        result = spark.sql(query)
        write_csv(result, config.path(f"powerbi/{name}"))
        print(f"Saved Spark SQL output: {name}")


if __name__ == "__main__":
    run()
