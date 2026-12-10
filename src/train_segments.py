"""Train the selected MLlib model and produce retailer segment profiles."""

from __future__ import annotations

from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.sql import Window, functions as F

from src.common import PipelineConfig, get_spark, write_csv
from src.model_features import prepare_features


def run(config: PipelineConfig | None = None) -> None:
    config = config or PipelineConfig.from_environment()
    spark = get_spark("IowaRetailer-TrainSegments")
    stores = spark.read.parquet(config.path("gold/store_features"))
    selection = spark.read.json(config.path("model_selection/selected_k"))
    selected_k = int(selection.select("selected_k").first()[0])
    total_stores = stores.count()
    scaled, scaler_model = prepare_features(stores)

    model = KMeans(
        k=selected_k,
        seed=42,
        maxIter=200,
        tol=1e-6,
        featuresCol="features",
        predictionCol="cluster_id",
    ).fit(scaled)
    predictions = model.transform(scaled)
    evaluator = ClusteringEvaluator(
        predictionCol="cluster_id",
        featuresCol="features",
        metricName="silhouette",
        distanceMeasure="squaredEuclidean",
    )
    silhouette = float(evaluator.evaluate(predictions))

    profile = predictions.groupBy("cluster_id").agg(
        F.count("*").alias("store_count"),
        F.expr("percentile_approx(recency_days, 0.5)").alias("median_recency_days"),
        F.expr("percentile_approx(transactions_per_active_month, 0.5)").alias("median_transactions_per_month"),
        F.expr("percentile_approx(total_revenue, 0.5)").alias("median_total_revenue"),
        F.expr("percentile_approx(avg_order_value, 0.5)").alias("median_order_value"),
        F.expr("percentile_approx(total_bottles, 0.5)").alias("median_total_bottles"),
        F.expr("percentile_approx(category_count, 0.5)").alias("median_category_count"),
        F.expr("percentile_approx(vendor_count, 0.5)").alias("median_vendor_count"),
    )
    profile = (
        profile.withColumn(
            "revenue_rank",
            F.row_number().over(Window.orderBy(F.desc("median_total_revenue"))),
        )
        .withColumn(
            "segment",
            F.concat(
                F.lit("S"),
                F.col("revenue_rank").cast("string"),
                F.lit(" - Revenue rank "),
                F.col("revenue_rank").cast("string"),
                F.lit(f" of {selected_k}"),
            ),
        )
        .withColumn("store_share", F.col("store_count") / F.lit(total_stores))
    )
    labeled = predictions.join(profile.select("cluster_id", "segment"), "cluster_id")

    labeled.write.mode("overwrite").parquet(config.path("gold/store_segments"))
    write_csv(
        labeled.select(
            "store_no", "store_name", "city", "county", "segment",
            "recency_days", "transactions_per_active_month", "total_revenue",
            "avg_order_value", "total_bottles", "category_count", "vendor_count",
        ),
        config.path("powerbi/store_segments"),
    )
    write_csv(profile.orderBy("revenue_rank"), config.path("powerbi/segment_profiles"))
    scaler_model.write().overwrite().save(config.path("models/standard_scaler"))
    model.write().overwrite().save(config.path("models/kmeans"))

    summary = spark.createDataFrame(
        [(selected_k, silhouette, float(model.summary.trainingCost), total_stores)],
        ["selected_k", "silhouette", "wcss", "eligible_stores"],
    )
    summary.coalesce(1).write.mode("overwrite").json(config.path("audit/model_summary"))
    print(f"Final model complete: k={selected_k}, silhouette={silhouette:.4f}")


if __name__ == "__main__":
    run()
