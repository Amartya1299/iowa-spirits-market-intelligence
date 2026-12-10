"""Generate side-by-side profiles for the two- and three-cluster candidates."""

from __future__ import annotations

from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.sql import DataFrame, functions as F

from src.common import PipelineConfig, get_spark, write_csv
from src.model_features import prepare_features


def run(config: PipelineConfig | None = None) -> None:
    config = config or PipelineConfig.from_environment()
    spark = get_spark("IowaRetailer-CompareCandidates")
    stores = spark.read.parquet(config.path("gold/store_features"))
    total_stores = stores.count()
    scaled, _ = prepare_features(stores)
    scaled.cache()
    scaled.count()
    evaluator = ClusteringEvaluator(
        predictionCol="cluster_id",
        featuresCol="features",
        metricName="silhouette",
        distanceMeasure="squaredEuclidean",
    )

    candidate_profiles: list[DataFrame] = []
    for k in (2, 3):
        model = KMeans(
            k=k,
            seed=42,
            maxIter=200,
            tol=1e-6,
            featuresCol="features",
            predictionCol="cluster_id",
        ).fit(scaled)
        predictions = model.transform(scaled)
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
        candidate_profiles.append(
            profile.withColumn("k", F.lit(k))
            .withColumn("silhouette", F.lit(silhouette))
            .withColumn("store_share", F.col("store_count") / F.lit(total_stores))
        )

    combined = candidate_profiles[0].unionByName(candidate_profiles[1])
    write_csv(
        combined.orderBy("k", F.desc("median_total_revenue")),
        config.path("model_selection/candidate_profiles_k2_k3"),
    )
    scaled.unpersist()
    print("Saved side-by-side profiles for k=2 and k=3")


if __name__ == "__main__":
    run()
