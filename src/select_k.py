"""Evaluate a defensible K-Means candidate range with MLlib."""

from __future__ import annotations

import math

from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.sql import Row, functions as F

from src.common import PipelineConfig, get_spark, write_csv
from src.model_features import prepare_features


def run(config: PipelineConfig | None = None) -> None:
    config = config or PipelineConfig.from_environment()
    spark = get_spark("IowaRetailer-SelectK")
    stores = spark.read.parquet(config.path("gold/store_features"))
    store_count = stores.count()
    minimum_cluster_size = max(30, math.ceil(store_count * 0.02))
    scaled, _ = prepare_features(stores)
    scaled.cache()
    scaled.count()

    evaluator = ClusteringEvaluator(
        predictionCol="prediction",
        featuresCol="features",
        metricName="silhouette",
        distanceMeasure="squaredEuclidean",
    )
    results = []
    for k in range(config.minimum_k, config.maximum_k + 1):
        model = KMeans(
            k=k,
            seed=42,
            maxIter=100,
            tol=1e-5,
            featuresCol="features",
            predictionCol="prediction",
        ).fit(scaled)
        predictions = model.transform(scaled)
        smallest_cluster = (
            predictions.groupBy("prediction").count().agg(F.min("count")).first()[0]
        )
        results.append(
            Row(
                k=k,
                silhouette=float(evaluator.evaluate(predictions)),
                wcss=float(model.summary.trainingCost),
                smallest_cluster_stores=int(smallest_cluster),
                smallest_cluster_share=float(smallest_cluster / store_count),
                eligible=bool(smallest_cluster >= minimum_cluster_size),
            )
        )

    result_df = spark.createDataFrame(results)
    eligible = result_df.filter("eligible = true")
    if eligible.limit(1).count() == 0:
        raise RuntimeError(
            f"No k produced a cluster with at least {minimum_cluster_size} stores"
        )
    selected = eligible.orderBy(F.desc("silhouette"), F.asc("k")).first()
    selected_k = int(selected["k"])
    result_df = result_df.withColumn("selected", F.col("k") == selected_k)

    write_csv(result_df.orderBy("k"), config.path("model_selection/k_selection"))
    (
        spark.createDataFrame(
            [Row(
                selected_k=selected_k,
                silhouette=float(selected["silhouette"]),
                minimum_cluster_size=minimum_cluster_size,
                selection_rule=(
                    "Highest silhouette among candidates whose smallest cluster "
                    "contains at least 2% of eligible stores, minimum 30."
                ),
            )]
        )
        .coalesce(1)
        .write.mode("overwrite")
        .json(config.path("model_selection/selected_k"))
    )
    scaled.unpersist()
    print(f"Selected k={selected_k}; silhouette={selected['silhouette']:.4f}")


if __name__ == "__main__":
    run()
