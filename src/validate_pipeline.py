"""Validate final outputs before they are used in Power BI or the README."""

from __future__ import annotations

from pyspark.sql import functions as F

from src.common import PipelineConfig, get_spark


def run(config: PipelineConfig | None = None) -> None:
    config = config or PipelineConfig.from_environment()
    spark = get_spark("IowaRetailer-Validate")
    stores = spark.read.parquet(config.path("gold/store_features"))
    segments = spark.read.parquet(config.path("gold/store_segments"))
    selection = spark.read.json(config.path("model_selection/selected_k"))
    summary = spark.read.json(config.path("audit/model_summary"))

    store_count = stores.count()
    segment_count = segments.count()
    assert store_count > 0
    assert store_count == segment_count
    assert segments.filter(F.col("segment").isNull()).count() == 0
    assert int(selection.first()["selected_k"]) == int(summary.first()["selected_k"])
    assert float(summary.first()["silhouette"]) > -1.0
    print(f"Pipeline validation PASS: {store_count:,} retailers")


if __name__ == "__main__":
    run()
