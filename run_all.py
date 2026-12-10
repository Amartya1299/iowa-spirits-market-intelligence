"""Run every pipeline stage in dependency order."""

from src import (
    build_store_features,
    compare_candidates,
    etl,
    select_k,
    spark_sql_analytics,
    train_segments,
    validate_pipeline,
)
from src.common import PipelineConfig


def main() -> None:
    config = PipelineConfig.from_environment()
    etl.run(config)
    spark_sql_analytics.run(config)
    build_store_features.run(config)
    select_k.run(config)
    compare_candidates.run(config)
    train_segments.run(config)
    validate_pipeline.run(config)


if __name__ == "__main__":
    main()
