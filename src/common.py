"""Shared configuration and I/O helpers for Spark and Databricks."""

from __future__ import annotations

import os
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession


@dataclass(frozen=True)
class PipelineConfig:
    input_path: str
    output_root: str
    minimum_transactions: int = 12
    minimum_k: int = 2
    maximum_k: int = 8

    @classmethod
    def from_environment(cls) -> "PipelineConfig":
        return cls(
            input_path=os.getenv("IOWA_INPUT_PATH", "/Volumes/iowa/project/raw/*.csv"),
            output_root=os.getenv("IOWA_OUTPUT_ROOT", "/Volumes/iowa/project/output"),
            minimum_transactions=int(os.getenv("IOWA_MIN_TRANSACTIONS", "12")),
            minimum_k=int(os.getenv("IOWA_MIN_K", "2")),
            maximum_k=int(os.getenv("IOWA_MAX_K", "8")),
        )

    def path(self, suffix: str) -> str:
        return f"{self.output_root.rstrip('/')}/{suffix.lstrip('/')}"


def get_spark(app_name: str) -> SparkSession:
    """Reuse Databricks' session or create one under spark-submit."""
    # Serverless Databricks uses Spark Connect and intentionally does not
    # expose ``spark.sparkContext``.  Keeping this helper on the SparkSession
    # API makes the same pipeline work on serverless and conventional Spark.
    return SparkSession.builder.appName(app_name).getOrCreate()


def write_csv(dataframe: DataFrame, path: str) -> None:
    """Write a small Power BI table with a header."""
    (
        dataframe.coalesce(1)
        .write.mode("overwrite")
        .option("header", "true")
        .csv(path)
    )
