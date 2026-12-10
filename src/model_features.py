"""Consistent MLlib feature preparation shared by selection and training."""

from __future__ import annotations

from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import DataFrame, functions as F


FEATURE_COLUMNS = [
    "recency_days",
    "transactions_per_active_month",
    "total_revenue",
    "avg_order_value",
    "total_bottles",
    "category_count",
    "vendor_count",
]


def prepare_features(store_features: DataFrame):
    """Log-transform skewed nonnegative metrics, then standardize them."""
    transformed = store_features
    model_columns = []
    for column in FEATURE_COLUMNS:
        output_column = f"model_{column}"
        transformed = transformed.withColumn(
            output_column,
            F.log1p(F.greatest(F.col(column).cast("double"), F.lit(0.0))),
        )
        model_columns.append(output_column)

    assembler = VectorAssembler(
        inputCols=model_columns,
        outputCol="unscaled_features",
        handleInvalid="error",
    )
    assembled = assembler.transform(transformed)
    scaler = StandardScaler(
        inputCol="unscaled_features",
        outputCol="features",
        withStd=True,
        withMean=True,
    )
    scaler_model = scaler.fit(assembled)
    return scaler_model.transform(assembled), scaler_model
