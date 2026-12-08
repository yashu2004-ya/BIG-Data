from pathlib import Path

import pandas as pd
from pyspark.sql import DataFrame, SparkSession


MAIN_WORKSHEET = "indian_tech_jobs_2026"


def load_dataset(
    spark: SparkSession, dataset_path: str | Path
) -> tuple[pd.DataFrame, DataFrame]:
    path = Path(dataset_path).expanduser()
    if not path.is_file():
        raise FileNotFoundError(f"Dataset file not found: {path}")

    with pd.ExcelFile(path, engine="openpyxl") as workbook:
        if MAIN_WORKSHEET not in workbook.sheet_names:
            available_sheets = ", ".join(workbook.sheet_names)
            raise ValueError(
                f"Worksheet '{MAIN_WORKSHEET}' not found in '{path}'. "
                f"Available worksheets: {available_sheets}"
            )
        pandas_dataframe = pd.read_excel(
            workbook,
            sheet_name=MAIN_WORKSHEET,
        )

    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "false")
    spark_input = pandas_dataframe.copy()
    for column_name in spark_input.select_dtypes(include=["object"]).columns:
        spark_input[column_name] = spark_input[column_name].where(
            spark_input[column_name].notna(),
            None,
        )
    spark_dataframe = spark.createDataFrame(spark_input)
    return pandas_dataframe, spark_dataframe
