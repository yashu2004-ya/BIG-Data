import os
import sys
from pathlib import Path

import pyspark
from pyspark.sql import SparkSession


def create_spark_session() -> SparkSession:
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ.setdefault("SPARK_HOME", str(Path(pyspark.__file__).resolve().parent))
    spark = SparkSession.builder.appName("Indian_IT_Job_Market_Analysis").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
