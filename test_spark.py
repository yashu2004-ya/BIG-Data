from src.spark_session import create_spark_session


def main() -> None:
    spark = create_spark_session()
    try:
        print(f"Spark version: {spark.version}")
        data = [(1, "Python"), (2, "SQL"), (3, "PySpark")]
        dataframe = spark.createDataFrame(data, ["id", "skill"])
        dataframe.show()

        row_count = dataframe.count()
        print(f"DataFrame count: {row_count}")
        if row_count != 3:
            raise AssertionError(f"Expected 3 records, got {row_count}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
