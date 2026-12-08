import sys
from pathlib import Path

from src.load_dataset import load_dataset
from src.spark_session import create_spark_session


EXPECTED_RECORD_COUNT = 23_201
EXPECTED_COLUMN_COUNT = 32
DATASET_PATH = (
    Path(__file__).resolve().parent
    / "dataset"
    / "indian_tech_jobs_2026.xlsx"
)


def main() -> int:
    spark = create_spark_session()
    try:
        try:
            pandas_dataframe, spark_dataframe = load_dataset(spark, DATASET_PATH)
        except (FileNotFoundError, ValueError) as error:
            print(f"Dataset loading failed: {error}", file=sys.stderr)
            return 1

        print("First 10 records:")
        spark_dataframe.show(10, truncate=False)

        pandas_record_count = len(pandas_dataframe)
        spark_record_count = spark_dataframe.count()
        column_names = spark_dataframe.columns
        column_count = len(column_names)
        column_names_unique = len(column_names) == len(set(column_names))

        print(f"Total record count: {spark_record_count:,}")
        print(f"Total number of columns: {column_count}")
        print(f"Column names: {column_names}")

        print("Complete Spark DataFrame schema:")
        spark_dataframe.printSchema()

        print("Data types:")
        for column_name, data_type in spark_dataframe.dtypes:
            print(f"{column_name}: {data_type}")

        validations = {
            f"Expected record count ({EXPECTED_RECORD_COUNT:,})": (
                spark_record_count == EXPECTED_RECORD_COUNT
            ),
            f"Expected column count ({EXPECTED_COLUMN_COUNT})": (
                column_count == EXPECTED_COLUMN_COUNT
            ),
            "Column names are unique": column_names_unique,
            "Spark count matches Pandas count": (
                spark_record_count == pandas_record_count
            ),
        }

        print("Validation results:")
        for description, passed in validations.items():
            print(f"{'PASS' if passed else 'FAIL'}: {description}")

        validation_passed = all(validations.values())
        print(f"Overall validation: {'PASSED' if validation_passed else 'FAILED'}")
        return 0 if validation_passed else 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
