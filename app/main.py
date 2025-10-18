import logging
import os

from pyspark.sql import SparkSession

from app.utils import (
    least_cars_1_5_hours_window,
    select_df,
    top_3_half_hour,
    total_cars,
    total_cars_per_day,
)

logging.basicConfig(level=logging.INFO)


def create_spark(app_name: str = "pyspark-docker-sample-with-lint") -> SparkSession:
    """
    Creates and returns a SparkSession with the specified application name.

    Args:
        app_name (str): The name of the Spark application. Defaults to "pyspark-docker-sample-with-lint".

    Returns:
        SparkSession: An active SparkSession object configured to run locally with one thread.
    """
    return SparkSession.builder.master("local[1]").appName(app_name).getOrCreate()


def run(input_path: str):
    """
    Executes the main data processing workflow for traffic data analysis.

    Args:
        input_path (str): Path to the input CSV file containing traffic data.

    Workflow:
        - Initializes a Spark session.
        - Reads traffic data from the specified CSV file.
        - Selects relevant columns from the DataFrame.
        - Calculates total number of cars.
        - Calculates total number of cars per day.
        - Identifies the top 3 half-hour intervals with the highest car counts.
        - Registers the DataFrame as a temporary SQL view.
        - Finds the time window of 1.5 hours with the least number of cars.
        - Logs and displays the results for each analysis step.
        - Stops the Spark session.
    """
    spark = create_spark()
    df = spark.read.option("header", True).csv(input_path)
    df = select_df(df)
    result_total_cars_df = total_cars(df)
    result_total_cars_per_day_df = total_cars_per_day(df)
    result_top_3_half_hour_df = top_3_half_hour(df)
    traffic_data_df = df.createOrReplaceTempView("traffic_data")
    result_least_cars_1_5_hours_window_df = least_cars_1_5_hours_window(traffic_data_df, spark)

    logging.info("Total Cars:")
    result_total_cars_df.show(truncate=False)

    logging.info("Total Cars per Day:")
    result_total_cars_per_day_df.show(truncate=False)

    logging.info("top 3 half hour count:")
    result_top_3_half_hour_df.show(truncate=False)

    logging.info("Least cars in 1.5 hour window:")
    result_least_cars_1_5_hours_window_df.show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    INPUT = os.environ.get("INPUT_PATH", "/app/data/sample.csv")
    run(INPUT)
