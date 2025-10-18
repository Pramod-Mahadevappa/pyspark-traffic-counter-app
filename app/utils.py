from pyspark.sql import DataFrame
from pyspark.sql.functions import col, date_format, to_timestamp


def select_df(df) -> DataFrame:
    """
    Selects and transforms specific columns from the input DataFrame.

    Args:
        df (DataFrame): Input Spark DataFrame containing at least 'timestamp' and 'vehicle_count' columns.

    Returns:
        DataFrame: A DataFrame with the following columns:
            - 'timestamp': Converted to Spark TimestampType.
            - 'vehicle_count': Cast to integer type.
    """
    return df.select(
        to_timestamp(df.timestamp).alias("timestamp"),
        col("vehicle_count").cast("int"),
    )


def total_cars(df: DataFrame) -> DataFrame:
    """
    Calculates the total number of vehicles by summing the 'vehicle_count' column in the given DataFrame.

    Args:
        df (DataFrame): A PySpark DataFrame containing a 'vehicle_count' column.

    Returns:
        DataFrame: A DataFrame with a single column 'total_vehicles' representing the sum of all vehicle counts.
    """
    return (
        df.groupBy().sum("vehicle_count").withColumnRenamed("sum(vehicle_count)", "total_vehicles")
    )


def total_cars_per_day(df: DataFrame) -> DataFrame:
    """
    Aggregates the total number of vehicles per day from the input DataFrame.

    Args:
        df (DataFrame): A PySpark DataFrame containing at least 'timestamp' and 'vehicle_count' columns.

    Returns:
        DataFrame: A PySpark DataFrame with columns 'date' and 'total_vehicles_per_day',
                   representing the sum of vehicles counted for each day, ordered by date.
    """
    return (
        df.withColumn("date", col("timestamp").cast("date"))
        .groupBy("date")
        .sum("vehicle_count")
        .withColumnRenamed("sum(vehicle_count)", "total_vehicles_per_day")
        .orderBy("date")
    )


def top_3_half_hour(df) -> DataFrame:
    """
    Aggregates vehicle counts by half-hour timestamp and returns the top 3 half-hour periods with the highest total vehicle counts.

    Args:
        df (DataFrame): Input Spark DataFrame containing a 'timestamp' column and a 'vehicle_count' column.

    Returns:
        DataFrame: A Spark DataFrame with the top 3 half-hour timestamps and their corresponding total vehicle counts, sorted in descending order.
    """
    return (
        df.withColumn("timestamp", date_format(df.timestamp, "yyyy-MM-dd'T'HH:mm:ss"))
        .groupBy("timestamp")
        .sum("vehicle_count")
        .withColumnRenamed("sum(vehicle_count)", "top_3_total_vehicles")
        .orderBy(col("top_3_total_vehicles").desc())
        .limit(3)
    )


def least_cars_1_5_hours_window(df: DataFrame, spark) -> DataFrame:
    """
    Identifies the contiguous 1.5-hour window (composed of three consecutive half-hour blocks)
    with the least total vehicle count from the 'traffic_data' table.

    Args:
        df (DataFrame): Input Spark DataFrame containing traffic data. (Note: The function queries the 'traffic_data' table directly.)
        spark (SparkSession): The active Spark session used to execute SQL queries.

    Returns:
        DataFrame: A Spark DataFrame containing the rows within the minimum-sum 1.5-hour window,
        including timestamp, vehicle_count, the sum for the window, and window start/end timestamps.
    """
    return spark.sql(
        """WITH blocks AS (
                            SELECT
                            timestamp AS start_ts,
                            vehicle_count AS c0,
                            LEAD(timestamp, 1) OVER (ORDER BY timestamp) AS t1,
                            LEAD(vehicle_count, 1) OVER (ORDER BY timestamp) AS c1,
                            LEAD(timestamp, 2) OVER (ORDER BY timestamp) AS t2,
                            LEAD(vehicle_count, 2) OVER (ORDER BY timestamp) AS c2
                            FROM traffic_data
                            ),
                            -- keep only truly contiguous half-hour blocks:
                            contiguous_blocks AS (
                            SELECT
                            start_ts,
                            c0, c1, c2,
                            (c0 + c1 + c2) AS block_sum,
                            -- compute concrete block end for convenience
                            (start_ts + INTERVAL 60 MINUTES) AS end_ts
                            FROM blocks
                            WHERE t1 = (start_ts + INTERVAL 30 MINUTES)
                            AND t2 = (start_ts + INTERVAL 60 MINUTES)
                            ),
                            -- choose the minimum-sum block(s)
                            min_block AS (
                            SELECT start_ts, end_ts, block_sum
                            FROM contiguous_blocks
                            WHERE block_sum = (SELECT MIN(block_sum) FROM contiguous_blocks)
                            )
                            -- return the actual 3 rows that compose each minimum block
                            SELECT
                            t.timestamp,
                            t.vehicle_count,
                            mb.block_sum AS least_cars_1_5_hours_sum,
                            mb.start_ts,
                            mb.end_ts
                            FROM traffic_data t
                            JOIN min_block mb
                            ON t.timestamp BETWEEN mb.start_ts AND mb.end_ts
                            ORDER BY mb.start_ts, t.timestamp
                       """
    )
