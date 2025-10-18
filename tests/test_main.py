import pytest
from pyspark.sql import Row, SparkSession

from app.utils import (
    least_cars_1_5_hours_window,
    select_df,
    top_3_half_hour,
    total_cars,
    total_cars_per_day,
)


@pytest.fixture(scope="module")
def spark():
    spark = SparkSession.builder.master("local[1]").appName("test").getOrCreate()
    yield spark
    spark.stop()


def test_select_df(spark):
    data = [("2024-06-01 10:00:00", "5"), ("2024-06-01 10:30:00", "10")]
    columns = ["timestamp", "vehicle_count"]
    df = spark.createDataFrame(data, columns)
    result = select_df(df)
    assert set(result.columns) == {"timestamp", "vehicle_count"}
    rows = result.collect()
    assert rows[0]["vehicle_count"] == 5
    assert rows[1]["vehicle_count"] == 10
    assert str(rows[0]["timestamp"]) == "2024-06-01 10:00:00"


def test_total(spark):
    data = [
        Row(timestamp="2024-06-01 10:00:00", vehicle_count=5),
        Row(timestamp="2024-06-01 10:30:00", vehicle_count=10),
        Row(timestamp="2024-06-01 11:00:00", vehicle_count=15),
    ]
    df = spark.createDataFrame(data)
    result_df = total_cars(df)
    result = result_df.collect()
    assert len(result) == 1
    assert result[0]["total_vehicles"] == 30


def test_total_cars_per_day(spark):
    data = [
        Row(timestamp="2024-06-01 08:00:00", vehicle_count=5),
        Row(timestamp="2024-06-01 09:00:00", vehicle_count=3),
        Row(timestamp="2024-06-02 10:00:00", vehicle_count=7),
        Row(timestamp="2024-06-01 10:30:00", vehicle_count=2),
    ]
    df = spark.createDataFrame(data)
    result_df = total_cars_per_day(df)
    result = {row["date"].isoformat(): row["total_vehicles_per_day"] for row in result_df.collect()}
    assert result == {
        "2024-06-01": 10,  # 5 + 3 + 2
        "2024-06-02": 7,
    }


def test_top_3_half_hour(spark):
    data = [
        Row(timestamp="2024-06-01T10:00:00", vehicle_count=5),
        Row(timestamp="2024-06-01T10:30:00", vehicle_count=10),
        Row(timestamp="2024-06-01T11:00:00", vehicle_count=20),
        Row(timestamp="2024-06-01T11:30:00", vehicle_count=15),
        Row(timestamp="2024-06-01T12:00:00", vehicle_count=8),
    ]
    df = spark.createDataFrame(data)
    result_df = top_3_half_hour(df)
    result = result_df.collect()
    # Should return top 3 half-hour slots by vehicle_count
    assert len(result) == 3
    counts = [row.top_3_total_vehicles for row in result]
    assert counts == sorted(counts, reverse=True)
    # Check that the top count is correct
    assert counts[0] == 20


def prepare_traffic_data_table(spark, data):
    df = spark.createDataFrame(data)
    df.createOrReplaceTempView("traffic_data")
    return df


def test_least_cars_1_5_hours_window_basic(spark):
    data = [
        Row(timestamp="2024-06-01 10:00:00", vehicle_count=5),
        Row(timestamp="2024-06-01 10:30:00", vehicle_count=10),
        Row(timestamp="2024-06-01 11:00:00", vehicle_count=15),
        Row(timestamp="2024-06-01 11:30:00", vehicle_count=20),
        Row(timestamp="2024-06-01 12:00:00", vehicle_count=25),
        Row(timestamp="2024-06-01 12:30:00", vehicle_count=30),
    ]
    prepare_traffic_data_table(spark, data)
    result_df = least_cars_1_5_hours_window(None, spark)
    result = result_df.collect()
    # The minimum sum window is the first 3 rows: 5+10+15=30
    assert all(row.least_cars_1_5_hours_sum == 30 for row in result[:3])
    assert result[0].timestamp == "2024-06-01 10:00:00"
    assert result[1].timestamp == "2024-06-01 10:30:00"
    assert result[2].timestamp == "2024-06-01 11:00:00"
