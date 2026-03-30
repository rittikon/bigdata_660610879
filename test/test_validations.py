import pytest
from pyspark.sql import SparkSession
from src.etl.transformations import filter_valid_transactions

@pytest.fixture
def spark():
    return SparkSession.builder \
        .master("local[*]") \
        .appName("ValidationTests") \
        .getOrCreate()

def test_filter_removes_null_amounts(spark):
    data = [
        ("TXN001", "2023-01-01", "100.50"),
        ("TXN002", "2023-01-02", None), 
    ]
    df = spark.createDataFrame(data, ["transaction_id", "date", "amount"])
    
    result_df = filter_valid_transactions(df)
    
    assert result_df.count() == 1
    assert result_df.filter(result_df.amount.isNull()).count() == 0

def test_filter_removes_out_of_range_dates(spark):

    data = [
        ("TXN_VALID", "2020-05-20", "50.0"),
        ("TXN_BEFORE", "2015-12-31", "20.0"), 
        ("TXN_AFTER", "2026-01-01", "30.0")    
    ]
    df = spark.createDataFrame(data, ["transaction_id", "date", "amount"])
    
    result_df = filter_valid_transactions(df)
    
    assert result_df.count() == 1
    assert result_df.collect()[0]["transaction_id"] == "TXN_VALID"

def test_keep_negative_amounts(spark):



    data = [
        ("TXN_REFUND", "2024-10-10", "-500.0"),
        ("TXN_NORMAL", "2024-10-11", "150.0")
    ]
    df = spark.createDataFrame(data, ["transaction_id", "date", "amount"])
    
    result_df = filter_valid_transactions(df)
    

    assert result_df.count() == 2