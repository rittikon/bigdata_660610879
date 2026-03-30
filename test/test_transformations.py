import pytest
from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import SparkSession
from src.etl.transformations import categorize_spending, filter_valid_transactions

@pytest.fixture
def spark():
    return SparkSession.builder.master("local[*]").appName("Tests").getOrCreate()
def test_categorize_spending_tiers(spark):
    data = [
        ("TXN1", 5.0),    
        ("TXN2", 25.0),   
        ("TXN3", 100.0),  
        ("TXN4", 250.0),  
        ("TXN5", -15.0)   
    ]
    df = spark.createDataFrame(data, ["transaction_id", "amount"])
    
    result_df = categorize_spending(df)
    
    expected_data = [
        ("TXN1", 5.0, "micro"),
        ("TXN2", 25.0, "small"),
        ("TXN3", 100.0, "medium"),
        ("TXN4", 250.0, "large"),
        ("TXN5", -15.0, "small")
    ]
    expected_df = spark.createDataFrame(expected_data, ["transaction_id", "amount", "spending_tier"])
    
    assert_df_equality(result_df, expected_df, ignore_nullable=True)

def test_filter_valid_transactions_date_range(spark):
    data = [
        ("TXN_OK", "2020-01-01", "100.0"),
        ("TXN_OLD", "2010-01-01", "50.0"), 
        ("TXN_NULL", "2022-05-01", None)    
    ]
    df = spark.createDataFrame(data, ["transaction_id", "date", "amount"])
    
    result_df = filter_valid_transactions(df)
    
    assert result_df.count() == 1
    assert result_df.collect()[0]["transaction_id"] == "TXN_OK"