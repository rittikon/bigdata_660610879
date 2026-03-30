from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def filter_valid_transactions(df: DataFrame) -> DataFrame:
    df = df.withColumn("amount", F.col("amount").cast("double"))
    
    return df.filter(
        (F.col("amount").isNotNull()) &
        (F.col("date").between("2016-01-01", "2025-12-31"))
    )

def categorize_spending(df: DataFrame) -> DataFrame:
    abs_amount = F.abs(F.col("amount"))
    
    return df.withColumn(
        "spending_tier",
        F.when(abs_amount < 10, "micro")
         .when((abs_amount >= 10) & (abs_amount < 50), "small")
         .when((abs_amount >= 50) & (abs_amount < 200), "medium")
         .otherwise("large")
    )

def enrich_with_lookups(df: DataFrame, df_categories: DataFrame, df_merchants: DataFrame) -> DataFrame:
    return df.join(df_categories, "category_id", "left") \
             .join(df_merchants, "merchant_id", "left")