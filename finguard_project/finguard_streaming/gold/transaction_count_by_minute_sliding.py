from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
from pyspark.sql import functions as F


@dp.table(
    name="finguard.gold.transaction_count_by_minute_sliding",
    comment="total count of transactions by minute",
)
def transaction_count_by_minute_sliding() -> DataFrame:
    transactions = spark.readStream.table("finguard.silver.transactions")

    transaction_with_watermark = transactions.withWatermark("transaction_timestamp", "10 minutes")

    agg_df = (transaction_with_watermark.groupBy(
        F.window("transaction_timestamp", "10 minutes", "1 minute")
    ).agg(
        F.count("*").alias("transaction_count")
    ).select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.col("transaction_count")
        )
    )
    return agg_df