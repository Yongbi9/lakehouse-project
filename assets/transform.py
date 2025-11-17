from dagster import asset
from pyspark.sql import functions as F
from .write import write_delta_layer

@asset(required_resource_keys={"config_resource", "spark_resource"})
def daily_exposure(context, market_data_clean: str, positions_clean: str):
    """
    Compute daily exposure by joining cleaned market data and positions
    
    - Join on 'date' and 'asset_id'
    - Calculate exposure = price * quantity
    - Select relevant columns: date, asset_id, book, exposure
    - Write the result to the Gold Delta layer
    - Partition by 'date' and 'book'
    - Optimize and ZORDER by 'asset_id'
    
    Returns:
        str: S3 path to the written Delta table
    """

    cfg = context.resources.config_resource
    spark = context.resources.spark_resource

    market_data_clean_df = spark.read.format("delta").load(market_data_clean)
    positions_clean_df = spark.read.format("delta").load(positions_clean)

    exposure_df = market_data_clean_df.join(positions_clean_df,
        ["date", "asset_id"],
        "inner"
    ) \
    .withColumn("exposure", F.col("price") * F.col("quantity")) \
    .select("date", "asset_id", "book", "exposure")

    partition_cols = ["date", "book"] 

    s3_path = write_delta_layer(
        context,
        exposure_df,
        layer_name="gold",
        table_name="daily_exposure", 
        cfg=cfg,
        partition_cols=partition_cols
    )

    spark.sql(f"""
        OPTIMIZE delta.`{s3_path}`
        ZORDER BY (asset_id)
    """)

    return s3_path
    