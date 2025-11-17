from dagster import asset
from pyspark.sql import functions as F, Window
from .write import write_delta_layer

@asset(required_resource_keys={"config_resource", "spark_resource"})
def market_data_raw(context):
    """
    Load raw market data CSV from S3 and write it to the Bronze Delta layer.
    Partitioned by date and asset_id.
    """
    cfg = context.resources.config_resource
    spark = context.resources.spark_resource
    
    df = spark.read.csv(cfg["paths"]["market_data"], header=True, inferSchema=True)

    return write_delta_layer(
        context,
        df,
        layer_name="bronze",
        table_name="market_data_raw",
        cfg=cfg,
        partition_cols=["date", "asset_id"]
    )

@asset(required_resource_keys={"config_resource", "spark_resource"})
def positions_raw(context):
    """
    Load raw positions CSV from S3 and write it to the Bronze Delta layer.
    Partitioned by date.
    """
    cfg = context.resources.config_resource
    spark = context.resources.spark_resource
    
    df = spark.read.csv(cfg["paths"]["positions"], header=True, inferSchema=True)

    return write_delta_layer(
        context,
        df,
        layer_name="bronze",
        table_name="positions_raw",
        cfg=cfg,
        partition_cols=["date"]
    )


@asset(required_resource_keys={"config_resource", "spark_resource"})
def market_data_clean(context, market_data_raw: str):
    """
    Clean the raw market data:
    - Remove rows with null or non-positive price
    - Keep only the first source per (date, asset_id)
    Write the result to the Silver Delta layer partitioned by date and ZORDER by asset_id
    """
    cfg = context.resources.config_resource
    spark = context.resources.spark_resource

    market_data_raw_df = spark.read.format("delta").load(market_data_raw)
    df = market_data_raw_df
    df = df.filter("price IS NOT NULL AND price > 0")

    window = Window.partitionBy("date", "asset_id") \
                   .orderBy(
                       F.when(F.col("source") == "market_feed", 1)
                        .otherwise(2)
                    )

    df_ranked = df.withColumn("rank", F.row_number().over(window))
    df_clean = df_ranked.filter("rank = 1").drop("rank")

    s3_path = write_delta_layer(
        context,
        df_clean,
        layer_name="silver",
        table_name="market_data_clean",
        cfg=cfg,
        partition_cols=["date"]
    )

    spark.sql(f"""
            OPTIMIZE delta.`{s3_path}`
            ZORDER BY (asset_id)
        """)

    return s3_path
    

@asset(required_resource_keys={"config_resource", "spark_resource"})
def positions_clean(context, positions_raw: str):
    """
    Select relevant columns from raw positions data:
    Write the cleaned data to the Silver Delta layer partitioned by date and ZORDER by asset_id.
    """
    cfg = context.resources.config_resource
    spark = context.resources.spark_resource

    positions_raw_df = spark.read.format("delta").load(positions_raw)
    df = positions_raw_df
    df_clean = df.select("date", "asset_id", "quantity", "book")

    s3_path = write_delta_layer(
        context,
        df_clean,
        layer_name="silver",
        table_name="positions_clean",
        cfg=cfg,
        partition_cols=["date"]
    )

    spark.sql(f"""
        OPTIMIZE delta.`{s3_path}`
        ZORDER BY (asset_id)
    """)

    return s3_path
    