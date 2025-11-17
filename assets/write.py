from pyspark.sql import DataFrame
from dagster import AssetExecutionContext

def write_delta_layer(
    context: AssetExecutionContext, 
    df: DataFrame, 
    layer_name: str, 
    table_name: str, 
    cfg: dict, 
    partition_cols: list = None
):
    """
    Write a Spark DataFrame to a Delta table in S3.

    - Writes in 'overwrite' mode
    - Optionally partitions by specified columns
    - Logs the writing progress and final S3 path

    Args:
        context (AssetExecutionContext): Dagster execution context
        df (DataFrame): Spark DataFrame to write
        layer_name (str): Data layer (bronze/silver/gold)
        table_name (str): Table name
        cfg (dict): Configuration dictionary containing S3 bucket info
        partition_cols (list, optional): Columns to partition by

    Returns:
        str: S3 path where the Delta table was written
    """
    
    s3_path = f"s3a://{cfg['s3']['bucket']}/{layer_name}/{table_name}"
    
    writer = df.write.format("delta").mode("overwrite")
    
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
        context.log.info(f"Writing {layer_name}/{table_name}, partitioned by {', '.join(partition_cols)}")
    else:
        context.log.info(f"Writing {layer_name}/{table_name} (partitioned by)")
        
    writer.save(s3_path)
    context.log.info(f"Success : {layer_name}/{table_name} written to : {s3_path}")
    
    return s3_path