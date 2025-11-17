from dagster import resource
import yaml
from pyspark.sql import SparkSession
import os
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()

@resource
def config_resource(context):
    """
    Load and return configuration from 'config/local.yaml'
    - Returns the configuration as a Python dictionary

    Raises:
        FileNotFoundError: if the YAML file is not found
    """
    current_file_path = Path(__file__)
    config_file_path = current_file_path.parent.parent / "config" / "local.yaml"    
    absolute_config_path = config_file_path.resolve()

    try:
        with open(absolute_config_path, "r") as f:
            raw = f.read()

        raw = raw.replace("${MINIO_ROOT_USER}", os.environ.get("MINIO_ROOT_USER"))
        raw = raw.replace("${MINIO_ROOT_PASSWORD}", os.environ.get("MINIO_ROOT_PASSWORD"))

        config_data = yaml.safe_load(raw)

        yield config_data
        
    except FileNotFoundError:
        # Fournit un message d'erreur clair avec le chemin absolu échoué
        raise FileNotFoundError(
            f"Fichier non trouvé : {absolute_config_path}"
        )

@resource
def spark_resource(context):
    """
    Create and yield a SparkSession configured for Delta Lake and S3 (MinIO)

    - Loads required Delta and Hadoop packages
    - Configures S3A for MinIO
    - Enables Delta Lake extensions and catalog
    - Yields the SparkSession for use in Dagster assets
    - Stops the SparkSession after use
    """

    MINIO_ROOT_USER = os.environ.get("MINIO_ROOT_USER")
    MINIO_ROOT_PASSWORD = os.environ.get("MINIO_ROOT_PASSWORD")
    HADOOP_VERSION = "3.3.4" 
    DELTA_VERSION = "3.2.0"

    # Liste des packages nécessaires
    packages = [
        f"io.delta:delta-spark_2.12:{DELTA_VERSION}",
        f"org.apache.hadoop:hadoop-aws:{HADOOP_VERSION}",
        "com.amazonaws:aws-java-sdk-bundle:1.12.262"
    ]
    
    builder = (
        SparkSession.builder
            .appName("lakehouse_ingest")
            .config("spark.jars.packages", ",".join(packages))
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.hadoop.fs.s3a.endpoint", "http://127.0.0.1:9000")
            .config("spark.hadoop.fs.s3a.access.key", MINIO_ROOT_USER)
            .config("spark.hadoop.fs.s3a.secret.key", MINIO_ROOT_PASSWORD)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    )

    spark = builder.getOrCreate()
    try:
        yield spark
    finally:
        spark.stop()