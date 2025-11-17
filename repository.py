from dagster import Definitions, load_assets_from_modules
from resources.resources import spark_resource, config_resource
import assets.ingest as ingest
import assets.transform as transform
import assets.write as write

defs = Definitions(
    assets=load_assets_from_modules([ingest, transform, write]),
    resources={
        "config_resource": config_resource,
        "spark_resource": spark_resource,
    }
)
