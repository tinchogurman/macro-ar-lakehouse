"""Bronze: Auto Loader streaming tables over the raw landing Volume.

One table per source. The API body is kept verbatim as a JSON string in
`payload` (StringType on a JSON object keeps the raw text), so bronze never
breaks on upstream schema drift; parsing happens in silver.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

RAW_PATH = spark.conf.get("macro_ar.raw_path")

ENVELOPE_SCHEMA = StructType(
    [
        StructField("source", StringType()),
        StructField("series_key", StringType()),
        StructField("run_id", StringType()),
        StructField("fetched_at", StringType()),
        StructField("ingest_date", StringType()),
        StructField("request", StringType()),
        StructField("payload", StringType()),
    ]
)

SOURCES = {
    "bcra_divisas": "BCRA Estadísticas Cambiarias v1.0 - currency master (raw)",
    "bcra_cambiarias": "BCRA Estadísticas Cambiarias v1.0 - daily quotes (raw)",
    "bcra_monetarias": "BCRA Estadísticas Monetarias v4.0 - catalog + series (raw)",
    "datos_gob_ipc": "datos.gob.ar Series API - IPC nacional (raw)",
}


def _bronze(source: str, comment: str) -> None:
    @dp.table(name=f"bronze_{source}", comment=comment)
    def _table():
        return (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.partitionColumns", "")
            .option("pathGlobFilter", "*.json")
            .schema(ENVELOPE_SCHEMA)
            .load(f"{RAW_PATH}/{source}/")
            .withColumn("fetched_at", F.to_timestamp("fetched_at"))
            .withColumn("ingest_date", F.to_date("ingest_date"))
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_path"))
        )


for _source, _comment in SOURCES.items():
    _bronze(_source, _comment)
