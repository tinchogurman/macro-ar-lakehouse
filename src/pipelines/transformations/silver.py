"""Silver: typed, validated, one row per (series, date).

Each source is parsed in a temporary view carrying the expectations, then
upserted with AUTO CDC (SCD type 1) keyed on (series, date) and sequenced by
`fetched_at`, so re-fetches, overlapping backfills and lookback windows
deduplicate naturally and the latest revision wins.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

VALID_DATE = "obs_date IS NOT NULL AND obs_date >= DATE'1990-01-01' AND obs_date <= current_date()"

FX_SCHEMA = (
    "STRUCT<results: ARRAY<STRUCT<fecha: STRING, detalle: ARRAY<STRUCT<"
    "codigoMoneda: STRING, descripcion: STRING, tipoPase: DOUBLE, tipoCotizacion: DOUBLE>>>>>"
)
CCY_SCHEMA = "STRUCT<results: ARRAY<STRUCT<codigo: STRING, denominacion: STRING>>>"
MON_SCHEMA = (
    "STRUCT<results: ARRAY<STRUCT<idVariable: BIGINT, "
    "detalle: ARRAY<STRUCT<fecha: STRING, valor: DOUBLE>>>>>"
)
IPC_SCHEMA = "STRUCT<data: ARRAY<ARRAY<STRING>>>"


# ---------------------------------------------------------------- FX quotes
@dp.temporary_view(name="v_fx_quotes")
@dp.expect_or_drop("currency_not_null", "currency_code IS NOT NULL")
@dp.expect_or_drop("valid_date", VALID_DATE)
@dp.expect_or_drop("positive_fx", "fx_ars > 0")
def v_fx_quotes():
    return (
        spark.readStream.table("bronze_bcra_cambiarias")
        .select(
            "fetched_at",
            "_source_file",
            F.explode(F.from_json("payload", FX_SCHEMA)["results"]).alias("r"),
        )
        .select(
            "fetched_at",
            "_source_file",
            F.to_date(F.col("r.fecha")).alias("obs_date"),
            F.explode("r.detalle").alias("d"),
        )
        .select(
            F.upper(F.trim("d.codigoMoneda")).alias("currency_code"),
            "obs_date",
            F.trim("d.descripcion").alias("currency_name"),
            F.col("d.tipoCotizacion").alias("fx_ars"),
            F.col("d.tipoPase").alias("usd_cross"),
            "fetched_at",
            "_source_file",
        )
    )


dp.create_streaming_table(
    "silver_fx_quotes",
    comment="BCRA daily FX quotes (ARS per unit), one row per (currency_code, obs_date)",
)
dp.create_auto_cdc_flow(
    target="silver_fx_quotes",
    source="v_fx_quotes",
    keys=["currency_code", "obs_date"],
    sequence_by=F.col("fetched_at"),
    stored_as_scd_type=1,
)


# ---------------------------------------------------------------- currencies
@dp.temporary_view(name="v_currencies")
@dp.expect_or_drop("code_not_null", "currency_code IS NOT NULL AND currency_code <> ''")
def v_currencies():
    return (
        spark.readStream.table("bronze_bcra_divisas")
        .select("fetched_at", F.explode(F.from_json("payload", CCY_SCHEMA)["results"]).alias("r"))
        .select(
            F.upper(F.trim("r.codigo")).alias("currency_code"),
            F.trim("r.denominacion").alias("currency_name"),
            "fetched_at",
        )
    )


dp.create_streaming_table("silver_currencies", comment="BCRA currency master")
dp.create_auto_cdc_flow(
    target="silver_currencies",
    source="v_currencies",
    keys=["currency_code"],
    sequence_by=F.col("fetched_at"),
    stored_as_scd_type=1,
)


# ---------------------------------------------------------------- BCRA variables
@dp.temporary_view(name="v_bcra_variables")
@dp.expect_or_drop("key_not_null", "variable_key IS NOT NULL AND variable_id IS NOT NULL")
@dp.expect_or_drop("valid_date", VALID_DATE)
@dp.expect_or_drop("value_not_null", "value IS NOT NULL")
@dp.expect("value_positive", "value > 0")  # warn only: some BCRA series can be <= 0
def v_bcra_variables():
    return (
        spark.readStream.table("bronze_bcra_monetarias")
        .where("series_key <> '_catalog'")
        .select(
            "series_key",
            "fetched_at",
            "_source_file",
            F.explode(F.from_json("payload", MON_SCHEMA)["results"]).alias("r"),
        )
        .select(
            "series_key",
            "fetched_at",
            "_source_file",
            F.col("r.idVariable").alias("variable_id"),
            F.explode("r.detalle").alias("d"),
        )
        .select(
            F.col("series_key").alias("variable_key"),
            F.to_date("d.fecha").alias("obs_date"),
            "variable_id",
            F.col("d.valor").alias("value"),
            "fetched_at",
            "_source_file",
        )
    )


dp.create_streaming_table(
    "silver_bcra_variables",
    comment="BCRA monetary variables (v4.0), one row per (variable_key, obs_date)",
)
dp.create_auto_cdc_flow(
    target="silver_bcra_variables",
    source="v_bcra_variables",
    keys=["variable_key", "obs_date"],
    sequence_by=F.col("fetched_at"),
    stored_as_scd_type=1,
)


@dp.materialized_view(
    name="silver_bcra_variable_catalog",
    comment="Latest BCRA v4.0 variables catalog (id, description, unit, periodicity)",
)
def silver_bcra_variable_catalog():
    schema = (
        "STRUCT<results: ARRAY<STRUCT<idVariable: BIGINT, descripcion: STRING, categoria: STRING,"
        " periodicidad: STRING, unidadExpresion: STRING, moneda: STRING,"
        " primerFechaInformada: STRING, ultFechaInformada: STRING>>>"
    )
    latest = (
        spark.read.table("bronze_bcra_monetarias")
        .where("series_key = '_catalog'")
        .agg(F.max_by("run_id", "fetched_at").alias("run_id"))
    )
    return (
        spark.read.table("bronze_bcra_monetarias")
        .where("series_key = '_catalog'")
        .join(latest, "run_id")
        .select(F.explode(F.from_json("payload", schema)["results"]).alias("r"))
        .select(
            F.col("r.idVariable").alias("variable_id"),
            F.col("r.descripcion").alias("description"),
            F.col("r.categoria").alias("category"),
            F.col("r.periodicidad").alias("periodicity"),
            F.col("r.unidadExpresion").alias("unit"),
            F.to_date("r.ultFechaInformada").alias("last_reported_date"),
        )
        .dropDuplicates(["variable_id"])
    )


# ---------------------------------------------------------------- IPC
@dp.temporary_view(name="v_ipc")
@dp.expect_or_drop("valid_date", VALID_DATE)
@dp.expect_or_drop("first_of_month", "day(obs_date) = 1")
@dp.expect_or_drop("positive_index", "ipc_index > 0")
def v_ipc():
    return (
        spark.readStream.table("bronze_datos_gob_ipc")
        .select(
            "series_key",
            "fetched_at",
            "_source_file",
            F.explode(F.from_json("payload", IPC_SCHEMA)["data"]).alias("row"),
        )
        .select(
            "series_key",
            F.to_date(F.col("row")[0]).alias("obs_date"),
            F.col("row")[1].cast("double").alias("ipc_index"),
            "fetched_at",
            "_source_file",
        )
    )


dp.create_streaming_table(
    "silver_ipc",
    comment="INDEC IPC nivel general nacional (base dic-2016=100), one row per (series_key, month)",
)
dp.create_auto_cdc_flow(
    target="silver_ipc",
    source="v_ipc",
    keys=["series_key", "obs_date"],
    sequence_by=F.col("fetched_at"),
    stored_as_scd_type=1,
)
