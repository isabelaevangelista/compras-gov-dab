# Databricks notebook source
from datetime import date, datetime
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common_params import append_run_metric, get_pipeline_params

params = get_pipeline_params(dbutils)
CATALOG = params["catalog"]
SCHEMA = params["schema"]
RAW_VOLUME_PATH = params["raw_volume_path"]
PARENT_RUN_ID = params["parent_run_id"]

BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_prices"
SILVER_TABLE = f"{CATALOG}.{SCHEMA}.silver_prices"
QUARANTINE_TABLE = f"{CATALOG}.{SCHEMA}.silver_prices_quarantine"
RUN_METRICS_TABLE = f"{CATALOG}.{SCHEMA}.run_metrics"

CATALOG_CSV = f"{RAW_VOLUME_PATH}/public_procurement_catalog_items.csv"
CONVERSIONS_CSV = f"{RAW_VOLUME_PATH}/public_procurement_unit_conversions.csv"


def _safe_date(val):
    if val is None or val == "":
        return None
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    if isinstance(val, str):
        try:
            return date.fromisoformat(val[:10])
        except ValueError:
            return None
    return None


def _safe_int(val, default=0):
    if val is None or val == "":
        return default
    if isinstance(val, bool):
        return int(val)
    if isinstance(val, (int, float)):
        if pd.isna(val):
            return default
        return int(val)
    try:
        return int(float(str(val).strip()))
    except (ValueError, TypeError):
        return default


started_at = spark.sql("SELECT current_timestamp()").collect()[0][0]

df_cat_pd = pd.read_csv(CATALOG_CSV, dtype=str)
df_cat = (
    spark.createDataFrame(df_cat_pd)
    .withColumn("codigoItemCatalogo", F.trim(F.col("codigoItemCatalogo").cast("string")))
    .filter(F.col("codigoItemCatalogo").isNotNull() & (F.col("codigoItemCatalogo") != ""))
    .dropDuplicates(["codigoItemCatalogo"])
)

df_conv_pd = pd.read_csv(CONVERSIONS_CSV, dtype=str)
df_conv = spark.createDataFrame(df_conv_pd)

df_bronze_keyed = spark.table(BRONZE_TABLE).withColumn(
    "_line_key",
    F.when(
        F.col("idCompraItem").isNotNull(),
        F.concat_ws("_", F.col("codigoItemCatalogo"), F.lit("ITEM"), F.col("idCompraItem")),
    ).otherwise(
        F.concat_ws(
            "_",
            F.col("codigoItemCatalogo"),
            F.coalesce(F.col("idCompra"), F.lit("NULL")),
            F.coalesce(F.col("idItemCompra"), F.lit("NULL")),
        )
    ),
)

w_dedup = Window.partitionBy("_line_key").orderBy(
    F.col("dataHoraAtualizacaoItem").desc_nulls_last(),
    F.col("_ingested_at").desc_nulls_last(),
)

df_bronze_dedup = (
    df_bronze_keyed
    .withColumn("_rn", F.row_number().over(w_dedup))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)

df_joined = (
    df_bronze_dedup.alias("b")
    .join(
        df_cat.select(
            "codigoItemCatalogo",
            F.col("siglaUnidadeMedida").alias("cat_sigla_medida"),
            "unidade_canonica",
        ).alias("c"),
        on="codigoItemCatalogo",
        how="left",
    )
    .withColumn(
        "effective_capacity",
        F.when(
            F.col("b.capacidadeUnidadeFornecimento").isNotNull()
            & (F.expr("TRY_CAST(b.capacidadeUnidadeFornecimento AS DOUBLE)") > 0),
            F.expr("TRY_CAST(b.capacidadeUnidadeFornecimento AS DOUBLE)"),
        ).otherwise(F.lit(1.0)),
    )
    .withColumn(
        "sigla_origem_unidade",
        F.coalesce(F.col("b.siglaUnidadeMedida"), F.col("c.cat_sigla_medida")),
    )
    .join(
        df_conv.select(
            F.col("source_sigla").alias("conv_source_sigla"),
            F.col("canonical_unit").alias("conv_canonical_unit"),
            F.expr("TRY_CAST(conversion_factor AS DOUBLE)").alias("conversion_factor"),
        ).alias("u"),
        (F.upper(F.trim(F.col("sigla_origem_unidade"))) == F.upper(F.trim(F.col("u.conv_source_sigla"))))
        & (F.upper(F.trim(F.col("c.unidade_canonica"))) == F.upper(F.trim(F.col("u.conv_canonical_unit")))),
        how="left",
    )
)

df_flagged = df_joined.withColumn(
    "rejection_reason",
    F.when(F.col("c.codigoItemCatalogo").isNull(), F.lit("MISSING_CATALOG_ITEM"))
    .when(F.col("b.dataResultado").isNull(), F.lit("INVALID_DATE"))
    .when(
        (F.col("b.dataResultado") > F.current_date())
        | (F.col("b.dataCompra").isNotNull() & (F.col("b.dataCompra") > F.current_date())),
        F.lit("INVALID_FUTURE_DATE"),
    )
    .when(F.col("b.dataResultado") < F.lit("2021-01-01").cast("date"), F.lit("INVALID_HISTORICAL_DATE"))
    .when(
        F.col("b.capacidadeUnidadeFornecimento").isNotNull()
        & (F.expr("TRY_CAST(b.capacidadeUnidadeFornecimento AS DOUBLE)") < 0),
        F.lit("NEGATIVE_CAPACITY"),
    )
    .when(
        F.col("b.quantidade").isNull() | (F.expr("TRY_CAST(b.quantidade AS DOUBLE)") <= 0),
        F.lit("NON_POSITIVE_QUANTITY"),
    )
    .when(
        F.col("b.precoUnitario").isNull() | (F.expr("TRY_CAST(b.precoUnitario AS DOUBLE)") <= 0),
        F.lit("NON_POSITIVE_PRICE"),
    )
    .when(
        F.col("u.conversion_factor").isNull() | (F.col("u.conversion_factor") <= 0),
        F.lit("MISSING_UNIT_CONVERSION"),
    )
    .otherwise(F.lit(None)),
)

df_quarantine = df_flagged.filter(F.col("rejection_reason").isNotNull()).select(
    F.col("b.idCompra").alias("idCompra"),
    F.col("b.idItemCompra").alias("idItemCompra"),
    F.col("b.idCompraItem").alias("idCompraItem"),
    F.col("codigoItemCatalogo"),
    F.col("b.dataCompra").alias("dataCompra"),
    F.col("b.dataResultado").alias("dataResultado"),
    F.col("b.dataHoraAtualizacaoItem").alias("dataHoraAtualizacaoItem"),
    F.col("b.niFornecedor").alias("niFornecedor"),
    F.col("b.quantidade").alias("quantidade"),
    F.col("b.precoUnitario").alias("precoUnitario"),
    F.col("b.capacidadeUnidadeFornecimento").alias("capacidadeUnidadeFornecimento"),
    F.col("b.siglaUnidadeMedida").alias("siglaUnidadeMedida"),
    F.col("b.nomeUnidadeFornecimento").alias("nomeUnidadeFornecimento"),
    F.col("rejection_reason"),
    F.col("b._ingested_at").alias("_ingested_at"),
    F.current_timestamp().alias("_quarantined_at"),
)
df_quarantine.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(QUARANTINE_TABLE)

denom = F.col("effective_capacity") * F.col("u.conversion_factor")

df_silver = (
    df_flagged.filter(F.col("rejection_reason").isNull())
    .withColumn("canonical_quantity", F.expr("TRY_CAST(b.quantidade AS DOUBLE)") * denom)
    .withColumn("canonical_price", F.expr("TRY_CAST(b.precoUnitario AS DOUBLE)") / denom)
    .select(
        F.col("b.idCompra").alias("idCompra"),
        F.col("b.idItemCompra").alias("idItemCompra"),
        F.col("b.idCompraItem").alias("idCompraItem"),
        F.col("codigoItemCatalogo"),
        F.col("b.dataCompra").alias("dataCompra"),
        F.col("b.dataResultado").alias("dataResultado"),
        F.col("b.dataHoraAtualizacaoItem").alias("dataHoraAtualizacaoItem"),
        F.col("b.niFornecedor").alias("niFornecedor"),
        F.col("b.nomeFornecedor").alias("nomeFornecedor"),
        F.col("b.siglaUnidadeFornecimento").alias("siglaUnidadeFornecimento"),
        F.col("b.nomeUnidadeFornecimento").alias("nomeUnidadeFornecimento"),
        F.col("b.capacidadeUnidadeFornecimento").alias("capacidadeUnidadeFornecimento"),
        F.col("effective_capacity"),
        F.col("sigla_origem_unidade").alias("siglaUnidadeMedida"),
        F.col("c.unidade_canonica").alias("unidade_canonica"),
        F.col("u.conversion_factor").alias("conversion_factor"),
        F.col("b.quantidade").alias("quantidade"),
        F.col("b.precoUnitario").alias("precoUnitario"),
        F.col("canonical_quantity"),
        F.col("canonical_price"),
        F.col("b._ingested_at").alias("_ingested_at"),
        F.current_timestamp().alias("_processed_at"),
    )
)
df_silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(SILVER_TABLE)

silver_count = _safe_int(spark.table(SILVER_TABLE).count())
quarantine_count = _safe_int(spark.table(QUARANTINE_TABLE).count())
reasons_map = {
    str(r["rejection_reason"]): _safe_int(r["count"])
    for r in spark.table(QUARANTINE_TABLE).groupBy("rejection_reason").count().collect()
}
win_rows = (
    spark.table(SILVER_TABLE)
    .agg(
        F.min("dataResultado").alias("min_dt"),
        F.max("dataResultado").alias("max_dt"),
    )
    .collect()
)
win = win_rows[0] if win_rows else {"min_dt": None, "max_dt": None}
window_start = _safe_date(win["min_dt"] if isinstance(win, dict) or hasattr(win, "__getitem__") else None)
window_end = _safe_date(win["max_dt"] if isinstance(win, dict) or hasattr(win, "__getitem__") else None)

finished_at = spark.sql("SELECT current_timestamp()").collect()[0][0]
payload = {
    "layer": "silver_quarantine",
    "silver_rows": silver_count,
    "quarantine_rows": quarantine_count,
    "rejected_rows_by_reason": reasons_map,
}
if PARENT_RUN_ID:
    payload["parent_run_id"] = str(PARENT_RUN_ID)

run_id = append_run_metric(
    spark=spark,
    run_metrics_table=RUN_METRICS_TABLE,
    mode="silver_quarantine_update",
    started_at=started_at,
    finished_at=finished_at,
    window_start=window_start,
    window_end=window_end,
    rejected_payload=payload,
    failed_requests_count=0,
)
print(f"[SILVER APPENDED] run_id={run_id} | silver={silver_count} | quarantine={quarantine_count}")
