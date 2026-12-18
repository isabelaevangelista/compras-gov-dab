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

# 1. Catálogo e tabela de conversões
df_cat_pd = pd.read_csv(CATALOG_CSV, dtype=str)
df_cat = (
    spark.createDataFrame(df_cat_pd)
    .withColumn("codigoItemCatalogo", F.trim(F.col("codigoItemCatalogo").cast("string")))
    .withColumn("unidade_canonica", F.trim(F.col("unidade_canonica").cast("string")))
    .withColumn("cat_sigla_medida", F.upper(F.trim(F.col("siglaUnidadeMedida").cast("string"))))
    .filter(F.col("codigoItemCatalogo").isNotNull() & (F.col("codigoItemCatalogo") != ""))
    .dropDuplicates(["codigoItemCatalogo"])
)

df_conv_pd = pd.read_csv(CONVERSIONS_CSV, dtype=str)
df_conv_raw = (
    spark.createDataFrame(df_conv_pd)
    .withColumn("conv_source_sigla", F.upper(F.trim(F.col("source_sigla").cast("string"))))
    .withColumn("conv_canonical_unit", F.upper(F.trim(F.col("canonical_unit").cast("string"))))
    .withColumn(
        "conversion_factor",
        F.expr("TRY_CAST(REPLACE(TRIM(CAST(conversion_factor AS STRING)), ',', '.') AS DOUBLE)"),
    )
    .filter(
        F.col("conv_source_sigla").isNotNull()
        & (F.col("conv_source_sigla") != "")
        & F.col("conversion_factor").isNotNull()
        & (F.col("conversion_factor") > 0)
    )
)

# Prioriza match exato (source_sigla, canonical_unit); fallback por source_sigla
w_conv_exact = Window.partitionBy("conv_source_sigla", "conv_canonical_unit").orderBy(
    F.col("conversion_factor").desc()
)
df_conv_exact = (
    df_conv_raw
    .withColumn("_rn", F.row_number().over(w_conv_exact))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)

w_conv_source = Window.partitionBy("conv_source_sigla").orderBy(F.col("conversion_factor").desc())
df_conv_fallback = (
    df_conv_raw
    .withColumn("_rn", F.row_number().over(w_conv_source))
    .filter(F.col("_rn") == 1)
    .select(
        F.col("conv_source_sigla").alias("fb_source_sigla"),
        F.col("conversion_factor").alias("fb_conversion_factor"),
    )
)

# 2. Bronze normalizada e deduplicada por _line_key
df_bronze_raw = spark.table(BRONZE_TABLE)
bronze_cols = set(df_bronze_raw.columns)

df_bronze_keyed = (
    df_bronze_raw
    .withColumn("codigoItemCatalogo", F.trim(F.col("codigoItemCatalogo").cast("string")))
    .withColumn(
        "dataCompra_dt",
        F.expr("TRY_CAST(SUBSTRING(TRIM(CAST(dataCompra AS STRING)), 1, 10) AS DATE)"),
    )
    .withColumn(
        "dataResultado_dt",
        F.expr("TRY_CAST(SUBSTRING(TRIM(CAST(dataResultado AS STRING)), 1, 10) AS DATE)"),
    )
    .withColumn(
        "updated_ts",
        F.coalesce(
            F.expr("TRY_TO_TIMESTAMP(CAST(dataHoraAtualizacaoItem AS STRING))"),
            F.expr("TRY_CAST(dataHoraAtualizacaoItem AS TIMESTAMP)"),
        ),
    )
    .withColumn(
        "ingested_ts",
        F.coalesce(
            F.expr("TRY_TO_TIMESTAMP(CAST(_ingested_at AS STRING))"),
            F.expr("TRY_CAST(_ingested_at AS TIMESTAMP)"),
        )
        if "_ingested_at" in bronze_cols
        else F.current_timestamp(),
    )
    .withColumn(
        "_line_key",
        F.col("_line_key")
        if "_line_key" in bronze_cols
        else F.when(
            F.col("idCompraItem").isNotNull() & (F.trim(F.col("idCompraItem").cast("string")) != ""),
            F.concat_ws("_", F.col("codigoItemCatalogo"), F.lit("ITEM"), F.trim(F.col("idCompraItem").cast("string"))),
        ).otherwise(
            F.concat_ws(
                "_",
                F.col("codigoItemCatalogo"),
                F.coalesce(F.trim(F.col("idCompra").cast("string")), F.lit("NULL")),
                F.coalesce(F.trim(F.col("idItemCompra").cast("string")), F.lit("NULL")),
            )
        ),
    )
)

w_dedup = Window.partitionBy("_line_key").orderBy(
    F.col("updated_ts").desc_nulls_last(),
    F.col("ingested_ts").desc_nulls_last(),
)

df_bronze_dedup = (
    df_bronze_keyed
    .withColumn("_rn", F.row_number().over(w_dedup))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)

# 3. Enriquecimento com catálogo e conversões + effective_capacity
df_joined = (
    df_bronze_dedup.alias("b")
    .join(
        df_cat.select(
            "codigoItemCatalogo",
            "cat_sigla_medida",
            "unidade_canonica",
        ).alias("c"),
        on="codigoItemCatalogo",
        how="left",
    )
    .withColumn(
        "capacidade_num",
        F.expr("TRY_CAST(REPLACE(TRIM(CAST(b.capacidadeUnidadeFornecimento AS STRING)), ',', '.') AS DOUBLE)"),
    )
    .withColumn(
        "quantidade_num",
        F.expr("TRY_CAST(REPLACE(TRIM(CAST(b.quantidade AS STRING)), ',', '.') AS DOUBLE)"),
    )
    .withColumn(
        "preco_num",
        F.expr("TRY_CAST(REPLACE(TRIM(CAST(b.precoUnitario AS STRING)), ',', '.') AS DOUBLE)"),
    )
    .withColumn(
        "effective_capacity",
        F.when(
            F.col("capacidade_num").isNotNull() & (F.col("capacidade_num") > 0),
            F.col("capacidade_num"),
        ).otherwise(F.lit(1.0)),
    )
    .withColumn(
        "sigla_origem_unidade",
        F.coalesce(
            F.nullif(F.upper(F.trim(F.col("b.siglaUnidadeMedida").cast("string"))), F.lit("")),
            F.col("c.cat_sigla_medida"),
        ),
    )
    .join(
        df_conv_exact.alias("u"),
        (F.col("sigla_origem_unidade") == F.col("u.conv_source_sigla"))
        & (F.upper(F.trim(F.col("c.unidade_canonica"))) == F.col("u.conv_canonical_unit")),
        how="left",
    )
    .join(
        df_conv_fallback.alias("fb"),
        F.col("sigla_origem_unidade") == F.col("fb.fb_source_sigla"),
        how="left",
    )
    .withColumn(
        "resolved_conversion_factor",
        F.coalesce(
            F.col("u.conversion_factor"),
            F.when(
                F.upper(F.trim(F.col("c.unidade_canonica"))) == F.col("sigla_origem_unidade"),
                F.lit(1.0),
            ),
            F.col("fb.fb_conversion_factor"),
        ),
    )
)

# 4. Regras explícitas de rejeição para quarentena
df_flagged = df_joined.withColumn(
    "rejection_reason",
    F.when(F.col("c.codigoItemCatalogo").isNull(), F.lit("MISSING_CATALOG_ITEM"))
    .when(
        F.col("c.unidade_canonica").isNull() | (F.trim(F.col("c.unidade_canonica")) == ""),
        F.lit("MISSING_CANONICAL_UNIT"),
    )
    .when(F.col("b.dataResultado_dt").isNull(), F.lit("INVALID_DATE"))
    .when(
        (F.col("b.dataResultado_dt") > F.current_date())
        | (F.col("b.dataCompra_dt").isNotNull() & (F.col("b.dataCompra_dt") > F.current_date())),
        F.lit("INVALID_FUTURE_DATE"),
    )
    .when(
        F.col("b.dataResultado_dt") < F.lit("2021-01-01").cast("date"),
        F.lit("INVALID_HISTORICAL_DATE"),
    )
    .when(
        F.col("capacidade_num").isNotNull() & (F.col("capacidade_num") < 0),
        F.lit("NEGATIVE_CAPACITY"),
    )
    .when(
        F.col("quantidade_num").isNull() | (F.col("quantidade_num") <= 0),
        F.lit("NON_POSITIVE_QUANTITY"),
    )
    .when(
        F.col("preco_num").isNull() | (F.col("preco_num") <= 0),
        F.lit("NON_POSITIVE_PRICE"),
    )
    .when(
        F.col("resolved_conversion_factor").isNull() | (F.col("resolved_conversion_factor") <= 0),
        F.lit("MISSING_UNIT_CONVERSION"),
    )
    .otherwise(F.lit(None)),
)

# 5. Quarentena
df_quarantine = (
    df_flagged
    .filter(F.col("rejection_reason").isNotNull())
    .select(
        F.col("b._line_key").alias("_line_key"),
        F.col("b.idCompra").alias("idCompra"),
        F.col("b.idItemCompra").alias("idItemCompra"),
        F.col("b.idCompraItem").alias("idCompraItem"),
        F.col("codigoItemCatalogo"),
        F.col("b.dataCompra_dt").alias("dataCompra"),
        F.col("b.dataResultado_dt").alias("dataResultado"),
        F.col("b.updated_ts").alias("dataHoraAtualizacaoItem"),
        F.col("b.niFornecedor").alias("niFornecedor"),
        F.col("quantidade_num").alias("quantidade"),
        F.col("preco_num").alias("precoUnitario"),
        F.col("capacidade_num").alias("capacidadeUnidadeFornecimento"),
        F.col("b.siglaUnidadeMedida").alias("siglaUnidadeMedida"),
        F.col("b.nomeUnidadeFornecimento").alias("nomeUnidadeFornecimento"),
        F.col("rejection_reason"),
        F.col("b.ingested_ts").alias("_ingested_at"),
        F.current_timestamp().alias("_quarantined_at"),
        F.lit(str(PARENT_RUN_ID) if PARENT_RUN_ID else None).alias("source_run_id"),
    )
)
df_quarantine.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(QUARANTINE_TABLE)

# 6. Silver com conversão canônica sem arredondamento e sem nomes duplicados
denom = F.col("effective_capacity") * F.col("resolved_conversion_factor")

df_silver = (
    df_flagged
    .filter(F.col("rejection_reason").isNull())
    .withColumn("canonical_quantity", F.col("quantidade_num") * denom)
    .withColumn("canonical_price", F.col("preco_num") / denom)
    .select(
        F.col("b._line_key").alias("_line_key"),
        F.col("b.idCompra").alias("idCompra"),
        F.col("b.idItemCompra").alias("idItemCompra"),
        F.col("b.idCompraItem").alias("idCompraItem"),
        F.col("codigoItemCatalogo"),
        F.col("b.dataCompra_dt").alias("dataCompra"),
        F.col("b.dataResultado_dt").alias("dataResultado"),
        F.col("b.updated_ts").alias("dataHoraAtualizacaoItem"),
        F.col("b.niFornecedor").alias("niFornecedor"),
        F.col("b.nomeFornecedor").alias("nomeFornecedor"),
        F.col("b.nomeUnidadeFornecimento").alias("nomeUnidadeFornecimento"),
        F.col("b.siglaUnidadeMedida").alias("siglaUnidadeFornecimento"),
        F.col("capacidade_num").alias("capacidadeUnidadeFornecimento"),
        F.col("effective_capacity"),
        F.col("sigla_origem_unidade").alias("siglaUnidadeMedida"),
        F.col("c.unidade_canonica").alias("unidade_canonica"),
        F.col("resolved_conversion_factor").alias("conversion_factor"),
        F.col("quantidade_num").alias("quantidade"),
        F.col("preco_num").alias("precoUnitario"),
        F.col("canonical_quantity"),
        F.col("canonical_price"),
        F.col("b.ingested_ts").alias("_ingested_at"),
        F.current_timestamp().alias("_processed_at"),
        F.lit(str(PARENT_RUN_ID) if PARENT_RUN_ID else None).alias("source_run_id"),
    )
)
df_silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(SILVER_TABLE)

# 7. Métricas operacionais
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
window_start = _safe_date(win["min_dt"] if win is not None else None)
window_end = _safe_date(win["max_dt"] if win is not None else None)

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
