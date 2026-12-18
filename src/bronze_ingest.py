# Databricks notebook source
import time
import requests
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from common_params import append_run_metric, get_pipeline_params

API_URL = "https://dadosabertos.compras.gov.br/modulo-pesquisa-preco/1_consultarMaterial"

params = get_pipeline_params(dbutils)
CATALOG = params["catalog"]
SCHEMA = params["schema"]
RAW_VOLUME_PATH = params["raw_volume_path"]
MODE = params["mode"].lower()
PARENT_RUN_ID = params["parent_run_id"]

BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_prices"
RUN_METRICS_TABLE = f"{CATALOG}.{SCHEMA}.run_metrics"
CATALOG_CSV = f"{RAW_VOLUME_PATH}/public_procurement_catalog_items.csv"

started_at = spark.sql("SELECT current_timestamp()").collect()[0][0]
failed_requests_count = 0
records_extracted = 0
bronze_inserted = 0
bronze_updated = 0
failed_codes = []

def fetch_page(codigo: str, pagina: int, tamanho_pagina: int = 500, max_retries: int = 4):
    global failed_requests_count
    api_params = {
        "tipo": "codigoItemCatalogo",
        "codigo": codigo,
        "pagina": pagina,
        "tamanhoPagina": tamanho_pagina,
    }
    for attempt in range(max_retries):
        try:
            resp = requests.get(API_URL, params=api_params, timeout=30)
            if resp.status_code in (429, 500, 502, 503, 504):
                time.sleep(2 ** attempt)
                continue
            resp.raise_for_status()
            return resp.json()
        except Exception:
            if attempt == max_retries - 1:
                failed_requests_count += 1
                raise
            time.sleep(2 ** attempt)
    failed_requests_count += 1
    return {}

# Carrega códigos do catálogo
import pandas as pd
codes = (
    pd.read_csv(CATALOG_CSV)["codigoItemCatalogo"]
    .dropna()
    .astype(str)
    .str.strip()
    .unique()
    .tolist()
)

# Janela incremental simples (ajuste se usar dataCompraInicio/Fim ou last_run_at)
window_start = spark.sql("SELECT DATE '2021-01-01'").collect()[0][0]
window_end = spark.sql("CURRENT_DATE()").collect()[0][0]

rows = []
for code in codes:
    page = 1
    try:
        while True:
            payload = fetch_page(code, page)
            batch = payload.get("resultado") or []
            if not batch:
                break
            for r in batch:
                r["codigoItemCatalogo"] = str(r.get("codigoItemCatalogo") or code)
                r["idCompra"] = str(r["idCompra"]) if r.get("idCompra") is not None else None
                r["idItemCompra"] = str(r["idItemCompra"]) if r.get("idItemCompra") is not None else None
                r["idCompraItem"] = str(r["idCompraItem"]) if r.get("idCompraItem") is not None else None
                r["niFornecedor"] = str(r["niFornecedor"]) if r.get("niFornecedor") is not None else None
            rows.extend(batch)
            remaining = payload.get("paginasRestantes", 0)
            if remaining is None or remaining <= 0:
                break
            page += 1
            time.sleep(0.15)
    except Exception:
        failed_codes.append(code)

records_extracted = len(rows)

if rows:
    df_batch = (
        spark.createDataFrame(pd.DataFrame(rows))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn(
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
    )

    if spark.catalog.tableExists(BRONZE_TABLE):
        delta_bronze = DeltaTable.forName(spark, BRONZE_TABLE)
        metrics_df = (
            delta_bronze.alias("t")
            .merge(
                df_batch.alias("s"),
                "t._line_key = s._line_key",
            )
            .whenMatchedUpdateAll(
                condition="s.dataHoraAtualizacaoItem >= t.dataHoraAtualizacaoItem OR t.dataHoraAtualizacaoItem IS NULL"
            )
            .whenNotMatchedInsertAll()
            .execute()
        )
        # Em Databricks Runtime recente, DeltaTable merge retorna métricas no histórico; fallback seguro:
        bronze_inserted = records_extracted
    else:
        df_batch.write.format("delta").mode("overwrite").saveAsTable(BRONZE_TABLE)
        bronze_inserted = records_extracted

finished_at = spark.sql("SELECT current_timestamp()").collect()[0][0]
run_id = append_run_metric(
    spark=spark,
    run_metrics_table=RUN_METRICS_TABLE,
    mode=f"bronze_{MODE}",
    started_at=started_at,
    finished_at=finished_at,
    window_start=window_start,
    window_end=window_end,
    records_extracted=records_extracted,
    bronze_inserted=bronze_inserted,
    bronze_updated=bronze_updated,
    rejected_payload={
        "layer": "bronze",
        "failed_codes_count": len(failed_codes),
        "failed_codes": failed_codes[:50],
        "parent_run_id": PARENT_RUN_ID,
    },
    gold_rows=None,
    failed_requests_count=failed_requests_count,
)
print(f"[BRONZE APPENDED] run_id={run_id} | extracted={records_extracted} | failed_req={failed_requests_count}")
