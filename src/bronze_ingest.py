# Databricks notebook source
import json
import time
from datetime import timedelta
import pandas as pd
import requests
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from common_params import append_run_metric, get_pipeline_params

API_URL = "https://dadosabertos.compras.gov.br/modulo-pesquisa-preco/1_consultarMaterial"
FULL_START_DATE = "2021-01-01"
OVERLAP_DAYS = 3

params = get_pipeline_params(dbutils)
CATALOG = params["catalog"]
SCHEMA = params["schema"]
RAW_VOLUME_PATH = params["raw_volume_path"]
MODE = params["mode"].lower()
PARENT_RUN_ID = params["parent_run_id"]

BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_prices"
FAILED_REQUESTS_TABLE = f"{CATALOG}.{SCHEMA}.bronze_failed_requests"
RUN_METRICS_TABLE = f"{CATALOG}.{SCHEMA}.run_metrics"
CATALOG_CSV = f"{RAW_VOLUME_PATH}/public_procurement_catalog_items.csv"

started_at = spark.sql("SELECT current_timestamp()").collect()[0][0]
today_date = spark.sql("SELECT CURRENT_DATE()").collect()[0][0]

# 1. Define janela incremental a partir da última execução em run_metrics
window_start = spark.sql(f"SELECT DATE '{FULL_START_DATE}'").collect()[0][0]
window_end = today_date
retry_codes_from_prev = []

if MODE == "incremental" and spark.catalog.tableExists(RUN_METRICS_TABLE):
    last_runs = (
        spark.table(RUN_METRICS_TABLE)
        .filter(F.col("mode").isin("bronze_full", "bronze_incremental", "full", "incremental"))
        .orderBy(F.col("finished_at").desc_nulls_last(), F.col("started_at").desc_nulls_last())
        .limit(1)
        .collect()
    )
    if last_runs:
        row = last_runs[0]
        base_end = row["window_end"] or (row["finished_at"].date() if row["finished_at"] else None)
        if base_end:
            calc_start = base_end - timedelta(days=OVERLAP_DAYS)
            window_start = max(window_start, calc_start)
        if row["rejected_rows_by_reason"]:
            try:
                prev_payload = json.loads(row["rejected_rows_by_reason"])
                retry_codes_from_prev = [str(c).strip() for c in prev_payload.get("failed_codes", []) if str(c).strip()]
            except Exception:
                pass

# 2. Garante tabela persistente de falhas e lê códigos PENDING
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {FAILED_REQUESTS_TABLE} (
  codigoItemCatalogo STRING NOT NULL,
  mode STRING,
  window_start DATE,
  window_end DATE,
  attempt_count INT,
  last_http_status INT,
  last_error STRING,
  status STRING,
  first_failed_at TIMESTAMP,
  last_failed_at TIMESTAMP,
  resolved_at TIMESTAMP,
  source_run_id STRING
)
USING DELTA
""")

pending_failed_codes = [
    str(r["codigoItemCatalogo"]).strip()
    for r in (
        spark.table(FAILED_REQUESTS_TABLE)
        .filter(F.col("status") == "PENDING")
        .select("codigoItemCatalogo")
        .distinct()
        .collect()
    )
    if r["codigoItemCatalogo"]
]
pending_set = set(pending_failed_codes)

# 3. Códigos do catálogo + códigos pendentes de falha anterior
catalog_codes = (
    pd.read_csv(CATALOG_CSV)["codigoItemCatalogo"]
    .dropna()
    .astype(str)
    .str.strip()
    .unique()
    .tolist()
)
codes_to_fetch = list(dict.fromkeys(pending_failed_codes + retry_codes_from_prev + catalog_codes))

# 4. Fetch com Session, Retry-After (429), 5xx e paginação
session = requests.Session()
failed_requests_count = 0
failed_records = {}  # code -> (http_status, error_msg)
succeeded_codes = []
rows = []


def fetch_page(
    codigo: str,
    pagina: int,
    apply_date_filter: bool,
    tamanho_pagina: int = 500,
    max_retries: int = 5,
):
    global failed_requests_count
    api_params = {
        "tipo": "codigoItemCatalogo",
        "codigo": codigo,
        "pagina": pagina,
        "tamanhoPagina": tamanho_pagina,
    }
    if apply_date_filter:
        api_params["dataCompraInicio"] = window_start.strftime("%Y-%m-%d")
        api_params["dataCompraFim"] = window_end.strftime("%Y-%m-%d")

    last_status = None
    for attempt in range(max_retries):
        try:
            resp = session.get(API_URL, params=api_params, timeout=30)
            last_status = resp.status_code
            if resp.status_code == 429:
                retry_after = resp.headers.get("Retry-After")
                sleep_s = float(retry_after) if retry_after and retry_after.isdigit() else (2 ** attempt)
                time.sleep(min(sleep_s, 30))
                if attempt == max_retries - 1:
                    failed_requests_count += 1
                    raise RuntimeError(f"HTTP 429 after {max_retries} retries on code={codigo} page={pagina}")
                continue
            if resp.status_code in (500, 502, 503, 504):
                time.sleep(2 ** attempt)
                if attempt == max_retries - 1:
                    failed_requests_count += 1
                    raise RuntimeError(f"HTTP {resp.status_code} after {max_retries} retries on code={codigo} page={pagina}")
                continue
            resp.raise_for_status()
            return resp.json(), last_status
        except Exception as exc:
            if attempt == max_retries - 1:
                failed_requests_count += 1
                raise RuntimeError(f"{exc} (status={last_status})") from exc
            time.sleep(2 ** attempt)
    failed_requests_count += 1
    raise RuntimeError(f"Exhausted retries on code={codigo} page={pagina}")


for code in codes_to_fetch:
    is_retry = code in pending_set
    apply_date_filter = (MODE == "incremental") and (not is_retry)
    page = 1
    code_ok = True
    code_status = None

    try:
        while True:
            payload, code_status = fetch_page(code, page, apply_date_filter=apply_date_filter)
            batch = payload.get("resultado") or []
            if not batch:
                break
            for r in batch:
                r["codigoItemCatalogo"] = str(r.get("codigoItemCatalogo") or code)
                for col_name in ("idCompra", "idItemCompra", "idCompraItem", "niFornecedor"):
                    r[col_name] = str(r[col_name]) if r.get(col_name) is not None else None
            rows.extend(batch)
            remaining = payload.get("paginasRestantes", 0)
            if remaining is None or remaining <= 0:
                break
            page += 1
            time.sleep(0.15)
    except Exception as exc:
        code_ok = False
        failed_records[code] = (code_status, str(exc)[:1000])

    if code_ok:
        succeeded_codes.append(code)

session.close()
failed_codes = list(failed_records.keys())
records_extracted = len(rows)

# 5. Persiste falhas em bronze_failed_requests e resolve as que voltaram
now_ts = spark.sql("SELECT current_timestamp()").collect()[0][0]

if failed_records:
    failed_rows = [
        (
            str(code),
            MODE,
            window_start,
            window_end,
            1,
            status_code,
            err_msg,
            "PENDING",
            now_ts,
            now_ts,
            None,
            PARENT_RUN_ID,
        )
        for code, (status_code, err_msg) in failed_records.items()
    ]
    df_failed = spark.createDataFrame(
        failed_rows,
        schema="""
            codigoItemCatalogo STRING, mode STRING, window_start DATE, window_end DATE,
            attempt_count INT, last_http_status INT, last_error STRING, status STRING,
            first_failed_at TIMESTAMP, last_failed_at TIMESTAMP, resolved_at TIMESTAMP,
            source_run_id STRING
        """,
    )
    df_failed.createOrReplaceTempView("stg_bronze_failed")
    spark.sql(f"""
        MERGE INTO {FAILED_REQUESTS_TABLE} AS t
        USING stg_bronze_failed AS s
        ON t.codigoItemCatalogo = s.codigoItemCatalogo
        WHEN MATCHED THEN UPDATE SET
            t.mode = s.mode,
            t.window_start = COALESCE(s.window_start, t.window_start),
            t.window_end = COALESCE(s.window_end, t.window_end),
            t.attempt_count = COALESCE(t.attempt_count, 0) + 1,
            t.last_http_status = COALESCE(s.last_http_status, t.last_http_status),
            t.last_error = s.last_error,
            t.status = 'PENDING',
            t.last_failed_at = s.last_failed_at,
            t.resolved_at = NULL,
            t.source_run_id = COALESCE(s.source_run_id, t.source_run_id)
        WHEN NOT MATCHED THEN INSERT *
    """)

resolved_candidates = [c for c in succeeded_codes if c in pending_set]
if resolved_candidates:
    df_resolved = spark.createDataFrame(
        [(str(c),) for c in resolved_candidates],
        "codigoItemCatalogo STRING",
    )
    df_resolved.createOrReplaceTempView("stg_bronze_resolved")
    spark.sql(f"""
        MERGE INTO {FAILED_REQUESTS_TABLE} AS t
        USING stg_bronze_resolved AS s
        ON t.codigoItemCatalogo = s.codigoItemCatalogo
        WHEN MATCHED AND t.status = 'PENDING' THEN UPDATE SET
            t.status = 'RESOLVED',
            t.resolved_at = current_timestamp()
    """)

# 6. MERGE idempotente + contagem real de inseridos/atualizados
bronze_inserted = 0
bronze_updated = 0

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
        .dropDuplicates(["_line_key"])
    )

    if spark.catalog.tableExists(BRONZE_TABLE):
        target_cols = set(spark.table(BRONZE_TABLE).columns)
        if "_line_key" not in target_cols:
            (
                spark.table(BRONZE_TABLE)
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
                .write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .saveAsTable(BRONZE_TABLE)
            )

    if spark.catalog.tableExists(BRONZE_TABLE):
        before_count = spark.table(BRONZE_TABLE).count()
        delta_bronze = DeltaTable.forName(spark, BRONZE_TABLE)
        (
            delta_bronze.alias("t")
            .merge(df_batch.alias("s"), "t._line_key = s._line_key")
            .whenMatchedUpdateAll(
                condition="s.dataHoraAtualizacaoItem > t.dataHoraAtualizacaoItem OR t.dataHoraAtualizacaoItem IS NULL"
            )
            .whenNotMatchedInsertAll()
            .execute()
        )
        after_count = spark.table(BRONZE_TABLE).count()
        bronze_inserted = max(after_count - before_count, 0)

        hist = spark.sql(f"DESCRIBE HISTORY {BRONZE_TABLE} LIMIT 1").collect()
        if hist and hist[0]["operationMetrics"]:
            op_metrics = hist[0]["operationMetrics"]
            bronze_inserted = int(op_metrics.get("numTargetRowsInserted", bronze_inserted))
            bronze_updated = int(op_metrics.get("numTargetRowsUpdated", 0))
    else:
        df_batch.write.format("delta").mode("overwrite").saveAsTable(BRONZE_TABLE)
        bronze_inserted = int(df_batch.count())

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
        "mode": MODE,
        "overlap_days": OVERLAP_DAYS if MODE == "incremental" else 0,
        "pending_retried_count": len(pending_failed_codes),
        "resolved_count": len(resolved_candidates),
        "retried_failed_codes": len(retry_codes_from_prev),
        "failed_codes_count": len(failed_codes),
        "failed_codes": failed_codes[:50],
        "parent_run_id": PARENT_RUN_ID,
    },
    gold_rows=None,
    failed_requests_count=failed_requests_count,
)
print(
    f"[BRONZE APPENDED] run_id={run_id} | mode={MODE} | extracted={records_extracted} "
    f"| inserted={bronze_inserted} | updated={bronze_updated} | failed_req={failed_requests_count}"
)
