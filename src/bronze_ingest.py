# Databricks notebook source
import json
import time
from datetime import timedelta
import pandas as pd
import requests
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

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
                retry_codes_from_prev = [
                    str(c).strip() for c in prev_payload.get("failed_codes", []) if str(c).strip()
                ]
            except Exception:
                pass

# 2. Garante tabela persistente de falhas, evolui schema legado se necessário e lê códigos PENDING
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
COMMENT 'Fila persistente de códigos com falha na ingestão Bronze para reprocessamento automático.'
""")

expected_failed_cols = {
    "mode": "STRING",
    "window_start": "DATE",
    "window_end": "DATE",
    "attempt_count": "INT",
    "last_http_status": "INT",
    "last_error": "STRING",
    "status": "STRING",
    "first_failed_at": "TIMESTAMP",
    "last_failed_at": "TIMESTAMP",
    "resolved_at": "TIMESTAMP",
    "source_run_id": "STRING",
}
existing_failed_cols = {c.lower() for c in spark.table(FAILED_REQUESTS_TABLE).columns}
missing_failed_cols = [
    f"{col_name} {col_type}"
    for col_name, col_type in expected_failed_cols.items()
    if col_name.lower() not in existing_failed_cols
]
if missing_failed_cols:
    spark.sql(
        f"ALTER TABLE {FAILED_REQUESTS_TABLE} ADD COLUMNS ({', '.join(missing_failed_cols)})"
    )

failed_df = spark.table(FAILED_REQUESTS_TABLE)
failed_cols_lower = {c.lower() for c in failed_df.columns}
has_code_item_col = "codigoitemcatalogo" in failed_cols_lower
has_legacy_codigo = "codigo" in failed_cols_lower
has_resolved_bool = "resolved" in failed_cols_lower
code_col = "codigoItemCatalogo" if has_code_item_col else "codigo"

if "status" in failed_cols_lower:
    pending_cond = F.coalesce(F.col("status"), F.lit("PENDING")) == "PENDING"
    if has_resolved_bool:
        pending_cond = pending_cond & (~F.coalesce(F.col("resolved"), F.lit(False)))
    pending_failed_codes = [
        str(r["code_val"]).strip()
        for r in (
            failed_df
            .filter(pending_cond)
            .select(F.col(code_col).cast("string").alias("code_val"))
            .distinct()
            .collect()
        )
        if r["code_val"]
    ]
else:
    pending_df = failed_df
    if has_resolved_bool:
        pending_df = pending_df.filter(~F.coalesce(F.col("resolved"), F.lit(False)))
    pending_failed_codes = [
        str(r["code_val"]).strip()
        for r in (
            pending_df
            .select(F.col(code_col).cast("string").alias("code_val"))
            .distinct()
            .collect()
        )
        if r["code_val"]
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
                item = dict(r)
                item["codigoItemCatalogo"] = str(item.get("codigoItemCatalogo") or code).strip()
                for col_name in ("idCompra", "idItemCompra", "idCompraItem", "niFornecedor"):
                    item[col_name] = str(item[col_name]).strip() if item.get(col_name) is not None else None
                rows.append(item)
            remaining = payload.get("paginasRestantes", 0)
            if remaining is None or int(remaining) <= 0:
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

    insert_cols = []
    insert_vals = []
    if has_code_item_col:
        insert_cols.append("codigoItemCatalogo")
        insert_vals.append("s.codigoItemCatalogo")
    if has_legacy_codigo:
        insert_cols.append("codigo")
        insert_vals.append("TRY_CAST(s.codigoItemCatalogo AS BIGINT)")

    insert_cols.extend([
        "mode", "window_start", "window_end", "attempt_count",
        "last_http_status", "last_error", "status", "first_failed_at",
        "last_failed_at", "resolved_at", "source_run_id",
    ])
    insert_vals.extend([
        "s.mode", "s.window_start", "s.window_end", "s.attempt_count",
        "s.last_http_status", "s.last_error", "s.status", "s.first_failed_at",
        "s.last_failed_at", "s.resolved_at", "s.source_run_id",
    ])

    resolved_update_set = ", t.resolved = false" if has_resolved_bool else ""
    if has_resolved_bool:
        insert_cols.append("resolved")
        insert_vals.append("false")

    spark.sql(f"""
        MERGE INTO {FAILED_REQUESTS_TABLE} AS t
        USING stg_bronze_failed AS s
        ON CAST(t.{code_col} AS STRING) = s.codigoItemCatalogo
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
            {resolved_update_set}
        WHEN NOT MATCHED THEN INSERT ({', '.join(insert_cols)})
        VALUES ({', '.join(insert_vals)})
    """)

resolved_candidates = [c for c in succeeded_codes if c in pending_set]
if resolved_candidates:
    df_resolved = spark.createDataFrame(
        [(str(c),) for c in resolved_candidates],
        "codigoItemCatalogo STRING",
    )
    df_resolved.createOrReplaceTempView("stg_bronze_resolved")

    resolved_set = "t.status = 'RESOLVED', t.resolved_at = current_timestamp()"
    if has_resolved_bool:
        resolved_set += ", t.resolved = true"

    spark.sql(f"""
        MERGE INTO {FAILED_REQUESTS_TABLE} AS t
        USING stg_bronze_resolved AS s
        ON CAST(t.{code_col} AS STRING) = s.codigoItemCatalogo
        WHEN MATCHED AND COALESCE(t.status, 'PENDING') = 'PENDING' THEN UPDATE SET
            {resolved_set}
    """)

# 6. Deduplicação por _line_key + dataHoraAtualizacaoItem e MERGE idempotente
bronze_inserted = 0
bronze_updated = 0

if rows:
    pdf_rows = pd.DataFrame(rows).astype(str)
    df_raw = (
        spark.createDataFrame(pdf_rows)
        .replace({"None": None, "none": None, "nan": None, "NaN": None, "NaT": None, "": None})
    )

    df_staged = (
        df_raw
        .withColumn(
            "dataHoraAtualizacaoItem",
            F.coalesce(
                F.expr("TRY_TO_TIMESTAMP(dataHoraAtualizacaoItem)"),
                F.expr("TRY_CAST(dataHoraAtualizacaoItem AS TIMESTAMP)"),
            ),
        )
        .withColumn(
            "_line_key",
            F.when(
                F.col("idCompraItem").isNotNull() & (F.trim(F.col("idCompraItem")) != ""),
                F.concat_ws("_", F.trim(F.col("codigoItemCatalogo")), F.lit("ITEM"), F.trim(F.col("idCompraItem"))),
            ).otherwise(
                F.concat_ws(
                    "_",
                    F.trim(F.col("codigoItemCatalogo")),
                    F.coalesce(F.trim(F.col("idCompra")), F.lit("NULL")),
                    F.coalesce(F.trim(F.col("idItemCompra")), F.lit("NULL")),
                )
            ),
        )
        .withColumn("_ingested_at", F.current_timestamp())
    )

    w_dedup = Window.partitionBy("_line_key").orderBy(
        F.col("dataHoraAtualizacaoItem").desc_nulls_last(),
        F.col("_ingested_at").desc_nulls_last(),
    )
    df_batch = (
        df_staged
        .withColumn("_rn", F.row_number().over(w_dedup))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    if spark.catalog.tableExists(BRONZE_TABLE):
        target_df = spark.table(BRONZE_TABLE)
        target_cols = set(target_df.columns)
        if "_line_key" not in target_cols:
            df_backfill = (
                target_df
                .withColumn(
                    "dataHoraAtualizacaoItem",
                    F.coalesce(
                        F.expr("TRY_TO_TIMESTAMP(CAST(dataHoraAtualizacaoItem AS STRING))"),
                        F.col("dataHoraAtualizacaoItem").cast("timestamp"),
                    ),
                )
                .withColumn(
                    "_line_key",
                    F.when(
                        F.col("idCompraItem").isNotNull() & (F.trim(F.col("idCompraItem")) != ""),
                        F.concat_ws("_", F.trim(F.col("codigoItemCatalogo")), F.lit("ITEM"), F.trim(F.col("idCompraItem"))),
                    ).otherwise(
                        F.concat_ws(
                            "_",
                            F.trim(F.col("codigoItemCatalogo")),
                            F.coalesce(F.trim(F.col("idCompra")), F.lit("NULL")),
                            F.coalesce(F.trim(F.col("idItemCompra")), F.lit("NULL")),
                        )
                    ),
                )
            )
            w_bf = Window.partitionBy("_line_key").orderBy(F.col("dataHoraAtualizacaoItem").desc_nulls_last())
            df_backfill = (
                df_backfill
                .withColumn("_rn", F.row_number().over(w_bf))
                .filter(F.col("_rn") == 1)
                .drop("_rn")
            )
            df_backfill.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(BRONZE_TABLE)
            target_df = spark.table(BRONZE_TABLE)

        bronze_fields = {f.name: f.dataType.simpleString().lower() for f in target_df.schema.fields}
        void_cols = [c for c, t in bronze_fields.items() if t in ("void", "null")]

        if void_cols:
            for col_name in void_cols:
                try:
                    spark.sql(f"ALTER TABLE {BRONZE_TABLE} ALTER COLUMN `{col_name}` TYPE STRING")
                except Exception:
                    pass

            target_df = spark.table(BRONZE_TABLE)
            bronze_fields = {f.name: f.dataType.simpleString().lower() for f in target_df.schema.fields}
            void_cols = [c for c, t in bronze_fields.items() if t in ("void", "null")]

            if void_cols:
                select_exprs = [
                    F.col(f.name).cast("string").alias(f.name) if f.name in void_cols else F.col(f.name)
                    for f in target_df.schema.fields
                ]
                (
                    target_df
                    .select(*select_exprs)
                    .write.format("delta")
                    .mode("overwrite")
                    .option("overwriteSchema", "true")
                    .saveAsTable(BRONZE_TABLE)
                )
                target_df = spark.table(BRONZE_TABLE)
                bronze_fields = {f.name: f.dataType.simpleString().lower() for f in target_df.schema.fields}

        df_merge_src = df_batch
        for col_name in df_batch.columns:
            if col_name == "_line_key":
                continue
            target_type = bronze_fields.get(col_name, "")
            if target_type == "string":
                df_merge_src = df_merge_src.withColumn(col_name, F.col(col_name).cast("string"))
            elif target_type == "timestamp" and col_name == "dataHoraAtualizacaoItem":
                df_merge_src = df_merge_src.withColumn(col_name, F.col(col_name).cast("timestamp"))

        target_schema_cols = [
            c for c in target_df.columns
            if c in df_merge_src.columns and c != "_line_key"
        ]
        update_assignments = ", ".join([f"t.`{c}` = s.`{c}`" for c in target_schema_cols])
        insert_cols = ", ".join(["`_line_key`"] + [f"`{c}`" for c in target_schema_cols])
        insert_vals = ", ".join(["s.`_line_key`"] + [f"s.`{c}`" for c in target_schema_cols])

        df_merge_src.createOrReplaceTempView("stg_bronze_merge")
        spark.sql(f"""
            MERGE INTO {BRONZE_TABLE} AS t
            USING stg_bronze_merge AS s
            ON t._line_key = s._line_key
            WHEN MATCHED AND (
                s.dataHoraAtualizacaoItem IS NOT NULL
                AND (
                    t.dataHoraAtualizacaoItem IS NULL
                    OR s.dataHoraAtualizacaoItem > t.dataHoraAtualizacaoItem
                )
            ) THEN UPDATE SET
                {update_assignments}
            WHEN NOT MATCHED THEN INSERT ({insert_cols})
            VALUES ({insert_vals})
        """)

        hist = spark.sql(f"DESCRIBE HISTORY {BRONZE_TABLE} LIMIT 20").collect()
        merge_entry = next(
            (h for h in hist if h["operation"] == "MERGE" and h["operationMetrics"]),
            None,
        )
        if merge_entry:
            op_metrics = merge_entry["operationMetrics"]
            bronze_inserted = int(op_metrics.get("numTargetRowsInserted", 0))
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
