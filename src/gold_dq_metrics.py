# Databricks notebook source
from pyspark.sql import functions as F

from common_params import append_run_metric, get_pipeline_params

params = get_pipeline_params(dbutils)
CATALOG = params["catalog"]
SCHEMA = params["schema"]
PARENT_RUN_ID = params["parent_run_id"]

SILVER_TABLE = f"{CATALOG}.{SCHEMA}.silver_prices"
QUARANTINE_TABLE = f"{CATALOG}.{SCHEMA}.silver_prices_quarantine"
GOLD_TABLE = f"{CATALOG}.{SCHEMA}.gold_monthly_prices"
RUN_METRICS_TABLE = f"{CATALOG}.{SCHEMA}.run_metrics"

started_at = spark.sql("SELECT current_timestamp()").collect()[0][0]

df_silver = spark.table(SILVER_TABLE)

df_eligible = df_silver.filter(
    F.col("dataResultado").isNotNull()
    & F.col("nomeUnidadeFornecimento").isNotNull()
    & (F.trim(F.col("nomeUnidadeFornecimento")) != "")
    & (F.col("canonical_quantity") > 0)
    & (F.col("canonical_price") > 0)
)

dropped_rows = df_silver.count() - df_eligible.count()

df_gold = (
    df_eligible
    .withColumn("mes", F.trunc(F.col("dataResultado"), "month"))
    .groupBy("codigoItemCatalogo", "nomeUnidadeFornecimento", "mes", "unidade_canonica")
    .agg(
        (
            F.sum(F.col("canonical_quantity") * F.col("canonical_price"))
            / F.sum(F.col("canonical_quantity"))
        ).alias("valor_medio"),
        F.count("*").alias("qtd_transacoes"),
        F.sum("canonical_quantity").alias("quantidade_canonica_total"),
        F.countDistinct("niFornecedor").alias("qtd_fornecedores"),
    )
)

df_gold.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_TABLE)

gold_tbl = spark.table(GOLD_TABLE)
total_gold = gold_tbl.count()
distinct_grain = gold_tbl.select("codigoItemCatalogo", "nomeUnidadeFornecimento", "mes").distinct().count()
sum_tx = gold_tbl.agg(F.sum("qtd_transacoes")).collect()[0][0] or 0
single_supplier = gold_tbl.filter(F.col("qtd_fornecedores") <= 1).count()

bad_metrics = gold_tbl.filter(
    F.col("valor_medio").isNull()
    | F.col("quantidade_canonica_total").isNull()
    | F.isnan("valor_medio")
    | F.isnan("quantidade_canonica_total")
    | (F.col("valor_medio") == float("inf"))
    | (F.col("valor_medio") == float("-inf"))
    | (F.col("quantidade_canonica_total") <= 0)
    | (F.col("qtd_transacoes") <= 0)
).count()

quarantine_by_reason = (
    {
        r["rejection_reason"]: int(r["count"])
        for r in spark.table(QUARANTINE_TABLE).groupBy("rejection_reason").count().collect()
    }
    if spark.catalog.tableExists(QUARANTINE_TABLE)
    else {}
)

status = "PASS"
error_msg = None
try:
    if total_gold == 0:
        raise AssertionError("[FAIL] gold_monthly_prices está vazia.")
    if total_gold != distinct_grain:
        raise AssertionError(f"[FAIL] Duplicatas no grão Gold: {total_gold} vs {distinct_grain}")
    if bad_metrics > 0:
        raise AssertionError(f"[FAIL] Métricas inválidas na Gold: {bad_metrics}")
    if dropped_rows > 0 or single_supplier > 0:
        status = "PASS_WITH_WARN"
    raise_exc = None
except Exception as exc:
    status = "FAIL"
    error_msg = str(exc)
    raise_exc = exc
finally:
    win = gold_tbl.agg(F.min("mes").alias("min_mes"), F.max("mes").alias("max_mes")).collect()[0]
    finished_at = spark.sql("SELECT current_timestamp()").collect()[0][0]

    payload = {
        "layer": "gold",
        "target": GOLD_TABLE,
        "gold_dq_status": status,
        "silver_total": int(df_silver.count()),
        "silver_eligible": int(df_eligible.count()),
        "GOLD_DROP_MISSING_UNIT_SUPPLIER": int(dropped_rows),
        "gold_single_supplier_groups": int(single_supplier),
        "sum_qtd_transacoes": int(sum_tx),
        "silver_quarantine_by_reason": quarantine_by_reason,
    }
    if PARENT_RUN_ID:
        payload["parent_run_id"] = PARENT_RUN_ID
    if error_msg:
        payload["gold_dq_error"] = error_msg

    run_id = append_run_metric(
        spark=spark,
        run_metrics_table=RUN_METRICS_TABLE,
        mode="gold_dq_update",
        started_at=started_at,
        finished_at=finished_at,
        window_start=win["min_mes"],
        window_end=win["max_mes"],
        rejected_payload=payload,
        gold_rows=int(total_gold),
        failed_requests_count=1 if status == "FAIL" else 0,
    )
    print(f"[GOLD APPENDED] run_id={run_id} | gold_rows={total_gold} | status={status}")
    if raise_exc is not None:
        raise raise_exc
