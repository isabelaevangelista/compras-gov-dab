# Databricks notebook source
import os
import sys
from pyspark.sql import functions as F

_NOTEBOOK_DIR = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else ""
for _candidate in (_NOTEBOOK_DIR, "/Workspace/Repos", os.getcwd()):
    if _candidate and _candidate not in sys.path:
        sys.path.append(_candidate)

from common_params import append_run_metric, get_pipeline_params
from dq_expectations import (
    DataQualityFailedError,
    ExpectationResult,
    build_dq_report,
    persist_dq_results,
)

params = get_pipeline_params(dbutils)
CATALOG = params["catalog"]
SCHEMA = params["schema"]
MODE = (params.get("mode") or "incremental").strip().lower()
PARENT_RUN_ID = params["parent_run_id"]

SILVER_TABLE = f"{CATALOG}.{SCHEMA}.silver_prices"
QUARANTINE_TABLE = f"{CATALOG}.{SCHEMA}.silver_prices_quarantine"
GOLD_TABLE = f"{CATALOG}.{SCHEMA}.gold_monthly_prices"
RUN_METRICS_TABLE = f"{CATALOG}.{SCHEMA}.run_metrics"
DQ_TABLE = f"{CATALOG}.{SCHEMA}.dq_expectations_results"

started_at = spark.sql("SELECT current_timestamp()").collect()[0][0]

df_silver = spark.table(SILVER_TABLE)
silver_total = int(df_silver.count())

df_eligible = (
    df_silver
    .withColumn("codigoItemCatalogo", F.trim(F.col("codigoItemCatalogo").cast("string")))
    .withColumn("nomeUnidadeFornecimento", F.trim(F.col("nomeUnidadeFornecimento").cast("string")))
    .withColumn("unidade_canonica", F.trim(F.col("unidade_canonica").cast("string")))
    .filter(
        F.col("dataResultado").isNotNull()
        & F.col("codigoItemCatalogo").isNotNull()
        & (F.col("codigoItemCatalogo") != "")
        & F.col("nomeUnidadeFornecimento").isNotNull()
        & (F.col("nomeUnidadeFornecimento") != "")
        & F.col("canonical_quantity").isNotNull()
        & F.col("canonical_price").isNotNull()
        & (F.col("canonical_quantity") > 0)
        & (F.col("canonical_price") > 0)
    )
)
eligible_total = int(df_eligible.count())
dropped_rows = max(silver_total - eligible_total, 0)

df_gold = (
    df_eligible
    .withColumn("mes", F.trunc(F.col("dataResultado"), "month"))
    .groupBy("codigoItemCatalogo", "nomeUnidadeFornecimento", "mes")
    .agg(
        F.first("unidade_canonica", ignorenulls=True).alias("unidade_canonica"),
        (
            F.sum(F.col("canonical_quantity") * F.col("canonical_price"))
            / F.sum(F.col("canonical_quantity"))
        ).alias("valor_medio"),
        F.count("*").alias("qtd_transacoes"),
        F.sum("canonical_quantity").alias("quantidade_canonica_total"),
        F.countDistinct(
            F.when(
                F.col("niFornecedor").isNotNull() & (F.trim(F.col("niFornecedor").cast("string")) != ""),
                F.trim(F.col("niFornecedor").cast("string")),
            )
        ).alias("qtd_fornecedores"),
        F.current_timestamp().alias("_updated_at"),
        F.lit(str(PARENT_RUN_ID) if PARENT_RUN_ID else None).alias("source_run_id"),
    )
)

df_gold.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_TABLE)

gold_tbl = spark.table(GOLD_TABLE)
total_gold = int(gold_tbl.count())
distinct_grain = int(
    gold_tbl.select("codigoItemCatalogo", "nomeUnidadeFornecimento", "mes").distinct().count()
)
sum_tx = int(gold_tbl.agg(F.sum("qtd_transacoes")).collect()[0][0] or 0)
single_supplier = int(gold_tbl.filter(F.col("qtd_fornecedores") <= 1).count())

null_key_rows = int(
    gold_tbl.filter(
        F.col("codigoItemCatalogo").isNull()
        | F.col("nomeUnidadeFornecimento").isNull()
        | F.col("mes").isNull()
        | F.col("unidade_canonica").isNull()
    ).count()
)

inf_pos = F.lit(float("inf"))
inf_neg = F.lit(float("-inf"))
bad_metrics = int(
    gold_tbl.filter(
        F.col("valor_medio").isNull()
        | F.col("quantidade_canonica_total").isNull()
        | F.isnan("valor_medio")
        | F.isnan("quantidade_canonica_total")
        | (F.col("valor_medio") == inf_pos)
        | (F.col("valor_medio") == inf_neg)
        | (F.col("quantidade_canonica_total") <= 0)
        | (F.col("qtd_transacoes") <= 0)
    ).count()
)

dup_grain_rows = max(total_gold - distinct_grain, 0)
empty_gold_violation = 1 if (silver_total > 0 and total_gold == 0) else 0

gold_results = [
    ExpectationResult(
        name="gold_non_empty_when_silver_present",
        layer="gold",
        action="fail",
        passed=(empty_gold_violation == 0),
        total_rows=total_gold,
        violating_rows=empty_gold_violation,
        violation_rate=1.0 if empty_gold_violation else 0.0,
        description="gold_monthly_prices não pode ficar vazia quando silver_prices possui linhas.",
        rationale="Previne publicação vazia acidental após execução da Silver.",
    ),
    ExpectationResult(
        name="gold_unique_grain",
        layer="gold",
        action="fail",
        passed=(dup_grain_rows == 0),
        total_rows=total_gold,
        violating_rows=dup_grain_rows,
        violation_rate=(dup_grain_rows / total_gold) if total_gold else 0.0,
        description="Grão único por (codigoItemCatalogo, nomeUnidadeFornecimento, mes).",
        rationale="Duplicidade no grão quebra contratos analíticos e séries temporais.",
    ),
    ExpectationResult(
        name="gold_non_null_keys",
        layer="gold",
        action="fail",
        passed=(null_key_rows == 0),
        total_rows=total_gold,
        violating_rows=null_key_rows,
        violation_rate=(null_key_rows / total_gold) if total_gold else 0.0,
        description="Chaves e unidade_canonica não nulas na Gold.",
        rationale="Garante aderência ao Data Contract da camada Gold.",
    ),
    ExpectationResult(
        name="gold_valid_metrics",
        layer="gold",
        action="fail",
        passed=(bad_metrics == 0),
        total_rows=total_gold,
        violating_rows=bad_metrics,
        violation_rate=(bad_metrics / total_gold) if total_gold else 0.0,
        description="valor_medio finito/positivo, quantidade_canonica_total > 0 e qtd_transacoes > 0.",
        rationale="Bloqueia publicação de agregações numéricas inválidas ou NaN/Inf.",
    ),
    ExpectationResult(
        name="gold_drop_missing_unit_supplier",
        layer="gold",
        action="drop",
        passed=(dropped_rows == 0),
        total_rows=silver_total,
        violating_rows=dropped_rows,
        violation_rate=(dropped_rows / silver_total) if silver_total else 0.0,
        description="Linhas da Silver sem dataResultado, unidade de fornecimento ou valores positivos são excluídas da agregação.",
        rationale="Evita propagar registros incompletos para a série mensal.",
    ),
    ExpectationResult(
        name="gold_single_supplier_groups",
        layer="gold",
        action="warn",
        passed=(single_supplier == 0),
        total_rows=total_gold,
        violating_rows=single_supplier,
        violation_rate=(single_supplier / total_gold) if total_gold else 0.0,
        description="Grupos mensais com apenas 1 fornecedor (qtd_fornecedores <= 1).",
        rationale="Alerta de baixa concorrência/amostra sem bloquear a publicação.",
    ),
]

quarantine_by_reason = (
    {
        r["rejection_reason"]: int(r["count"])
        for r in spark.table(QUARANTINE_TABLE).groupBy("rejection_reason").count().collect()
    }
    if spark.catalog.tableExists(QUARANTINE_TABLE)
    else {}
)

hard_failures = [r for r in gold_results if r.action == "fail" and not r.passed]
has_warnings = any(not r.passed for r in gold_results)

status = "FAIL" if hard_failures else ("PASS_WITH_WARN" if has_warnings else "PASS")
error_msg = None
raise_exc = None

try:
    persist_dq_results(
        spark=spark,
        dq_table=DQ_TABLE,
        run_id=PARENT_RUN_ID,
        mode=f"gold_{MODE}",
        target_env=f"{CATALOG}.{SCHEMA}",
        results=gold_results,
    )
    if hard_failures:
        raise DataQualityFailedError(hard_failures)
except Exception as exc:
    status = "FAIL"
    error_msg = str(exc)
    raise_exc = exc
finally:
    win = gold_tbl.agg(F.min("mes").alias("min_mes"), F.max("mes").alias("max_mes")).collect()[0]
    finished_at = spark.sql("SELECT current_timestamp()").collect()[0][0]
    dq_report = build_dq_report(run_id=PARENT_RUN_ID, target_env=f"{CATALOG}.{SCHEMA}", results=gold_results)

    payload = {
        "layer": "gold",
        "target": GOLD_TABLE,
        "gold_dq_status": status,
        "silver_total": silver_total,
        "silver_eligible": eligible_total,
        "GOLD_DROP_MISSING_UNIT_SUPPLIER": dropped_rows,
        "gold_single_supplier_groups": single_supplier,
        "sum_qtd_transacoes": sum_tx,
        "silver_quarantine_by_reason": quarantine_by_reason,
        "dq_summary": dq_report["summary"],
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
        gold_rows=total_gold,
        failed_requests_count=1 if status == "FAIL" else 0,
    )
    print(f"[GOLD APPENDED] run_id={run_id} | gold_rows={total_gold} | status={status}")
    if raise_exc is not None:
        raise raise_exc
