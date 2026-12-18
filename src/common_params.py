import json
import uuid
from pyspark.sql.types import DateType, LongType, StringType, StructField, StructType, TimestampType

RUN_METRICS_SCHEMA = StructType([
    StructField("run_id", StringType(), True),
    StructField("mode", StringType(), True),
    StructField("started_at", TimestampType(), True),
    StructField("finished_at", TimestampType(), True),
    StructField("window_start", DateType(), True),
    StructField("window_end", DateType(), True),
    StructField("records_extracted", LongType(), True),
    StructField("bronze_inserted", LongType(), True),
    StructField("bronze_updated", LongType(), True),
    StructField("rejected_rows_by_reason", StringType(), True),
    StructField("gold_rows", LongType(), True),
    StructField("failed_requests_count", LongType(), True),
])


def get_pipeline_params(dbutils):
    defaults = [
        ("catalog", "workspace"),
        ("schema", "compras_gov_dev"),
        ("raw_volume_path", "/Volumes/workspace/compras_gov_dev/raw_inputs"),
        ("mode", "incremental"),
        ("parent_run_id", ""),
    ]
    for name, default in defaults:
        try:
            dbutils.widgets.text(name, default)
        except Exception:
            pass

    parent_run_id = dbutils.widgets.get("parent_run_id").strip()
    return {
        "catalog": dbutils.widgets.get("catalog").strip(),
        "schema": dbutils.widgets.get("schema").strip(),
        "raw_volume_path": dbutils.widgets.get("raw_volume_path").strip(),
        "mode": dbutils.widgets.get("mode").strip(),
        "parent_run_id": parent_run_id or None,
    }


def append_run_metric(
    spark,
    run_metrics_table: str,
    mode: str,
    started_at,
    finished_at,
    window_start=None,
    window_end=None,
    records_extracted=None,
    bronze_inserted=None,
    bronze_updated=None,
    rejected_payload: dict | None = None,
    gold_rows=None,
    failed_requests_count: int = 0,
    run_id: str | None = None,
):
    actual_run_id = run_id or str(uuid.uuid4())
    row = [(
        actual_run_id,
        mode,
        started_at,
        finished_at,
        window_start,
        window_end,
        records_extracted,
        bronze_inserted,
        bronze_updated,
        json.dumps(rejected_payload or {}, ensure_ascii=False),
        gold_rows,
        int(failed_requests_count),
    )]
    df_log = spark.createDataFrame(row, schema=RUN_METRICS_SCHEMA)
    df_log.write.format("delta").mode("append").saveAsTable(run_metrics_table)
    return actual_run_id
