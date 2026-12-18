from datetime import date, datetime
import json
import math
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


def _to_timestamp_or_none(value):
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            return datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            return None
    return None


def _to_date_or_none(value):
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        text = value.strip()[:10]
        if not text:
            return None
        try:
            return date.fromisoformat(text)
        except ValueError:
            return None
    return None


def _to_int_or_none(value, default: int | None = None):
    if value is None or value == "":
        return default
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            return default
        return int(value)
    try:
        text = str(value).strip()
        if not text or text.lower() in ("none", "null", "nan", "nat"):
            return default
        num = float(text)
        if math.isnan(num) or math.isinf(num):
            return default
        return int(num)
    except (ValueError, TypeError):
        return default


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
    actual_run_id = str(run_id) if run_id else str(uuid.uuid4())
    row = [(
        actual_run_id,
        str(mode) if mode is not None else None,
        _to_timestamp_or_none(started_at),
        _to_timestamp_or_none(finished_at),
        _to_date_or_none(window_start),
        _to_date_or_none(window_end),
        _to_int_or_none(records_extracted, default=None),
        _to_int_or_none(bronze_inserted, default=None),
        _to_int_or_none(bronze_updated, default=None),
        json.dumps(rejected_payload or {}, ensure_ascii=False, default=str),
        _to_int_or_none(gold_rows, default=None),
        _to_int_or_none(failed_requests_count, default=0),
    )]
    df_log = spark.createDataFrame(row, schema=RUN_METRICS_SCHEMA)
    df_log.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(run_metrics_table)
    return actual_run_id
