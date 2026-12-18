from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import json
from typing import Any, Callable, Iterable


ALLOWED_ACTIONS = ("warn", "drop", "fail")


@dataclass(frozen=True)
class ExpectationSpec:
    name: str
    layer: str          # "bronze" | "silver" | "gold"
    action: str         # "warn" | "drop" | "fail"
    description: str
    rationale: str


@dataclass
class ExpectationResult:
    name: str
    layer: str
    action: str
    passed: bool
    total_rows: int
    violating_rows: int
    violation_rate: float
    description: str
    rationale: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class DataQualityFailedError(RuntimeError):
    def __init__(self, failures: list[ExpectationResult]):
        self.failures = failures
        names = ", ".join(f"{f.name} ({f.violating_rows}/{f.total_rows})" for f in failures)
        super().__init__(f"Data quality FAIL expectations triggered: {names}")


def evaluate_predicate_expectations(
    rows: Iterable[dict[str, Any]],
    rules: list[tuple[ExpectationSpec, Callable[[dict[str, Any]], bool]]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[ExpectationResult]]:
    """
    Avalia regras linha a linha (útil para testes locais com pytest e auditoria).
    Retorna: (kept_rows, dropped_rows, results)
    """
    materialized = [dict(r) for r in rows]
    total = len(materialized)

    dropped_by_idx: set[int] = set()
    dropped_rows: list[dict[str, Any]] = []
    results: list[ExpectationResult] = []
    hard_failures: list[ExpectationResult] = []

    for spec, predicate in rules:
        if spec.action not in ALLOWED_ACTIONS:
            raise ValueError(f"Invalid DQ action '{spec.action}' for rule '{spec.name}'")

        violations = 0
        for idx, row in enumerate(materialized):
            ok = bool(predicate(row))
            if not ok:
                violations += 1
                if spec.action == "drop" and idx not in dropped_by_idx:
                    dropped_by_idx.add(idx)
                    flagged = dict(row)
                    flagged["_dq_drop_reason"] = spec.name
                    dropped_rows.append(flagged)

        rate = (violations / total) if total > 0 else 0.0
        passed = violations == 0
        res = ExpectationResult(
            name=spec.name,
            layer=spec.layer,
            action=spec.action,
            passed=passed,
            total_rows=total,
            violating_rows=violations,
            violation_rate=round(rate, 6),
            description=spec.description,
            rationale=spec.rationale,
        )
        results.append(res)
        if spec.action == "fail" and not passed:
            hard_failures.append(res)

    kept_rows = [row for idx, row in enumerate(materialized) if idx not in dropped_by_idx]

    if hard_failures:
        raise DataQualityFailedError(hard_failures)

    return kept_rows, dropped_rows, results


def build_dq_report(
    *,
    run_id: str | None,
    target_env: str,
    results: list[ExpectationResult],
) -> dict[str, Any]:
    serialized = [r.to_dict() for r in results]
    return {
        "evaluated_at": datetime.now(timezone.utc).isoformat(),
        "run_id": run_id,
        "target": target_env,
        "status": "PASSED_WITH_WARNINGS" if any(not r.passed for r in results) else "PASSED",
        "summary": {
            "total_rules": len(results),
            "failed_rules": sum(1 for r in results if not r.passed),
            "warn_violations": sum(r.violating_rows for r in results if r.action == "warn"),
            "drop_violations": sum(r.violating_rows for r in results if r.action == "drop"),
            "fail_violations": sum(r.violating_rows for r in results if r.action == "fail"),
        },
        "expectations": serialized,
    }


def persist_dq_results(
    spark,
    *,
    dq_table: str,
    run_id: str | None,
    mode: str,
    target_env: str,
    results: list[ExpectationResult],
) -> None:
    if not results:
        return

    now_ts = datetime.now(timezone.utc).replace(tzinfo=None)
    payload_rows = [
        (
            str(run_id or ""),
            str(mode),
            str(target_env),
            r.layer,
            r.name,
            r.action,
            bool(r.passed),
            int(r.total_rows),
            int(r.violating_rows),
            float(r.violation_rate),
            r.description,
            r.rationale,
            now_ts,
        )
        for r in results
    ]

    df_dq = spark.createDataFrame(
        payload_rows,
        schema="""
            run_id STRING,
            mode STRING,
            target_env STRING,
            layer STRING,
            expectation_name STRING,
            action STRING,
            passed BOOLEAN,
            total_rows BIGINT,
            violating_rows BIGINT,
            violation_rate DOUBLE,
            description STRING,
            rationale STRING,
            evaluated_at TIMESTAMP
        """,
    )
    df_dq.write.format("delta").mode("append").saveAsTable(dq_table)
