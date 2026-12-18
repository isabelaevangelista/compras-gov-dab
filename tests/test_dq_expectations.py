import pytest
from src.dq_expectations import (
    DataQualityFailedError,
    ExpectationSpec,
    build_dq_report,
    evaluate_predicate_expectations,
)


def test_drop_and_warn_without_failing_run():
    rows = [
        {"codigo": "1", "preco": 10.0, "fornecedor": "123"},
        {"codigo": "2", "preco": 0.0, "fornecedor": "456"},
        {"codigo": "3", "preco": 20.0, "fornecedor": None},
    ]
    rules = [
        (
            ExpectationSpec("positive_price", "silver", "drop", "Preço > 0", "Quarentena"),
            lambda r: r["preco"] > 0,
        ),
        (
            ExpectationSpec("supplier_present", "silver", "warn", "Fornecedor presente", "Alerta"),
            lambda r: bool(r["fornecedor"]),
        ),
    ]

    kept, dropped, results = evaluate_predicate_expectations(rows, rules)
    assert len(kept) == 2
    assert len(dropped) == 1
    assert dropped[0]["codigo"] == "2"

    report = build_dq_report(run_id="r-1", target_env="dev", results=results)
    assert report["status"] == "PASSED_WITH_WARNINGS"
    assert report["summary"]["drop_violations"] == 1
    assert report["summary"]["warn_violations"] == 1


def test_fail_expectation_raises():
    rows = [{"codigo": "1", "mes_dup": 1}]
    rules = [
        (
            ExpectationSpec("unique_grain", "gold", "fail", "Sem duplicidade", "Contrato"),
            lambda r: r["mes_dup"] == 0,
        )
    ]

    with pytest.raises(DataQualityFailedError):
        evaluate_predicate_expectations(rows, rules)
