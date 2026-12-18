from src.silver_transform import evaluate_silver_row, resolve_effective_capacity


def test_effective_capacity_defaults_to_one_when_zero_or_invalid():
    assert resolve_effective_capacity(0) == 1.0
    assert resolve_effective_capacity(-5) == 1.0
    assert resolve_effective_capacity(None) == 1.0
    assert resolve_effective_capacity(12.5) == 12.5


def test_canonical_conversion_formula():
    res = evaluate_silver_row(
        has_valid_date=True,
        quantidade=2.0,
        preco_unitario=100.0,
        capacidade_unidade_fornecimento=0.0,  # vira 1.0
        unidade_canonica="UN",
        conversion_factor=0.5,
    )
    assert res.ok is True
    assert res.effective_capacity == 1.0
    assert res.canonical_quantity == 1.0
    assert res.canonical_price == 200.0


def test_rejects_invalid_price_and_missing_conversion():
    r1 = evaluate_silver_row(
        has_valid_date=True,
        quantidade=1.0,
        preco_unitario=0.0,
        capacidade_unidade_fornecimento=1.0,
        unidade_canonica="KG",
        conversion_factor=1.0,
    )
    assert r1.ok is False
    assert r1.rejection_reason == "INVALID_PRICE"

    r2 = evaluate_silver_row(
        has_valid_date=True,
        quantidade=1.0,
        preco_unitario=50.0,
        capacidade_unidade_fornecimento=1.0,
        unidade_canonica="KG",
        conversion_factor=None,
    )
    assert r2.ok is False
    assert r2.rejection_reason == "MISSING_CONVERSION_FACTOR"
