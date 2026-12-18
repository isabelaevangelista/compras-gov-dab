from datetime import date
from src.gold_aggregate import aggregate_monthly_prices


def test_gold_weighted_average_and_grain_uniqueness():
    silver_rows = [
        {
            "codigoItemCatalogo": "100",
            "nomeUnidadeFornecimento": "UNIDADE ",
            "unidade_canonica": "UN",
            "dataResultado": "2025-03-05",
            "canonical_quantity": 10.0,
            "canonical_price": 20.0,
            "niFornecedor": "11111111000101",
        },
        {
            "codigoItemCatalogo": "100",
            "nomeUnidadeFornecimento": "UNIDADE",
            "unidade_canonica": "UN",
            "dataResultado": "2025-03-22",
            "canonical_quantity": 30.0,
            "canonical_price": 40.0,
            "niFornecedor": "22222222000102",
        },
    ]

    gold = aggregate_monthly_prices(silver_rows)
    assert len(gold) == 1
    row = gold[0]
    assert row["mes"] == date(2025, 3, 1)
    assert row["quantidade_canonica_total"] == 40.0
    # Média ponderada exata: (10*20 + 30*40) / 40 = 1400 / 40 = 35.0
    assert row["valor_medio"] == 35.0
    assert row["qtd_transacoes"] == 2
    assert row["qtd_fornecedores"] == 2
