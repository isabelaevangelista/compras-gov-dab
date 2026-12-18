from src.bronze_dedup import deduplicate_bronze_records, should_update_bronze_row


def test_deduplicate_keeps_newest_data_hora_atualizacao_item():
    rows = [
        {
            "codigoItemCatalogo": "100",
            "idCompraItem": "1",
            "dataHoraAtualizacaoItem": "2025-01-10T10:00:00Z",
            "precoUnitario": "10.0",
        },
        {
            "codigoItemCatalogo": "100",
            "idCompraItem": "1",
            "dataHoraAtualizacaoItem": "2025-01-12T08:30:00-03:00",
            "precoUnitario": "12.5",
        },
    ]
    result = deduplicate_bronze_records(rows)
    assert len(result) == 1
    assert result[0]["precoUnitario"] == "12.5"


def test_should_update_bronze_row_respects_timestamp_and_nulls():
    assert should_update_bronze_row(None, "2025-02-01T00:00:00Z") is True
    assert should_update_bronze_row("2025-02-01T00:00:00Z", "2025-01-31T23:59:59Z") is False
    assert should_update_bronze_row("2025-02-01T00:00:00Z", "2025-02-01T00:00:00Z") is False
    assert should_update_bronze_row("2025-02-01T00:00:00Z", "2025-02-02T00:00:00Z") is True
