from src.bronze_dedup import (
    build_line_key,
    deduplicate_bronze_records,
    parse_update_timestamp,
    should_update_bronze_row,
)


def test_build_line_key_prefers_id_compra_item():
    key = build_line_key({
        "codigoItemCatalogo": "445123",
        "idCompraItem": "98765",
        "idCompra": "111",
        "idItemCompra": "222",
    })
    assert key == "445123_ITEM_98765"


def test_build_line_key_fallback_compra_e_item():
    key = build_line_key({
        "codigoItemCatalogo": "445123",
        "idCompra": "111",
        "idItemCompra": "222",
    })
    assert key == "445123_111_222"


def test_parse_update_timestamp_normalizes_timezone():
    dt_z = parse_update_timestamp("2025-05-01T12:00:00Z")
    dt_sp = parse_update_timestamp("2025-05-01T09:00:00-03:00")
    assert dt_z is not None
    assert dt_sp is not None
    assert dt_z == dt_sp
    assert parse_update_timestamp("") is None
    assert parse_update_timestamp(None) is None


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
