from datetime import date, datetime
from typing import Any


def to_month_start(dt_val: Any) -> date | None:
    if dt_val is None:
        return None
    if isinstance(dt_val, datetime):
        d = dt_val.date()
    elif isinstance(dt_val, date):
        d = dt_val
    else:
        text = str(dt_val).strip()[:10]
        if not text:
            return None
        try:
            d = date.fromisoformat(text)
        except ValueError:
            return None
    return date(d.year, d.month, 1)


def aggregate_monthly_prices(silver_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """
    Agrega linhas elegíveis da Silver no grão (codigoItemCatalogo, nomeUnidadeFornecimento, mes)
    calculando valor_medio ponderado por canonical_quantity sem arredondamento.
    """
    buckets: dict[tuple[str, str, date], dict[str, Any]] = {}

    for row in silver_rows:
        mes = to_month_start(row.get("dataResultado"))
        code = str(row.get("codigoItemCatalogo") or "").strip()
        unit_supply = str(row.get("nomeUnidadeFornecimento") or "").strip()
        canon_unit = str(row.get("unidade_canonica") or "").strip()

        qty = row.get("canonical_quantity")
        price = row.get("canonical_price")

        if not mes or not code or not unit_supply:
            continue
        if qty is None or price is None or float(qty) <= 0 or float(price) <= 0:
            continue

        qty_f = float(qty)
        price_f = float(price)
        key = (code, unit_supply, mes)

        if key not in buckets:
            buckets[key] = {
                "codigoItemCatalogo": code,
                "nomeUnidadeFornecimento": unit_supply,
                "mes": mes,
                "unidade_canonica": canon_unit or None,
                "weighted_sum": 0.0,
                "quantidade_canonica_total": 0.0,
                "qtd_transacoes": 0,
                "suppliers": set(),
            }

        b = buckets[key]
        if not b["unidade_canonica"] and canon_unit:
            b["unidade_canonica"] = canon_unit
        b["weighted_sum"] += qty_f * price_f
        b["quantidade_canonica_total"] += qty_f
        b["qtd_transacoes"] += 1

        supplier = str(row.get("niFornecedor") or "").strip()
        if supplier:
            b["suppliers"].add(supplier)

    output: list[dict[str, Any]] = []
    for key in sorted(buckets.keys()):
        b = buckets[key]
        total_qty = b["quantidade_canonica_total"]
        valor_medio = b["weighted_sum"] / total_qty if total_qty > 0 else None
        output.append({
            "codigoItemCatalogo": b["codigoItemCatalogo"],
            "nomeUnidadeFornecimento": b["nomeUnidadeFornecimento"],
            "mes": b["mes"],
            "unidade_canonica": b["unidade_canonica"],
            "valor_medio": valor_medio,
            "qtd_transacoes": b["qtd_transacoes"],
            "quantidade_canonica_total": total_qty,
            "qtd_fornecedores": len(b["suppliers"]),
        })

    return output
