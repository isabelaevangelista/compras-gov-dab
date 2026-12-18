from dataclasses import dataclass
import math
from typing import Any


@dataclass(frozen=True)
class ConversionResult:
    ok: bool
    rejection_reason: str | None
    effective_capacity: float | None
    conversion_factor: float | None
    canonical_quantity: float | None
    canonical_price: float | None


def _to_positive_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(str(value).strip().replace(",", "."))
    except (ValueError, TypeError):
        return None
    if math.isnan(num) or math.isinf(num) or num <= 0:
        return None
    return num


def resolve_effective_capacity(capacidade_unidade_fornecimento: Any) -> float:
    cap = _to_positive_float(capacidade_unidade_fornecimento)
    return cap if cap is not None else 1.0


def evaluate_silver_row(
    *,
    has_valid_date: bool,
    quantidade: Any,
    preco_unitario: Any,
    capacidade_unidade_fornecimento: Any,
    unidade_canonica: str | None,
    conversion_factor: Any,
    in_catalog: bool = True,
) -> ConversionResult:
    if not in_catalog:
        return ConversionResult(False, "UNKNOWN_CATALOG_ITEM", None, None, None, None)

    if not has_valid_date:
        return ConversionResult(False, "INVALID_OR_MISSING_DATE", None, None, None, None)

    qty = _to_positive_float(quantidade)
    if qty is None:
        return ConversionResult(False, "INVALID_QUANTITY", None, None, None, None)

    price = _to_positive_float(preco_unitario)
    if price is None:
        return ConversionResult(False, "INVALID_PRICE", None, None, None, None)

    if not unidade_canonica or not str(unidade_canonica).strip():
        return ConversionResult(False, "MISSING_CANONICAL_UNIT", None, None, None, None)

    factor = _to_positive_float(conversion_factor)
    if factor is None:
        return ConversionResult(False, "MISSING_CONVERSION_FACTOR", None, None, None, None)

    effective_capacity = resolve_effective_capacity(capacidade_unidade_fornecimento)
    denom = effective_capacity * factor
    if denom <= 0 or math.isnan(denom) or math.isinf(denom):
        return ConversionResult(False, "INVALID_CONVERSION_DENOMINATOR", None, None, None, None)

    canonical_quantity = qty * effective_capacity * factor
    canonical_price = price / denom

    return ConversionResult(
        ok=True,
        rejection_reason=None,
        effective_capacity=effective_capacity,
        conversion_factor=factor,
        canonical_quantity=canonical_quantity,
        canonical_price=canonical_price,
    )
