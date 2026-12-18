from datetime import datetime, timezone
from typing import Any


def parse_update_timestamp(value: Any) -> datetime | None:
    """Converte dataHoraAtualizacaoItem para datetime UTC aware (ou None)."""
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        text = str(value).strip()
        if not text or text.lower() in ("none", "null", "nan", "nat"):
            return None
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(text)
        except ValueError:
            return None

    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def build_line_key(record: dict[str, Any]) -> str:
    code = str(record.get("codigoItemCatalogo") or "").strip()
    id_compra_item = record.get("idCompraItem")
    if id_compra_item is not None and str(id_compra_item).strip() not in ("", "None", "null"):
        return f"{code}_ITEM_{str(id_compra_item).strip()}"

    id_compra = str(record.get("idCompra") or "NULL").strip()
    id_item_compra = str(record.get("idItemCompra") or "NULL").strip()
    return f"{code}_{id_compra}_{id_item_compra}"


def deduplicate_bronze_records(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Mantém 1 registro por _line_key priorizando maior dataHoraAtualizacaoItem."""
    winners: dict[str, tuple[tuple[int, float, int], dict[str, Any]]] = {}

    for idx, rec in enumerate(records):
        key = build_line_key(rec)
        ts = parse_update_timestamp(rec.get("dataHoraAtualizacaoItem"))
        rank = (1, ts.timestamp(), -idx) if ts is not None else (0, float("-inf"), -idx)

        current = winners.get(key)
        if current is None or rank > current[0]:
            item = dict(rec)
            item["_line_key"] = key
            winners[key] = (rank, item)

    return [item for _, item in winners.values()]


def should_update_bronze_row(
    target_updated_at: Any,
    source_updated_at: Any,
) -> bool:
    """Atualiza somente quando a origem tem timestamp mais recente (ou alvo é NULL)."""
    src_dt = parse_update_timestamp(source_updated_at)
    if src_dt is None:
        return False

    tgt_dt = parse_update_timestamp(target_updated_at)
    if tgt_dt is None:
        return True

    return src_dt > tgt_dt
