# Pipeline Lakehouse — Preços de Compras Públicas (Compras.gov.br)

Pipeline Medallion (Bronze, Silver, Gold) implementado em PySpark, Delta Lake e Unity Catalog, empacotado e implantado via **Databricks Asset Bundles (DAB)** nos ambientes `dev` (`workspace.compras_gov_dev`) e `prod` (`workspace.compras_gov_prod`).

## Arquitetura e Componentes
- `src/common_params.py`: leitura de parâmetros do job (`catalog`, `schema`, `raw_volume_path`, `mode`, `parent_run_id`) e persistência de telemetria em `run_metrics`.
- `src/bronze_ingest.py`: extração paginada da API `1_consultarMaterial`, retry com backoff (`429`/`5xx`), fila de recuperação `bronze_failed_requests`, evolução defensiva de schema (`VOID` -> `STRING`) e `MERGE` idempotente por `_line_key`.
- `src/silver_transform.py`: limpeza, tipagem, normalização UTC, conversão de unidades e roteamento de registros inválidos para `silver_prices_quarantine`.
- `src/gold_aggregate.py`: cálculo da série mensal de preços médios ponderados em `gold_monthly_prices` (sem arredondamento).
- `tests/`: suíte unitária com `pytest` (`12 passed`).

## Como Executar

### 1. Testes unitários locais
```bash
pytest -v --junitxml=artifacts/pytest-report.xml
