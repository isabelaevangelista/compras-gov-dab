# Design Note — Pipeline Lakehouse de Preços Públicos (Compras.gov.br)

## 1. Contexto e Objetivo
Construir um pipeline de engenharia de dados reprodutível, auditável e governado no Databricks (Unity Catalog + Delta Lake + Databricks Asset Bundles) para ingestão, saneamento, normalização de unidades e cálculo de séries mensais de preços médios ponderados a partir da API Dados Abertos (`1_consultarMaterial`).

## 2. Arquitetura Medallion e Fluxo de Dados
- **Fonte & Parametrização (`raw` Volume):** leitura dos arquivos de controle `public_procurement_catalog_items.csv` e `public_procurement_unit_conversions.csv` armazenados em Volume gerenciado no Unity Catalog.
- **Bronze (`bronze_prices` + `bronze_failed_requests`):**
  - Ingestão via `requests.Session()` com paginação, backoff exponencial para erros `429`/`5xx` e respeito ao cabeçalho `Retry-After`.
  - Carga `full` (desde `2021-01-01`) e carga `incremental` baseada na última execução bem-sucedida em `run_metrics` com janela de sobreposição (`OVERLAP_DAYS = 3`) para capturar atualizações tardias.
  - Idempotência garantida por chave determinística `_line_key` (`codigoItemCatalogo` + `idCompraItem` ou fallback `idCompra`/`idItemCompra`) e `MERGE INTO` condicionado a `dataHoraAtualizacaoItem`.
  - Resiliência operacional: códigos com falha são persistidos em `bronze_failed_requests` (`status = PENDING`) e reprocessados automaticamente nas execuções seguintes sem filtro de data até resolução (`status = RESOLVED`).
- **Silver (`silver_prices` + `silver_prices_quarantine`):**
  - Padronização de tipos, parsing de datas com normalização UTC, remoção de duplicidades e normalização de unidades de medida via tabela de conversão.
  - **Padrão Quarentena:** registros com preço/quantidade inválidos, chave ausente ou unidade sem fator de conversão são desviados para `silver_prices_quarantine` com motivo explícito de rejeição, preservando rastreabilidade sem interromper o lote válido.
- **Gold (`gold_monthly_prices`):**
  - Agregação mensal por item de catálogo e unidade normalizada calculando `preco_medio_ponderado = SUM(preco * quantidade) / SUM(quantidade)`, **sem arredondamento** na camada Gold para evitar propagação de erro em análises financeiras downstream.
- **Observabilidade (`run_metrics`):**
  - Tabela append-only registrando `run_id`, `mode`, `window_start`, `window_end`, `records_extracted`, `bronze_inserted`, `bronze_updated`, `gold_rows`, `failed_requests_count` e detalhamento JSON de rejeições/retries.

## 3. Decisões Técnicas e Trade-offs
| Decisão | Alternativa Considerada | Justificativa |
| :--- | :--- | :--- |
| `MERGE` por `_line_key` + `dataHoraAtualizacaoItem` | `APPEND` simples ou `OVERWRITE` total | Garante a mesma eficácia em reexecuções e janelas de sobreposição sem duplicar registros nem reprocessar todo o histórico. |
| Fila persistente `bronze_failed_requests` | Falhar o job inteiro em erro de HTTP pontual | Isola falhas transitórias de itens específicos da API federal, permitindo progresso parcial e recuperação automática no próximo run. |
| Quarentena em `silver_prices_quarantine` | Descarte silencioso ou abortar pipeline | Mantém SLA de entrega para itens válidos enquanto dá visibilidade total sobre anomalias de fonte e unidades não mapeadas. |
| Sem arredondamento na Gold | `ROUND(..., 2)` na tabela Gold | Evita perda de precisão em multiplicações por grandes volumes; formatação visual fica a cargo da camada de BI. |
| Databricks Asset Bundles (DAB) com alvos `dev` e `prod` | Configuração manual via UI | Garante infraestrutura como código, isolamento de schemas (`compras_gov_dev` vs `compras_gov_prod`) e deploy reproduzível. |

## 4. Governança, Qualidade e Operação
- **Unity Catalog:** isolamento por schemas dedicados, comentários de catálogo/tabela e concessão de privilégios mínimos (`USE CATALOG`, `USE SCHEMA`, `SELECT` em `gold_monthly_prices` para `account users`).
- **Qualidade de Dados & Testes:** suíte local `pytest` (12 testes cobrindo normalização UTC, deduplicação, conversão de unidades e regras de quarentena) combinada com verificações pós-carga de unicidade, positividade de preços e reconciliação de métricas.

## 5. Uso de IA
A IA escolhida para prestar suporte nesse projeto foi o Gemini, tendo a familiaridade com a ferramenta como maior fator de apoio para a decisão. Os principais momentos em que a Inteligência Artificial foi usada foram:
- Criação de tabelas SQL e outras querys;
- Elaboração do trecho de código que trata das duplicidades e das conversões;
- Apoio na arquitetura do repositório Git de acordo com a estrutura do Databricks;
- Elaboração dos códigos de teste dos componentes;
- Apoio na escrita da documentação README;
- Avaliação geral do projeto.

### 6. Roteiro Base da Apresentação (~20 min — `docs/presentation-outline.md`)

```markdown
# Roteiro de Apresentação (20 minutos)

1. **Problema de Negócio & Fonte de Dados**
   - Necessidade de referência confiável de preços públicos e desafios da API Compras.gov.br (paginação, rate limit `429`, instabilidade `5xx`, heterogeneidade de unidades).
2. **Arquitetura Lakehouse & DAB**
   - Visão ponta a ponta: Volumes -> Bronze -> Silver (+ Quarentena) -> Gold -> `run_metrics`.
3. **Engenharia & Resiliência na Prática**
   - Janela incremental com `OVERLAP_DAYS = 3`
   - Fila persistente `bronze_failed_requests` (`PENDING` -> `RESOLVED`).
   - Normalização de unidades e quarentena explícita na Silver; precisão numérica na Gold (sem arredondamento).
4. **Demonstração das Evidências das 3 Execuções**
   - Comparativo em `run_metrics` (`dev full`, `dev incremental` com menor leitura, `prod full`).
   - Provas de DQ: 0 duplicatas, contagens por camada e amostra da `gold_monthly_prices`.
5. **Lições Aprendidas, Uso de IA & Próximos Passos**
   - Incidentes reais resolvidos (schema legado, colunas `VOID`, timezone UTC) e como a validação humana garantiu confiabilidade.
   - Evoluções futuras.

