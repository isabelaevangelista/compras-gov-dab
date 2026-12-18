-- ============================================================================
-- DEV: workspace.compras_gov_dev
-- ============================================================================
ALTER SCHEMA workspace.compras_gov_dev SET DBPROPERTIES (
  'comment' = 'Schema de desenvolvimento do pipeline de precos (Bronze, Silver e Gold).'
);

COMMENT ON TABLE workspace.compras_gov_dev.bronze_prices IS
  'Bronze: registros brutos da API Compras.gov.br deduplicados por _line_key e dataHoraAtualizacaoItem.';
COMMENT ON TABLE workspace.compras_gov_dev.silver_prices IS
  'Silver: transacoes validadas e normalizadas com unidade canonica e valores canonicos.';
COMMENT ON TABLE workspace.compras_gov_dev.silver_prices_quarantine IS
  'Quarentena Silver: registros rejeitados com rejection_reason.';
COMMENT ON TABLE workspace.compras_gov_dev.gold_monthly_prices IS
  'Gold: serie mensal de precos medios ponderados (sem arredondamento).';
COMMENT ON TABLE workspace.compras_gov_dev.run_metrics IS
  'Metricas operacionais por execucao do pipeline.';

ALTER TABLE workspace.compras_gov_dev.gold_monthly_prices ALTER COLUMN codigoItemCatalogo COMMENT 'Codigo do item no catalogo (CATMAT).';
ALTER TABLE workspace.compras_gov_dev.gold_monthly_prices ALTER COLUMN nomeUnidadeFornecimento COMMENT 'Unidade de fornecimento praticada.';
ALTER TABLE workspace.compras_gov_dev.gold_monthly_prices ALTER COLUMN mes COMMENT 'Primeiro dia do mes de referencia.';
ALTER TABLE workspace.compras_gov_dev.gold_monthly_prices ALTER COLUMN unidade_canonica COMMENT 'Unidade canonica do catalogo.';
ALTER TABLE workspace.compras_gov_dev.gold_monthly_prices ALTER COLUMN valor_medio COMMENT 'Preco medio ponderado sem arredondamento.';
ALTER TABLE workspace.compras_gov_dev.gold_monthly_prices ALTER COLUMN qtd_transacoes COMMENT 'Quantidade de transacoes validas.';
ALTER TABLE workspace.compras_gov_dev.gold_monthly_prices ALTER COLUMN quantidade_canonica_total COMMENT 'Quantidade canonica total.';
ALTER TABLE workspace.compras_gov_dev.gold_monthly_prices ALTER COLUMN qtd_fornecedores COMMENT 'Contagem distinta de fornecedores.';

GRANT USE CATALOG ON CATALOG workspace TO `account users`;
GRANT USE SCHEMA ON SCHEMA workspace.compras_gov_dev TO `account users`;
GRANT SELECT ON TABLE workspace.compras_gov_dev.gold_monthly_prices TO `account users`;

-- ============================================================================
-- PROD: workspace.compras_gov_prod
-- ============================================================================
ALTER SCHEMA workspace.compras_gov_prod SET DBPROPERTIES (
  'comment' = 'Schema de producao do pipeline de precos (Bronze, Silver e Gold).'
);

COMMENT ON TABLE workspace.compras_gov_prod.bronze_prices IS
  'Bronze: registros brutos da API Compras.gov.br deduplicados por _line_key e dataHoraAtualizacaoItem.';
COMMENT ON TABLE workspace.compras_gov_prod.silver_prices IS
  'Silver: transacoes validadas e normalizadas com unidade canonica e valores canonicos.';
COMMENT ON TABLE workspace.compras_gov_prod.silver_prices_quarantine IS
  'Quarentena Silver: registros rejeitados com rejection_reason.';
COMMENT ON TABLE workspace.compras_gov_prod.gold_monthly_prices IS
  'Gold: serie mensal de precos medios ponderados (sem arredondamento).';
COMMENT ON TABLE workspace.compras_gov_prod.run_metrics IS
  'Metricas operacionais por execucao do pipeline.';

ALTER TABLE workspace.compras_gov_prod.gold_monthly_prices ALTER COLUMN codigoItemCatalogo COMMENT 'Codigo do item no catalogo (CATMAT).';
ALTER TABLE workspace.compras_gov_prod.gold_monthly_prices ALTER COLUMN nomeUnidadeFornecimento COMMENT 'Unidade de fornecimento praticada.';
ALTER TABLE workspace.compras_gov_prod.gold_monthly_prices ALTER COLUMN mes COMMENT 'Primeiro dia do mes de referencia.';
ALTER TABLE workspace.compras_gov_prod.gold_monthly_prices ALTER COLUMN unidade_canonica COMMENT 'Unidade canonica do catalogo.';
ALTER TABLE workspace.compras_gov_prod.gold_monthly_prices ALTER COLUMN valor_medio COMMENT 'Preco medio ponderado sem arredondamento.';
ALTER TABLE workspace.compras_gov_prod.gold_monthly_prices ALTER COLUMN qtd_transacoes COMMENT 'Quantidade de transacoes validas.';
ALTER TABLE workspace.compras_gov_prod.gold_monthly_prices ALTER COLUMN quantidade_canonica_total COMMENT 'Quantidade canonica total.';
ALTER TABLE workspace.compras_gov_prod.gold_monthly_prices ALTER COLUMN qtd_fornecedores COMMENT 'Contagem distinta de fornecedores.';

GRANT USE CATALOG ON CATALOG workspace TO `account users`;
GRANT USE SCHEMA ON SCHEMA workspace.compras_gov_prod TO `account users`;
GRANT SELECT ON TABLE workspace.compras_gov_prod.gold_monthly_prices TO `account users`;
-- ============================================================================
-- GOVERNANÇA UNITY CATALOG - COMPRAS GOV DAB (DEV E PROD)
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 1. AMBIENTE: DEV (workspace.compras_gov_dev)
-- ----------------------------------------------------------------------------
COMMENT ON SCHEMA workspace.compras_gov_dev IS
  'Schema de desenvolvimento do pipeline de preços de compras públicas (Arquitetura Medallion: Bronze, Silver e Gold).';

-- Comentários nas Tabelas
COMMENT ON TABLE workspace.compras_gov_dev.bronze_prices IS
  'Camada Bronze: registros brutos extraídos da API Dados Abertos Compras.gov.br (1_consultarMaterial), deduplicados por _line_key e dataHoraAtualizacaoItem.';

COMMENT ON TABLE workspace.compras_gov_dev.silver_prices IS
  'Camada Silver: transações validadas e normalizadas com unidade canônica, effective_capacity, canonical_quantity e canonical_price.';

COMMENT ON TABLE workspace.compras_gov_dev.silver_prices_quarantine IS
  'Quarentena da camada Silver: registros rejeitados por regras de integridade ou ausência de conversão unitária, classificados por rejection_reason.';

COMMENT ON TABLE workspace.compras_gov_dev.gold_monthly_prices IS
  'Camada Gold: série histórica mensal de preços médios ponderados por item de catálogo, unidade de fornecimento e mês (sem arredondamento).';

COMMENT ON TABLE workspace.compras_gov_dev.run_metrics IS
  'Tabela de observabilidade operacional: métricas de extração, inserção/atualização na Bronze, rejeições por motivo, volume na Gold e falhas de requisição por execução.';

COMMENT ON TABLE workspace.compras_gov_dev.bronze_failed_requests IS
  'Fila persistente de códigos de catálogo com falha na API para reprocessamento automático nas execuções seguintes.';

-- Comentários nas Colunas Principais da Gold (Data Contract)
ALTER TABLE workspace.compras_gov_dev.gold_monthly_prices ALTER COLUMN codigoItemCatalogo COMMENT 'Código identificador do item no catálogo de materiais (CATMAT).';
ALTER TABLE workspace.compras_gov_dev.gold_monthly_prices ALTER COLUMN nomeUnidadeFornecimento COMMENT 'Nome da unidade de fornecimento praticada na contratação.';
ALTER TABLE workspace.compras_gov_dev.gold_monthly_prices ALTER COLUMN mes COMMENT 'Primeiro dia do mês de referência da compra (truncado a partir de dataResultado).';
ALTER TABLE workspace.compras_gov_dev.gold_monthly_prices ALTER COLUMN unidade_canonica COMMENT 'Unidade de medida canônica definida no catálogo de referência.';
ALTER TABLE workspace.compras_gov_dev.gold_monthly_prices ALTER COLUMN valor_medio COMMENT 'Preço unitário médio ponderado pela quantidade canônica no mês (precisão total, sem arredondamento).';
ALTER TABLE workspace.compras_gov_dev.gold_monthly_prices ALTER COLUMN qtd_transacoes COMMENT 'Quantidade de itens/compras válidos agregados no grupo mensal.';
ALTER TABLE workspace.compras_gov_dev.gold_monthly_prices ALTER COLUMN quantidade_canonica_total COMMENT 'Soma da quantidade canônica adquirida no mês.';
ALTER TABLE workspace.compras_gov_dev.gold_monthly_prices ALTER COLUMN qtd_fornecedores COMMENT 'Contagem distinta de fornecedores (niFornecedor) no grupo mensal.';

-- Permissões de Leitura na Gold (Princípio do Menor Privilégio)
GRANT USE CATALOG ON CATALOG workspace TO `account users`;
GRANT USE SCHEMA ON SCHEMA workspace.compras_gov_dev TO `account users`;
GRANT SELECT ON TABLE workspace.compras_gov_dev.gold_monthly_prices TO `account users`;


-- ----------------------------------------------------------------------------
-- 2. AMBIENTE: PROD (workspace.compras_gov_prod)
-- ----------------------------------------------------------------------------
COMMENT ON SCHEMA workspace.compras_gov_prod IS
  'Schema de produção do pipeline de preços de compras públicas (Arquitetura Medallion: Bronze, Silver e Gold).';

-- Comentários nas Tabelas
COMMENT ON TABLE workspace.compras_gov_prod.bronze_prices IS
  'Camada Bronze: registros brutos extraídos da API Dados Abertos Compras.gov.br (1_consultarMaterial), deduplicados por _line_key e dataHoraAtualizacaoItem.';

COMMENT ON TABLE workspace.compras_gov_prod.silver_prices IS
  'Camada Silver: transações validadas e normalizadas com unidade canônica, effective_capacity, canonical_quantity e canonical_price.';

COMMENT ON TABLE workspace.compras_gov_prod.silver_prices_quarantine IS
  'Quarentena da camada Silver: registros rejeitados por regras de integridade ou ausência de conversão unitária, classificados por rejection_reason.';

COMMENT ON TABLE workspace.compras_gov_prod.gold_monthly_prices IS
  'Camada Gold: série histórica mensal de preços médios ponderados por item de catálogo, unidade de fornecimento e mês (sem arredondamento).';

COMMENT ON TABLE workspace.compras_gov_prod.run_metrics IS
  'Tabela de observabilidade operacional: métricas de extração, inserção/atualização na Bronze, rejeições por motivo, volume na Gold e falhas de requisição por execução.';

COMMENT ON TABLE workspace.compras_gov_prod.bronze_failed_requests IS
  'Fila persistente de códigos de catálogo com falha na API para reprocessamento automático nas execuções seguintes.';

-- Comentários nas Colunas Principais da Gold (Data Contract)
ALTER TABLE workspace.compras_gov_prod.gold_monthly_prices ALTER COLUMN codigoItemCatalogo COMMENT 'Código identificador do item no catálogo de materiais (CATMAT).';
ALTER TABLE workspace.compras_gov_prod.gold_monthly_prices ALTER COLUMN nomeUnidadeFornecimento COMMENT 'Nome da unidade de fornecimento praticada na contratação.';
ALTER TABLE workspace.compras_gov_prod.gold_monthly_prices ALTER COLUMN mes COMMENT 'Primeiro dia do mês de referência da compra (truncado a partir de dataResultado).';
ALTER TABLE workspace.compras_gov_prod.gold_monthly_prices ALTER COLUMN unidade_canonica COMMENT 'Unidade de medida canônica definida no catálogo de referência.';
ALTER TABLE workspace.compras_gov_prod.gold_monthly_prices ALTER COLUMN valor_medio COMMENT 'Preço unitário médio ponderado pela quantidade canônica no mês (precisão total, sem arredondamento).';
ALTER TABLE workspace.compras_gov_prod.gold_monthly_prices ALTER COLUMN qtd_transacoes COMMENT 'Quantidade de itens/compras válidos agregados no grupo mensal.';
ALTER TABLE workspace.compras_gov_prod.gold_monthly_prices ALTER COLUMN quantidade_canonica_total COMMENT 'Soma da quantidade canônica adquirida no mês.';
ALTER TABLE workspace.compras_gov_prod.gold_monthly_prices ALTER COLUMN qtd_fornecedores COMMENT 'Contagem distinta de fornecedores (niFornecedor) no grupo mensal.';

-- Permissões de Leitura na Gold (Princípio do Menor Privilégio)
GRANT USE CATALOG ON CATALOG workspace TO `account users`;
GRANT USE SCHEMA ON SCHEMA workspace.compras_gov_prod TO `account users`;
GRANT SELECT ON TABLE workspace.compras_gov_prod.gold_monthly_prices TO `account users`;
