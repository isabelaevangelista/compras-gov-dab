-- 1. Métricas das execuções em dev e prod (inclui janela, falhas e payload)
SELECT
  'dev' AS env,
  run_id,
  mode,
  started_at,
  finished_at,
  window_start,
  window_end,
  records_extracted,
  bronze_inserted,
  bronze_updated,
  gold_rows,
  failed_requests_count,
  rejected_rows_by_reason
FROM workspace.compras_gov_dev.run_metrics
UNION ALL
SELECT
  'prod' AS env,
  run_id,
  mode,
  started_at,
  finished_at,
  window_start,
  window_end,
  records_extracted,
  bronze_inserted,
  bronze_updated,
  gold_rows,
  failed_requests_count,
  rejected_rows_by_reason
FROM workspace.compras_gov_prod.run_metrics
ORDER BY env, started_at;

-- 2. Contagens por camada e fila de falhas (dev)
SELECT 'bronze_prices' AS tabela, COUNT(*) AS total_linhas FROM workspace.compras_gov_dev.bronze_prices
UNION ALL
SELECT 'bronze_failed_requests', COUNT(*) FROM workspace.compras_gov_dev.bronze_failed_requests
UNION ALL
SELECT 'silver_prices', COUNT(*) FROM workspace.compras_gov_dev.silver_prices
UNION ALL
SELECT 'silver_prices_quarantine', COUNT(*) FROM workspace.compras_gov_dev.silver_prices_quarantine
UNION ALL
SELECT 'gold_monthly_prices', COUNT(*) FROM workspace.compras_gov_dev.gold_monthly_prices;

-- 3. Duplicatas na Bronze por _line_key (deve retornar 0 linhas)
SELECT _line_key, COUNT(*) AS qtd
FROM workspace.compras_gov_dev.bronze_prices
GROUP BY _line_key
HAVING COUNT(*) > 1;

-- 4. Duplicatas exatas de linha na Silver e na Gold (independe do nome da coluna)
SELECT COUNT(*) - COUNT(DISTINCT *) AS linhas_duplicadas_silver
FROM workspace.compras_gov_dev.silver_prices;

SELECT COUNT(*) - COUNT(DISTINCT *) AS linhas_duplicadas_gold
FROM workspace.compras_gov_dev.gold_monthly_prices;

-- 5. Histórico Delta da Bronze em dev (prova de menor leitura/escopo na incremental)
DESCRIBE HISTORY workspace.compras_gov_dev.bronze_prices LIMIT 10;

-- 6. Governança e inventário no Unity Catalog
SHOW GRANTS ON SCHEMA workspace.compras_gov_dev;
SHOW GRANTS ON SCHEMA workspace.compras_gov_prod;
SHOW GRANTS ON TABLE workspace.compras_gov_prod.gold_monthly_prices;

SELECT
  table_catalog,
  table_schema,
  table_name,
  table_type,
  comment
FROM workspace.information_schema.tables
WHERE table_schema IN ('compras_gov_dev', 'compras_gov_prod')
ORDER BY table_schema, table_name;

-- 7. Amostra de >= 10 linhas da Gold em prod
SELECT *
FROM workspace.compras_gov_prod.gold_monthly_prices
LIMIT 20;
