-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04_gold: tabelas que respondem à pergunta de negócio
-- MAGIC **Pergunta:** Quais cidades brasileiras tiveram os verões mais quentes e mais chuvosos nos últimos 2 anos?
-- MAGIC
-- MAGIC Período da Silver: 2023-01-01 a 2024-12-31. Verão no hemisfério sul: dezembro, janeiro e fevereiro (DJF).
-- MAGIC
-- MAGIC **Atenção:** o período corta dois verões. `ano_verao` 2022 tem só jan-fev/2023 (59 dias) e `ano_verao` 2024 tem só dez/2024 (31 dias). Só o verão 2023 (dez/2023 a fev/2024) é completo. Os rankings usam só verões completos (`qtd_dias >= 90`).

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS clima_brasil.gold
  COMMENT 'Tabelas que respondem às perguntas de negócio';

-- COMMAND ----------

-- Gold 1: temperatura de verão (DJF) por cidade e ano-verão
CREATE OR REPLACE TABLE clima_brasil.gold.verao_temperatura
  COMMENT 'Qual cidade teve o verão mais quente? 1 linha = 1 cidade em 1 ano-verão (dez do ano N + jan/fev do ano N+1). Fonte: clima_brasil.silver.daily'
AS
SELECT
  cidade,
  CASE WHEN MONTH(data) = 12 THEN YEAR(data) ELSE YEAR(data) - 1 END AS ano_verao,
  ROUND(AVG(temp_max), 2)                  AS temp_max_media,
  ROUND(AVG(temp_min), 2)                  AS temp_min_media,
  ROUND(AVG((temp_max + temp_min) / 2), 2) AS temp_media,
  COUNT(*)                                 AS qtd_dias,
  SUM((temp_max + temp_min) / 2)           AS soma_temp_media
FROM clima_brasil.silver.daily
WHERE MONTH(data) IN (12, 1, 2)
GROUP BY
  cidade,
  CASE WHEN MONTH(data) = 12 THEN YEAR(data) ELSE YEAR(data) - 1 END;

-- COMMAND ----------

ALTER TABLE clima_brasil.gold.verao_temperatura ALTER COLUMN cidade          COMMENT 'Nome da cidade (lowercase)';
ALTER TABLE clima_brasil.gold.verao_temperatura ALTER COLUMN ano_verao       COMMENT 'Ano em que o verão começa (dezembro). 2023 = dez/2023 a fev/2024';
ALTER TABLE clima_brasil.gold.verao_temperatura ALTER COLUMN temp_max_media  COMMENT 'Média das temperaturas máximas diárias do verão (Celsius)';
ALTER TABLE clima_brasil.gold.verao_temperatura ALTER COLUMN temp_min_media  COMMENT 'Média das temperaturas mínimas diárias do verão (Celsius)';
ALTER TABLE clima_brasil.gold.verao_temperatura ALTER COLUMN temp_media      COMMENT 'Média de (máxima + mínima) / 2 no verão (Celsius): métrica usada no ranking';
ALTER TABLE clima_brasil.gold.verao_temperatura ALTER COLUMN qtd_dias        COMMENT 'Dias da Silver agregados. Verão completo = 90 ou 91 dias';
ALTER TABLE clima_brasil.gold.verao_temperatura ALTER COLUMN soma_temp_media COMMENT 'Soma de (máxima + mínima) / 2, sem arredondar: usada na conferência contra a Silver';

-- COMMAND ----------

-- Gold 2: precipitação de verão (DJF) por cidade e ano-verão
CREATE OR REPLACE TABLE clima_brasil.gold.verao_chuva
  COMMENT 'Qual cidade teve o verão mais chuvoso? 1 linha = 1 cidade em 1 ano-verão (dez do ano N + jan/fev do ano N+1). Fonte: clima_brasil.silver.daily'
AS
SELECT
  cidade,
  CASE WHEN MONTH(data) = 12 THEN YEAR(data) ELSE YEAR(data) - 1 END AS ano_verao,
  ROUND(SUM(precipitacao_mm), 1)                       AS chuva_total_mm,
  ROUND(AVG(precipitacao_mm), 2)                       AS chuva_media_dia_mm,
  COUNT(*)                                             AS qtd_dias,
  SUM(CASE WHEN precipitacao_mm > 1 THEN 1 ELSE 0 END) AS dias_com_chuva,
  SUM(precipitacao_mm)                                 AS soma_precipitacao_mm
FROM clima_brasil.silver.daily
WHERE MONTH(data) IN (12, 1, 2)
GROUP BY
  cidade,
  CASE WHEN MONTH(data) = 12 THEN YEAR(data) ELSE YEAR(data) - 1 END;

-- COMMAND ----------

ALTER TABLE clima_brasil.gold.verao_chuva ALTER COLUMN cidade               COMMENT 'Nome da cidade (lowercase)';
ALTER TABLE clima_brasil.gold.verao_chuva ALTER COLUMN ano_verao            COMMENT 'Ano em que o verão começa (dezembro). 2023 = dez/2023 a fev/2024';
ALTER TABLE clima_brasil.gold.verao_chuva ALTER COLUMN chuva_total_mm       COMMENT 'Precipitação acumulada no verão (mm), arredondada: métrica usada no ranking';
ALTER TABLE clima_brasil.gold.verao_chuva ALTER COLUMN chuva_media_dia_mm   COMMENT 'Média diária de precipitação no verão (mm); dias com chuva nula na origem não entram na média';
ALTER TABLE clima_brasil.gold.verao_chuva ALTER COLUMN qtd_dias             COMMENT 'Dias da Silver agregados. Verão completo = 90 ou 91 dias';
ALTER TABLE clima_brasil.gold.verao_chuva ALTER COLUMN dias_com_chuva       COMMENT 'Dias com mais de 1 mm de chuva';
ALTER TABLE clima_brasil.gold.verao_chuva ALTER COLUMN soma_precipitacao_mm COMMENT 'Soma da precipitação, sem arredondar: usada na conferência contra a Silver';

-- COMMAND ----------

-- Conferência Gold x Silver: linhas e somas do verão (dez, jan, fev) têm de bater
CREATE OR REPLACE TEMPORARY VIEW conferencia_gold AS
SELECT 'verao_temperatura' AS tabela,
       (SELECT count(*) FROM clima_brasil.silver.daily WHERE MONTH(data) IN (12, 1, 2))                  AS silver_linhas,
       (SELECT sum(qtd_dias) FROM clima_brasil.gold.verao_temperatura)                                   AS gold_linhas,
       (SELECT sum((temp_max + temp_min) / 2) FROM clima_brasil.silver.daily WHERE MONTH(data) IN (12, 1, 2)) AS silver_soma,
       (SELECT sum(soma_temp_media) FROM clima_brasil.gold.verao_temperatura)                            AS gold_soma
UNION ALL
SELECT 'verao_chuva',
       (SELECT count(*) FROM clima_brasil.silver.daily WHERE MONTH(data) IN (12, 1, 2)),
       (SELECT sum(qtd_dias) FROM clima_brasil.gold.verao_chuva),
       (SELECT sum(precipitacao_mm) FROM clima_brasil.silver.daily WHERE MONTH(data) IN (12, 1, 2)),
       (SELECT sum(soma_precipitacao_mm) FROM clima_brasil.gold.verao_chuva);

-- COMMAND ----------

SELECT * FROM conferencia_gold;

-- COMMAND ----------

SELECT CASE
  WHEN count_if(silver_linhas <> gold_linhas
             OR abs(silver_soma - gold_soma) > 1e-6 * greatest(abs(silver_soma), 1)) > 0
  THEN raise_error('Gold não confere com a Silver')
  ELSE 'Gold confere com a Silver'
END AS resultado
FROM conferencia_gold;

-- COMMAND ----------

-- Ranking das cidades mais quentes (só verões completos)
SELECT
  t.cidade,
  t.ano_verao,
  t.temp_media,
  RANK() OVER (PARTITION BY t.ano_verao ORDER BY t.temp_media DESC) AS rank_calor
FROM clima_brasil.gold.verao_temperatura t
WHERE t.qtd_dias >= 90
ORDER BY t.ano_verao, rank_calor;

-- COMMAND ----------

-- Ranking das cidades mais chuvosas (só verões completos)
SELECT
  c.cidade,
  c.ano_verao,
  c.chuva_total_mm,
  RANK() OVER (PARTITION BY c.ano_verao ORDER BY c.chuva_total_mm DESC) AS rank_chuva
FROM clima_brasil.gold.verao_chuva c
WHERE c.qtd_dias >= 90
ORDER BY c.ano_verao, rank_chuva;
