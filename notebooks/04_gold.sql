-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04_gold — Tabelas que respondem à pergunta de negócio
-- MAGIC **Pergunta:** Quais cidades brasileiras tiveram os verões mais quentes e mais chuvosos nos últimos 2 anos?
-- MAGIC
-- MAGIC Período: 2023-01-01 a 2024-12-31
-- MAGIC Verão no hemisfério sul: dezembro, janeiro e fevereiro (DJF)

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS clima_brasil.gold
  COMMENT 'Tabelas que respondem às perguntas de negócio';

-- COMMAND ----------

-- Gold 1: temperatura média de verão (DJF) por cidade e ano-verão
CREATE OR REPLACE TABLE clima_brasil.gold.verao_temperatura
  COMMENT 'Temperatura média de verão (DJF) por cidade e ano-verão; verão = Dez do ano N + Jan/Fev do ano N+1'
AS
SELECT
  cidade,
  CASE
    WHEN MONTH(data) = 12 THEN YEAR(data)
    ELSE YEAR(data) - 1
  END                               AS ano_verao,
  ROUND(AVG(temp_max), 2)           AS temp_max_media,
  ROUND(AVG(temp_min), 2)           AS temp_min_media,
  ROUND(AVG((temp_max + temp_min) / 2), 2) AS temp_media,
  COUNT(*)                          AS qtd_dias
FROM clima_brasil.silver.daily
WHERE MONTH(data) IN (12, 1, 2)
GROUP BY
  cidade,
  CASE WHEN MONTH(data) = 12 THEN YEAR(data) ELSE YEAR(data) - 1 END;

-- COMMAND ----------

-- Gold 2: precipitação acumulada de verão (DJF) por cidade e ano-verão
CREATE OR REPLACE TABLE clima_brasil.gold.verao_chuva
  COMMENT 'Precipitação acumulada de verão (DJF) por cidade e ano-verão; verão = Dez do ano N + Jan/Fev do ano N+1'
AS
SELECT
  cidade,
  CASE
    WHEN MONTH(data) = 12 THEN YEAR(data)
    ELSE YEAR(data) - 1
  END                               AS ano_verao,
  ROUND(SUM(precipitacao_mm), 1)    AS chuva_total_mm,
  ROUND(AVG(precipitacao_mm), 2)    AS chuva_media_dia_mm,
  COUNT(*)                          AS qtd_dias,
  SUM(CASE WHEN precipitacao_mm > 1 THEN 1 ELSE 0 END) AS dias_com_chuva
FROM clima_brasil.silver.daily
WHERE MONTH(data) IN (12, 1, 2)
GROUP BY
  cidade,
  CASE WHEN MONTH(data) = 12 THEN YEAR(data) ELSE YEAR(data) - 1 END;

-- COMMAND ----------

-- Verificação: ranking das cidades mais quentes por verão
SELECT
  cidade,
  ano_verao,
  temp_media,
  RANK() OVER (PARTITION BY ano_verao ORDER BY temp_media DESC) AS rank_calor
FROM clima_brasil.gold.verao_temperatura
ORDER BY ano_verao, rank_calor;

-- COMMAND ----------

-- Verificação: ranking das cidades mais chuvosas por verão
SELECT
  cidade,
  ano_verao,
  chuva_total_mm,
  RANK() OVER (PARTITION BY ano_verao ORDER BY chuva_total_mm DESC) AS rank_chuva
FROM clima_brasil.gold.verao_chuva
ORDER BY ano_verao, rank_chuva;
