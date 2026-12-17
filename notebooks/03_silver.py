# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from pyspark.sql import functions as F
from delta.tables import DeltaTable

dbutils.widgets.text("cidade", "manaus")
CIDADE = dbutils.widgets.get("cidade").strip().lower()

TABELA_BRONZE = "clima_brasil.bronze.daily"
TABELA_SILVER = "clima_brasil.silver.daily"

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS clima_brasil.silver.daily (
        cidade          STRING    COMMENT 'Nome da cidade (lowercase)',
        data            DATE      COMMENT 'Data da observacao',
        temp_max        DOUBLE    COMMENT 'Temperatura maxima diaria (Celsius)',
        temp_min        DOUBLE    COMMENT 'Temperatura minima diaria (Celsius)',
        precipitacao_mm DOUBLE    COMMENT 'Precipitacao total diaria (mm)',
        latitude        DOUBLE,
        longitude       DOUBLE,
        _ingestao_ts    TIMESTAMP COMMENT 'Timestamp de ingestao no bronze'
    )
    USING DELTA
    PARTITIONED BY (cidade)
    COMMENT 'Silver: dado limpo, tipado e validado, pronto para consumo analítico'
""")

# COMMAND ----------

# Regras de qualidade de dados
def aplicar_dq(df):
    return (
        df
        .filter(F.col("data").isNotNull())
        .filter(F.col("temp_max").isNotNull())
        .filter(F.col("temp_min").isNotNull())
        .filter(F.col("temp_max") >= F.col("temp_min"))
        .filter(F.col("temp_max").between(-40, 60))
        .filter(F.col("temp_min").between(-40, 60))
        .filter(F.col("precipitacao_mm").isNull() | (F.col("precipitacao_mm") >= 0))
        .withColumn("precipitacao_mm", F.coalesce(F.col("precipitacao_mm"), F.lit(0.0)))
    )

# COMMAND ----------

df_bronze = (
    spark.table(TABELA_BRONZE)
    .filter(F.col("cidade") == CIDADE)
    .select("cidade", "data", "temp_max", "temp_min", "precipitacao_mm",
            "latitude", "longitude", "_ingestao_ts")
)

total_bronze = df_bronze.count()
df_limpo = aplicar_dq(df_bronze)
total_limpo = df_limpo.count()
rejeitados = total_bronze - total_limpo

print(f"Bronze: {total_bronze} | Aprovados DQ: {total_limpo} | Rejeitados: {rejeitados}")
assert rejeitados == 0, f"DQ rejeitou {rejeitados} registros inesperadamente"

# COMMAND ----------

delta_silver = DeltaTable.forName(spark, TABELA_SILVER)

(
    delta_silver.alias("tgt")
    .merge(df_limpo.alias("src"), "tgt.cidade = src.cidade AND tgt.data = src.data")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

n = spark.table(TABELA_SILVER).filter(F.col("cidade") == CIDADE).count()
print(f"Silver confere OK: {n} linhas para cidade={CIDADE}")

# COMMAND ----------

# Batch: processa as outras 9 cidades (exceto manaus, que é o default do widget)
from pyspark.sql import functions as F
from delta.tables import DeltaTable
delta_silver = DeltaTable.forName(spark, "clima_brasil.silver.daily")
cities = ["fortaleza","recife","salvador","brasilia","belo_horizonte","rio_de_janeiro","sao_paulo","curitiba","porto_alegre"]
for CIDADE in cities:
    cols = ["cidade","data","temp_max","temp_min","precipitacao_mm","latitude","longitude","_ingestao_ts"]
    df = (
        spark.table("clima_brasil.bronze.daily")
        .filter(F.col("cidade") == CIDADE)
        .select(*cols)
        .filter(F.col("temp_max").isNotNull())
        .filter(F.col("temp_min").isNotNull())
        .filter(F.col("temp_max") >= F.col("temp_min"))
        .filter(F.col("temp_max").between(-40, 60))
        .filter(F.col("temp_min").between(-40, 60))
        .filter(F.col("precipitacao_mm").isNull() | (F.col("precipitacao_mm") >= 0))
        .withColumn("precipitacao_mm", F.coalesce(F.col("precipitacao_mm"), F.lit(0.0)))
    )
    (
        delta_silver.alias("tg")
        .merge(df.alias("s"), "tg.cidade = s.cidade AND tg.data = s.data")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    n = spark.table("clima_brasil.silver.daily").filter(F.col("cidade") == CIDADE).count()
    print(f"{CIDADE}: Silver={n} linhas")
print("TODAS AS 9 PROCESSADAS!")
