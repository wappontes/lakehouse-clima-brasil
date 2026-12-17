# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from pyspark.sql import functions as F
from pyspark.sql.types import *

dbutils.widgets.text("cidade", "manaus")
CIDADE = dbutils.widgets.get("cidade").strip().lower()

LANDING    = f"/Volumes/clima_brasil/bronze/landing/openmeteo/cidade={CIDADE}"
CHECKPOINT = f"/Volumes/clima_brasil/bronze/checkpoints/bronze_{CIDADE}"
TABELA     = "clima_brasil.bronze.daily"

# COMMAND ----------

schema = StructType([
    StructField("latitude",    DoubleType()),
    StructField("longitude",   DoubleType()),
    StructField("timezone",    StringType()),
    StructField("elevation",   DoubleType()),
    StructField("daily_units", StructType([
        StructField("time",               StringType()),
        StructField("temperature_2m_max", StringType()),
        StructField("temperature_2m_min", StringType()),
        StructField("precipitation_sum",  StringType()),
    ])),
    StructField("daily", StructType([
        StructField("time",               ArrayType(StringType())),
        StructField("temperature_2m_max", ArrayType(DoubleType())),
        StructField("temperature_2m_min", ArrayType(DoubleType())),
        StructField("precipitation_sum",  ArrayType(DoubleType())),
    ])),
])

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABELA} (
        cidade          STRING    COMMENT 'Nome da cidade (lowercase)',
        data            DATE      COMMENT 'Data da observacao',
        temp_max        DOUBLE    COMMENT 'Temperatura maxima diaria (Celsius)',
        temp_min        DOUBLE    COMMENT 'Temperatura minima diaria (Celsius)',
        precipitacao_mm DOUBLE    COMMENT 'Precipitacao total diaria (mm)',
        latitude        DOUBLE,
        longitude       DOUBLE,
        _arquivo_origem STRING    COMMENT 'Caminho do arquivo JSON de origem',
        _ingestao_ts    TIMESTAMP COMMENT 'Timestamp de ingestao no bronze'
    )
    USING DELTA
    PARTITIONED BY (cidade)
    COMMENT 'Bronze: dado cru Open-Meteo, um registro por dia por cidade'
""")

# COMMAND ----------

def processar_batch(df_batch, epoch_id):
    df = (
        df_batch
        .withColumn("zipped", F.arrays_zip(
            F.col("daily.time"),
            F.col("daily.temperature_2m_max"),
            F.col("daily.temperature_2m_min"),
            F.col("daily.precipitation_sum"),
        ))
        .withColumn("r", F.explode("zipped"))
        .select(
            F.lit(CIDADE).alias("cidade"),
            F.col("r.time").cast("date").alias("data"),
            F.col("r.temperature_2m_max").alias("temp_max"),
            F.col("r.temperature_2m_min").alias("temp_min"),
            F.col("r.precipitation_sum").alias("precipitacao_mm"),
            F.col("latitude"),
            F.col("longitude"),
            F.col("_metadata.file_path").alias("_arquivo_origem"),
            F.current_timestamp().alias("_ingestao_ts"),
        )
    )
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"cidade = '{CIDADE}'")
        .saveAsTable(TABELA)
    )
    print(f"epoch {epoch_id}: escrito em {TABELA} [cidade={CIDADE}]")

# COMMAND ----------

(
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", CHECKPOINT + "/schema")
    .option("multiLine", "true")
    .schema(schema)
    .load(LANDING)
    .writeStream
    .foreachBatch(processar_batch)
    .option("checkpointLocation", CHECKPOINT + "/checkpoint")
    .trigger(availableNow=True)
    .start()
    .awaitTermination()
)

n = spark.table(TABELA).filter(F.col("cidade") == CIDADE).count()
print(f"Bronze confere OK: {n} linhas para cidade={CIDADE}")

# COMMAND ----------

# Batch: processa as outras 9 cidades (exceto manaus, que é o default do widget)
cities = ["fortaleza","recife","salvador","brasilia","belo_horizonte","rio_de_janeiro","sao_paulo","curitiba","porto_alegre"]
for c in cities:
    globals()["CIDADE"] = c
    LANDING_c    = f"/Volumes/clima_brasil/bronze/landing/openmeteo/cidade={c}"
    CHECKPOINT_c = f"/Volumes/clima_brasil/bronze/checkpoints/bronze_{c}"
    (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", CHECKPOINT_c + "/schema")
        .option("multiLine", "true")
        .schema(schema)
        .load(LANDING_c)
        .writeStream
        .foreachBatch(processar_batch)
        .option("checkpointLocation", CHECKPOINT_c + "/checkpoint")
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )
    n = spark.table(TABELA).filter(f"cidade = '{c}'").count()
    print(f"Bronze confere OK: {n} linhas para cidade={c}")
print("TODAS AS 9 CIDADES PROCESSADAS NO BRONZE!")
