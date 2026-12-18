# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze: landing → tabela Bronze (Auto Loader)
# MAGIC Um notebook para todas as cidades: a cidade é o widget, e a landing e o checkpoint saem dela.
# MAGIC A tabela `clima_brasil.bronze.daily` é única e particionada por `cidade`; cada cidade só reescreve a sua partição.

# COMMAND ----------
from pyspark.sql import functions as F
from pyspark.sql.types import *

dbutils.widgets.text("cidade", "manaus")
CIDADE = dbutils.widgets.get("cidade").strip().lower()

LANDING    = f"/Volumes/clima_brasil/bronze/landing/openmeteo/cidade={CIDADE}"
CHECKPOINT = f"/Volumes/clima_brasil/bronze/checkpoints/bronze_{CIDADE}"
TABELA     = "clima_brasil.bronze.daily"

SCHEMA = StructType([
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
def criar_tabela():
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {TABELA} (
            cidade          STRING    COMMENT 'Nome da cidade (lowercase)',
            data            DATE      COMMENT 'Data da observacao',
            temp_max        DOUBLE    COMMENT 'Temperatura maxima diaria (Celsius)',
            temp_min        DOUBLE    COMMENT 'Temperatura minima diaria (Celsius)',
            precipitacao_mm DOUBLE    COMMENT 'Precipitacao total diaria (mm)',
            latitude        DOUBLE    COMMENT 'Latitude da grade da API (graus)',
            longitude       DOUBLE    COMMENT 'Longitude da grade da API (graus)',
            _arquivo_origem STRING    COMMENT 'Caminho do arquivo JSON de origem',
            _ingestao_ts    TIMESTAMP COMMENT 'Timestamp de ingestao no bronze'
        )
        USING DELTA
        PARTITIONED BY (cidade)
        COMMENT 'Bronze: dado Open-Meteo explodido, um registro por dia por cidade'
    """)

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
        .dropDuplicates(["cidade", "data"])
    )
    (df.write.format("delta").mode("overwrite")
       .option("replaceWhere", f"cidade = '{CIDADE}'")
       .saveAsTable(TABELA))
    print(f"epoch {epoch_id}: {df.count()} linhas gravadas em {TABELA} [cidade={CIDADE}]")

def ingerir():
    """Auto Loader: processa so os arquivos novos da landing da cidade e para."""
    (spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", CHECKPOINT + "/schema")
        .option("multiLine", "true")
        .schema(SCHEMA)
        .load(LANDING)
        .writeStream
        .foreachBatch(processar_batch)
        .option("checkpointLocation", CHECKPOINT + "/checkpoint")
        .trigger(availableNow=True)
        .start()
        .awaitTermination())

def datas_na_landing():
    """Datas distintas presentes nos JSONs da landing desta cidade."""
    df = (spark.read.schema(SCHEMA).option("multiLine", "true")
          .json(LANDING, recursiveFileLookup=True, pathGlobFilter="*.json"))
    return df.select(F.explode("daily.time").alias("d")).distinct().count()

def conferir_com_landing():
    """A Bronze tem exatamente as datas distintas que a landing tem."""
    na_landing = datas_na_landing()
    na_bronze  = spark.table(TABELA).filter(F.col("cidade") == CIDADE).count()
    print(f"datas distintas na landing={na_landing}  linhas na bronze={na_bronze}")
    assert na_bronze == na_landing, f"Bronze ({na_bronze}) nao bate com a landing ({na_landing})"
    print(f"Bronze confere com a landing  [{CIDADE}]")

# COMMAND ----------
criar_tabela()
ingerir()
conferir_com_landing()
