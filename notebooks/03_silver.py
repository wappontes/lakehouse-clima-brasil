# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver: contrato, data quality e MERGE incremental
# MAGIC **Grão:** 1 linha = 1 cidade em 1 dia. **Chave:** `(cidade, data)`. **Versão:** `versao` = data da extração, lida da pasta `versao=AAAA-MM-DD` da landing (a Open-Meteo não informa data de atualização).
# MAGIC
# MAGIC **Escopo:** período 2023-01-01 a 2024-12-31 (731 dias por cidade). Linhas com chave nula, fora do período ou com temperatura impossível saem da Silver; chuva nula ou extrema fica com marca. As contagens de cada decisão são impressas a cada execução.
# MAGIC
# MAGIC **Leitura incremental:** lê da Bronze só o que entrou depois da última carga de cada cidade (`_ingestao_ts`). Se nada chegou, o MERGE mexe em 0 linhas.

# COMMAND ----------
from pyspark.sql import functions as F

dbutils.widgets.text("cidades", "manaus,fortaleza,recife,salvador,brasilia,belo_horizonte,rio_de_janeiro,sao_paulo,curitiba,porto_alegre")
dbutils.widgets.dropdown("reprocessar", "nao", ["nao", "sim"])
CIDADES     = [c.strip().lower() for c in dbutils.widgets.get("cidades").split(",") if c.strip()]
REPROCESSAR = dbutils.widgets.get("reprocessar") == "sim"

BRONZE = "clima_brasil.bronze.daily"
SILVER = "clima_brasil.silver.daily"
CHAVE  = ["cidade", "data"]
INICIO, FIM = "2023-01-01", "2024-12-31"

COLUNAS = ["cidade", "data", "temp_max", "temp_min", "precipitacao_mm", "latitude", "longitude",
           "versao", "arquivo_origem", "dq_precip_nula", "dq_chuva_extrema", "_ingestao_ts", "atualizado_em"]

# Regras de data quality (escritas a partir do perfil do dado, ver a celula de perfil).
# acao: "falha" = o Job falha | "sai" = a linha nao entra na Silver | "marca" = entra com a marca
REGRAS = [
    ("chave_ou_versao_nula", "cidade IS NULL OR data IS NULL OR versao IS NULL",           "falha"),
    ("data_fora_do_periodo", f"data < DATE'{INICIO}' OR data > DATE'{FIM}'",               "sai"),
    ("temperatura_nula",     "temp_max IS NULL OR temp_min IS NULL",                       "sai"),
    ("temp_max_menor_min",   "temp_max < temp_min",                                        "sai"),
    ("temperatura_impossivel", "temp_max NOT BETWEEN -40 AND 60 OR temp_min NOT BETWEEN -40 AND 60", "sai"),
    ("chuva_negativa",       "precipitacao_mm < 0",                                        "sai"),
    ("chuva_nula",           "precipitacao_mm IS NULL",                                    "marca:dq_precip_nula"),
    ("chuva_extrema_300mm",  "precipitacao_mm > 300",                                      "marca:dq_chuva_extrema"),
]

# COMMAND ----------
def criar_tabela():
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {SILVER} (
            cidade           STRING    COMMENT 'Nome da cidade (lowercase). Parte da chave',
            data             DATE      COMMENT 'Dia da observacao. Parte da chave',
            temp_max         DOUBLE    COMMENT 'Temperatura maxima diaria (Celsius)',
            temp_min         DOUBLE    COMMENT 'Temperatura minima diaria (Celsius)',
            precipitacao_mm  DOUBLE    COMMENT 'Precipitacao total diaria (mm). Nulo quando a API nao informou',
            latitude         DOUBLE    COMMENT 'Latitude da grade da API (graus)',
            longitude        DOUBLE    COMMENT 'Longitude da grade da API (graus)',
            versao           DATE      COMMENT 'Versao do dado: data da extracao. A linha so e atualizada se chegar versao maior',
            arquivo_origem   STRING    COMMENT 'Arquivo da landing de onde a linha veio',
            dq_precip_nula   BOOLEAN   COMMENT 'true quando a API nao informou chuva (regra chuva_nula)',
            dq_chuva_extrema BOOLEAN   COMMENT 'true quando a chuva diaria passa de 300 mm: plausivel, mas fora do tipico',
            _ingestao_ts     TIMESTAMP COMMENT 'Quando a linha entrou na Bronze: marca da leitura incremental',
            atualizado_em    TIMESTAMP COMMENT 'Quando o MERGE gravou esta versao'
        )
        USING DELTA
        PARTITIONED BY (cidade)
        COMMENT 'Silver. Grao: 1 linha = 1 cidade em 1 dia. Fonte: Open-Meteo Archive API. Chave: (cidade, data). Versao: data da extracao.'
    """)
    # Tabela criada em execucoes anteriores, sem as colunas novas: completa sem apagar nada.
    existentes = {c.name for c in spark.table(SILVER).schema.fields}
    novas = {
        "versao":           "DATE COMMENT 'Versao do dado: data da extracao. A linha so e atualizada se chegar versao maior'",
        "arquivo_origem":   "STRING COMMENT 'Arquivo da landing de onde a linha veio'",
        "dq_precip_nula":   "BOOLEAN COMMENT 'true quando a API nao informou chuva (regra chuva_nula)'",
        "dq_chuva_extrema": "BOOLEAN COMMENT 'true quando a chuva diaria passa de 300 mm: plausivel, mas fora do tipico'",
        "atualizado_em":    "TIMESTAMP COMMENT 'Quando o MERGE gravou esta versao'",
    }
    for nome, definicao in novas.items():
        if nome not in existentes:
            spark.sql(f"ALTER TABLE {SILVER} ADD COLUMN {nome} {definicao}")
    for nome, texto in {"cidade": "Nome da cidade (lowercase). Parte da chave",
                        "data": "Dia da observacao. Parte da chave",
                        "latitude": "Latitude da grade da API (graus)",
                        "longitude": "Longitude da grade da API (graus)",
                        "_ingestao_ts": "Quando a linha entrou na Bronze: marca da leitura incremental"}.items():
        spark.sql(f"ALTER TABLE {SILVER} ALTER COLUMN {nome} COMMENT '{texto}'")
    spark.sql(f"COMMENT ON TABLE {SILVER} IS 'Silver. Grao: 1 linha = 1 cidade em 1 dia. Fonte: Open-Meteo Archive API. Chave: (cidade, data). Versao: data da extracao.'")

def perfil_bronze():
    """Olhar o dado antes de escrever as regras: nulos, minimos, maximos e duplicados."""
    df = spark.table(BRONZE).filter(F.col("cidade").isin(CIDADES))
    display(df.agg(
        F.count("*").alias("linhas"),
        F.sum(F.col("temp_max").isNull().cast("int")).alias("temp_max_nula"),
        F.sum(F.col("temp_min").isNull().cast("int")).alias("temp_min_nula"),
        F.sum(F.col("precipitacao_mm").isNull().cast("int")).alias("chuva_nula"),
        F.min("data").alias("data_min"), F.max("data").alias("data_max"),
        F.min("temp_min").alias("temp_min_abs"), F.max("temp_max").alias("temp_max_abs"),
        F.min("precipitacao_mm").alias("chuva_min"), F.max("precipitacao_mm").alias("chuva_max"),
    ))
    duplicados = df.count() - df.dropDuplicates(CHAVE).count()
    print(f"duplicados pela chave (cidade, data): {duplicados}")

# COMMAND ----------
def ultima_carga(cidade):
    """Maior _ingestao_ts da cidade que a Silver ja processou (None se a cidade e nova)."""
    return spark.table(SILVER).filter(F.col("cidade") == cidade).agg(F.max("_ingestao_ts")).first()[0]

def ler_bronze_incremental(cidades, reprocessar=False):
    """So as linhas que chegaram na Bronze depois da ultima carga de cada cidade."""
    partes = []
    for c in cidades:
        df = spark.table(BRONZE).filter(F.col("cidade") == c)
        desde = None if reprocessar else ultima_carga(c)
        if desde is not None:
            df = df.filter(F.col("_ingestao_ts") > F.lit(desde))
        partes.append(df)
    base = partes[0]
    for p in partes[1:]:
        base = base.unionByName(p)
    return base

def tipar(df):
    """Acrescenta a versao (data da extracao, lida do caminho da landing) e o nome do arquivo."""
    versao = F.expr(r"try_to_date(nullif(regexp_extract(_arquivo_origem, 'versao=([0-9]{4}-[0-9]{2}-[0-9]{2})', 1), ''))")
    return (df.withColumn("versao", versao)
              .withColumn("arquivo_origem", F.col("_arquivo_origem"))
              .withColumn("dq_precip_nula", F.lit(False))
              .withColumn("dq_chuva_extrema", F.lit(False)))

def contar_violacoes(df):
    """Quantas linhas violam cada regra (uma passada so)."""
    exprs = [F.sum(F.expr(f"CASE WHEN coalesce({cond}, false) THEN 1 ELSE 0 END")).alias(nome)
             for nome, cond, _ in REGRAS]
    linha = df.agg(F.count("*").alias("_total"), *exprs).first()
    return linha["_total"], {nome: int(linha[nome] or 0) for nome, _, _ in REGRAS}

def aplicar_regras_dq(df):
    """Conta as violacoes e aplica a acao escrita de cada regra. Devolve (df, relatorio)."""
    total, violacoes = contar_violacoes(df)
    duplicadas = total - df.dropDuplicates(CHAVE).count()
    print(f"escopo: {total} linhas lidas da Bronze")
    print(f"DQ chave_duplicada: {duplicadas} linhas  -> falha")
    if duplicadas > 0:
        raise Exception(f"DQ chave_duplicada: {duplicadas} linhas repetidas em {CHAVE}")
    relatorio = {"lidas": total, "chave_duplicada": duplicadas}
    for nome, cond, acao in REGRAS:
        n = violacoes[nome]
        print(f"DQ {nome}: {n} linhas  -> {acao.replace(':', ' ')}")
        relatorio[nome] = n
        if acao == "falha" and n > 0:
            raise Exception(f"DQ {nome}: {n} linhas violam a regra")
        if acao == "sai":
            df = df.filter(f"NOT coalesce({cond}, false)")
        elif acao.startswith("marca:"):
            df = df.withColumn(acao.split(":")[1], F.expr(f"coalesce({cond}, false)"))
    relatorio["na_silver"] = df.count()
    print(f"escopo: {total} lidas -> {relatorio['na_silver']} seguem para a Silver")
    return df, relatorio

def merge_silver(df):
    """MERGE por chave com condicao de versao. Devolve as linhas afetadas."""
    df.withColumn("atualizado_em", F.current_timestamp()).select(*COLUNAS).createOrReplaceTempView("silver_novo")
    on = " AND ".join(f"t.{c} = s.{c}" for c in CHAVE)
    res = spark.sql(f"""
        MERGE INTO {SILVER} AS t USING silver_novo AS s ON {on}
        WHEN MATCHED AND (t.versao IS NULL OR s.versao > t.versao) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).first()
    return int(res["num_affected_rows"] or 0)

def conferir_silver_x_bronze():
    """Tudo que a Bronze tem e passa nas regras 'sai' esta na Silver, e so isso."""
    bronze = tipar(spark.table(BRONZE).filter(F.col("cidade").isin(CIDADES)))
    for nome, cond, acao in REGRAS:
        if acao == "sai":
            bronze = bronze.filter(f"NOT coalesce({cond}, false)")
    esperado = bronze.count()
    na_silver = spark.table(SILVER).filter(F.col("cidade").isin(CIDADES)).count()
    print(f"Bronze (apos regras que excluem)={esperado}  Silver={na_silver}")
    assert esperado == na_silver, f"Silver ({na_silver}) nao bate com a Bronze ({esperado})"
    print("Silver confere com a Bronze")

# COMMAND ----------
criar_tabela()
perfil_bronze()

# COMMAND ----------
df = tipar(ler_bronze_incremental(CIDADES, REPROCESSAR))
df, relatorio = aplicar_regras_dq(df)

# COMMAND ----------
afetadas_1 = merge_silver(df)
afetadas_2 = merge_silver(df)      # prova de idempotencia: mesma entrada, 0 linhas mexidas
print(f"MERGE 1: {afetadas_1} linhas | MERGE 2: {afetadas_2} linhas")
assert afetadas_2 == 0, "O segundo MERGE mexeu em linhas: nao e idempotente"
print("MERGE idempotente")

# COMMAND ----------
conferir_silver_x_bronze()
