# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
import json, time, requests
from datetime import datetime, timezone, date

dbutils.widgets.text("cidade", "manaus")
dbutils.widgets.dropdown("forcar", "nao", ["nao", "sim"])
CIDADE = dbutils.widgets.get("cidade").strip().lower()
FORCAR = dbutils.widgets.get("forcar") == "sim"

COORDENADAS = {
    "manaus":         (-3.1019, -60.0250),
    "fortaleza":      (-3.7172, -38.5433),
    "recife":         (-8.0476, -34.8770),
    "salvador":       (-12.9718, -38.5011),
    "brasilia":       (-15.7801, -47.9292),
    "belo_horizonte": (-19.9167, -43.9345),
    "rio_de_janeiro": (-22.9068, -43.1729),
    "sao_paulo":      (-23.5505, -46.6333),
    "curitiba":       (-25.4284, -49.2733),
    "porto_alegre":   (-30.0346, -51.2177),
}

START_DATE = "2023-01-01"
END_DATE   = "2024-12-31"
URL_BASE   = "https://archive-api.open-meteo.com/v1/archive"
LANDING    = f"/Volumes/clima_brasil/bronze/landing/openmeteo/cidade={CIDADE}"

# COMMAND ----------

def pedir(cidade, tentativas=5):
    lat, lon = COORDENADAS[cidade]
    params = {
        "latitude": lat, "longitude": lon,
        "start_date": START_DATE, "end_date": END_DATE,
        "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum",
        "timezone": "America/Sao_Paulo",
    }
    for i in range(1, tentativas + 1):
        try:
            r = requests.get(URL_BASE, params=params, timeout=(10, 120))
            r.raise_for_status()
            return r.json()
        except requests.RequestException as e:
            if i == tentativas:
                raise
            print(f"tentativa {i} falhou ({e}); aguardando {5*i}s")
            time.sleep(5 * i)

def dias_esperados():
    return (date.fromisoformat(END_DATE) - date.fromisoformat(START_DATE)).days + 1

def conferir(resposta):
    datas     = resposta["daily"]["time"]
    recebidos = len(datas)
    unicos    = len(set(datas))
    esperado  = dias_esperados()
    print(f"recebidos={recebidos}  datas_unicas={unicos}  esperado={esperado}")
    assert recebidos == unicos,   "Ha datas repetidas na resposta"
    assert recebidos == esperado, f"Esperava {esperado} dias, veio {recebidos}"
    return recebidos

def existe(caminho):
    try:
        dbutils.fs.ls(caminho)
        return True
    except Exception:
        return False

def gravar_landing(resposta, pasta_tmp):
    dbutils.fs.put(f"{pasta_tmp}/pagina_001.json",
                   json.dumps(resposta, ensure_ascii=False), overwrite=True)

# COMMAND ----------

if CIDADE not in COORDENADAS:
    raise ValueError(f"Cidade '{CIDADE}' nao encontrada. Opcoes: {list(COORDENADAS)}")

resposta = pedir(CIDADE)
versao   = datetime.now(timezone.utc).strftime("%Y-%m-%d")
pasta    = f"{LANDING}/versao={versao}"

if existe(pasta) and not FORCAR:
    dbutils.notebook.exit("sem novidade")
if existe(pasta) and FORCAR:
    pasta = f"{LANDING}/versao={versao}_reextracao_{datetime.now():%Y%m%d%H%M%S}"

pasta_tmp = f"/Volumes/clima_brasil/bronze/landing/_tmp/{CIDADE}_{versao}"
gravar_landing(resposta, pasta_tmp)
n = conferir(resposta)
dbutils.fs.mv(pasta_tmp, pasta, recurse=True)
print(f"Landing confere OK  ({n} registros em {pasta})")
