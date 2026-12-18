# Lakehouse Clima Brasil: quais cidades tiveram os verões mais quentes e mais chuvosos?

**Pergunta:** Quais cidades brasileiras tiveram os verões mais quentes e mais chuvosos nos últimos 2 anos (2023 e 2024)?
**API:** [Open-Meteo Historical Archive](https://open-meteo.com/en/docs/historical-weather-api) · sem chave · fatia = cidade (10 cidades)
**Grão da Silver:** 1 linha = 1 cidade em 1 dia · **Chave:** `(cidade, data)` · **Versão:** data da extração (`versao=AAAA-MM-DD` na pasta da landing)
**Escopo:** 2023-01-01 a 2024-12-31 = 731 dias × 10 cidades = 7.310 linhas esperadas; o que sai ou fica marcado é contado a cada run (ver Data quality).

| Evidência | Onde |
|---|---|
| Landing × API | `notebooks/01_extract.py`: recebidos × datas únicas × dias esperados |
| Bronze × landing | `notebooks/02_bronze.py`: `assert` contra as datas distintas da landing |
| MERGE 2 = 0 linhas | `notebooks/03_silver.py`: `assert afetadas_2 == 0` |
| DQ: regras, violações, ação | `notebooks/03_silver.py` (lista `REGRAS`) e tabela abaixo |
| Gold × Silver | `notebooks/04_gold.sql`: `raise_error` se linhas ou somas não baterem |
| Job verde | `docs/images/job_run.png` |

## Camadas

| Camada | Objeto | O que garante |
|---|---|---|
| Landing | volume `clima_brasil.bronze.landing`, pastas `openmeteo/cidade=<c>/versao=<data>/` | JSON cru da API; extração idempotente: se a pasta da versão existe, "sem novidade" |
| Bronze | `clima_brasil.bronze.daily` (particionada por cidade) | Auto Loader com checkpoint por cidade; cada cidade reescreve só a sua partição |
| Silver | `clima_brasil.silver.daily` | Contrato (schema e COMMENT), data quality, MERGE com condição de versão, leitura incremental |
| Gold | `clima_brasil.gold.verao_temperatura`, `clima_brasil.gold.verao_chuva` | Uma pergunta por tabela, com conferência da soma contra a Silver |

## Decisões

- **Grão e chave:** um dia por cidade. `(cidade, data)` identifica a linha.
- **Versão:** a Open-Meteo não informa data de atualização. Usei a data da extração, lida do caminho do arquivo. O MERGE só atualiza uma linha se chegar versão maior.
- **Escopo:** a extração pede 2023-01-01 a 2024-12-31 e confere 731 dias por cidade.
- **Verão:** dezembro do ano N mais janeiro e fevereiro do ano N+1 (`ano_verao` = N). O período corta dois verões: `ano_verao` 2022 tem só 59 dias e 2024 só 31. **Só o verão 2023 (dez/2023 a fev/2024) é completo**, e os rankings usam só verões completos.
- **Bronze:** uma tabela única particionada por cidade. A fatia (cidade) é o widget; landing e checkpoint saem dela.
- **Cidades:** Manaus, Fortaleza, Recife, Salvador, Brasília, Belo Horizonte, Rio de Janeiro, São Paulo, Curitiba e Porto Alegre.

## Data quality (Silver)

| Regra | Ação |
|---|---|
| Chave ou versão nula; chave duplicada | O Job falha |
| Data fora de 2023-01-01 a 2024-12-31 | Sai da Silver |
| Temperatura nula; máxima menor que a mínima; fora de -40 a 60 °C | Sai da Silver |
| Chuva negativa | Sai da Silver |
| Chuva nula | Fica, com `dq_precip_nula = true` (o valor continua nulo, não vira 0) |
| Chuva acima de 300 mm/dia | Fica, com `dq_chuva_extrema = true` |

O notebook imprime a contagem de violações de cada regra a cada execução. Contagens do último run completo: _preencher após o run_.

## Como rodar

Requisitos: Databricks Free Edition, [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) e este repositório clonado.

1. Rode o notebook `notebooks/00_setup.ipynb` no workspace (catálogo `clima_brasil`, schemas e volumes).
2. Login da CLI (o host fica só no perfil local, nunca no repositório):
   `databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile <perfil>`
3. `databricks bundle validate --profile <perfil>`
4. `databricks bundle deploy --profile <perfil>`
5. `databricks bundle run pipeline_clima_brasil --profile <perfil>`

Rodar de novo prova a idempotência: extração "sem novidade", Bronze sem arquivos novos, MERGE com 0 linhas e Gold conferindo. O agendamento do Job está pausado de propósito.

## Resultados

_Preencher após o run, com os números da Gold._

## Limitações

- A Open-Meteo não tem campo de versão nem total de registros; a conferência da extração é contra os dias esperados.
- O período de 2 anos corta dois verões; só um verão completo entra nos rankings.
- Deploy feito pela CLI; o painel de deploy do bundle não aparece na interface.

## Stack

Databricks Free Edition (serverless) · Delta Lake no Unity Catalog · Auto Loader · Python (PySpark) e SQL.
