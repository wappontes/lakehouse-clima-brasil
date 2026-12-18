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
| Dashboard (extra) | recurso `dashboards` no `databricks.yml` + `docs/images/dashboard.png` |

## Requisitos do curso e onde conferir

| # | Requisito | Onde conferir |
|---|---|---|
| 1 | Catálogo, schemas e volume | `notebooks/00_setup.ipynb`: catálogo `clima_brasil`, schemas `bronze`, `silver`, `gold`, volumes `landing` e `checkpoints` |
| 2 | Extração conferida | `notebooks/01_extract.py`: recebidos × datas únicas × dias esperados; pastas `openmeteo/cidade=<c>/versao=<data>/` |
| 3 | Bronze parametrizada | `notebooks/02_bronze.py`: um notebook, widget `cidade`; landing, tabela e checkpoint saem do parâmetro |
| 4 | Silver com contrato e MERGE | `notebooks/03_silver.py`: `CREATE TABLE` com schema e `COMMENT`, escopo com contagens, MERGE com versão, `assert afetadas_2 == 0` |
| 5 | Data quality | `notebooks/03_silver.py` (lista `REGRAS`) e a tabela "Data quality" abaixo: 8 regras, com contagem e ação |
| 6 | Gold | `notebooks/04_gold.sql`: 2 tabelas com `CREATE OR REPLACE` e `COMMENT`; `raise_error` confere as somas com a Silver |
| 7 | GitHub e commits | este repositório, Git folder no Databricks, 23 commits, um por etapa |
| 8 | Job no bundle | `databricks.yml`: parâmetros do Job e da task, `depends_on`, 22 tasks; 2 runs completos com sucesso (`docs/images/job_run.png`) |
| 9 | README | este arquivo: pergunta, API, camadas e decisões (grão, chave, versão, escopo) |
| 10 | Chave de API | a Open-Meteo não usa chave; o host do workspace e o e-mail ficam só no perfil da CLI e foram removidos do histórico |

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

O notebook imprime a contagem de violações de cada regra a cada execução. No run completo do Job de 17/12/2026: **7.310 linhas lidas, 0 violações em todas as regras**, e 7.310 linhas seguiram para a Silver. O perfil da Bronze confirmou o mesmo: 0 nulos em temperatura e chuva, 0 duplicados pela chave, temperatura entre 0,5 e 40 °C e chuva máxima de 136,9 mm. Zero violações é o resultado real dos dados, e as regras continuam valendo para novas cargas.

**Idempotência:** no mesmo run, `MERGE 1: 7310 linhas | MERGE 2: 0 linhas`, e a conferência Silver × Bronze deu 7.310 = 7.310. O MERGE 1 mexeu em linhas porque a extração do dia trouxe uma versão nova (a data de hoje).

**2º run do Job (mesmo dia, 22 tasks verdes):** a extração saiu com "sem novidade" (conferido em `extract_manaus`), a Bronze não processou arquivo novo (`datas distintas na landing=731  linhas na bronze=731` em `bronze_manaus`), a Silver leu 0 linhas (`MERGE 1: 0 linhas | MERGE 2: 0 linhas`) e Silver × Bronze continuou em 7.310 = 7.310.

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

Só o verão 2023 (dez/2023 a fev/2024) é completo, então a comparação entre cidades vale para ele.

- **Mais quentes (temperatura média):** Manaus 28,17 °C, Fortaleza 28,06 °C e Recife 27,32 °C. A mais fria é Curitiba, com 21,83 °C.
- **Mais chuvosos (chuva acumulada):** Belo Horizonte 541,7 mm, Brasília 524,9 mm e Manaus 517,9 mm. O menos chuvoso é Recife, com 322,2 mm.
- Quente e chuvoso são perguntas diferentes: Manaus aparece nas duas listas, mas o litoral nordestino é quente e relativamente seco no verão, e o centro-sudeste é mais frio e muito chuvoso.
- A Gold confere com a Silver (linhas e somas) e o `raise_error` não disparou.

## Dashboard (extra)

O dashboard AI/BI é um recurso do bundle (`resources.dashboards` no `databricks.yml`) e é criado pelo `bundle deploy` a partir de `dashboard_verao_brasil.lvdash.json`. Ele tem dois datasets (`verao_temperatura` e `verao_chuva`, das tabelas Gold), dois gráficos de barras e duas tabelas de ranking. O warehouse é achado pelo nome (`lookup`), então nenhum ID do workspace fica no repositório. As queries usam só verões completos (`qtd_dias >= 90`), como os rankings do `04_gold.sql`, então hoje o dashboard mostra o verão 2023.

![Dashboard Verões no Brasil](docs/images/dashboard.png)

## Limitações

- A Open-Meteo não tem campo de versão nem total de registros; a conferência da extração é contra os dias esperados.
- O período de 2 anos corta dois verões; só um verão completo entra nos rankings.
- Deploy feito pela CLI; o painel de deploy do bundle não aparece na interface.

## Stack

Databricks Free Edition (serverless) · Delta Lake no Unity Catalog · Auto Loader · Python (PySpark) e SQL.
