# Lakehouse Clima Brasil

Projeto de engenharia de dados que responde  pergunta:

> **Quais cidades brasileiras tiveram os veres mais quentes e mais chuvosos nos ltimos 2 anos?**

**Perodo:** 2023-01-01 a 2024-12-31 | **Vero (DJF):** dezembro, janeiro e fevereiro

## Arquitetura

```
Open-Meteo API  Landing (Volume)  Bronze (Delta)  Silver (Delta)  Gold (Delta)
```

| Camada  | Tabela                          | Descrio                                      |
|---------|---------------------------------|------------------------------------------------|
| Bronze  | `clima_brasil.bronze.daily`     | Dados brutos da API, particionado por cidade   |
| Silver  | `clima_brasil.silver.daily`     | Dados limpos e validados (DQ), colunas tipadas |
| Gold    | `clima_brasil.gold.verao_temperatura` | Temperatura mdia de vero por cidade/ano |
| Gold    | `clima_brasil.gold.verao_chuva`      | Precipitao acumulada de vero por cidade/ano |

## Cidades

Manaus, Belm, Fortaleza, Recife, Salvador, Braslia, Belo Horizonte, Rio de Janeiro, So Paulo, Porto Alegre

## Notebooks

| Notebook      | Responsabilidade                                      |
|---------------|-------------------------------------------------------|
| `00_setup`    | Cria catalog, schemas e volumes no Unity Catalog      |
| `01_extract`  | Extrai dados histricos da Open-Meteo API  Landing   |
| `02_bronze`   | Auto Loader: Landing  Bronze (Delta, `replaceWhere`) |
| `03_silver`   | DQ + MERGE incremental Bronze  Silver                |
| `04_gold`     | CTAS: tabelas de negcio verao_temperatura e verao_chuva |

## Pipeline (Databricks Asset Bundle)

```bash
# Requisito: Databricks CLI v0.218+
databricks bundle deploy --target dev
databricks bundle run pipeline_clima_brasil --target dev
```

## Stack

- **Plataforma:** Databricks Free Edition (AWS, Serverless)
- **Formato:** Delta Lake (Unity Catalog)
- **Ingesto:** Auto Loader (`cloudFiles`)
- **Fonte:** Open-Meteo Historical Archive API (gratuita, sem chave)
- **Linguagens:** Python (PySpark) + SQL
