#!/usr/bin/env bash
set -euo pipefail
NB=/Workspace/Users/<usuario>/Drafts/lakehouse-clima-brasil/notebooks
TODAS="manaus,belem,fortaleza,recife,salvador,brasilia,belo_horizonte,rio_de_janeiro,sao_paulo,porto_alegre"
CIDADES_NOVAS="belem fortaleza recife salvador brasilia belo_horizonte rio_de_janeiro sao_paulo porto_alegre"
submit() { databricks jobs submit --json "$1"; }
echo "=== STEP 1: Extract todas as cidades ==="
submit "{\"run_name\":\"extract-all\",\"tasks\":[{\"task_key\":\"extract\",\"notebook_task\":{\"notebook_path\":\"$NB/01_extract\",\"base_parameters\":{\"cidades\":\"$TODAS\"}}}]}"
echo "=== STEP 2+3: Bronze e Silver por cidade ==="
for cidade in $CIDADES_NOVAS; do
  echo "--- $cidade ---"
  submit "{\"run_name\":\"bronze-$cidade\",\"tasks\":[{\"task_key\":\"bronze\",\"notebook_task\":{\"notebook_path\":\"$NB/02_bronze\",\"base_parameters\":{\"cidade\":\"$cidade\"}}}]}"
  submit "{\"run_name\":\"silver-$cidade\",\"tasks\":[{\"task_key\":\"silver\",\"notebook_task\":{\"notebook_path\":\"$NB/03_silver\",\"base_parameters\":{\"cidade\":\"$cidade\"}}}]}"
done
echo "=== STEP 4: Gold ==="
submit "{\"run_name\":\"gold\",\"tasks\":[{\"task_key\":\"gold\",\"notebook_task\":{\"notebook_path\":\"$NB/04_gold\"}}]}"
echo "Pipeline completo!"
