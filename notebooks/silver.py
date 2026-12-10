# Databricks notebook source
# MAGIC %md
# MAGIC # Silver
# MAGIC
# MAGIC Grão: uma linha por data de divulgação da Selic. Não é dia de calendário.
# MAGIC
# MAGIC Chave do MERGE: `data_referencia`. A API não manda data de atualização. A versão é `taxa_selic_percentual_dia`: o mesmo dia com outra taxa atualiza a linha; dia novo entra; dia de um ano que não veio no widget permanece.
# MAGIC
# MAGIC Escopo: só os anos do widget `ano`. A contagem da fatia e a contagem da silver saem no log desta execução (`linhas_fatia`, `linhas_silver`).
# MAGIC
# MAGIC Data quality, lida na série de 2010 a 2016 (mínimo observado 0,02726, máximo 0,052531, um dia por divulgação, última data 30/12/2016):
# MAGIC
# MAGIC 1. Chave sem nulo.
# MAGIC 2. Chave sem repetição.
# MAGIC 3. Taxa no intervalo aberto (0, 1), percentual ao dia. 1% num dia seria cerca de vinte vezes o máximo publicado.
# MAGIC 4. Data que não está no futuro.
# MAGIC
# MAGIC Cada regra imprime `violacoes`. Linha que viola não entra na silver: o Job falha. Não há marca de quarentena.
# MAGIC
# MAGIC O MERGE roda duas vezes na mesma fatia. A segunda tem de alterar 0 linhas.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("serie", "11")
dbutils.widgets.text("ano", "2010,2011,2012,2013,2014,2015,2016")

# COMMAND ----------

import importlib.util
import sys
from pathlib import Path

_notebook = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
_raiz = Path("/Workspace" + _notebook).resolve().parents[1]
sys.path.insert(0, str(_raiz / "src"))

from selic_lakehouse.args import montar  # noqa: E402

_caminho = _raiz / "src" / "tasks" / "silver.py"
_spec = importlib.util.spec_from_file_location("tarefa_silver", _caminho)
_modulo = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_modulo)
_modulo.main(
    montar(
        dbutils.widgets.get("catalog"),
        dbutils.widgets.get("serie"),
        dbutils.widgets.get("ano"),
    )
)
