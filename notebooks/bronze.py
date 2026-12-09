# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze
# MAGIC
# MAGIC Um notebook só. O widget `ano` é a fatia da API.
# MAGIC
# MAGIC O caminho da landing e o nome da tabela saem de `catalog`, `serie` e `ano`:
# MAGIC `/Volumes/<catalog>/bronze/landing/raw/sgs_<serie>/<ano>/sgs_<serie>.json` e `<catalog>.bronze.sgs_<serie>`.
# MAGIC Nenhum dos dois está escrito à mão neste notebook.
# MAGIC
# MAGIC O arquivo permanece cru. Entram só `_ingested_at` e `_source_file`. A tarefa falha se `data` e `valor` da bronze divergirem do arquivo da fatia.
# MAGIC
# MAGIC Idempotência: a chave é `data`. Data que já está na tabela não é inserida de novo. O Auto Loader também não reprocessa arquivo já visto (`allowOverwrites` falso).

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

_caminho = _raiz / "src" / "tasks" / "bronze.py"
_spec = importlib.util.spec_from_file_location("tarefa_bronze", _caminho)
_modulo = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_modulo)
_modulo.main(
    montar(
        dbutils.widgets.get("catalog"),
        dbutils.widgets.get("serie"),
        dbutils.widgets.get("ano"),
    )
)
