# Databricks notebook source
# MAGIC %md
# MAGIC # Landing
# MAGIC
# MAGIC A SGS 11 é pública e responde em JSON. Não há chave: este notebook não chama `dbutils.secrets`.
# MAGIC
# MAGIC O widget `ano` é a fatia. Cada ano vira um arquivo em `/Volumes/<catalog>/bronze/landing/raw/sgs_<serie>/<ano>/`.
# MAGIC O caminho sai de `catalog`, `serie` e `ano`. A tarefa conta os registros da resposta e os do arquivo lido de volta. Contagem diferente faz a tarefa falhar.
# MAGIC A API não manda um total separado: a contagem é o tamanho da lista JSON.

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

_caminho = _raiz / "src" / "tasks" / "landing.py"
_spec = importlib.util.spec_from_file_location("tarefa_landing", _caminho)
_modulo = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_modulo)
_modulo.main(
    montar(
        dbutils.widgets.get("catalog"),
        dbutils.widgets.get("serie"),
        dbutils.widgets.get("ano"),
    )
)
