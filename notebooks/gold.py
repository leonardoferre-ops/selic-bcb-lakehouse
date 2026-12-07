# Databricks notebook source
# MAGIC %md
# MAGIC # Gold
# MAGIC
# MAGIC Duas tabelas, cada uma com `CREATE OR REPLACE`, `COMMENT` e uma pergunta.
# MAGIC
# MAGIC - `gold.sgs_<serie>_anual`: qual foi o patamar médio, mínimo e máximo da Selic em cada ano, e quanto a taxa acumulou no ano?
# MAGIC - `gold.sgs_<serie>_mensal`: em quais meses a média diária subiu ou caiu em relação ao mês anterior, e quanto a taxa acumulou no mês?
# MAGIC
# MAGIC `soma_taxa_diaria` é a soma das taxas diárias do grão. A soma dessa coluna tem de ser igual a `SUM(taxa_selic_percentual_dia)` da silver. Divergência faz a tarefa falhar.
# MAGIC O nome da tabela sai de `catalog` e `serie`.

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

_caminho = _raiz / "src" / "tasks" / "gold.py"
_spec = importlib.util.spec_from_file_location("tarefa_gold", _caminho)
_modulo = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_modulo)
_modulo.main(
    montar(
        dbutils.widgets.get("catalog"),
        dbutils.widgets.get("serie"),
        dbutils.widgets.get("ano"),
    )
)
