"""Gold: duas tabelas de KPI. Cada uma responde a uma pergunta e não guarda a série diária."""

from __future__ import annotations

import inspect
import sys
from pathlib import Path

# spark_python_task executa o arquivo com exec(), sem __file__.
sys.path.insert(0, str(Path(inspect.currentframe().f_code.co_filename).resolve().parents[1]))

from selic_lakehouse.args import analisar
from selic_lakehouse.paths import tabela
from selic_lakehouse.spark_session import obter_spark
from selic_lakehouse.sql_io import ler_sql, render

ANUAL = "gold_selic_anual"
MENSAL = "gold_selic_mensal"

PERGUNTA_ANUAL = (
    "Qual foi o patamar médio, mínimo e máximo da Selic diária em cada ano "
    "entre 2010 e 2016, e quanto a taxa acumulou no ano?"
)
PERGUNTA_MENSAL = (
    "Em quais meses a média diária da Selic subiu ou caiu em relação ao mês anterior, "
    "e quanto a taxa acumulou no mês?"
)


def _publicar(spark, catalog: str, schema: str, arquivo: str, nome: str, pergunta: str, ordem: str) -> None:
    spark.sql(render(ler_sql(arquivo), catalog, schema))
    spark.sql(render(ler_sql(arquivo.replace(".sql", "_load.sql")), catalog, schema))
    destino = tabela(catalog, schema, nome)
    linhas = spark.table(destino).count()
    if linhas == 0:
        raise RuntimeError(f"{destino} ficou sem linhas")
    print(f"GOLD_OK tabela={destino} linhas={linhas}")
    print(f"pergunta={pergunta}")
    spark.table(destino).orderBy(ordem).show(linhas, truncate=False)


def main() -> None:
    args = analisar()
    spark = obter_spark()
    _publicar(spark, args.catalog, args.schema, "gold_selic_anual.sql", ANUAL, PERGUNTA_ANUAL, "ano")
    _publicar(
        spark,
        args.catalog,
        args.schema,
        "gold_selic_mensal.sql",
        MENSAL,
        PERGUNTA_MENSAL,
        "mes_referencia",
    )


if __name__ == "__main__":
    main()
