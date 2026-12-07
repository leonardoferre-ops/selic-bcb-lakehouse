"""Gold: duas tabelas de KPI. Cada uma responde a uma pergunta e não guarda a série diária."""

from __future__ import annotations

import inspect
import sys
from pathlib import Path

# spark_python_task executa o arquivo com exec(), sem __file__.
sys.path.insert(0, str(Path(inspect.currentframe().f_code.co_filename).resolve().parents[1]))

from selic_lakehouse.args import analisar
from selic_lakehouse.paths import tabela_gold_anual, tabela_gold_mensal, tabela_silver
from selic_lakehouse.spark_session import obter_spark
from selic_lakehouse.sql_io import ler_sql, render

PERGUNTA_ANUAL = (
    "Qual foi o patamar médio, mínimo e máximo da Selic diária em cada ano "
    "entre 2010 e 2016, e quanto a taxa acumulou no ano?"
)
PERGUNTA_MENSAL = (
    "Em quais meses a média diária da Selic subiu ou caiu em relação ao mês anterior, "
    "e quanto a taxa acumulou no mês?"
)


def _publicar(spark, catalog: str, serie: str, arquivo: str, destino: str, pergunta: str, ordem: str) -> None:
    spark.sql(render(ler_sql(arquivo), catalog, serie))
    spark.sql(render(ler_sql(arquivo.replace(".sql", "_load.sql")), catalog, serie))
    linhas = spark.table(destino).count()
    if linhas == 0:
        raise RuntimeError(f"{destino} ficou sem linhas")
    print(f"GOLD_OK tabela={destino} linhas={linhas}")
    print(f"pergunta={pergunta}")
    spark.table(destino).orderBy(ordem).show(linhas, truncate=False)


def _conferir_soma(spark, silver: str, gold: str, rotulo: str) -> None:
    soma_silver = spark.sql(
        f"SELECT CAST(SUM(taxa_selic_percentual_dia) AS DECIMAL(18, 8)) AS soma FROM {silver}"
    ).collect()[0]["soma"]
    soma_gold = spark.sql(
        f"SELECT CAST(SUM(soma_taxa_diaria) AS DECIMAL(18, 8)) AS soma FROM {gold}"
    ).collect()[0]["soma"]
    print(f"CONFERENCIA_SOMA tabela={rotulo} silver={soma_silver} gold={soma_gold}")
    if soma_silver != soma_gold:
        raise RuntimeError(
            f"A soma de {rotulo} ({soma_gold}) diverge da soma da silver ({soma_silver})"
        )


def main(args=None) -> None:
    args = args or analisar()
    spark = obter_spark()
    silver = tabela_silver(args.catalog, args.serie)
    anual = tabela_gold_anual(args.catalog, args.serie)
    mensal = tabela_gold_mensal(args.catalog, args.serie)
    _publicar(spark, args.catalog, args.serie, "gold_selic_anual.sql", anual, PERGUNTA_ANUAL, "ano")
    _conferir_soma(spark, silver, anual, "sgs_anual")
    _publicar(
        spark,
        args.catalog,
        args.serie,
        "gold_selic_mensal.sql",
        mensal,
        PERGUNTA_MENSAL,
        "mes_referencia",
    )
    _conferir_soma(spark, silver, mensal, "sgs_mensal")


if __name__ == "__main__":
    main()
