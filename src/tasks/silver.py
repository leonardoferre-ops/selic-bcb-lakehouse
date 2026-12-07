"""Silver: esquema explícito, grão diário e três regras de data quality antes da gravação."""

from __future__ import annotations

import inspect
import sys
from pathlib import Path

# spark_python_task executa o arquivo com exec(), sem __file__.
sys.path.insert(0, str(Path(inspect.currentframe().f_code.co_filename).resolve().parents[1]))

from selic_lakehouse.args import analisar
from selic_lakehouse.qualidade import VISTA_CANDIDATA, avaliar, exigir, imprimir
from selic_lakehouse.paths import filtro_fatia, tabela
from selic_lakehouse.spark_session import obter_spark
from selic_lakehouse.sql_io import ler_sql, render

TABELA = "silver_selic"


def main() -> None:
    args = analisar()
    spark = obter_spark()
    selecao = render(ler_sql("silver_candidate.sql"), args.catalog, args.schema)
    selecao = selecao.replace("{{filtro_fatia}}", filtro_fatia(args.serie, args.anos))
    spark.sql(f"CREATE OR REPLACE TEMP VIEW {VISTA_CANDIDATA} AS {selecao}")

    resultados = avaliar(spark)
    imprimir(resultados)
    exigir(resultados)

    spark.sql(render(ler_sql("silver_selic.sql"), args.catalog, args.schema))
    spark.sql(render(ler_sql("silver_selic_load.sql"), args.catalog, args.schema))
    nome = tabela(args.catalog, args.schema, TABELA)
    linhas = spark.table(nome).count()
    print("SILVER_OK")
    print(f"tabela={nome}")
    print(f"linhas={linhas}")
    print(f"fatias={','.join(args.anos)}")
    print("gravação=MERGE")
    print("chave_merge=data_referencia")
    print("versao=taxa_selic_percentual_dia")
    print("grão=uma linha por data de divulgação")


if __name__ == "__main__":
    main()
