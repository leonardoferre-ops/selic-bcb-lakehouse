"""Silver: esquema explícito, grão diário e três regras de data quality antes da gravação."""

from __future__ import annotations

import inspect
import sys
from pathlib import Path

# spark_python_task executa o arquivo com exec(), sem __file__.
sys.path.insert(0, str(Path(inspect.currentframe().f_code.co_filename).resolve().parents[1]))

from selic_lakehouse.args import analisar
from selic_lakehouse.qualidade import VISTA_CANDIDATA, avaliar, exigir, imprimir
from selic_lakehouse.paths import filtro_fatia, tabela_silver
from selic_lakehouse.spark_session import obter_spark
from selic_lakehouse.sql_io import ler_sql, render

_METRICAS = (
    "num_affected_rows",
    "num_updated_rows",
    "num_deleted_rows",
    "num_inserted_rows",
)


def _rodar_merge(spark, sql: str, rodada: int) -> dict[str, int]:
    linha = spark.sql(sql).collect()[0].asDict()
    faltando = [chave for chave in _METRICAS if chave not in linha]
    if faltando:
        raise RuntimeError(f"O MERGE não devolveu {faltando}. Linha: {linha}")
    metricas = {chave: int(linha[chave]) for chave in _METRICAS}
    print(f"MERGE_{rodada} " + " ".join(f"{chave}={valor}" for chave, valor in metricas.items()))
    return metricas


def main(args=None) -> None:
    args = args or analisar()
    spark = obter_spark()
    selecao = render(ler_sql("silver_candidate.sql"), args.catalog, args.serie)
    selecao = selecao.replace("{{filtro_fatia}}", filtro_fatia(args.serie, args.anos))
    spark.sql(f"CREATE OR REPLACE TEMP VIEW {VISTA_CANDIDATA} AS {selecao}")
    linhas_fatia = spark.sql(f"SELECT COUNT(*) AS n FROM {VISTA_CANDIDATA}").collect()[0]["n"]

    resultados = avaliar(spark)
    imprimir(resultados)
    print("destino_violacao=job_falha; linha violada nao entra na silver")
    exigir(resultados)

    spark.sql(render(ler_sql("silver_selic.sql"), args.catalog, args.serie))
    carga = render(ler_sql("silver_selic_load.sql"), args.catalog, args.serie)
    _rodar_merge(spark, carga, 1)
    segunda = _rodar_merge(spark, carga, 2)
    if any(valor != 0 for valor in segunda.values()):
        raise RuntimeError(f"O segundo MERGE na mesma fatia alterou linhas: {segunda}")
    print("MERGE_2_OK linhas_alteradas=0")

    nome = tabela_silver(args.catalog, args.serie)
    linhas = spark.table(nome).count()
    print("SILVER_OK")
    print(f"tabela={nome}")
    print(f"linhas_fatia={linhas_fatia}")
    print(f"linhas_silver={linhas}")
    print(f"fatias={','.join(args.anos)}")
    print("decisao_escopo=MERGE só dos anos do widget; ano ausente permanece")
    print("gravação=MERGE")
    print("chave_merge=data_referencia")
    print("versao=taxa_selic_percentual_dia")
    print("grão=uma linha por data de divulgação")


if __name__ == "__main__":
    main()
