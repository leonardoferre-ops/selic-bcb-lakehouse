"""Bronze: Auto Loader por ano. O ano é o parâmetro da fatia; o arquivo permanece cru."""

from __future__ import annotations

import inspect
import sys
from pathlib import Path

# spark_python_task executa o arquivo com exec(), sem __file__.
sys.path.insert(0, str(Path(inspect.currentframe().f_code.co_filename).resolve().parents[1]))

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from selic_lakehouse.args import analisar
from selic_lakehouse.paths import (
    arquivo_landing,
    checkpoint_bronze,
    pasta_do_ano,
    raiz_landing,
    schema_bronze,
    sufixo_arquivo,
    tabela_bronze,
)
from selic_lakehouse.spark_session import obter_spark
from selic_lakehouse.sql_io import ler_sql, render

ESQUEMA_CRU = StructType(
    [
        StructField("data", StringType(), True),
        StructField("valor", StringType(), True),
    ]
)


def _gravar_lote(nome_tabela: str):
    """Append só da data que ainda não está na bronze. A mesma fatia não duplica linha."""

    def gravar(lote, identificador: int) -> None:
        if "_rescued_data" in lote.columns:
            fora_do_esquema = lote.filter(F.col("_rescued_data").isNotNull()).limit(1).count()
            if fora_do_esquema:
                raise RuntimeError("O JSON cru trouxe campo além de data e valor")
            lote = lote.drop("_rescued_data")
        lote = lote.dropDuplicates(["data"])
        chegadas = lote.count()
        if chegadas == 0:
            print(f"BRONZE_IDEMPOTENTE lote={identificador} linhas_novas=0 linhas_ja_existentes=0")
            return
        existentes = lote.sparkSession.table(nome_tabela).select("data").distinct()
        novos = lote.join(existentes, on="data", how="left_anti")
        novas = novos.count()
        print(
            f"BRONZE_IDEMPOTENTE lote={identificador} "
            f"linhas_novas={novas} linhas_ja_existentes={chegadas - novas}"
        )
        if novas == 0:
            return
        novos.write.mode("append").saveAsTable(nome_tabela)

    return gravar


def _remover_layout_antigo(spark, nome: str, serie: str) -> None:
    """A carga anterior gravava a janela inteira num arquivo só. A fatia agora é o ano."""
    spark.sql(
        f"DELETE FROM {nome} "
        f"WHERE _source_file IS NULL "
        f"OR _source_file NOT RLIKE '/sgs_{serie}/[0-9]{{4}}/'"
    )


def _contar_fatia(spark, nome_tabela: str, sufixo: str) -> int:
    return spark.table(nome_tabela).filter(F.col("_source_file").endswith(sufixo)).count()


def _conferir(spark, nome_tabela: str, caminho_arquivo: str, sufixo: str, serie: str, ano: str) -> None:
    arquivo = (
        spark.read.option("multiLine", True)
        .option("mode", "FAILFAST")
        .schema(ESQUEMA_CRU)
        .json(caminho_arquivo)
    )
    bronze = spark.table(nome_tabela).select("data", "valor", "_source_file", "_ingested_at")
    deste_arquivo = bronze.filter(F.col("_source_file").endswith(sufixo))
    nulos_controle = deste_arquivo.filter(
        F.col("_source_file").isNull() | F.col("_ingested_at").isNull()
    ).count()
    if nulos_controle:
        raise RuntimeError(f"Bronze {ano} com coluna de controle nula: {nulos_controle} linhas")

    negocio = deste_arquivo.select("data", "valor")
    so_no_arquivo = arquivo.subtract(negocio).count()
    so_na_bronze = negocio.subtract(arquivo).count()
    if arquivo.count() != negocio.count() or so_no_arquivo or so_na_bronze:
        raise RuntimeError(
            f"A bronze do ano {ano} não reproduz o arquivo. "
            f"arquivo={arquivo.count()} bronze={negocio.count()} "
            f"so_no_arquivo={so_no_arquivo} so_na_bronze={so_na_bronze}"
        )
    print("BRONZE_OK")
    print(f"parametro_fatia=ano serie={serie} ano={ano}")
    print(f"linhas={negocio.count()}")
    print(f"arquivo_linhas={arquivo.count()}")
    print("conferencia=colunas_data_e_valor_iguais_ao_arquivo")
    print("controle=_ingested_at,_source_file")


def _ingerir_ano(spark, raiz: str, nome: str, serie: str, ano: str) -> None:
    leitura = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", schema_bronze(raiz, serie, ano))
        .option("cloudFiles.schemaEvolutionMode", "none")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.includeExistingFiles", "true")
        .option("cloudFiles.allowOverwrites", "false")
        .option("pathGlobFilter", "*.json")
        .option("multiLine", "true")
        .option("mode", "FAILFAST")
        .schema(ESQUEMA_CRU)
        .load(pasta_do_ano(raiz, serie, ano))
    )
    with_controle = leitura.withColumn("_ingested_at", F.current_timestamp()).withColumn(
        "_source_file", F.col("_metadata.file_path")
    )
    antes = _contar_fatia(spark, nome, sufixo_arquivo(serie, ano))
    consulta = (
        with_controle.writeStream.option("checkpointLocation", checkpoint_bronze(raiz, serie, ano))
        .trigger(availableNow=True)
        .foreachBatch(_gravar_lote(nome))
        .start()
    )
    consulta.awaitTermination()
    depois = _contar_fatia(spark, nome, sufixo_arquivo(serie, ano))
    print(
        f"BRONZE_IDEMPOTENTE ano={ano} linhas_antes={antes} "
        f"linhas_depois={depois} linhas_novas={depois - antes}"
    )
    _conferir(spark, nome, arquivo_landing(raiz, serie, ano), sufixo_arquivo(serie, ano), serie, ano)


def main(args=None) -> None:
    args = analisar() if args is None else args
    spark = obter_spark()
    raiz = raiz_landing(args.catalog)
    nome = tabela_bronze(args.catalog, args.serie)
    spark.sql(render(ler_sql("bronze_selic.sql"), args.catalog, args.serie))
    _remover_layout_antigo(spark, nome, args.serie)
    print(f"BRONZE_FATIAS serie={args.serie} anos={','.join(args.anos)}")
    print(f"tabela={nome}")
    print(f"landing={raiz}")
    for ano in args.anos:
        _ingerir_ano(spark, raiz, nome, args.serie, ano)


if __name__ == "__main__":
    main()
