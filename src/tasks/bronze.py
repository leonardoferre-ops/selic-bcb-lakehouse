"""Bronze: Auto Loader lê o JSON cru e acrescenta só colunas de controle."""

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
    pasta_raw,
    raiz_volume,
    schema_bronze,
    sufixo_arquivo,
    tabela,
)
from selic_lakehouse.spark_session import obter_spark
from selic_lakehouse.sql_io import ler_sql, render

TABELA = "bronze_selic_sgs11"
ESQUEMA_CRU = StructType(
    [
        StructField("data", StringType(), True),
        StructField("valor", StringType(), True),
    ]
)


def _gravar_lote(nome_tabela: str):
    def gravar(lote, _identificador: int) -> None:
        if "_rescued_data" in lote.columns:
            fora_do_esquema = lote.filter(F.col("_rescued_data").isNotNull()).limit(1).count()
            if fora_do_esquema:
                raise RuntimeError("O JSON cru trouxe campo além de data e valor")
            lote = lote.drop("_rescued_data")
        lote.write.mode("append").saveAsTable(nome_tabela)

    return gravar


def _conferir(spark, nome_tabela: str, caminho_arquivo: str, sufixo: str) -> None:
    arquivo = (
        spark.read.option("multiLine", True)
        .option("mode", "FAILFAST")
        .schema(ESQUEMA_CRU)
        .json(caminho_arquivo)
    )
    bronze = spark.table(nome_tabela).select("data", "valor", "_source_file", "_ingested_at")
    nulos_controle = bronze.filter(
        F.col("_source_file").isNull() | F.col("_ingested_at").isNull()
    ).count()
    if nulos_controle:
        raise RuntimeError(f"Bronze com coluna de controle nula: {nulos_controle} linhas")

    deste_arquivo = bronze.filter(F.col("_source_file").endswith(sufixo)).select("data", "valor")
    so_no_arquivo = arquivo.subtract(deste_arquivo).count()
    so_na_bronze = deste_arquivo.subtract(arquivo).count()
    if arquivo.count() != deste_arquivo.count() or so_no_arquivo or so_na_bronze:
        raise RuntimeError(
            "A bronze não reproduz o arquivo. "
            f"arquivo={arquivo.count()} bronze={deste_arquivo.count()} "
            f"so_no_arquivo={so_no_arquivo} so_na_bronze={so_na_bronze}"
        )
    outras = bronze.filter(~F.col("_source_file").endswith(sufixo)).count()
    if outras:
        raise RuntimeError(
            f"A bronze tem {outras} linhas de outro arquivo. O conteúdo tem de ser o desta landing."
        )
    print("BRONZE_OK")
    print(f"linhas={deste_arquivo.count()}")
    print(f"arquivo_linhas={arquivo.count()}")
    print("conferencia=colunas_data_e_valor_iguais_ao_arquivo")
    print("controle=_ingested_at,_source_file")


def main() -> None:
    args = analisar()
    spark = obter_spark()
    raiz = raiz_volume(args.catalog, args.schema, args.volume)
    nome = tabela(args.catalog, args.schema, TABELA)
    spark.sql(render(ler_sql("bronze_selic.sql"), args.catalog, args.schema))

    leitura = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", schema_bronze(raiz))
        .option("cloudFiles.schemaEvolutionMode", "none")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.includeExistingFiles", "true")
        .option("pathGlobFilter", "*.json")
        .option("multiLine", "true")
        .option("mode", "FAILFAST")
        .schema(ESQUEMA_CRU)
        .load(pasta_raw(raiz))
    )
    with_controle = leitura.withColumn("_ingested_at", F.current_timestamp()).withColumn(
        "_source_file", F.col("_metadata.file_path")
    )
    consulta = (
        with_controle.writeStream.option("checkpointLocation", checkpoint_bronze(raiz))
        .trigger(availableNow=True)
        .foreachBatch(_gravar_lote(nome))
        .start()
    )
    consulta.awaitTermination()
    _conferir(
        spark,
        nome,
        arquivo_landing(raiz, args.data_inicial, args.data_final),
        sufixo_arquivo(args.data_inicial, args.data_final),
    )


if __name__ == "__main__":
    main()
