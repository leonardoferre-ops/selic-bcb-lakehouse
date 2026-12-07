"""Landing: grava o JSON cru no volume e só segue se o arquivo lido de volta for a resposta da API."""

from __future__ import annotations

import inspect
import sys
import time
import urllib.request
from pathlib import Path

# spark_python_task executa o arquivo com exec(), sem __file__.
sys.path.insert(0, str(Path(inspect.currentframe().f_code.co_filename).resolve().parents[1]))

from selic_lakehouse.args import analisar
from selic_lakehouse.compare import (
    conteudo_igual,
    datas_dentro_da_janela,
    resumir_serie,
    sha256_hex,
)
from selic_lakehouse.paths import arquivo_landing, raiz_volume
from selic_lakehouse.spark_session import obter_spark


def baixar(url: str, tentativas: int = 3) -> bytes:
    ultimo_erro: Exception | None = None
    for tentativa in range(1, tentativas + 1):
        try:
            pedido = urllib.request.Request(
                url,
                headers={
                    "Accept": "application/json",
                    "User-Agent": "selic-lakehouse/1.0",
                },
            )
            with urllib.request.urlopen(pedido, timeout=120) as resposta:
                if resposta.status != 200:
                    raise RuntimeError(f"SGS respondeu HTTP {resposta.status}")
                corpo = resposta.read()
            if not corpo:
                raise RuntimeError("SGS respondeu corpo vazio")
            return corpo
        except Exception as erro:  # noqa: BLE001 — a tarefa precisa falhar com a última causa
            ultimo_erro = erro
            if tentativa < tentativas:
                time.sleep(2 * tentativa)
    raise RuntimeError(f"Falha ao consultar a SGS 11: {ultimo_erro}") from ultimo_erro


def gravar_e_ler(destino: Path, corpo: bytes) -> bytes:
    destino.parent.mkdir(parents=True, exist_ok=True)
    destino.write_bytes(corpo)
    lido = b""
    for _ in range(5):
        lido = destino.read_bytes()
        if conteudo_igual(lido, corpo):
            return lido
        time.sleep(1)
    return lido


def garantir_volume(catalog: str, schema: str, volume: str) -> None:
    spark = obter_spark()
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
    spark.sql(
        f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema}`.`{volume}` "
        "COMMENT 'JSON cru da série SGS 11, em pastas.'"
    )


def main() -> None:
    args = analisar()
    garantir_volume(args.catalog, args.schema, args.volume)
    corpo = baixar(args.api_url)
    resumo = resumir_serie(corpo)
    if not datas_dentro_da_janela(resumo["datas"], args.data_inicial, args.data_final):
        raise RuntimeError(
            "A API devolveu data fora da janela "
            f"{args.data_inicial} a {args.data_final}"
        )

    destino = Path(arquivo_landing(raiz_volume(args.catalog, args.schema, args.volume), args.data_inicial, args.data_final))
    lido = gravar_e_ler(destino, corpo)
    if not conteudo_igual(lido, corpo):
        destino.unlink(missing_ok=True)
        raise RuntimeError(
            "O arquivo no volume difere da resposta da API. "
            f"api_sha256={sha256_hex(corpo)} arquivo_sha256={sha256_hex(lido)} "
            f"api_bytes={len(corpo)} arquivo_bytes={len(lido)}"
        )

    print("LANDING_OK")
    print(f"path={destino}")
    print(f"bytes={len(corpo)}")
    print(f"sha256={sha256_hex(corpo)}")
    print(f"linhas={resumo['linhas']}")
    print(f"primeira={resumo['primeira']}")
    print(f"ultima={resumo['ultima']}")
    print("conferencia=arquivo_igual_a_resposta_da_api")


if __name__ == "__main__":
    main()
