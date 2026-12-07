"""Landing: um JSON cru por ano. O ano é a fatia. O arquivo só segue se for igual à API."""

from __future__ import annotations

import inspect
import json
import sys
import time
import urllib.request
from pathlib import Path

# spark_python_task executa o arquivo com exec(), sem __file__.
sys.path.insert(0, str(Path(inspect.currentframe().f_code.co_filename).resolve().parents[1]))

from selic_lakehouse.args import analisar, url_da_fatia
from selic_lakehouse.compare import (
    conteudo_igual,
    datas_dentro_da_janela,
    resumir_serie,
    sha256_hex,
)
from selic_lakehouse.paths import arquivo_landing, raiz_landing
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
    raise RuntimeError(f"Falha ao consultar a SGS: {ultimo_erro}") from ultimo_erro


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


def garantir_volume(catalog: str) -> None:
    spark = obter_spark()
    camadas = (
        ("bronze", "Camada bronze. Arquivo cru da SGS e colunas de controle."),
        ("silver", "Camada silver. Contrato, grão diário e MERGE."),
        ("gold", "Camada gold. Uma tabela por pergunta de negócio."),
    )
    for schema, comentario in camadas:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}` COMMENT '{comentario}'")
    spark.sql(
        f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`bronze`.`landing` "
        "COMMENT 'JSON cru da SGS, um arquivo por ano.'"
    )


def contar_registros(corpo: bytes) -> int:
    dados = json.loads(corpo.decode("utf-8"))
    if not isinstance(dados, list):
        raise RuntimeError("A resposta da API não é uma lista JSON")
    return len(dados)


def gravar_fatia(raiz: str, serie: str, ano: str) -> None:
    url = url_da_fatia(serie, ano)
    corpo = baixar(url)
    resumo = resumir_serie(corpo)
    inicio = f"01/01/{ano}"
    fim = f"31/12/{ano}"
    if not datas_dentro_da_janela(resumo["datas"], inicio, fim):
        raise RuntimeError(f"A API devolveu data fora do ano {ano}")

    destino = Path(arquivo_landing(raiz, serie, ano))
    lido = gravar_e_ler(destino, corpo)
    api_linhas = contar_registros(corpo)
    arquivo_linhas = contar_registros(lido)
    if api_linhas != arquivo_linhas or api_linhas != resumo["linhas"] or not conteudo_igual(lido, corpo):
        destino.unlink(missing_ok=True)
        raise RuntimeError(
            f"O arquivo de {ano} diverge da API. "
            f"api_linhas={api_linhas} arquivo_linhas={arquivo_linhas} "
            f"api_sha256={sha256_hex(corpo)} arquivo_sha256={sha256_hex(lido)}"
        )

    print("LANDING_OK")
    print(f"fatia=ano serie={serie} ano={ano}")
    print(f"path={destino}")
    print(f"bytes={len(corpo)}")
    print(f"sha256={sha256_hex(corpo)}")
    print(f"api_linhas={api_linhas}")
    print(f"arquivo_linhas={arquivo_linhas}")
    print(f"primeira={resumo['primeira']}")
    print(f"ultima={resumo['ultima']}")
    print("conferencia=contagem_do_arquivo_igual_a_contagem_da_api")


def main(args=None) -> None:
    args = args or analisar()
    garantir_volume(args.catalog)
    raiz = raiz_landing(args.catalog)
    print(f"LANDING_FATIAS serie={args.serie} anos={','.join(args.anos)}")
    for indice, ano in enumerate(args.anos):
        gravar_fatia(raiz, args.serie, ano)
        if indice + 1 < len(args.anos):
            time.sleep(1)


if __name__ == "__main__":
    main()
