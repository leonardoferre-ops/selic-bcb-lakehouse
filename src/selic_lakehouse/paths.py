"""Caminhos do volume. Pastas sem key=value para o Auto Loader não criar coluna de partição."""

from __future__ import annotations


def raiz_volume(catalog: str, schema: str, volume: str) -> str:
    return f"/Volumes/{catalog}/{schema}/{volume}"


def pasta_raw(raiz: str) -> str:
    return f"{raiz}/raw"


def arquivo_landing(raiz: str, data_inicial: str, data_final: str) -> str:
    return f"{pasta_raw(raiz)}/{pasta_janela(data_inicial, data_final)}/sgs_11.json"


def pasta_janela(data_inicial: str, data_final: str) -> str:
    inicio = data_inicial.replace("/", "-")
    fim = data_final.replace("/", "-")
    return f"sgs_11/{inicio}_{fim}"


def sufixo_arquivo(data_inicial: str, data_final: str) -> str:
    return f"raw/{pasta_janela(data_inicial, data_final)}/sgs_11.json"


def checkpoint_bronze(raiz: str) -> str:
    return f"{raiz}/_checkpoints/bronze_stream"


def schema_bronze(raiz: str) -> str:
    return f"{raiz}/_checkpoints/bronze_schema"


def tabela(catalog: str, schema: str, nome: str) -> str:
    return f"`{catalog}`.`{schema}`.`{nome}`"
