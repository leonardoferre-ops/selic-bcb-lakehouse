"""Parâmetros do job. A SGS é pública: não há chave para buscar em secret."""

from __future__ import annotations

import argparse
import re
from urllib.parse import urlparse

_NOME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_SERIE = re.compile(r"[0-9]{1,6}")
_ANO = re.compile(r"(?:19|20)[0-9]{2}")
_CAMINHO_SGS = re.compile(r"^/dados/serie/bcdata\.sgs\.[0-9]+/dados$")


def validar_nome(valor: str, campo: str) -> str:
    if not _NOME.fullmatch(valor):
        raise ValueError(
            f"{campo} precisa ser um identificador simples (letras, números e _). Recebido: {valor!r}"
        )
    return valor


def validar_serie(valor: str) -> str:
    if not _SERIE.fullmatch(valor):
        raise ValueError(f"serie precisa ser o código numérico do SGS. Recebido: {valor!r}")
    return valor


def validar_anos(valor: str) -> list[str]:
    partes = [pedaço.strip() for pedaço in valor.split(",") if pedaço.strip()]
    if not partes:
        raise ValueError("anos precisa listar pelo menos um ano, separado por vírgula")
    anos: list[str] = []
    for parte in partes:
        if not _ANO.fullmatch(parte):
            raise ValueError(f"ano inválido: {parte!r}. Use AAAA, entre 1900 e 2099")
        anos.append(parte)
    if len(anos) != len(set(anos)):
        raise ValueError("anos não pode repetir fatia")
    return anos


def validar_url(url: str) -> str:
    partes = urlparse(url)
    if partes.scheme != "https" or partes.netloc != "api.bcb.gov.br":
        raise ValueError("A consulta tem de ir para https://api.bcb.gov.br")
    if not _CAMINHO_SGS.fullmatch(partes.path):
        raise ValueError("A consulta tem de ser uma série SGS (bcdata.sgs.<codigo>)")
    return url


def url_da_fatia(serie: str, ano: str) -> str:
    """Uma chamada por ano. O ano é a fatia; a série escolhe qual SGS."""
    return validar_url(
        "https://api.bcb.gov.br/dados/serie/bcdata.sgs."
        f"{serie}/dados?formato=json&dataInicial=01/01/{ano}&dataFinal=31/12/{ano}"
    )


def montar(catalog: str, serie: str, ano: str) -> argparse.Namespace:
    """Os widgets do notebook. O caminho e a tabela saem de catalog, serie e ano."""
    return argparse.Namespace(
        catalog=validar_nome(catalog, "catalog"),
        serie=validar_serie(serie),
        anos=validar_anos(ano),
    )


def analisar(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Pipeline Selic fatiado por ano")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--serie", required=True, help="Código SGS. 11 é a Selic diária.")
    parser.add_argument(
        "--ano",
        required=True,
        help="Widget da bronze. Um ano ou vários separados por vírgula.",
    )
    args = parser.parse_args(argv)
    return montar(args.catalog, args.serie, args.ano)
