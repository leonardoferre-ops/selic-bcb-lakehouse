"""Parâmetros do job. A URL é pública: não há chave nem token."""

from __future__ import annotations

import argparse
import re
from datetime import datetime
from urllib.parse import urlparse

_NOME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_PREFIXO_SGS11 = "/dados/serie/bcdata.sgs.11/dados"


def validar_nome(valor: str, campo: str) -> str:
    if not _NOME.fullmatch(valor):
        raise ValueError(
            f"{campo} precisa ser um identificador simples (letras, números e _). Recebido: {valor!r}"
        )
    return valor


def validar_data(valor: str, campo: str) -> str:
    try:
        datetime.strptime(valor, "%d/%m/%Y")
    except ValueError as erro:
        raise ValueError(f"{campo} precisa estar em dd/MM/yyyy. Recebido: {valor!r}") from erro
    return valor


def validar_url(url: str) -> str:
    partes = urlparse(url)
    if partes.scheme != "https" or partes.netloc != "api.bcb.gov.br":
        raise ValueError("A consulta tem de ir para https://api.bcb.gov.br")
    if not partes.path.startswith(_PREFIXO_SGS11):
        raise ValueError("A consulta tem de ser a série SGS 11 (bcdata.sgs.11)")
    return url


def analisar(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Pipeline Selic SGS 11")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--volume", required=True)
    parser.add_argument("--api-url", required=True)
    parser.add_argument("--data-inicial", required=True)
    parser.add_argument("--data-final", required=True)
    args = parser.parse_args(argv)
    args.catalog = validar_nome(args.catalog, "catalog")
    args.schema = validar_nome(args.schema, "schema")
    args.volume = validar_nome(args.volume, "volume")
    args.api_url = validar_url(args.api_url)
    args.data_inicial = validar_data(args.data_inicial, "data-inicial")
    args.data_final = validar_data(args.data_final, "data-final")
    inicio = datetime.strptime(args.data_inicial, "%d/%m/%Y")
    fim = datetime.strptime(args.data_final, "%d/%m/%Y")
    if inicio > fim:
        raise ValueError("data-inicial precisa ser anterior ou igual a data-final")
    return args
