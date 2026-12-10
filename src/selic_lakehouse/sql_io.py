"""Lê SQL do repositório e substitui catálogo e schema já validados."""

from __future__ import annotations

from pathlib import Path

from selic_lakehouse.args import validar_nome, validar_serie


def ler_sql(nome: str) -> str:
    caminho = Path(__file__).resolve().parents[1] / "sql" / nome
    return caminho.read_text(encoding="utf-8")


def render(sql: str, catalog: str, serie: str) -> str:
    catalogo = validar_nome(catalog, "catalog")
    codigo = validar_serie(serie)
    return sql.replace("{{catalog}}", f"`{catalogo}`").replace("{{serie}}", codigo)
