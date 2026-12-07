"""Caminhos do volume. A pasta do ano é a fatia; o nome não usa key=value."""

from __future__ import annotations


def raiz_volume(catalog: str, schema: str, volume: str) -> str:
    return f"/Volumes/{catalog}/{schema}/{volume}"


def pasta_raw(raiz: str) -> str:
    return f"{raiz}/raw"


def arquivo_landing(raiz: str, serie: str, ano: str) -> str:
    return f"{pasta_do_ano(raiz, serie, ano)}/sgs_{serie}.json"


def pasta_do_ano(raiz: str, serie: str, ano: str) -> str:
    return f"{pasta_raw(raiz)}/sgs_{serie}/{ano}"


def sufixo_arquivo(serie: str, ano: str) -> str:
    return f"raw/sgs_{serie}/{ano}/sgs_{serie}.json"


def checkpoint_bronze(raiz: str, serie: str, ano: str) -> str:
    return f"{raiz}/_checkpoints/bronze/sgs_{serie}/{ano}"


def schema_bronze(raiz: str, serie: str, ano: str) -> str:
    return f"{raiz}/_checkpoints/schema/sgs_{serie}/{ano}"


def raiz_landing(catalog: str) -> str:
    """Volume landing no schema bronze. O catálogo vem do widget."""
    return raiz_volume(catalog, "bronze", "landing")


def tabela(catalog: str, schema: str, nome: str) -> str:
    return f"`{catalog}`.`{schema}`.`{nome}`"


def _serie(serie: str) -> str:
    from selic_lakehouse.args import validar_serie

    return validar_serie(serie)


def tabela_bronze(catalog: str, serie: str) -> str:
    return tabela(catalog, "bronze", f"sgs_{_serie(serie)}")


def tabela_silver(catalog: str, serie: str) -> str:
    return tabela(catalog, "silver", f"sgs_{_serie(serie)}")


def tabela_gold_anual(catalog: str, serie: str) -> str:
    return tabela(catalog, "gold", f"sgs_{_serie(serie)}_anual")


def tabela_gold_mensal(catalog: str, serie: str) -> str:
    return tabela(catalog, "gold", f"sgs_{_serie(serie)}_mensal")


def filtro_fatia(serie: str, anos: list[str]) -> str:
    """Restringe a silver às fatias pedidas. serie e ano já foram validados como dígitos."""
    partes = [f"_source_file LIKE '%/sgs_{serie}/{ano}/%'" for ano in anos]
    return "(" + " OR ".join(partes) + ")"
