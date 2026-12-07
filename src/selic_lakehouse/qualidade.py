"""Três regras de data quality da silver. Rodam na candidata, antes do CREATE TABLE."""

from __future__ import annotations

# Percentual ao dia. 1% em um único dia está fora do regime da Selic desta janela.
MINIMO_EXCLUSIVO = 0
MAXIMO_EXCLUSIVO = 1

VISTA_CANDIDATA = "silver_selic_candidate"

_INTERVALO = (
    f"taxa_selic_percentual_dia > {MINIMO_EXCLUSIVO} "
    f"AND taxa_selic_percentual_dia < {MAXIMO_EXCLUSIVO}"
)

REGRAS: list[tuple[str, str]] = [
    (
        "chave_nao_nula",
        f"""
        -- Regra 1. A chave data_referencia não pode ser nula.
        -- Ela é o dia de divulgação. Sem data não existe grão.
        -- Lista vazia também reprova: não há chave para conferir.
        SELECT
          'chave_nao_nula' AS regra,
          CASE
            WHEN COUNT(*) > 0
             AND SUM(CASE WHEN data_referencia IS NULL THEN 1 ELSE 0 END) = 0
            THEN 'PASS' ELSE 'FAIL'
          END AS resultado,
          CONCAT(
            'violacoes=', CAST(SUM(CASE WHEN data_referencia IS NULL THEN 1 ELSE 0 END) AS STRING),
            ' linhas=', CAST(COUNT(*) AS STRING)
          ) AS detalhe
        FROM {VISTA_CANDIDATA}
        """,
    ),
    (
        "chave_sem_repeticao",
        f"""
        -- Regra 2. Cada dia de divulgação aparece uma vez.
        -- Repetir a data duplicaria o fator diário na gold.
        SELECT
          'chave_sem_repeticao' AS regra,
          CASE
            WHEN COUNT(*) > 0 AND COUNT(*) = COUNT(DISTINCT data_referencia)
            THEN 'PASS' ELSE 'FAIL'
          END AS resultado,
          CONCAT(
            'violacoes=', CAST(COUNT(*) - COUNT(DISTINCT data_referencia) AS STRING),
            ' linhas=', CAST(COUNT(*) AS STRING),
            ' distintas=', CAST(COUNT(DISTINCT data_referencia) AS STRING)
          ) AS detalhe
        FROM {VISTA_CANDIDATA}
        """,
    ),
    (
        "valor_intervalo_plausivel",
        f"""
        -- Regra 3. A taxa diária fica no intervalo aberto (0, 1), em percentual ao dia.
        -- Zero ou negativo não é Selic válida. Um valor >= 1 seria pelo menos 1% no dia,
        -- ordem de grandeza incompatível com a série nesta janela (o publicado fica perto de 0,03 a 0,05).
        SELECT
          'valor_intervalo_plausivel' AS regra,
          CASE
            WHEN COUNT(*) > 0
             AND SUM(CASE WHEN {_INTERVALO} THEN 0 ELSE 1 END) = 0
            THEN 'PASS' ELSE 'FAIL'
          END AS resultado,
          CONCAT(
            'violacoes=', CAST(SUM(CASE WHEN {_INTERVALO} THEN 0 ELSE 1 END) AS STRING),
            ' min=', COALESCE(CAST(MIN(taxa_selic_percentual_dia) AS STRING), 'nulo'),
            ' max=', COALESCE(CAST(MAX(taxa_selic_percentual_dia) AS STRING), 'nulo'),
            ' limite=({MINIMO_EXCLUSIVO}, {MAXIMO_EXCLUSIVO}) exclusivo, percentual ao dia'
          ) AS detalhe
        FROM {VISTA_CANDIDATA}
        """,
    ),
    (
        "data_nao_futura",
        f"""
        -- Regra 4. A data de divulgação não está no futuro.
        -- Na série consultada, 2010 a 2016, o último dia é 30/12/2016.
        -- Uma data depois de hoje não é divulgação já publicada pelo Banco Central.
        SELECT
          'data_nao_futura' AS regra,
          CASE
            WHEN COUNT(*) > 0
             AND SUM(CASE WHEN data_referencia > current_date() THEN 1 ELSE 0 END) = 0
            THEN 'PASS' ELSE 'FAIL'
          END AS resultado,
          CONCAT(
            'violacoes=', CAST(SUM(CASE WHEN data_referencia > current_date() THEN 1 ELSE 0 END) AS STRING),
            ' linhas=', CAST(COUNT(*) AS STRING)
          ) AS detalhe
        FROM {VISTA_CANDIDATA}
        """,
    ),
]


def avaliar(spark) -> list[dict]:
    resultados = []
    for _nome, sql in REGRAS:
        linha = spark.sql(sql).collect()[0]
        resultados.append(
            {
                "regra": linha["regra"],
                "resultado": linha["resultado"],
                "detalhe": linha["detalhe"],
            }
        )
    return resultados


def exigir(resultados: list[dict]) -> None:
    if any(item["resultado"] != "PASS" for item in resultados):
        texto = "; ".join(
            f"{item['regra']}={item['resultado']} ({item['detalhe']})" for item in resultados
        )
        raise RuntimeError(f"Data quality da silver reprovou. {texto}")


def imprimir(resultados: list[dict]) -> None:
    print("SILVER_DQ")
    for item in resultados:
        print(f"{item['regra']}\t{item['resultado']}\t{item['detalhe']}")
