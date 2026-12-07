-- Substitui todos os KPI. A agregação lê a silver.
INSERT OVERWRITE TABLE {{catalog}}.{{schema}}.gold_selic_anual
WITH base AS (
  SELECT
    YEAR(data_referencia) AS ano,
    CAST(COUNT(*) AS BIGINT) AS dias_observados,
    CAST(AVG(taxa_selic_percentual_dia) AS DECIMAL(18, 8)) AS selic_media_diaria,
    CAST(MIN(taxa_selic_percentual_dia) AS DECIMAL(18, 8)) AS selic_minima_diaria,
    CAST(MAX(taxa_selic_percentual_dia) AS DECIMAL(18, 8)) AS selic_maxima_diaria,
    CAST(
      (EXP(SUM(LN(1 + CAST(taxa_selic_percentual_dia AS DOUBLE) / 100))) - 1) * 100
      AS DECIMAL(18, 6)
    ) AS selic_acumulada_no_ano
  FROM {{catalog}}.{{schema}}.silver_selic
  GROUP BY YEAR(data_referencia)
),
com_variacao AS (
  SELECT
    ano,
    dias_observados,
    selic_media_diaria,
    selic_minima_diaria,
    selic_maxima_diaria,
    selic_acumulada_no_ano,
    CAST(
      selic_media_diaria - LAG(selic_media_diaria) OVER (ORDER BY ano)
      AS DECIMAL(18, 8)
    ) AS variacao_media_vs_ano_anterior
  FROM base
)
SELECT
  ano,
  dias_observados,
  selic_media_diaria,
  selic_minima_diaria,
  selic_maxima_diaria,
  selic_acumulada_no_ano,
  variacao_media_vs_ano_anterior,
  CASE
    WHEN variacao_media_vs_ano_anterior IS NULL THEN 'sem_base'
    WHEN variacao_media_vs_ano_anterior > 0 THEN 'subiu'
    WHEN variacao_media_vs_ano_anterior < 0 THEN 'caiu'
    ELSE 'estavel'
  END AS direcao_media
FROM com_variacao
