-- A tabela já foi recriada. Este INSERT preenche os KPI.
INSERT INTO {{catalog}}.`gold`.sgs_{{serie}}_mensal
WITH dias AS (
  SELECT
    MAKE_DATE(YEAR(data_referencia), MONTH(data_referencia), 1) AS mes_referencia,
    YEAR(data_referencia) AS ano,
    MONTH(data_referencia) AS mes,
    taxa_selic_percentual_dia
  FROM {{catalog}}.`silver`.sgs_{{serie}}
),
base AS (
  SELECT
    mes_referencia,
    ano,
    mes,
    CAST(COUNT(*) AS BIGINT) AS dias_observados,
    CAST(AVG(taxa_selic_percentual_dia) AS DECIMAL(18, 8)) AS selic_media_diaria,
    CAST(MIN(taxa_selic_percentual_dia) AS DECIMAL(18, 8)) AS selic_minima_diaria,
    CAST(MAX(taxa_selic_percentual_dia) AS DECIMAL(18, 8)) AS selic_maxima_diaria,
    CAST(
      (EXP(SUM(LN(1 + CAST(taxa_selic_percentual_dia AS DOUBLE) / 100))) - 1) * 100
      AS DECIMAL(18, 6)
    ) AS selic_acumulada_no_mes,
    CAST(SUM(taxa_selic_percentual_dia) AS DECIMAL(18, 8)) AS soma_taxa_diaria
  FROM dias
  GROUP BY mes_referencia, ano, mes
),
com_variacao AS (
  SELECT
    mes_referencia,
    ano,
    mes,
    dias_observados,
    selic_media_diaria,
    selic_minima_diaria,
    selic_maxima_diaria,
    selic_acumulada_no_mes,
    soma_taxa_diaria,
    CAST(
      selic_media_diaria - LAG(selic_media_diaria) OVER (ORDER BY mes_referencia)
      AS DECIMAL(18, 8)
    ) AS variacao_media_vs_mes_anterior
  FROM base
)
SELECT
  mes_referencia,
  ano,
  mes,
  dias_observados,
  selic_media_diaria,
  selic_minima_diaria,
  selic_maxima_diaria,
  selic_acumulada_no_mes,
  variacao_media_vs_mes_anterior,
  CASE
    WHEN variacao_media_vs_mes_anterior IS NULL THEN 'sem_base'
    WHEN variacao_media_vs_mes_anterior > 0 THEN 'subiu'
    WHEN variacao_media_vs_mes_anterior < 0 THEN 'caiu'
    ELSE 'estavel'
  END AS direcao_media,
  soma_taxa_diaria
FROM com_variacao
