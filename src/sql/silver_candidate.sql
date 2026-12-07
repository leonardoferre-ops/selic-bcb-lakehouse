-- Grão candidato: um dia de divulgação da Selic.
-- data vira DATE porque a chave é um dia e as golds agregam por ano e mês.
-- valor vira DECIMAL(18, 8). O JSON usa ponto decimal. A unidade continua percentual ao dia:
-- 0.032927 significa 0,032927% naquele dia. A divisão por 100 só entra no fator de acumulação da gold.
-- Nenhuma linha é descartada aqui. Valor inválido reprova a data quality antes do CREATE TABLE.
SELECT
  to_date(data, 'dd/MM/yyyy') AS data_referencia,
  CAST(valor AS DECIMAL(18, 8)) AS taxa_selic_percentual_dia
FROM {{catalog}}.{{schema}}.bronze_selic_sgs11
