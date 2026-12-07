-- Grão candidato: um dia de divulgação da Selic, só das fatias pedidas.
-- O filtro é o ano que veio no parâmetro da bronze. Outros anos já gravados ficam de fora deste MERGE.
-- data vira DATE porque a chave estável é o dia. valor vira DECIMAL(18, 8).
-- O JSON usa ponto decimal. A unidade continua percentual ao dia:
-- 0.032927 significa 0,032927% naquele dia. A divisão por 100 só entra no fator de acumulação da gold.
-- Nenhuma linha da fatia é descartada aqui. Valor inválido reprova a data quality antes do MERGE.
SELECT
  to_date(data, 'dd/MM/yyyy') AS data_referencia,
  CAST(valor AS DECIMAL(18, 8)) AS taxa_selic_percentual_dia
FROM {{catalog}}.{{schema}}.bronze_selic_sgs11
WHERE {{filtro_fatia}}
