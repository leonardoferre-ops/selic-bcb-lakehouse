-- Chave do MERGE: data_referencia. A API não envia data de atualização.
-- A versão é a própria taxa. O mesmo dia com outro valor atualiza a linha; dia novo entra.
-- Dia ausente nesta fatia não é apagado: uma carga de 2012 não remove 2016.
MERGE INTO {{catalog}}.{{schema}}.silver_selic AS destino
USING silver_selic_candidate AS origem
ON destino.data_referencia = origem.data_referencia
WHEN MATCHED AND destino.taxa_selic_percentual_dia <> origem.taxa_selic_percentual_dia THEN
  UPDATE SET taxa_selic_percentual_dia = origem.taxa_selic_percentual_dia
WHEN NOT MATCHED THEN
  INSERT (data_referencia, taxa_selic_percentual_dia)
  VALUES (origem.data_referencia, origem.taxa_selic_percentual_dia)
