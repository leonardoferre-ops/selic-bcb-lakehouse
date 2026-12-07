-- Bronze crua. data e valor permanecem texto, como no JSON.
-- _ingested_at e _source_file são as únicas colunas de controle.
CREATE TABLE IF NOT EXISTS {{catalog}}.{{schema}}.bronze_selic_sgs11 (
  data STRING COMMENT 'Campo data cru, texto dd/MM/yyyy, sem conversão.',
  valor STRING COMMENT 'Campo valor cru, texto do JSON, sem conversão.',
  _ingested_at TIMESTAMP COMMENT 'Momento em que a linha entrou na bronze.',
  _source_file STRING COMMENT 'Caminho do arquivo de origem no volume de landing.'
)
USING DELTA
COMMENT 'Cópia do JSON da SGS 11 mais duas colunas de controle. Grão: um objeto do arquivo.'
