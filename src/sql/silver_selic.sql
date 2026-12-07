-- Grão: uma linha por data de divulgação (dia útil em que o Banco Central publicou a Selic).
-- A tabela nasce com este esquema. Os dados entram por MERGE.
-- A lista de colunas fica no CREATE TABLE porque este runtime rejeita essa lista num CREATE OR REPLACE ... AS SELECT.
CREATE TABLE IF NOT EXISTS {{catalog}}.{{schema}}.silver_selic (
  data_referencia DATE NOT NULL COMMENT 'Chave e grão: dia em que a Selic foi divulgada. A API manda dd/MM/yyyy; a silver grava DATE para ordenar e agregar. Não é dia de calendário: fim de semana e feriado não aparecem.',
  taxa_selic_percentual_dia DECIMAL(18, 8) NOT NULL COMMENT 'Selic do dia em percentual ao dia, unidade do SGS 11. 0.032927 = 0,032927% no dia. DECIMAL(18, 8) evita arredondar as 6 casas publicadas. O valor não é dividido por 100 nesta coluna.'
)
USING DELTA
COMMENT 'Selic diária, SGS 11. Grão: uma linha por data de divulgação. O MERGE usa essa data como chave e a taxa como versão.'
