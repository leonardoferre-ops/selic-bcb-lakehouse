-- Grão: uma linha por data de divulgação (dia útil em que o Banco Central publicou a Selic).
-- A tabela nasce com este esquema. Os dados entram depois, por INSERT OVERWRITE,
-- porque este runtime rejeita lista de colunas em CREATE OR REPLACE ... AS SELECT.
CREATE TABLE IF NOT EXISTS {{catalog}}.{{schema}}.silver_selic (
  data_referencia DATE NOT NULL COMMENT 'Chave e grão: dia em que a Selic foi divulgada. A API manda dd/MM/yyyy; a silver grava DATE para ordenar e agregar. Não é dia de calendário: fim de semana e feriado não aparecem.',
  taxa_selic_percentual_dia DECIMAL(18, 8) NOT NULL COMMENT 'Selic do dia em percentual ao dia, unidade do SGS 11. 0.032927 = 0,032927% no dia. DECIMAL(18, 8) evita arredondar as 6 casas publicadas. O valor não é dividido por 100 nesta coluna.'
)
USING DELTA
COMMENT 'Selic diária, SGS 11, de 01/01/2010 a 31/12/2016. Grão: uma linha por data de divulgação. Cada execução substitui todas as linhas.'
