-- Responde: qual foi o patamar médio, mínimo e máximo da Selic diária em cada ano
-- entre 2010 e 2016, e quanto a taxa acumulou no ano?
-- Grão: um ano. Só KPI e a chave do ano. A série diária fica na silver.
-- Acumulado = produto dos fatores diários (1 + taxa/100) - 1, em percentual no ano.
-- CREATE OR REPLACE de propósito: o KPI é recalculado da silver inteira.
-- soma_taxa_diaria existe para a conferência: a soma dela tem de bater com a soma da silver.
CREATE OR REPLACE TABLE {{catalog}}.`gold`.sgs_{{serie}}_anual (
  ano INT NOT NULL COMMENT 'Chave do grão: um ano civil da janela.',
  dias_observados BIGINT NOT NULL COMMENT 'Dias úteis com Selic divulgada no ano. Mede a cobertura do KPI.',
  selic_media_diaria DECIMAL(18, 8) NOT NULL COMMENT 'Média aritmética da taxa diária no ano, em percentual ao dia.',
  selic_minima_diaria DECIMAL(18, 8) NOT NULL COMMENT 'Menor taxa diária do ano, em percentual ao dia.',
  selic_maxima_diaria DECIMAL(18, 8) NOT NULL COMMENT 'Maior taxa diária do ano, em percentual ao dia.',
  selic_acumulada_no_ano DECIMAL(18, 6) NOT NULL COMMENT 'Taxa composta no ano, em percentual. Produto de (1 + taxa_diaria/100) menos 1, vezes 100. Não é a média vezes 252.',
  variacao_media_vs_ano_anterior DECIMAL(18, 8) COMMENT 'Média diária deste ano menos a média do ano anterior, em pontos de percentual ao dia. Nula em 2010, primeiro ano da janela.',
  direcao_media STRING NOT NULL COMMENT 'subiu, caiu, estavel ou sem_base, pelo sinal da variação da média. sem_base é 2010.',
  soma_taxa_diaria DECIMAL(18, 8) NOT NULL COMMENT 'Soma das taxas diárias do ano, na mesma unidade da silver. A soma desta coluna tem de ser igual a SUM(taxa_selic_percentual_dia) da silver.'
)
USING DELTA
COMMENT 'KPI anual da Selic. Responde qual foi o patamar médio, mínimo e máximo em cada ano entre 2010 e 2016, e quanto a taxa acumulou no ano. Grão: um ano.'
