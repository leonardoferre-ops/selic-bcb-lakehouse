-- Responde: em quais meses a média diária da Selic subiu ou caiu em relação ao mês
-- anterior, e quanto a taxa acumulou no mês?
-- Grão: um mês civil. A comparação atravessa o ano (janeiro olha dezembro).
-- CREATE OR REPLACE de propósito: o KPI é recalculado da silver inteira.
-- soma_taxa_diaria existe para a conferência contra a soma da silver.
CREATE OR REPLACE TABLE {{catalog}}.`gold`.sgs_{{serie}}_mensal (
  mes_referencia DATE NOT NULL COMMENT 'Chave do grão: primeiro dia do mês civil. A série só tem dia útil; o mês junta esses dias.',
  ano INT NOT NULL COMMENT 'Ano do mês, para filtrar o KPI sem extrair a data.',
  mes INT NOT NULL COMMENT 'Mês de 1 a 12.',
  dias_observados BIGINT NOT NULL COMMENT 'Dias úteis com Selic divulgada no mês.',
  selic_media_diaria DECIMAL(18, 8) NOT NULL COMMENT 'Média aritmética da taxa diária no mês, em percentual ao dia.',
  selic_minima_diaria DECIMAL(18, 8) NOT NULL COMMENT 'Menor taxa diária do mês, em percentual ao dia.',
  selic_maxima_diaria DECIMAL(18, 8) NOT NULL COMMENT 'Maior taxa diária do mês, em percentual ao dia.',
  selic_acumulada_no_mes DECIMAL(18, 6) NOT NULL COMMENT 'Taxa composta no mês, em percentual. Produto de (1 + taxa_diaria/100) menos 1, vezes 100.',
  variacao_media_vs_mes_anterior DECIMAL(18, 8) COMMENT 'Média diária deste mês menos a do mês anterior, em pontos de percentual ao dia. Nula em janeiro de 2010.',
  direcao_media STRING NOT NULL COMMENT 'subiu, caiu, estavel ou sem_base, pelo sinal da variação da média. sem_base é o primeiro mês da janela.',
  soma_taxa_diaria DECIMAL(18, 8) NOT NULL COMMENT 'Soma das taxas diárias do mês, na mesma unidade da silver. A soma desta coluna tem de ser igual a SUM(taxa_selic_percentual_dia) da silver.'
)
USING DELTA
COMMENT 'KPI mensal da Selic. Responde em quais meses a média diária subiu ou caiu frente ao mês anterior, e quanto a taxa acumulou no mês. Grão: um mês.'
