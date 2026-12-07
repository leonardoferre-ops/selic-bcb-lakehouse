-- Substitui todas as linhas da silver. A janela é fechada; a fonte é a bronze inteira.
INSERT OVERWRITE TABLE {{catalog}}.{{schema}}.silver_selic
SELECT data_referencia, taxa_selic_percentual_dia
FROM silver_selic_candidate
