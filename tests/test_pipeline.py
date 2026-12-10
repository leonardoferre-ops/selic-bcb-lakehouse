"""Testes locais, sem Spark e sem chamar a API."""

from __future__ import annotations

import io
import sys
import unittest
from contextlib import redirect_stderr
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "src"))

from selic_lakehouse.args import analisar, montar, url_da_fatia, validar_url  # noqa: E402
from selic_lakehouse.compare import (  # noqa: E402
    conteudo_igual,
    datas_dentro_da_janela,
    resumir_serie,
    sha256_hex,
)
from selic_lakehouse.paths import (  # noqa: E402
    arquivo_landing,
    raiz_landing,
    tabela_bronze,
    tabela_gold_anual,
    tabela_silver,
)
from selic_lakehouse.qualidade import MAXIMO_EXCLUSIVO, MINIMO_EXCLUSIVO, REGRAS  # noqa: E402


CORPO = (
    b'[{"data":"04/01/2010","valor":"0.032927"},'
    b'{"data":"05/01/2010","valor":"0.027260"}]'
)


class ConferenciaTeste(unittest.TestCase):
    def test_arquivo_igual_a_api(self):
        self.assertTrue(conteudo_igual(CORPO, CORPO))
        self.assertFalse(conteudo_igual(CORPO, CORPO + b" "))
        self.assertEqual(sha256_hex(CORPO), sha256_hex(bytes(CORPO)))

    def test_resumo_e_janela(self):
        resumo = resumir_serie(CORPO)
        self.assertEqual(resumo["linhas"], 2)
        self.assertEqual(resumo["datas_distintas"], 2)
        self.assertTrue(datas_dentro_da_janela(resumo["datas"], "01/01/2010", "31/12/2016"))
        self.assertFalse(datas_dentro_da_janela(["01/01/2009"], "01/01/2010", "31/12/2016"))

    def test_resumo_rejeita_campo_extra(self):
        with self.assertRaises(ValueError):
            resumir_serie(b'[{"data":"04/01/2010","valor":"0.03","extra":"1"}]')

    def test_url_publica_da_serie_11(self):
        url = url_da_fatia("11", "2012")
        self.assertEqual(validar_url(url), url)
        self.assertIn("bcdata.sgs.11", url)
        self.assertIn("dataInicial=01/01/2012", url)
        self.assertIn("dataFinal=31/12/2012", url)
        with self.assertRaises(ValueError):
            validar_url("https://exemplo.interno/dados")
        with self.assertRaises(ValueError):
            validar_url("http://api.bcb.gov.br/dados/serie/bcdata.sgs.11/dados")

    def test_parametros_rejeitam_nome_com_caminho(self):
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            analisar(["--serie", "11"])
        with self.assertRaises(ValueError):
            analisar(["--catalog", "../segredo", "--serie", "11", "--ano", "2010"])
        with self.assertRaises(ValueError):
            montar("workspace", "11", "2010,2010")

    def test_caminho_e_tabela_saem_da_serie_e_do_ano(self):
        caminho = arquivo_landing(raiz_landing("workspace"), "11", "2012")
        self.assertEqual(
            caminho,
            "/Volumes/workspace/bronze/landing/raw/sgs_11/2012/sgs_11.json",
        )
        self.assertNotIn("=", caminho)
        self.assertEqual(tabela_bronze("workspace", "11"), "`workspace`.`bronze`.`sgs_11`")
        self.assertEqual(tabela_silver("workspace", "11"), "`workspace`.`silver`.`sgs_11`")
        self.assertEqual(tabela_gold_anual("workspace", "11"), "`workspace`.`gold`.`sgs_11_anual`")
        parametros = montar("workspace", "11", "2012")
        self.assertEqual(parametros.anos, ["2012"])

    def test_tres_regras_de_data_quality(self):
        nomes = [nome for nome, _sql in REGRAS]
        self.assertEqual(
            nomes,
            [
                "chave_nao_nula",
                "chave_sem_repeticao",
                "valor_intervalo_plausivel",
                "data_nao_futura",
            ],
        )
        sql = "\n".join(texto for _nome, texto in REGRAS)
        self.assertIn("data_referencia IS NULL", sql)
        self.assertIn("COUNT(DISTINCT data_referencia)", sql)
        self.assertIn("violacoes=", sql)
        self.assertIn("current_date()", sql)
        self.assertIn(f"> {MINIMO_EXCLUSIVO}", sql)
        self.assertIn(f"< {MAXIMO_EXCLUSIVO}", sql)
        self.assertLess(0.02726, MAXIMO_EXCLUSIVO)
        self.assertGreater(0.052531, MINIMO_EXCLUSIVO)

    def test_sql_de_silver_e_gold_tem_comentario_e_create(self):
        silver = (RAIZ / "src" / "sql" / "silver_selic.sql").read_text(encoding="utf-8")
        self.assertIn("CREATE TABLE IF NOT EXISTS", silver)
        self.assertIn("COMMENT", silver)
        carga_silver = (RAIZ / "src" / "sql" / "silver_selic_load.sql").read_text(encoding="utf-8")
        self.assertIn("MERGE INTO", carga_silver)
        self.assertIn("destino.data_referencia = origem.data_referencia", carga_silver)
        for nome in ("gold_selic_anual.sql", "gold_selic_mensal.sql"):
            texto = (RAIZ / "src" / "sql" / nome).read_text(encoding="utf-8")
            self.assertIn("CREATE OR REPLACE TABLE", texto)
            self.assertIn("COMMENT", texto)
            self.assertIn("soma_taxa_diaria", texto)
        for nome in ("gold_selic_anual_load.sql", "gold_selic_mensal_load.sql"):
            carga = (RAIZ / "src" / "sql" / nome).read_text(encoding="utf-8")
            self.assertIn("INSERT INTO", carga)
            self.assertIn("soma_taxa_diaria", carga)
            self.assertNotIn("MERGE", carga)

    def test_bronze_so_insere_data_nova(self):
        texto = (RAIZ / "src" / "tasks" / "bronze.py").read_text(encoding="utf-8")
        self.assertIn('dropDuplicates(["data"])', texto)
        self.assertIn('how="left_anti"', texto)
        self.assertIn('"cloudFiles.allowOverwrites", "false"', texto)
        self.assertIn("linhas_ja_existentes", texto)

    def test_notebooks_usam_o_widget_ano(self):
        for nome in ("landing.py", "bronze.py", "silver.py", "gold.py"):
            texto = (RAIZ / "notebooks" / nome).read_text(encoding="utf-8")
            self.assertIn('# Databricks notebook source', texto)
            self.assertIn('dbutils.widgets.text("ano"', texto)
            self.assertNotIn("/Volumes/workspace/", texto)
            self.assertNotIn("bronze_selic_sgs11", texto)


if __name__ == "__main__":
    unittest.main()
