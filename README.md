# Selic diária: da API do Banco Central até a gold

[![SGS 11](https://img.shields.io/badge/SGS_11-pública-1B7F4E)](https://api.bcb.gov.br/dados/serie/bcdata.sgs.11/dados?formato=json&dataInicial=01/01/2010&dataFinal=31/12/2010)
[![Databricks](https://img.shields.io/badge/Databricks-serverless-FF3621?logo=databricks&logoColor=white)](https://docs.databricks.com/dev-tools/bundles/)
[![PySpark](https://img.shields.io/badge/PySpark-bronze-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/docs/latest/api/python/index.html)
[![Mermaid](https://img.shields.io/badge/Mermaid-diagrama-ff3670?logo=mermaid&logoColor=white)](https://mermaid.js.org)
[![sem chave](https://img.shields.io/badge/API-sem_chave-555555)](#segredos)

Lakehouse da taxa Selic (série SGS 11) no Databricks. A carga baixa o JSON público, guarda o arquivo cru num volume do Unity Catalog e publica bronze, silver e duas tabelas de KPI. A janela é 01/01/2010 a 31/12/2016.

> **Como evoluiu o custo diário do dinheiro, medido pela Selic, entre 2010 e 2016?**

Cada dia útil vem com a data e a taxa em percentual ao dia. `0.032927` significa 0,032927% naquele dia. Fim de semana e feriado não entram: o grão é o dia de divulgação, não o dia de calendário.

Na janela carregada, a série tem **1.760** dias úteis, de 04/01/2010 a 30/12/2016. A taxa ficou entre **0,02726** e **0,052531**. A soma das taxas diárias fecha em **72,31802200** na silver e nas duas gold.

| Onde a variação apareceu | Leitura |
| --- | --- |
| Maior alta da média mensal | maio de 2010, **+0,002461** |
| Maior queda da média mensal | março de 2012, **−0,002091** |
| Maior queda da média anual | 2012, **−0,011327** |

O pipeline não grava esses números no código. Ele compara o arquivo com a resposta ao vivo. Se o Banco Central revisar a série, a conferência usa o corpo novo.

O painel com esses recortes está publicado no workspace: [Selic 2010–2016: patamar e variação](https://dbc-503d5c8e-e805.cloud.databricks.com/sql/dashboardsv3/01f1f41f55fc1ff48591462a9d64b413/published).

| Tabela gold | Pergunta |
| --- | --- |
| `workspace.gold.sgs_11_anual` | Qual foi o patamar médio, mínimo e máximo da Selic diária em cada ano entre 2010 e 2016, e quanto a taxa acumulou no ano? |
| `workspace.gold.sgs_11_mensal` | Em quais meses a média diária da Selic subiu ou caiu em relação ao mês anterior, e quanto a taxa acumulou no mês? |

## Como o dado atravessa o lakehouse

O desenho usa a biblioteca [Mermaid](https://mermaid.js.org) 11. O fonte fica em [`docs/arquitetura.mmd`](docs/arquitetura.mmd). O GitHub desenha o bloco abaixo. Fora do GitHub, abra [`docs/arquitetura.html`](docs/arquitetura.html): a página carrega o Mermaid e mostra o mesmo fluxo. O job não instala essa biblioteca. O serverless segue só com o PySpark que já vem no ambiente.

```mermaid
flowchart TD
  api["API pública SGS 11"] --> landing["Landing<br/>um JSON por ano"]
  landing --> bronze["Bronze<br/>widget ano"]
  bronze --> silver["Silver<br/>MERGE pela data"]
  silver --> anual["Gold anual<br/>patamar e acumulado"]
  silver --> mensal["Gold mensal<br/>subiu, caiu ou estável"]
```

Landing falha se a contagem do arquivo divergir da API. Bronze falha se `data` e `valor` divergirem do arquivo. Silver falha se alguma regra tiver violação, e o mesmo MERGE roda de novo e tem de alterar 0 linhas. Gold falha se a soma das duas tabelas divergir da silver. Tarefa com falha interrompe as seguintes.

Compute: serverless com `performance_target: STANDARD` e environment version 6. A carga é batch, histórica e pequena. Nenhuma tarefa pede cluster clássico.

## A biblioteca que faz a carga: PySpark

O job não instala pacote extra. A biblioteca da transformação é o **PySpark**, que já vem no ambiente serverless. O trecho abaixo está em `src/tasks/bronze.py`: a data que já existe na tabela fica de fora, então rodar o mesmo ano de novo insere 0 linhas.

```python
lote = lote.dropDuplicates(["data"])
existentes = lote.sparkSession.table(nome_tabela).select("data").distinct()
novos = lote.join(existentes, on="data", how="left_anti")
novos.write.mode("append").saveAsTable(nome_tabela)
```

O download da API continua na biblioteca padrão (`urllib`). A URL só aceita `https://api.bcb.gov.br` e os parâmetros `formato`, `dataInicial` e `dataFinal`. Não há header de autenticação.

## Como a API foi escolhida

A SGS 11 responde em JSON e cabe na cota do Free Edition: 1.760 dias na janela, cerca de 250 por ano. A série é pública. Não existe chave para guardar. `dbutils.secrets.get` é o caminho quando a API exige token; aqui ele não é chamado, porque não há segredo para buscar.

A fatia natural é o **ano**. Ela é o widget da bronze (`ano`). O caminho da landing e o nome da tabela saem de `catalog`, `serie` e `ano`: `/Volumes/workspace/bronze/landing/raw/sgs_11/<ano>/sgs_11.json` e `workspace.bronze.sgs_11`. Rodar só `ano=2012` relê esse ano e deixa os outros intactos na silver.

O catálogo próprio deste workspace é `workspace`. Um segundo catálogo pede storage root, e esta conta só cria isso pela interface. Os schemas do projeto são `bronze`, `silver` e `gold`. O volume `landing` fica em `bronze`.

## O que chega no fim da execução

- Um JSON cru por ano, em `/Volumes/workspace/bronze/landing/raw/sgs_11/<ano>/sgs_11.json`
- `workspace.bronze.sgs_11`: os campos `data` e `valor` como texto, mais `_ingested_at` e `_source_file`
- `workspace.silver.sgs_11`: uma linha por dia, com data e taxa tipadas
- `workspace.gold.sgs_11_anual`: uma linha por ano
- `workspace.gold.sgs_11_mensal`: uma linha por mês
- O job `selic_sgs11_lakehouse` no Workflows, quatro notebooks em sequência

## Decisão de gravação

| Camada | Método | Por quê |
| --- | --- | --- |
| Landing | sobrescreve o JSON de cada ano | o arquivo da fatia tem de ser a última resposta da API para aquele ano |
| Bronze | Auto Loader em append, checkpoint por ano, anti-join pela `data` | só entra data que ainda não está na tabela; rerun da mesma fatia insere 0 linhas |
| Silver | `CREATE TABLE` com esquema e `MERGE` | a chave estável é `data_referencia`. A API não manda data de atualização; a versão é a taxa. O mesmo dia com outro valor atualiza a linha. Dia de outro ano, fora da fatia, permanece |
| Gold | `CREATE OR REPLACE` com esquema, COMMENT e `INSERT` | os KPI são recalculados da silver inteira. `soma_taxa_diaria` tem de somar igual à silver |

Grão da silver: uma linha por data de divulgação. Chave: `data_referencia`. Versão: a própria taxa, porque a API não manda data de atualização. Escopo: só os anos do widget entram no MERGE; ano que ficou de fora permanece.

Para reprocessar a bronze do zero, apague o checkpoint e a tabela, e rode o job de novo:

```sql
DROP TABLE IF EXISTS workspace.bronze.sgs_11;
```

O checkpoint de cada ano fica em `/Volumes/workspace/bronze/landing/_checkpoints/bronze/sgs_11/<ano>/`.

## Data quality da silver

As regras rodam na visão candidata da fatia, antes do MERGE. Cada uma imprime `violacoes`. Linha que viola não entra na silver: o Job falha. Não há marca de quarentena.

Os limites saem da série consultada (2010–2016): mínimo 0,02726, máximo 0,052531, um registro por dia, última data 30/12/2016.

1. **chave_nao_nula.** `data_referencia` preenchida e a carga com pelo menos uma linha.
2. **chave_sem_repeticao.** Cada dia de divulgação aparece uma vez. Data repetida duplicaria o fator diário na gold.
3. **valor_intervalo_plausivel.** Taxa estritamente maior que 0 e estritamente menor que 1, em percentual ao dia. 1% num dia seria cerca de vinte vezes o máximo publicado.
4. **data_nao_futura.** Data de divulgação depois de hoje não é dado já publicado pelo Banco Central.

## Pré-requisitos

- Acesso ao workspace Databricks Production, com permissão para criar schema, volume e tabela no catálogo escolhido
- [Databricks CLI](https://docs.databricks.com/dev-tools/cli/) atual (este projeto foi exercitado com a 1.30)
- Git
- Python 3.11 ou superior, só para o teste local. O job roda no Databricks e não usa este Python
- Perfil OAuth da CLI chamado `production`

A série não pede chave. Não crie secret para ela.

## Instalação

CLI no Windows:

```powershell
winget install Databricks.DatabricksCLI
databricks --version
```

Autentique no seu workspace. Troque o host pelo URL do workspace (a barra de endereço, sem caminho depois do domínio). O `databricks.yml` não traz host: o deploy usa o workspace deste perfil.

```powershell
databricks auth login --host https://<workspace> --profile production
databricks auth profiles
```

Neste workspace o catálogo de trabalho é `workspace`. Ele já está em `targets.dev.variables.catalog`. `system` e `samples` são catálogos internos e não recebem tabela do projeto.

## Clonar o projeto

O repositório é público. Não precisa de token nem de chave da API.

1. Abra o PowerShell e vá para a pasta onde o projeto deve ficar.

```powershell
cd $env:USERPROFILE\projetos
```

2. Clone o repositório do GitHub.

```powershell
git clone -b feat/dez-provas https://github.com/leonardoferre-ops/selic-bcb-lakehouse.git
```

3. Entre na pasta que o Git acabou de criar.

```powershell
cd selic-bcb-lakehouse
```

4. Confira a branch. O clone já entra em `feat/dez-provas`. O `main` ainda está na primeira versão, de um schema só, e o YAML de lá não é este desenho.

```powershell
git branch --show-current
```

5. Confira se a cópia local tem o bundle e os quatro notebooks.

```powershell
Get-ChildItem databricks.yml, notebooks
```

A saída tem de listar `databricks.yml` e os arquivos `landing.py`, `bronze.py`, `silver.py` e `gold.py`.

6. Publique a cópia no workspace. O modo development prefixa o nome do job com o usuário e grava os arquivos na pasta desse usuário. O catálogo é o que está no target.

```powershell
databricks bundle validate --strict --target dev --profile production
databricks bundle deploy --target dev --profile production
```

`bundle deploy` sobe o `databricks.yml`, os notebooks, o SQL e o job `selic_sgs11_lakehouse`. Ainda não executa as quatro tarefas.

## Executar depois do clone

7. Rode o job. O comando acompanha landing, bronze, silver e gold até o fim.

```powershell
databricks bundle run selic_sgs11_lakehouse --target dev --profile production
```

Landing imprime `api_linhas` e `arquivo_linhas`. Bronze imprime a tabela e o volume derivados do widget. Silver imprime `violacoes` e `MERGE_2` com 0 linhas alteradas. Gold imprime `CONFERENCIA_SOMA` das duas tabelas.

Para consultar depois, no SQL editor do workspace:

```sql
SELECT * FROM workspace.gold.sgs_11_anual ORDER BY ano;
SELECT * FROM workspace.gold.sgs_11_mensal ORDER BY mes_referencia;
```

`direcao_media` na mensal responde a subida ou a queda: `subiu`, `caiu`, `estavel` ou `sem_base` (janeiro de 2010, sem mês anterior na janela). O acumulado do mês e do ano é o produto dos fatores diários `(1 + taxa/100) - 1`, em percentual. Não é a média vezes a quantidade de dias.

## Estrutura de pastas

```text
databricks.yml                      bundle, variáveis e target dev
notebooks/                          landing, bronze, silver e gold, com o widget ano
resources/
  selic_sgs11.job.yml               job, parâmetros, notebooks e depends_on
  bronze.schema.yml                 schema bronze
  silver.schema.yml                 schema silver
  gold.schema.yml                   schema gold
  landing.volume.yml                volume landing no schema bronze
  selic_bcb.schema.yml              schema da carga anterior
  landing_selic.volume.yml          volume da carga anterior
src/
  tasks/                            lógica chamada pelos notebooks
  sql/                              CREATE TABLE, MERGE e CREATE OR REPLACE
  selic_lakehouse/                  parâmetros, caminhos, conferência e data quality
tests/test_pipeline.py              testes locais da conferência e das regras
dashboard/                          definição do painel de variação
docs/
  arquitetura.mmd                   fonte Mermaid do fluxo
  arquitetura.html                  abre o diagrama com a biblioteca Mermaid
```

## Estrutura mínima do YAML

O job mora em `resources/selic_sgs11.job.yml`. O miolo, com parâmetros, serverless e a ordem das tarefas:

```yaml
resources:
  jobs:
    selic_sgs11_lakehouse:
      name: selic_sgs11_lakehouse
      performance_target: STANDARD
      parameters:
        - name: catalog
          default: ${var.catalog}
        - name: serie
          default: ${var.serie}
        - name: ano
          default: ${var.ano}
      environments:
        - environment_key: padrao
          spec:
            environment_version: "6"
      tasks:
        - task_key: landing
          environment_key: padrao
          notebook_task:
            notebook_path: ../notebooks/landing.py
            base_parameters:
              catalog: "{{job.parameters.catalog}}"
              serie: "{{job.parameters.serie}}"
              ano: "{{job.parameters.ano}}"
        - task_key: bronze
          depends_on:
            - task_key: landing
          environment_key: padrao
          notebook_task:
            notebook_path: ../notebooks/bronze.py
            base_parameters:
              catalog: "{{job.parameters.catalog}}"
              serie: "{{job.parameters.serie}}"
              ano: "{{job.parameters.ano}}"
        - task_key: silver
          depends_on:
            - task_key: bronze
          environment_key: padrao
          notebook_task:
            notebook_path: ../notebooks/silver.py
            base_parameters:
              catalog: "{{job.parameters.catalog}}"
              serie: "{{job.parameters.serie}}"
              ano: "{{job.parameters.ano}}"
        - task_key: gold
          depends_on:
            - task_key: silver
          environment_key: padrao
          notebook_task:
            notebook_path: ../notebooks/gold.py
            base_parameters:
              catalog: "{{job.parameters.catalog}}"
              serie: "{{job.parameters.serie}}"
              ano: "{{job.parameters.ano}}"
```

`catalog`, `serie` e `ano` são variáveis do bundle e parâmetros do job. O notebook recebe os três como widget. `ano` é a fatia: `2012` carrega um ano, `2010,2011,2012,2013,2014,2015,2016` carrega a janela inteira. A landing monta a URL `bcdata.sgs.<serie>` com 01/01 e 31/12 daquele ano e recusa data fora dele.

## Teste local

Não sobe Spark e não grava no Databricks. Confere a URL da série 11, o caminho derivado do ano, as regras com `violacoes`, o `MERGE` da silver e o `CREATE OR REPLACE` da gold.

```powershell
python -m unittest discover -s tests -v
```

## Segredos

A SGS 11 não usa chave. O código não chama `dbutils.secrets.get`, não lê token e não tem `.env`. Quando uma API exige chave, o valor fica num secret scope do Databricks e o notebook só referencia escopo e nome. Esta série não tem o que guardar, então o projeto não cria scope. Catálogo, série e ano são parâmetros do bundle.

Para auditar a árvore antes de publicar:

```powershell
git grep -n -i -E "dbutils.secrets|DATABRICKS_TOKEN|api_key|password\s*[:=]|secret_scope" -- . ":(exclude)README.md"
```

O comando não deve imprimir ocorrência.
